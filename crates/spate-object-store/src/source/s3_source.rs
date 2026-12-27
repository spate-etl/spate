//! The control plane: [`S3Source`] implements the framework's [`Source`]
//! trait over a work feed.
//!
//! The source reads work units through `unit_reader::UnitReader`, one lane per
//! object or byte range in progress. `open` refuses a source with no feed,
//! given by the pipeline's `feed:` section or through the `testing`-gated
//! `with_feed`. When the section names a `location`, `open` first waits for
//! the lister's job fingerprint there and refuses a mismatch, and the job ends
//! on the lister's end marker once the feed reads empty over a settling
//! window. A solo run on the in-process feed the runtime built ends once its
//! lister has finished and the feed reads empty. On a graceful stop over a
//! feed that hands back, the reader reads on to the stop reserve and hands
//! back what it has not read to its end; see `unit_reader`.

use crate::s3::{ENDPOINT_KEYS, S3StoreConfig, STORE_KIND, flag_set, layered};
use crate::source::config::ObjectSourceConfig;
use crate::source::job_end::{Finish, JobEnd, no_depth};
use crate::source::lane::ObjectLane;
use crate::source::location::{Location, await_fingerprint, feed_fingerprint};
use crate::source::metrics::S3SourceMetrics;
use crate::source::split::Packing;
use crate::source::unit::Scope;
use crate::source::unit_reader::{LaneParts, UNITS_HELD, UnitReader};
use crate::{BuiltStore, StoreSpec, UnaddressableKeys};
use futures_util::FutureExt as _;
use object_store::aws::AmazonS3ConfigKey;
use object_store::list::PaginatedListStore;
use object_store::{ObjectStore, ObjectStoreScheme};
use spate_core::clock::tokio::{SharedClock, SystemClock};
use spate_core::config::{ComponentConfig, ConfigError, FeedSection, SectionPath, redact};
use spate_core::error::SourceError;
use spate_core::feed::{DEFAULT_ATTEMPT_CAP, DepthOf, Feed, FeedOrigin, memory};
use spate_core::framing::{FramingContract, RecordFramer};
use spate_core::record::PartitionId;
use spate_core::source::{LaneId, Source, SourceCtx, SourceEvent, SourceMetricsCtx};
use spate_core::task::{self, TaskHandle};
use spate_core::tls::SystemRoots;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

/// Re-enqueues of an overwritten key a notification unit carries before the
/// unit is acknowledged without one, when the `feed:` section sets no
/// `attempt_cap`. The SQS feed refuses that key, so it always uses this.
pub(crate) const DEFAULT_RE_ENQUEUE_CAP: u32 = DEFAULT_ATTEMPT_CAP.get();

/// The `User-Agent` the S3 client sends unless the `s3` store sets `user_agent`.
const USER_AGENT: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));

/// Where the source is in its lifecycle.
enum State {
    /// Constructed, not yet opened.
    Created,
    /// Opened over a feed: units are read one lane per part in progress.
    Feed(Box<UnitReader>),
}

/// Object-storage (S3) source that reads work units from a feed. See the
/// crate docs for the delivery model and the unit identity and drift contract.
pub struct S3Source {
    config: ObjectSourceConfig,
    /// The `s3` store the source's clients are built from: its data store,
    /// and an S3 job location's store.
    connection: S3StoreConfig,
    /// Where `connection` sits, which errors about its settings name:
    /// `stores.<name>.s3`, or `s3` for a store built in code.
    connection_at: String,
    handle: tokio::runtime::Handle,
    /// The per-object record framer, supplied by the chosen format to
    /// [`new`](S3Source::new); the source is a transport and owns no framing
    /// itself.
    framer: super::framer::FramerFactory,
    /// A data store injected via the `testing`-gated `with_store` seam.
    store: Option<Arc<dyn ObjectStore>>,
    /// The feed to read units from: the one the `feed:` section names, or
    /// one injected via the `testing`-gated `with_feed` seam.
    feed: Option<Arc<dyn Feed>>,
    /// The `feed:` section's `units_held`.
    units_held: Option<NonZeroUsize>,
    /// How many times a notification unit's key is re-enqueued after an
    /// overwrite before the unit is acknowledged without one: the `feed:`
    /// section's `attempt_cap`, or [`DEFAULT_RE_ENQUEUE_CAP`].
    re_enqueue_cap: u32,
    /// The `feed:` section's `location`, for a bounded job.
    location: Option<Location>,
    /// A location store injected via the `testing`-gated
    /// `with_location_store` seam.
    location_store: Option<Arc<dyn ObjectStore>>,
    /// Times the wait for the job fingerprint, the end check and the lanes'
    /// receive deadline.
    clock: SharedClock,
    /// The `feed:` section's settling window, or its default.
    settling_window: Duration,
    /// Whether `open` runs a lister into the feed: on the in-process feed,
    /// which no other process can publish to, unless code seeded it.
    solo_lister: bool,
    /// How a run on the in-process feed ends by itself. `None` on a feed code
    /// passed in and may still publish into, and on a durable feed.
    ends: Option<SoloEnd>,
    /// The solo run's lister, while it runs. Dropping the source aborts it;
    /// its units live in this process's feed, so nothing durable is lost.
    lister_task: Option<TaskHandle<Result<(), SourceError>>>,
    /// The source's own handles, resolved in `attach_metrics` and moved into
    /// the lanes at `open`.
    metrics: Option<S3SourceMetrics>,
    state: State,
}

impl std::fmt::Debug for S3Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Source")
            .field("url", &redact::url(&self.config.url))
            .field("opened", &!matches!(self.state, State::Created))
            .finish()
    }
}

impl S3Source {
    /// A source over `config`, reaching its objects with the settings in
    /// `store`, doing its network I/O on `io` and cutting each object's bytes
    /// into records with the framers `framer` builds. Pass the
    /// pipeline's I/O runtime handle
    /// ([`Pipeline::io_handle`](spate_core::pipeline::Pipeline::io_handle)).
    ///
    /// The handle **must belong to a multi-thread runtime** that outlives
    /// the pipeline (the pipeline's I/O runtime satisfies both): the
    /// source and its lanes briefly block pipeline
    /// threads on it, which a current-thread runtime cannot drive.
    ///
    /// A source over a local `file://` path reads no store setting, and takes
    /// [`S3StoreConfig::new`]. Under an S3 `url`, `store` supplies the
    /// client's options and trust roots, and with no options the client
    /// reads its credentials and region from the `AWS_` environment.
    ///
    /// The source is a transport and owns no framing, so the framer comes
    /// from the objects' format, such as the factory `spate-json`'s
    /// `JsonFormat::framer_factory` hands out for JSON Lines. `framer` builds a fresh
    /// [`RecordFramer`](spate_core::framing::RecordFramer) per object, since
    /// a framer holds per-object state and each lane frames its own split. A
    /// framed source emits one record per payload, so its
    /// [`FramingContract`] is [`PerRecord`](FramingContract::PerRecord) and
    /// the paired deserializer decodes a single unit.
    ///
    /// # Examples
    ///
    /// ```
    /// use spate_json::JsonFormat;
    /// use spate_object_store::ObjectSourceConfig;
    /// use spate_object_store::s3::{S3Source, S3StoreConfig};
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    /// # let io = runtime.handle();
    /// let mut store = S3StoreConfig::new();
    /// store.object_store.insert("region".into(), "eu-west-2".into());
    /// let config = ObjectSourceConfig::new("s3://bucket/events/");
    /// let source = S3Source::new(config, store, io, JsonFormat::default().framer_factory(64 << 20))?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// As [`ObjectSourceConfig::validate`] and [`S3StoreConfig::validate`].
    pub fn new<F>(
        config: ObjectSourceConfig,
        store: S3StoreConfig,
        io: &tokio::runtime::Handle,
        framer: F,
    ) -> Result<S3Source, ConfigError>
    where
        F: Fn() -> Box<dyn RecordFramer> + Send + Sync + 'static,
    {
        config.validate()?;
        store.validate()?;
        Ok(S3Source::assemble(
            config,
            store,
            &SectionPath::unplaced(STORE_KIND),
            io,
            framer,
        ))
    }

    /// A source over a validated `config` and `store`, with `store` placed at
    /// `store_at`.
    fn assemble<F>(
        config: ObjectSourceConfig,
        store: S3StoreConfig,
        store_at: &SectionPath,
        io: &tokio::runtime::Handle,
        framer: F,
    ) -> S3Source
    where
        F: Fn() -> Box<dyn RecordFramer> + Send + Sync + 'static,
    {
        S3Source {
            config,
            connection: store,
            connection_at: store_at.to_string(),
            handle: io.clone(),
            framer: Arc::new(framer),
            store: None,
            feed: None,
            units_held: None,
            re_enqueue_cap: DEFAULT_RE_ENQUEUE_CAP,
            location: None,
            location_store: None,
            clock: Arc::new(SystemClock),
            settling_window: spate_core::feed::DEFAULT_SETTLING_WINDOW,
            solo_lister: false,
            ends: None,
            lister_task: None,
            metrics: None,
            state: State::Created,
        }
    }

    /// Build from the pipeline's opaque `source: { s3: ... }` section and the
    /// `s3` store it names with `store:`, with `io` and `framer` as
    /// [`new`](S3Source::new) takes them. A source over an S3 `url` must name
    /// a store, and one over a local `file://` path may name one, which then
    /// builds the store of an S3 job location.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_core::config::ComponentConfig;
    /// use spate_json::JsonFormat;
    /// use spate_object_store::s3::S3Source;
    ///
    /// # fn run(section: &ComponentConfig, io: &tokio::runtime::Handle) -> Result<(), Box<dyn std::error::Error>> {
    /// let source =
    ///     S3Source::from_component_config(section, io, JsonFormat::default().framer_factory(64 << 20))?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// As [`ObjectSourceConfig::from_component_config`] and
    /// [`S3StoreConfig::from_component_config`]. [`ConfigError::Component`]
    /// at `source.store` when a source over an S3 `url` names no store, and
    /// when the section names a store that is not an `s3` store or has not
    /// been attached, as [`ComponentConfig::store_of`] gives them.
    pub fn from_component_config<F>(
        section: &ComponentConfig,
        io: &tokio::runtime::Handle,
        framer: F,
    ) -> Result<S3Source, ConfigError>
    where
        F: Fn() -> Box<dyn RecordFramer> + Send + Sync + 'static,
    {
        let config = ObjectSourceConfig::from_component_config(section)?;
        let named = if config.reads_s3() {
            Some(section.store_of(STORE_KIND)?)
        } else {
            section.store_if_named(STORE_KIND)?
        };
        Ok(match named {
            Some(store) => S3Source::assemble(
                config,
                S3StoreConfig::from_component_config(store)?,
                &store.path(),
                io,
                framer,
            ),
            None => S3Source::assemble(
                config,
                S3StoreConfig::new(),
                &SectionPath::unplaced(STORE_KIND),
                io,
                framer,
            ),
        })
    }

    /// Test seam: replace the data store built from `config.url` (the URL
    /// still supplies the listing prefix). Lets tests wrap the store with
    /// failure- or call-counting decorators. On the feed path a source given
    /// its store reads storage notifications only under an `s3://` or
    /// `s3a://` URL, whose host is the bucket their records must name. A
    /// lister over a store given here resumes from its checkpoint as over the
    /// S3 client, except under a `file://` URL, where it keeps none. Under any
    /// other URL the store must list the keys after an offset in its own
    /// listing order, as `InMemory` and the S3 client do and
    /// `LocalFileSystem` does not.
    ///
    /// Behind the off-by-default `testing` feature because it exposes an
    /// `object_store` type, which this crate's public API otherwise avoids
    /// entirely; no stability promise attaches to it.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_store(mut self, store: Arc<dyn ObjectStore>) -> S3Source {
        self.store = Some(store);
        self
    }

    /// Test seam: read work units from `feed` in place of the `feed:` section.
    /// Each unit's body is a [`SplitDescriptor`] naming one object, whole or
    /// one byte range of it, or several objects read whole in turn, or a
    /// storage notification read as one
    /// part per non-empty created object; any other body is failed back to
    /// the feed. A whole object that qualifies for byte ranges under
    /// `split_target_bytes` is read in ranges. Conflicts with a `feed:`
    /// section, reads no job location, and never reports the input drained, so
    /// the run ends at a shutdown.
    ///
    /// Behind the off-by-default `testing` feature, outside the semver
    /// surface.
    ///
    /// [`SplitDescriptor`]: crate::source::SplitDescriptor
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_feed(mut self, feed: Arc<dyn Feed>) -> S3Source {
        self.feed = Some(feed);
        self
    }

    /// Test seam: replace the store built from the `feed:` section's
    /// `location` (the location still names the prefix within it).
    ///
    /// Behind the off-by-default `testing` feature, outside the semver
    /// surface.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_location_store(mut self, store: Arc<dyn ObjectStore>) -> S3Source {
        self.location_store = Some(store);
        self
    }

    /// Test seam: time the wait for the job fingerprint, the end check and
    /// the lanes' receive deadline on `clock`.
    ///
    /// An idle lane waits on `clock` until a chunk arrives, its channel
    /// closes or `clock` reaches the poll's deadline. On a clock that does not
    /// move, a lane whose read sends nothing holds its pipeline thread, so a
    /// test that stops such a run advances `clock` until it exits.
    ///
    /// Behind the off-by-default `testing` feature, outside the semver
    /// surface.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_io_clock(mut self, clock: SharedClock) -> S3Source {
        self.clock = clock;
        self
    }

    /// Run the lister once: list the prefix and publish the listed objects to
    /// `feed`, small ones packed into shared units toward
    /// `split_target_bytes` and a large qualifying one cut into byte ranges,
    /// then write the end marker at the job
    /// location. This is a lister run, which `main()` starts once per job in
    /// place of a worker. It reads the source and the `feed:` section of the
    /// workers' own pipeline file and builds no sink.
    ///
    /// With a `location` in `section` it first compares the job fingerprint
    /// there, or, when there is none, deletes a checkpoint it finds and
    /// creates the fingerprint, then deletes an earlier end marker. Beside a
    /// fingerprint it compared, it reads the lister's checkpoint and lists
    /// only the keys after it. It rewrites the checkpoint at most once per
    /// 1,000 listed keys and once at the end, each time after
    /// the feed confirmed every unit published before it. Over a `file://`
    /// store or an S3 directory bucket it keeps no checkpoint.
    ///
    /// It writes the end marker, holding an id fresh to this run, only after
    /// the feed has confirmed every unit and the last checkpoint is written.
    /// A run that fails writes none, except when the marker's write reached
    /// the store and its reply was lost. A unit the feed rejects as retryable
    /// is published again, up to five attempts, after a wait from 200 ms that
    /// doubles each attempt. A listing page of an S3 store and a request at the
    /// job location that fail as retryable get up to eight attempts, on the
    /// waits of an object read.
    ///
    /// Blocks the calling thread on the I/O handle until the run ends, so it
    /// is called from a plain thread outside any Tokio runtime context, such
    /// as `main`'s. A process stopped
    /// mid-run leaves no marker unless its write was sent, and the next run
    /// at the location resumes after the checkpoint.
    ///
    /// # Errors
    ///
    /// Fatal, before any store request, for a `location` that does not
    /// parse, the in-process feed, a durable feed with no `location`, a
    /// `feed` other than the one `section` names, a key of `section` that
    /// [`Feed::check_section`] refuses, and a call from a thread in a Tokio
    /// runtime context:
    /// async code, a `spawn_blocking` closure, or a thread holding a
    /// `Handle::enter` guard. Fatal too for a store the source or its
    /// location cannot build from its URL and the `s3` store, another
    /// fingerprint at the location, a checkpoint that is not a key under the
    /// listing prefix, and a store that cannot create an object
    /// conditionally. A publish the feed refuses, or still rejects as
    /// retryable after the last attempt, keeps the class the feed gave it,
    /// and a listing of the prefix or a location request that is refused, or
    /// still fails after its last attempt, the class of its store error.
    ///
    /// # Examples
    ///
    /// A binary that runs as a worker, or as the lister when its first
    /// argument is `list`. `connect_feed` builds the durable feed the
    /// `feed:` section names, as the feed backends' pages show.
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use spate_core::config::FeedSection;
    /// # use spate_core::feed::Feed;
    /// # fn connect_feed(
    /// #     _: &FeedSection,
    /// #     _: &tokio::runtime::Handle,
    /// # ) -> Result<Arc<dyn Feed>, Box<dyn std::error::Error>> {
    /// #     unimplemented!()
    /// # }
    /// # fn framer() -> Box<dyn spate_core::framing::RecordFramer> {
    /// #     unimplemented!()
    /// # }
    /// use spate_core::config::PipelineConfig;
    /// use spate_core::pipeline::Pipeline;
    /// use spate_object_store::s3::S3Source;
    ///
    /// fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     let file = std::fs::read_to_string("pipeline.yaml")?;
    ///     let lister = std::env::args().nth(1).as_deref() == Some("list");
    ///     let mut config = PipelineConfig::from_str(&file)?;
    ///     if lister {
    ///         // The builder binds the admin server; the lister serves no probes
    ///         // and leaves the workers' address free.
    ///         config.admin.listen = None;
    ///     }
    ///     let pipeline = Pipeline::from_config(config)?;
    ///     let section = pipeline.config().feed.clone().ok_or("the file names no feed")?;
    ///     let feed = connect_feed(&section, &pipeline.io_handle())?;
    ///     let source =
    ///         S3Source::from_component_config(&pipeline.config().source, &pipeline.io_handle(), framer)?;
    ///     if lister {
    ///         // A failed run returns its error, so the process exits 1.
    ///         source.list_once(&section, feed)?;
    ///         return Ok(());
    ///     }
    ///     // Otherwise run as a worker: hand `feed` to `pipeline.with_feed(...)`,
    ///     // install the sink and run the pipeline.
    ///     Ok(())
    /// }
    /// ```
    pub fn list_once(
        mut self,
        section: &FeedSection,
        feed: Arc<dyn Feed>,
    ) -> Result<(), SourceError> {
        let backend = section.backend().component_type();
        let location = section
            .location
            .as_deref()
            .map(|location| self.parse_location(location))
            .transpose()
            .map_err(|e| SourceError::fatal(e.to_string()))?;
        if location.is_some() && backend == memory::COMPONENT_TYPE {
            return Err(SourceError::fatal(
                "the in-process feed keeps no job location; remove `feed.location`",
            ));
        }
        if backend == memory::COMPONENT_TYPE {
            return Err(SourceError::fatal(
                "a lister run publishes to a durable feed; the in-process feed lives in one \
                 process, whose own source lists for it",
            ));
        }
        if location.is_none() {
            return Err(SourceError::fatal(format!(
                "a lister on the `{backend}` feed runs a bounded job, which keeps its \
                 fingerprint at a job location; set `feed.location`"
            )));
        }
        if feed.component_type() != backend {
            return Err(SourceError::fatal(format!(
                "the `feed:` section names the `{backend}` feed, and the lister run was given \
                 the `{}` feed; build the feed the section names",
                feed.component_type()
            )));
        }
        feed.check_section(section)
            .map_err(|e| SourceError::fatal(e.to_string()))?;
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(SourceError::fatal(
                "a lister run blocks its thread until it ends, so it is called from a plain \
                 thread such as `main`'s, outside any Tokio runtime context: no async code, \
                 `spawn_blocking` closure or `Handle::enter` guard",
            ));
        }
        let make_framer = Arc::clone(&self.framer);
        let DataStore {
            store,
            prefix,
            pages,
            unaddressable,
            bucket: _,
            resume,
        } = self.data_store()?;
        let delimiter = make_framer().resync_delimiter();
        let location = match location {
            Some(location) => Some((self.location_store(&location)?, location)),
            None => None,
        };
        let lister = super::lister::Lister {
            store,
            pages,
            prefix,
            packing: Packing {
                target_bytes: self.config.split_target_bytes.as_u64(),
                compression: self.config.compression,
                delimiter,
            },
            feed,
            location,
            resume,
            checkpoint_every: super::lister::CHECKPOINT_EVERY,
            unaddressable,
            fingerprint: feed_fingerprint(
                &self.config.url,
                self.config.compression,
                self.config.split_target_bytes.as_u64(),
                delimiter,
            ),
            retry_base: super::lister::LISTER_RETRY_BASE,
        };
        self.handle.block_on(lister.run())
    }
}

impl S3Source {
    /// The store the source reads: the injected one, or one built from
    /// `config.url`.
    fn data_store(&mut self) -> Result<DataStore, SourceError> {
        let url = parse(&self.config.url)?;
        Ok(match self.store.take() {
            // Injected store: the URL still names the listing prefix, and the
            // bucket for notifications is its host under `s3` or `s3a`.
            Some(store) => {
                let (_, path) = ObjectStoreScheme::parse(&url).map_err(|e| {
                    SourceError::fatal(format!("parsing {}: {e}", redact::url(&self.config.url)))
                })?;
                let bucket = matches!(url.scheme(), "s3" | "s3a")
                    .then(|| url.host_str().map(str::to_owned))
                    .flatten();
                // A `file://` URL stands for `LocalFileSystem`, whose offset
                // listing walks unsorted.
                let resume = url.scheme() != "file";
                DataStore {
                    store,
                    prefix: path,
                    pages: None,
                    unaddressable: None,
                    bucket,
                    resume,
                }
            }
            None => {
                let built = self.store_named(&url, redact::url(&self.config.url))?;
                DataStore {
                    store: Arc::from(built.store),
                    prefix: built.prefix,
                    pages: built.pages,
                    unaddressable: built.unaddressable,
                    bucket: built.bucket,
                    resume: built.resumable,
                }
            }
        })
    }

    /// Parse the `feed:` section's `location` against this source's `url`
    /// and `s3` store, which also builds the location's store.
    ///
    /// Beyond [`Location::parse`], an S3 location is refused when the source's
    /// `url` names a store other than AWS by its host and the store sets no
    /// endpoint, and when the store or the environment asks for
    /// virtual-hosted requests on a set endpoint, which then addresses the
    /// source's bucket whatever the location names.
    fn parse_location(&self, location: &str) -> Result<Location, ConfigError> {
        let parsed = Location::parse(location, &self.config.url)?;
        if !matches!(
            ObjectStoreScheme::parse(parsed.url()),
            Ok((ObjectStoreScheme::AmazonS3, _))
        ) {
            return Ok(parsed);
        }
        let refuse = |why: String| ConfigError::Component {
            context: "feed".into(),
            message: format!("`location` {}: {why}", parsed.shown()),
        };
        let options = layered(&self.connection.object_store, USER_AGENT);
        let virtual_hosted = flag_set(&options, AmazonS3ConfigKey::VirtualHostedStyleRequest);
        let endpoint = ENDPOINT_KEYS
            .iter()
            .any(|key| options.get_config_value(key).is_some());
        // An `https://` source URL names its store by host, and an `s3://`
        // location's store reaches that host only through a set endpoint;
        // with none it goes to AWS, signed with the source's credentials.
        let source_by_host = Url::parse(&self.config.url).is_ok_and(|u| {
            matches!(u.scheme(), "https" | "http")
                && !u
                    .host_str()
                    .is_some_and(|h| h == "amazonaws.com" || h.ends_with(".amazonaws.com"))
        });
        if source_by_host && !endpoint {
            return Err(refuse(
                "the source's `url` names a store other than AWS by its host, which an `s3://` \
                 location does not carry; set that store's endpoint in the `s3` store's \
                 `object_store`"
                    .into(),
            ));
        }
        if virtual_hosted && endpoint {
            return Err(refuse(
                "the `s3` store or the environment sends virtual-hosted requests to a set \
                 endpoint, which names one bucket whatever the location names; remove \
                 `location`, or `virtual_hosted_style_request` from the store's \
                 `object_store` and `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` from the environment"
                    .into(),
            ));
        }
        Ok(parsed)
    }

    /// The store holding `location`: the injected one, or one built from its
    /// URL with the source's `s3` store and the environment.
    fn location_store(&self, location: &Location) -> Result<Arc<dyn ObjectStore>, SourceError> {
        if let Some(store) = &self.location_store {
            return Ok(Arc::clone(store));
        }
        self.store_named(
            location.url(),
            format_args!("the job location {}", location.shown()),
        )
        .map(|built| Arc::from(built.store))
    }
}

impl Source for S3Source {
    type Lane = ObjectLane;

    fn component_type(&self) -> &str {
        super::config::COMPONENT_TYPE
    }

    fn framing_contract(&self) -> FramingContract {
        // A framed source always emits one record per payload.
        FramingContract::PerRecord
    }

    fn attach_metrics(&mut self, cx: SourceMetricsCtx) {
        self.metrics = cx.meter.as_ref().map(S3SourceMetrics::new);
    }

    fn configure_feed(
        &mut self,
        section: &FeedSection,
        feed: Arc<dyn Feed>,
        origin: FeedOrigin,
    ) -> Result<(), ConfigError> {
        if self.feed.is_some() {
            return Err(ConfigError::Component {
                context: "feed".into(),
                message: "the S3 source was also given a feed with `with_feed`; \
                          remove the `feed:` section or drop `with_feed`"
                    .into(),
            });
        }
        self.location = section
            .location
            .as_deref()
            .map(|location| self.parse_location(location))
            .transpose()?;
        let memory = section.backend().component_type() == memory::COMPONENT_TYPE;
        if section.settling_window.is_some() && self.location.is_none() && !memory {
            return Err(ConfigError::Component {
                context: "feed".into(),
                message: "`settling_window` times the end of a bounded job, and a job on a \
                          durable feed is bounded only with a `location`; set `location`, or \
                          remove `settling_window`"
                    .into(),
            });
        }
        if origin == FeedOrigin::Seeded && !memory {
            return Err(ConfigError::Component {
                context: "feed".into(),
                message: format!(
                    "the S3 source ends a seeded run on exact counts, which only the \
                     in-process `memory` feed gives; pass the `{}` feed with `Pipeline::with_feed`",
                    feed.component_type()
                ),
            });
        }
        self.feed = Some(feed);
        self.units_held = section.units_held;
        self.re_enqueue_cap = section.attempt_cap_or_default().get();
        self.settling_window = section.settling_window_or_default();
        self.solo_lister = memory && origin != FeedOrigin::Seeded;
        self.ends = match origin {
            FeedOrigin::Section if memory => Some(SoloEnd::AfterListing),
            // Refused above on any other backend.
            FeedOrigin::Seeded => Some(SoloEnd::Seeded),
            _ => None,
        };
        Ok(())
    }

    fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
        if !matches!(self.state, State::Created) {
            return Err(SourceError::fatal("source opened twice"));
        }
        let make_framer = Arc::clone(&self.framer);

        // Checked before the store is built, so a run with no feed touches no
        // store.
        let Some(feed) = self.feed.take() else {
            return Err(SourceError::fatal(
                "the S3 source reads work units from a feed, and the pipeline names \
                         none; add a `feed:` section, such as `feed: { memory: {} }` for a run \
                         in one process",
            ));
        };
        let DataStore {
            store,
            prefix,
            pages,
            unaddressable,
            bucket,
            resume,
        } = self.data_store()?;
        let (units, origin) = units_held(self.units_held, ctx.threads);
        tracing::info!(
            units_held = units.get(),
            origin = origin.as_str(),
            threads = ctx.threads.map(NonZeroUsize::get),
            "the S3 source holds up to {units} units at once"
        );

        let metrics = self.metrics.take();
        let delimiter = make_framer().resync_delimiter();
        if delimiter.is_none() {
            tracing::info!(
                "the record framer declares no resync delimiter, so objects above \
                     split_target_bytes are read whole and units naming a byte range are \
                     failed back to the feed"
            );
        }
        // Each depth is asked once here, before the fingerprint wait, so a
        // feed that cannot count fails the job at its start, never at its
        // end.
        if (self.location.is_some() || self.ends.is_some())
            && [DepthOf::Feed, DepthOf::DeadLetters]
                .into_iter()
                .any(|of| feed.read_depth(of).is_none())
        {
            return Err(no_depth(feed.as_ref()));
        }
        let finish = if let Some(location) = &self.location {
            let location_store = self.location_store(location)?;
            let mine = feed_fingerprint(
                &self.config.url,
                self.config.compression,
                self.config.split_target_bytes.as_u64(),
                delimiter,
            );
            tracing::info!(
                location = %location.shown(),
                window = ?self.settling_window,
                "waiting for the job fingerprint at the job location"
            );
            self.handle.block_on(await_fingerprint(
                location_store.as_ref(),
                location,
                &mine,
                self.clock.as_ref(),
                &ctx.stop,
                self.settling_window,
            ))?;
            Some(Finish::Marker {
                store: location_store,
                location: location.clone(),
                window: self.settling_window,
            })
        } else {
            self.ends.map(|ends| match ends {
                SoloEnd::AfterListing => Finish::Solo { finished: false },
                SoloEnd::Seeded => Finish::Seeded,
            })
        };
        let end = finish.map(|finish| {
            JobEnd::new(
                finish,
                Arc::clone(&self.clock),
                self.handle.clone(),
                ctx.stop.clone(),
            )
        });
        let lister_store = Arc::clone(&store);
        let parts = LaneParts {
            store,
            handle: self.handle.clone(),
            clock: Arc::clone(&self.clock),
            issuer: ctx.issuer,
            make_framer,
            packing: Packing {
                target_bytes: self.config.split_target_bytes.as_u64(),
                compression: self.config.compression,
                delimiter,
            },
            chunk_bytes: self.config.chunk_bytes.as_u64() as usize,
            range_bytes: self.config.prefetch_bytes.as_u64() as usize,
            retry_base: super::fetch::RETRY_BASE,
            metrics,
            re_enqueue_cap: self.re_enqueue_cap,
        };
        if self.solo_lister {
            tracing::warn!(
                "this run lists the prefix into the in-process feed, which keeps nothing \
                     across a restart, so a restart lists and reads the prefix from the \
                     beginning; a run that must resume reads a durable feed with a `location`, \
                     filled by a separate lister run"
            );
            let lister = super::lister::Lister {
                store: lister_store,
                pages,
                prefix: prefix.clone(),
                packing: parts.packing,
                feed: Arc::clone(&feed),
                location: None,
                resume,
                checkpoint_every: super::lister::CHECKPOINT_EVERY,
                unaddressable,
                fingerprint: String::new(),
                retry_base: super::lister::LISTER_RETRY_BASE,
            };
            // On the I/O runtime, so the source thread reads units while
            // the listing runs; `poll_events` checks its outcome.
            self.lister_task = Some(task::spawn_on("s3-lister", lister.run(), &self.handle));
        } else if self.ends == Some(SoloEnd::Seeded) {
            tracing::info!(
                "the S3 source lists nothing on a seeded feed: it reads the units the feed \
                     holds, and ends the run once each is acknowledged or dead-lettered"
            );
        } else {
            tracing::warn!(
                feed = feed.component_type(),
                "the S3 source lists nothing on this feed: it reads the units and storage \
                     notifications published to it, and publishes only a notification unit it \
                     re-enqueues after an overwrite"
            );
        }
        let scope = Scope {
            bucket: bucket.map(Arc::from),
            prefix: prefix.clone(),
        };
        self.state = State::Feed(Box::new(UnitReader::new(
            feed,
            parts,
            scope,
            Some(units),
            end,
        )));
        Ok(())
    }

    fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<ObjectLane>, SourceError> {
        // Never waits: a lister still running yields `None`.
        if let Some(task) = &mut self.lister_task
            && let Some(outcome) = task.now_or_never()
        {
            self.lister_task = None;
            // Fatal whatever the class: the solo lister runs once, so a run
            // whose listing failed would never read the rest of the prefix.
            let failure = match outcome {
                Ok(Ok(())) => {
                    if let State::Feed(reader) = &mut self.state {
                        reader.lister_finished();
                    }
                    None
                }
                Ok(Err(e)) => {
                    Some(SourceError::fatal("the solo run's lister failed").with_source(e))
                }
                Err(e) => Some(SourceError::fatal("the solo run's lister ended").with_source(e)),
            };
            if let Some(error) = failure {
                return Err(error);
            }
        }
        match &mut self.state {
            State::Feed(reader) => reader.poll_events(timeout),
            State::Created => Err(SourceError::fatal("poll_events before open")),
        }
    }

    fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
        match &mut self.state {
            State::Feed(reader) => reader.commit(watermarks),
            State::Created => {
                debug_assert!(watermarks.is_empty(), "watermarks before open");
                Ok(())
            }
        }
    }

    fn pause(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        match &self.state {
            State::Feed(reader) => reader.set_paused(lanes, true),
            State::Created => {}
        }
        Ok(())
    }

    fn resume(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        match &self.state {
            State::Feed(reader) => reader.set_paused(lanes, false),
            State::Created => {}
        }
        Ok(())
    }

    fn stalled(&mut self, partitions: &[PartitionId]) {
        match &mut self.state {
            State::Feed(reader) => reader.stalled(partitions),
            State::Created => {}
        }
    }

    fn renew_held(&mut self) {
        match &mut self.state {
            State::Feed(reader) => reader.renew_held(),
            State::Created => {}
        }
    }

    fn reading_on_stop(&mut self) -> bool {
        match &mut self.state {
            State::Feed(reader) => reader.reading_on_stop(),
            State::Created => false,
        }
    }

    fn stop_reading(&mut self) -> Result<(), SourceError> {
        match &mut self.state {
            State::Feed(reader) => reader.stop_reading(),
            State::Created => Ok(()),
        }
    }
}

/// How a run on the in-process feed ends by itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SoloEnd {
    /// The runtime built the feed: the run ends once its own lister has
    /// finished and the feed reads empty.
    AfterListing,
    /// Code seeded the feed: the run ends once the feed reads empty.
    Seeded,
}

/// Where the units held at once come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UnitsHeldOrigin {
    /// The `feed:` section's `units_held`.
    Explicit,
    /// Twice the pipeline thread count.
    Derived,
    /// [`UNITS_HELD`], for a source opened with neither.
    Fallback,
}

impl UnitsHeldOrigin {
    fn as_str(self) -> &'static str {
        match self {
            UnitsHeldOrigin::Explicit => "explicit",
            UnitsHeldOrigin::Derived => "derived",
            UnitsHeldOrigin::Fallback => "fallback",
        }
    }
}

/// The units the source holds at once: the section's `units_held`, else two
/// per pipeline thread, else [`UNITS_HELD`].
fn units_held(
    explicit: Option<NonZeroUsize>,
    threads: Option<NonZeroUsize>,
) -> (NonZeroUsize, UnitsHeldOrigin) {
    match (explicit, threads) {
        (Some(units), _) => (units, UnitsHeldOrigin::Explicit),
        (None, Some(threads)) => (
            threads.saturating_mul(NonZeroUsize::new(2).expect("non-zero")),
            UnitsHeldOrigin::Derived,
        ),
        (None, None) => (UNITS_HELD, UnitsHeldOrigin::Fallback),
    }
}

fn parse(url: &str) -> Result<Url, SourceError> {
    Url::parse(url)
        .map_err(|e| SourceError::fatal(format!("invalid URL {}", redact::url(url))).with_source(e))
}

impl S3Source {
    /// [`store_named_with`] over this source's `s3` store and the system
    /// trust store.
    fn store_named(
        &self,
        url: &Url,
        named: impl std::fmt::Display,
    ) -> Result<BuiltStore, SourceError> {
        store_named_with(
            url,
            &self.connection,
            &self.connection_at,
            named,
            SystemRoots::load,
        )
    }
}

/// The store `url` names, built from `store`'s `object_store` options and
/// `tls.root_ca` with this crate's `User-Agent` and the trust store `system`
/// reads, with a failure saying which store it was building. `store_at` is
/// where `store` sits, which a `root_ca` failure names. A `file://` URL makes
/// no TLS connection, so it gets no `root_ca`.
fn store_named_with(
    url: &Url,
    store: &S3StoreConfig,
    store_at: &str,
    named: impl std::fmt::Display,
    system: impl FnOnce() -> SystemRoots,
) -> Result<BuiltStore, SourceError> {
    let spec = StoreSpec {
        url,
        options: &store.object_store,
        root_ca: store
            .tls
            .root_ca
            .as_deref()
            .filter(|_| url.scheme() != "file"),
        store_at,
        root_ca_hint: "tls.root_ca",
        user_agent: USER_AGENT,
    };
    crate::build(&spec, system)
        .map_err(|e| SourceError::fatal(format!("building the object store for {named}: {e}")))
}

/// The store the source reads, and what a lister and a notification need to
/// know about it.
struct DataStore {
    store: Arc<dyn ObjectStore>,
    /// The listing prefix within `store`.
    prefix: object_store::path::Path,
    /// `store`'s client, listing one page per call; `None` for a `file://` or
    /// injected store.
    pages: Option<Arc<dyn PaginatedListStore>>,
    /// The keys `store`'s client takes out of listings.
    unaddressable: Option<UnaddressableKeys>,
    /// The bucket a notification's objects must be in.
    bucket: Option<String>,
    /// Whether a lister can resume over `store`.
    resume: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{error, location, test_servers, testutil};
    use crate::testutil::{map, source_naming, unread};
    use spate_core::error::ErrorClass;

    /// The URL the stores these tests build are named by.
    const DATA_URL: &str = "s3://b/data/";

    /// An `s3` store at `endpoint` that signs with static credentials, with
    /// `extra` options on top.
    fn store_at(endpoint: &str, extra: &[(&str, &str)]) -> S3StoreConfig {
        let mut store = S3StoreConfig::new();
        store.object_store = map(&[
            ("endpoint", endpoint),
            ("aws_access_key_id", "AKIDTEST"),
            ("aws_secret_access_key", "secret"),
            ("region", "us-east-1"),
        ]);
        store.object_store.extend(map(extra));
        store
    }

    /// The store [`DATA_URL`] names, built from `store` over the system trust
    /// store `system`.
    fn data_store_with(
        store: &S3StoreConfig,
        system: impl FnOnce() -> SystemRoots,
    ) -> Result<BuiltStore, SourceError> {
        let url = Url::parse(DATA_URL).unwrap();
        store_named_with(&url, store, "s3", "the store", system)
    }

    /// The error a first listing through the store `store` builds fails with,
    /// over the system trust store `system`.
    async fn first_listing_error(
        store: &S3StoreConfig,
        system: impl FnOnce() -> SystemRoots,
    ) -> object_store::Error {
        use futures_util::StreamExt as _;
        let built = data_store_with(store, system).expect("build the store");
        built
            .store
            .list(None)
            .next()
            .await
            .expect("an entry or an error")
            .expect_err("the server's CA is not trusted")
    }

    /// A store built to trust `tls.root_ca` alone names only that key in the
    /// hint for an unknown issuer.
    #[tokio::test]
    async fn a_built_store_names_where_its_client_trusts_a_ca() {
        use crate::source::test_servers::TestCa;
        let (server, other) = (TestCa::new("server"), TestCa::new("other"));
        let endpoint = test_servers::closing_https_server(&server, None).await;
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_at(&endpoint, &[("disable_system_certificates", "true")]);
        store.tls.root_ca = Some(other.write(dir.path()));
        let e = first_listing_error(&store, unread).await;
        let reason = error::bounded_reason(&e);
        assert!(
            reason.ends_with("UnknownIssuer; add the issuing CA to `tls.root_ca`"),
            "{reason}"
        );
    }

    /// The store is built with the `s3` store's `tls.root_ca`, and a failure
    /// to read it names the key where the store sits: its `stores:` entry, or
    /// `s3` for a store built in code.
    #[test]
    fn the_store_takes_the_s3_stores_root_ca() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.pem");
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let loaded = S3Source::from_component_config(
            &source_naming(
                &format!("url: \"{DATA_URL}\"\n"),
                Some(&format!("tls:\n  root_ca: \"{}\"\n", missing.display())),
            ),
            rt.handle(),
            testutil::ndjson_framer,
        )
        .unwrap();
        let mut store = S3StoreConfig::new();
        store.tls.root_ca = Some(missing.clone());
        let built = S3Source::new(
            ObjectSourceConfig::new(DATA_URL),
            store,
            rt.handle(),
            testutil::ndjson_framer,
        )
        .unwrap();
        let url = Url::parse(DATA_URL).unwrap();
        for (source, at) in [(loaded, "stores.data.s3"), (built, "s3")] {
            let err = source
                .store_named(&url, "the store")
                .expect_err("the root_ca file is missing")
                .to_string();
            assert!(
                err.contains(&format!(
                    "building the object store for the store: {at}.tls.root_ca: `"
                )),
                "{err}"
            );
        }
    }

    /// A certificate from an unknown issuer fails with a hint to add its CA
    /// where the client trusts one: the system trust store and `tls.root_ca`.
    /// The hint rides on the failure and leaves the request's own text
    /// whole. A client with no hint names the system trust store alone.
    #[tokio::test]
    async fn an_unknown_issuer_names_where_the_client_trusts_a_ca() {
        use crate::connector::StoreConnector;
        use crate::source::test_servers::TestCa;
        use crate::{Hinted, TrustHint};
        use futures_util::StreamExt as _;
        let (server, other) = (TestCa::new("server"), TestCa::new("other"));
        let endpoint = test_servers::closing_https_server(&server, None).await;
        let system = "add the issuing CA to the system trust store";
        let store = store_at(&endpoint, &[]);
        let named =
            first_listing_error(&store, || SystemRoots::from_certs(vec![other.der()])).await;
        let plain = crate::testutil::stub_store_through(
            &endpoint,
            StoreConnector::new(UnaddressableKeys::default()),
        )
        .with_client_options(test_servers::tls_trusting(&other))
        .build()
        .expect("build the S3 store")
        .list(None)
        .next()
        .await
        .expect("an entry or an error")
        .expect_err("the server's CA is not trusted");
        assert_eq!(
            spate_core::error::find_source::<Hinted>(&named).map(|h| h.hint),
            Some(TrustHint {
                root_ca_key: Some("tls.root_ca"),
                system_roots: true,
            })
        );
        assert!(
            spate_core::error::find_source::<Hinted>(&plain).is_none(),
            "a client with no hint carries one"
        );
        // The request's own failure text, which the hint leaves whole.
        let request = |e: &object_store::Error| {
            let text = e.to_string();
            let (_, rest) = text.split_once("HTTP error: ")?;
            Some(rest.split(": ").next().unwrap_or_default().to_owned())
        };
        let shown = request(&plain);
        assert!(
            shown.as_ref().is_some_and(|s| !s.is_empty()),
            "the failure names no request"
        );
        assert!(
            request(&named) == shown,
            "the hint changes the request's text"
        );
        assert!(
            error::bounded_reason(&named).ends_with(&format!("{system} or `tls.root_ca`")),
            "the reason does not name both places the client trusts a CA"
        );
        assert!(
            error::bounded_reason(&plain).ends_with(system),
            "the reason does not name the system trust store alone"
        );
    }

    /// Pins that the `feed:` section's `attempt_cap` caps re-enqueues, and
    /// that a section without one, or a feed given through `with_feed`,
    /// caps them at [`DEFAULT_RE_ENQUEUE_CAP`].
    #[test]
    fn the_feed_sections_attempt_cap_caps_re_enqueues() {
        use spate_core::config::FeedSection;
        use spate_core::feed::{FeedOrigin, memory::MemoryFeed};
        use spate_core::source::Source as _;
        use std::num::NonZeroU32;
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let source = || {
            S3Source::from_component_config(
                &source_naming("url: \"s3://b/data/\"\n", Some("")),
                rt.handle(),
                testutil::ndjson_framer,
            )
            .unwrap()
        };
        let configured = |cap: Option<u32>| {
            let mut section = FeedSection::new(spate_test::component_config("memory", "{}"));
            section.attempt_cap = cap.and_then(NonZeroU32::new);
            let mut source = source();
            source
                .configure_feed(&section, Arc::new(MemoryFeed::new()), FeedOrigin::Section)
                .unwrap();
            source.re_enqueue_cap
        };
        assert_eq!(configured(Some(2)), 2);
        assert_eq!(configured(None), DEFAULT_RE_ENQUEUE_CAP);
        let given = source().with_feed(Arc::new(MemoryFeed::new()));
        assert_eq!(given.re_enqueue_cap, DEFAULT_RE_ENQUEUE_CAP);
        assert_eq!(DEFAULT_RE_ENQUEUE_CAP, 10);
    }

    /// Pins that `pause` and `resume` reach the lanes the source holds.
    #[test]
    fn pause_and_resume_reach_the_held_lanes() {
        use crate::source::split::{DescriptorObject, SplitDescriptor};
        use spate_core::feed::Unit;
        use spate_core::feed::memory::MemoryFeed;
        use spate_core::source::SourceLane as _;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.ndjson"), b"{\"k\":1}\n").unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let feed = MemoryFeed::new();
        let key = dir
            .path()
            .join("a.ndjson")
            .to_string_lossy()
            .trim_start_matches('/')
            .to_owned();
        let body = SplitDescriptor::new(vec![DescriptorObject {
            key,
            size: 9,
            etag: None,
            last_modified_ms: 1,
        }])
        .encode()
        .unwrap();
        drop(feed.publish(Unit::new("a", body)));
        let mut source = S3Source::from_component_config(
            &spate_test::component_config(
                "s3",
                &format!("url: \"file://{}/\"\n", dir.path().display()),
            ),
            rt.handle(),
            testutil::ndjson_framer,
        )
        .unwrap()
        .with_feed(Arc::new(feed));
        source.open(ctx()).unwrap();
        let mut added = None;
        spate_test::wait_until(spate_test::HANG, "the source adds the unit's lane", || {
            if let SourceEvent::LanesAdded(mut lanes) =
                source.poll_events(Duration::from_millis(50)).unwrap()
            {
                added = Some(lanes.remove(0).id());
            }
            added.is_some()
        });
        let lane = added.expect("a lane was added");
        let paused = |source: &S3Source| match &source.state {
            State::Feed(reader) => reader.is_paused(lane),
            State::Created => None,
        };
        assert_eq!(paused(&source), Some(false));
        source.pause(&[lane]).unwrap();
        assert_eq!(paused(&source), Some(true));
        source.resume(&[lane]).unwrap();
        assert_eq!(paused(&source), Some(false));
    }

    /// A source over `body`, naming the `s3` store `store` when given, on its
    /// own runtime.
    fn source_in(body: &str, store: Option<&str>) -> (S3Source, tokio::runtime::Runtime) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let source = S3Source::from_component_config(
            &source_naming(body, store),
            rt.handle(),
            testutil::ndjson_framer,
        )
        .unwrap();
        (source, rt)
    }

    /// A source over `body`, naming an `s3` store with no settings, on its
    /// own runtime.
    fn source_over(body: &str) -> (S3Source, tokio::runtime::Runtime) {
        source_in(body, Some(""))
    }

    /// A `file://` source naming an `s3` store whose `object_store` options
    /// are `options`, indented two spaces.
    fn source_with_store(options: &str) -> (S3Source, tokio::runtime::Runtime) {
        source_in(
            "url: \"file:///tmp/spate-location/data/\"\n",
            Some(&format!("object_store:\n{options}")),
        )
    }

    /// Pins that the location's store is built with the `s3` store a
    /// `file://` source names: an `s3://` location reaches the endpoint its
    /// `object_store` options name, which answers 403.
    #[test]
    fn the_location_store_uses_the_source_store_options() {
        let endpoint = test_servers::reply_server("403 Forbidden", test_servers::ACCESS_DENIED);
        let (source, rt) = source_with_store(&format!(
            "  endpoint: \"{endpoint}\"\n  allow_http: \"true\"\n  access_key_id: \"AKIDTEST\"\n  \
             secret_access_key: \"test\"\n  region: \"us-east-1\"\n"
        ));
        let location = source.parse_location("s3://ops/jobs/a/").unwrap();
        let store = source.location_store(&location).unwrap();
        let err = rt
            .block_on(location::read_object(
                store.as_ref(),
                &location,
                &location.fingerprint(),
            ))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("403") && err.contains("s3:ListBucket"),
            "{err}"
        );
    }

    /// A `file://` job location beside an S3 source that sets `tls.root_ca`
    /// builds its store: the CA is for the S3 endpoint.
    #[test]
    fn a_file_location_beside_a_root_ca_builds_its_store() {
        let dir = tempfile::tempdir().unwrap();
        let ca = test_servers::TestCa::new("ca").write(dir.path());
        let (source, _rt) = source_in(
            "url: \"s3://b/data/\"\n",
            Some(&format!(
                "object_store:\n  region: \"us-east-1\"\ntls:\n  root_ca: \"{}\"\n",
                ca.display()
            )),
        );
        let jobs = dir.path().join("jobs");
        std::fs::create_dir_all(&jobs).unwrap();
        let location = source
            .parse_location(&format!("file://{}/a/", jobs.display()))
            .unwrap();
        if let Err(err) = source.location_store(&location) {
            panic!("{err}");
        }
    }

    /// Pins that `Debug` redacts the source URL. Validation refuses every part
    /// that is redacted, so the URL is set past it.
    #[test]
    fn debug_redacts_the_source_url() {
        let (mut source, _rt) = fed_source("url: \"s3://bucket/p/\"\n");
        source.config.url = "s3://bucket/p/#hunter2".to_owned();
        assert_eq!(
            format!("{source:?}"),
            r#"S3Source { url: "s3://bucket/p/#<redacted>", opened: false }"#
        );
    }

    /// Pins that each request names the crate and its version in
    /// `User-Agent`, and that `user_agent` in the store's `object_store`
    /// replaces it.
    #[tokio::test]
    async fn requests_name_the_crate_in_their_user_agent() {
        let crate_agent = format!("spate-object-store/{}", env!("CARGO_PKG_VERSION"));
        for (set, want) in [(None, crate_agent.as_str()), (Some("ops/1"), "ops/1")] {
            let (endpoint, heads) =
                test_servers::recording_reply_server("403 Forbidden", test_servers::ACCESS_DENIED);
            // Both endpoint keys, so an `AWS_ENDPOINT_URL_S3` the test
            // process inherits cannot send the request elsewhere.
            let mut store = store_at(
                &endpoint,
                &[("aws_endpoint_url_s3", &endpoint), ("allow_http", "true")],
            );
            store
                .object_store
                .extend(set.map(|agent| ("user_agent".to_owned(), agent.into())));
            let built = data_store_with(&store, SystemRoots::load).unwrap();
            let _ = built.store.list_with_delimiter(None).await;
            let agents: std::collections::BTreeSet<String> =
                heads.header("user-agent").into_iter().collect();
            assert_eq!(agents, [want.to_owned()].into(), "{set:?}");
        }
    }

    /// Pins that an S3 location is refused when the `s3` store's `object_store` sends
    /// virtual-hosted requests to a set endpoint, which names one bucket,
    /// under every spelling and endpoint key `object_store` reads, and is kept
    /// with an endpoint alone or virtual-hosted requests alone.
    #[test]
    fn a_location_beside_a_virtual_hosted_endpoint_is_refused() {
        let (source, _rt) = source_with_store(
            "  endpoint: \"https://b.store.example\"\n  virtual_hosted_style_request: \"true\"\n",
        );
        let err = source
            .parse_location("s3://elsewhere/jobs/a/")
            .unwrap_err()
            .to_string();
        assert!(err.contains("virtual_hosted_style_request"), "{err}");
        for store in [
            "  endpoint: \"https://b.store.example\"\n  virtual_hosted_style_request: \"True\"\n",
            "  endpoint: \"https://b.store.example\"\n  virtual_hosted_style_request: \"1\"\n",
            "  aws_endpoint_url_s3: \"https://b.store.example\"\n  virtual_hosted_style_request: \"yes\"\n",
            "  endpoint: \"https://b.store.example\"\n  virtual_hosted_style_request: \"on\"\n",
            "  endpoint: \"https://b.store.example\"\n  virtual_hosted_style_request: \"Y\"\n",
        ] {
            let (source, _rt) = source_with_store(store);
            let err = source
                .parse_location("s3://elsewhere/jobs/a/")
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("virtual_hosted_style_request"),
                "{store}: {err}"
            );
            assert!(
                err.contains("AWS_VIRTUAL_HOSTED_STYLE_REQUEST"),
                "{store}: {err}"
            );
        }
        for store in [
            "  endpoint: \"https://store.example\"\n",
            "  virtual_hosted_style_request: \"true\"\n",
            "  endpoint: \"https://store.example\"\n  virtual_hosted_style_request: \"false\"\n",
        ] {
            let (source, _rt) = source_with_store(store);
            source.parse_location("s3://elsewhere/jobs/a/").unwrap();
        }
    }

    /// Pins that an S3 location beside a source named by a non-AWS host is
    /// refused unless the `s3` store sets that store's endpoint, so its requests
    /// never go to AWS signed with the source's credentials.
    #[test]
    fn a_location_beside_a_source_named_by_another_host_needs_an_endpoint() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let source = |store: &str| {
            S3Source::from_component_config(
                &source_naming(
                    "url: \"https://0123abcd.r2.cloudflarestorage.com/data/events/\"\n",
                    Some(store),
                ),
                rt.handle(),
                testutil::ndjson_framer,
            )
            .unwrap()
        };
        let err = source("")
            .parse_location("s3://ops/jobs/a/")
            .unwrap_err()
            .to_string();
        assert!(err.contains("endpoint"), "{err}");
        source("object_store:\n  endpoint: \"https://0123abcd.r2.cloudflarestorage.com\"\n")
            .parse_location("s3://ops/jobs/a/")
            .unwrap();
        let aws = S3Source::from_component_config(
            &source_naming(
                "url: \"https://data.s3.eu-west-2.amazonaws.com/events/\"\n",
                Some(""),
            ),
            rt.handle(),
            testutil::ndjson_framer,
        )
        .unwrap();
        aws.parse_location("s3://ops/jobs/a/").unwrap();
    }

    /// Pins the order the units held resolve in: the section's value, else
    /// two per pipeline thread, else the fallback.
    #[test]
    fn units_held_resolves_the_section_then_the_thread_count_then_the_fallback() {
        let n = |v: usize| NonZeroUsize::new(v);
        let cases = [
            ((None, None), (96, UnitsHeldOrigin::Fallback)),
            ((None, n(1)), (2, UnitsHeldOrigin::Derived)),
            ((None, n(3)), (6, UnitsHeldOrigin::Derived)),
            (
                (None, n(usize::MAX)),
                (usize::MAX, UnitsHeldOrigin::Derived),
            ),
            ((n(5), n(3)), (5, UnitsHeldOrigin::Explicit)),
            ((n(6), n(3)), (6, UnitsHeldOrigin::Explicit)),
            ((n(7), None), (7, UnitsHeldOrigin::Explicit)),
        ];
        for ((explicit, threads), (units, origin)) in cases {
            let (got, got_origin) = units_held(explicit, threads);
            assert_eq!(
                (got.get(), got_origin),
                (units, origin),
                "explicit {explicit:?}, threads {threads:?}"
            );
        }
    }

    /// A source over `body` with a framer and a feed, on its own runtime.
    fn fed_source(body: &str) -> (S3Source, tokio::runtime::Runtime) {
        use spate_core::feed::memory::MemoryFeed;
        let (source, rt) = source_over(body);
        let source = source.with_feed(Arc::new(MemoryFeed::new()));
        (source, rt)
    }

    fn ctx() -> spate_core::source::SourceCtx {
        spate_core::source::SourceCtx::new(spate_core::checkpoint::Checkpointer::new().handle())
    }

    /// Pins that a second `open` is fatal and says why.
    #[test]
    fn open_twice_is_fatal() {
        let dir = tempfile::tempdir().unwrap();
        let (mut source, _rt) = fed_source(&format!("url: \"file://{}/\"\n", dir.path().display()));
        source.open(ctx()).unwrap();
        let err = source.open(ctx()).unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(err.reason(), "source opened twice");
    }

    /// Pins that polling a source that was never opened is fatal and says why.
    #[test]
    fn a_source_used_before_open_is_fatal() {
        let (mut source, _rt) = fed_source("url: \"s3://b/data/\"\n");
        let Err(err) = source.poll_events(Duration::ZERO) else {
            panic!("a poll before open did not fail");
        };
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(err.reason(), "poll_events before open");
    }

    /// Pins that `new` refuses what the config's `validate` refuses.
    #[test]
    fn new_refuses_an_invalid_config() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut config = ObjectSourceConfig::new("s3://b/data/");
        config.chunk_bytes = bytesize::ByteSize::b(0);
        let expected = config.validate().unwrap_err().to_string();
        let err = S3Source::new(
            config,
            S3StoreConfig::new(),
            rt.handle(),
            testutil::ndjson_framer,
        )
        .unwrap_err();
        assert!(expected.contains("chunk_bytes"), "{expected}");
        assert_eq!(err.to_string(), expected);
    }

    /// Pins that `new` refuses what the store's `validate` refuses, at the
    /// position of a store built in code.
    #[test]
    fn new_refuses_an_invalid_store() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut store = S3StoreConfig::new();
        store.object_store = map(&[("endpont", "http://127.0.0.1:9000")]);
        let err = S3Source::new(
            ObjectSourceConfig::new(DATA_URL),
            store,
            rt.handle(),
            testutil::ndjson_framer,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "s3.object_store.\"endpont\": is not an object_store S3 option"
        );
    }

    /// The error `from_component_config` gives for `section`.
    fn load_error(section: &ComponentConfig) -> String {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        S3Source::from_component_config(section, rt.handle(), testutil::ndjson_framer)
            .unwrap_err()
            .to_string()
    }

    /// The `source:` section over `url` naming the `kafka` store `data`.
    fn naming_a_kafka_store(url: &str) -> ComponentConfig {
        spate_core::config::PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\nstores: {{ data: {{ kafka: {{}} }} }}\n\
             source:\n  s3: {{ url: \"{url}\" }}\n  store: data\nsink: {{ memory: {{}} }}\n"
        ))
        .unwrap()
        .source
    }

    /// Pins that every URL `object_store` reads as S3 needs an `s3` store:
    /// the source names none, or names a store of another kind, and fails at
    /// `source.store`. One row per form, so the check cannot narrow to a
    /// scheme or a host.
    #[test]
    fn an_s3_url_needs_an_s3_store() {
        for url in [
            "s3://b/data/",
            "s3a://b/data/",
            "https://s3.us-east-1.amazonaws.com/b/data/",
            "https://acct.r2.cloudflarestorage.com/b/data/",
        ] {
            assert_eq!(
                load_error(&source_naming(&format!("url: \"{url}\"\n"), None)),
                "source.store: names no store; add `store:` naming a `s3` store",
                "{url}"
            );
            assert_eq!(
                load_error(&naming_a_kafka_store(url)),
                "source.store: store \"data\" is a `kafka` store; this section needs a `s3` \
                 store",
                "{url}"
            );
        }
    }

    /// Pins that a `file://` source loads with no store, and that a store it
    /// names is checked: one of another kind, or one not attached, fails at
    /// `source.store`, and an `s3` store's settings meet the store's rules.
    #[test]
    fn a_file_url_takes_a_store_only_when_one_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}/", dir.path().display());
        let body = format!("url: \"{url}\"\n");
        let (source, _rt) = source_in(&body, None);
        assert_eq!(source.connection, S3StoreConfig::new());
        assert_eq!(source.connection_at, "s3");
        assert_eq!(
            load_error(&naming_a_kafka_store(&url)),
            "source.store: store \"data\" is a `kafka` store; this section needs a `s3` store"
        );
        assert_eq!(
            load_error(&source_naming(&body, None).with_store_name("other")),
            "source.store: store \"other\" is not attached; load the config from a file, add \
             the store with PipelineConfig::with_store, or build the pipeline with \
             Pipeline::from_config"
        );
        assert_eq!(
            load_error(&source_naming(
                &body,
                Some("object_store:\n  endpont: \"http://127.0.0.1:9000\"\n")
            )),
            "stores.data.s3.object_store.\"endpont\": is not an object_store S3 option"
        );
    }

    /// Pins that a `file://` source naming a store with `tls.root_ca` builds
    /// its data store: the local client makes no TLS connection, so the CA
    /// file is never read.
    #[test]
    fn a_file_source_beside_a_root_ca_builds_its_store() {
        let dir = tempfile::tempdir().unwrap();
        let (mut source, _rt) = source_in(
            &format!("url: \"file://{}/\"\n", dir.path().display()),
            Some(&format!(
                "tls:\n  root_ca: \"{}\"\n",
                dir.path().join("missing.pem").display()
            )),
        );
        assert_eq!(source.connection_at, "stores.data.s3");
        if let Err(err) = source.data_store() {
            panic!("{err}");
        }
    }

    /// Pins that a data store or a location store that cannot be built is
    /// fatal, each naming what it was building.
    #[test]
    fn a_store_that_cannot_be_built_is_fatal() {
        use spate_core::feed::memory::MemoryFeed;
        let fed_with_bad_checksum = |url: &str| {
            let (source, rt) = source_in(
                &format!("url: \"{url}\"\n"),
                Some("object_store:\n  aws_checksum_algorithm: \"nope\"\n"),
            );
            (source.with_feed(Arc::new(MemoryFeed::new())), rt)
        };
        let (mut source, _rt) = fed_with_bad_checksum("s3://bucket/p/");
        let err = source.open(ctx()).unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert!(
            err.reason()
                .starts_with("building the object store for s3://bucket/p/"),
            "{err}"
        );
        assert!(err.reason().contains("nope"), "{err}");

        // The error redacts the URL. Validation refuses every part that is
        // redacted, so the URL is set past it.
        let (mut source, _rt) = fed_with_bad_checksum("s3://bucket/p/");
        source.config.url = "s3://bucket/p/#hunter2".to_owned();
        let err = source.open(ctx()).unwrap_err();
        assert!(
            err.reason()
                .starts_with("building the object store for s3://bucket/p/#<redacted>: "),
            "{err}"
        );

        let (source, _rt) = source_with_store("  aws_checksum_algorithm: \"nope\"\n");
        let location = source.parse_location("s3://ops/jobs/a/").unwrap();
        let err = source.location_store(&location).unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert!(
            err.reason()
                .starts_with("building the object store for the job location s3://ops/jobs/a/"),
            "{err}"
        );
        assert!(err.reason().contains("nope"), "{err}");
    }

    /// Pins that a value that does not parse as a URL is fatal.
    #[test]
    fn an_unparsable_url_is_fatal() {
        let err = parse("no scheme").unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(err.reason(), "invalid URL no scheme", "{err}");
        assert!(
            spate_core::error::find_source::<url::ParseError>(&err).is_some(),
            "{err}"
        );
    }
}
