//! The `feed:` section: the work feed a feed-reading source reads from, and
//! the keys every backend shares.

use super::{ComponentConfig, ConfigError, redact};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

/// The pipeline's `feed:` section, handed to the source through
/// [`Source::configure_feed`](crate::source::Source::configure_feed).
///
/// One key names the backend, as in `source:`, and the backend decodes the
/// body of that key. The [`feed:`
/// reference](https://spate.kainth.dev/docs/user/reference/configuration#feed)
/// describes the keys that every backend shares. A backend reads the store
/// that the section names through
/// [`ComponentConfig::store_of`](super::ComponentConfig::store_of).
///
/// ```yaml
/// feed:
///   memory: {}
///   units_held: 32
/// ```
///
/// Construct one in code with [`FeedSection::new`] and set the optional
/// fields. The struct is `#[non_exhaustive]` so new keys can be added
/// without breaking callers.
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub struct FeedSection {
    backend: ComponentConfig,
    /// How many units the source reads at the same time. `None` leaves the
    /// source's own default.
    pub units_held: Option<NonZeroUsize>,
    /// The delivery on which a failed unit becomes a dead letter. `None`
    /// leaves [`DEFAULT_ATTEMPT_CAP`](crate::feed::DEFAULT_ATTEMPT_CAP).
    pub attempt_cap: Option<NonZeroU32>,
    /// The job location, an object-store prefix. `None` when the section names
    /// none.
    pub location: Option<String>,
    /// How long the feed must read empty before an
    /// [`EndCheck`](crate::feed::EndCheck) ends a job with a `location`. `None`
    /// leaves [`DEFAULT_SETTLING_WINDOW`](crate::feed::DEFAULT_SETTLING_WINDOW).
    pub settling_window: Option<Duration>,
}

// Hand-written: a location URL can carry credentials in its userinfo or
// query. The destructure lists every field so a new one cannot reach `Debug`
// unredacted.
impl std::fmt::Debug for FeedSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let FeedSection {
            backend,
            units_held,
            attempt_cap,
            location,
            settling_window,
        } = self;
        f.debug_struct("FeedSection")
            .field("backend", backend)
            .field("units_held", units_held)
            .field("attempt_cap", attempt_cap)
            .field("location", &location.as_deref().map(redact::url))
            .field("settling_window", settling_window)
            .finish()
    }
}

impl FeedSection {
    /// A section naming `backend`, with every other key unset. Errors from
    /// the backend's body carry paths such as `feed.memory.<key>`.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, FeedSection, YamlValue};
    /// use std::num::NonZeroUsize;
    ///
    /// let mut feed = FeedSection::new(ComponentConfig::new(
    ///     "memory",
    ///     YamlValue::Mapping(Default::default()),
    /// ));
    /// feed.units_held = NonZeroUsize::new(32);
    ///
    /// assert_eq!(feed.backend().component_type(), "memory");
    /// ```
    #[must_use]
    pub fn new(mut backend: ComponentConfig) -> FeedSection {
        backend.set_section("feed");
        FeedSection {
            backend,
            units_held: None,
            attempt_cap: None,
            location: None,
            settling_window: None,
        }
    }

    /// The backend component (`<backend>: { ... }`). Its
    /// [`component_type`](ComponentConfig::component_type) is the one the
    /// feed's [`Feed::component_type`](crate::feed::Feed::component_type)
    /// must return.
    #[must_use]
    pub fn backend(&self) -> &ComponentConfig {
        &self.backend
    }

    pub(super) fn backend_mut(&mut self) -> &mut ComponentConfig {
        &mut self.backend
    }

    /// The section's `settling_window`, or
    /// [`DEFAULT_SETTLING_WINDOW`](crate::feed::DEFAULT_SETTLING_WINDOW) when
    /// it sets none.
    #[must_use]
    pub fn settling_window_or_default(&self) -> Duration {
        self.settling_window
            .unwrap_or(crate::feed::DEFAULT_SETTLING_WINDOW)
    }

    /// The section's `attempt_cap`, or
    /// [`DEFAULT_ATTEMPT_CAP`](crate::feed::DEFAULT_ATTEMPT_CAP) when it sets
    /// none.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, FeedSection, YamlValue};
    /// use spate_core::feed::DEFAULT_ATTEMPT_CAP;
    /// use std::num::NonZeroU32;
    ///
    /// let body = YamlValue::Mapping(Default::default());
    /// let mut section = FeedSection::new(ComponentConfig::new("memory", body));
    /// assert_eq!(section.attempt_cap_or_default(), DEFAULT_ATTEMPT_CAP);
    ///
    /// section.attempt_cap = NonZeroU32::new(3);
    /// assert_eq!(section.attempt_cap_or_default().get(), 3);
    /// ```
    #[must_use]
    pub fn attempt_cap_or_default(&self) -> NonZeroU32 {
        self.attempt_cap.unwrap_or(crate::feed::DEFAULT_ATTEMPT_CAP)
    }

    /// Decode the backend's body for the backend keyed `tag`, through
    /// [`ComponentConfig::deserialize_kind`].
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] at `feed.<backend>` when the section names
    /// a backend other than `tag`, and the body's own decoding error when it
    /// does not decode as `T`.
    ///
    /// # Examples
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, FeedSection, YamlValue};
    ///
    /// let body = YamlValue::Mapping(Default::default());
    /// let section = FeedSection::new(ComponentConfig::new("queue", body));
    ///
    /// let body: Option<YamlValue> = section.backend_body("queue").unwrap();
    /// assert!(body.is_some());
    /// let err = section.backend_body::<YamlValue>("log").unwrap_err();
    /// assert!(err.to_string().starts_with("feed.queue: names `queue`"));
    /// ```
    pub fn backend_body<T: DeserializeOwned>(&self, tag: &str) -> Result<T, ConfigError> {
        self.backend.deserialize_kind(tag)
    }
}

/// The keys of the `feed:` section that every backend shares.
// No `Debug`: a `location` can hold credentials.
#[derive(Deserialize)]
struct FeedKeys {
    /// How many units the source reads at the same time. If it is not set, the
    /// source uses its own default, which its page gives. Increase it to read
    /// more units at once, which uses more memory. A source that reads a unit
    /// in parts can count each part. The minimum is 1.
    units_held: Option<NonZeroUsize>,
    /// The delivery on which a failed unit becomes a dead letter, on the
    /// `memory` and Kafka feeds. If it is not set, this is the tenth delivery.
    /// Increase it if units often fail for a short time. Decrease it to stop
    /// sooner on a unit that always fails. A source that puts units back in the
    /// feed also stops at this number. A feed that has its own limit, such as
    /// SQS, refuses this key. The minimum is 1.
    attempt_cap: Option<NonZeroU32>,
    /// The [job
    /// location](https://spate.kainth.dev/docs/user/reference/glossary#job-location),
    /// which is an object-store prefix. Set it for a job that must end. Without
    /// it, a job on a durable feed does not end. The page of the source says
    /// what the prefix holds. The `memory` feed refuses it.
    location: Option<String>,
    /// How long the feed must stay empty before a job with a `location` ends.
    /// At startup, a worker waits for the job's lister for up to the same time.
    /// If it is not set, this is 5 minutes. Increase it if the lister starts
    /// slowly. The range is `20s` to `1day`, and some feeds have a larger
    /// minimum. It needs a `location`, and the `memory` feed refuses it. See
    /// [How a bounded job
    /// ends](https://spate.kainth.dev/docs/user/concepts/work-feed#how-a-bounded-job-ends).
    #[serde(default, with = "humantime_serde")]
    settling_window: Option<Duration>,
    /// The name of the entry in `stores` that the feed connects with. The page
    /// of the feed says which type of store it needs. The `memory` feed refuses
    /// it.
    store: Option<String>,
}

impl<'de> Deserialize<'de> for FeedSection {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let keys = serde_yaml::Mapping::deserialize(deserializer)?;
        let (common, backend) = super::component::split_common::<FeedKeys, D::Error>(
            keys,
            "`feed:`",
            "backend",
            "`memory: {}`",
        )?;
        let FeedKeys {
            units_held,
            attempt_cap,
            location,
            settling_window,
            store,
        } = common;
        let mut backend = backend.named_by(store.map(serde_yaml::Value::String))?;
        backend.set_section("feed");
        Ok(FeedSection {
            backend,
            units_held,
            attempt_cap,
            location,
            settling_window,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(yaml: &str) -> Result<FeedSection, serde_yaml::Error> {
        serde_yaml::from_str(yaml)
    }

    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Body {
        x: u32,
    }

    /// Pins that the backend is the one key left beside the common keys, and
    /// that every common key is read.
    #[test]
    fn one_backend_sits_beside_the_common_keys() {
        let s = parse(
            "units_held: 12\nattempt_cap: 3\nlocation: s3://ops/jobs/a/\n\
             settling_window: 2m 30s\nstore: ops\nmemory: { x: 7 }\n",
        )
        .unwrap();
        assert_eq!(s.backend().component_type(), "memory");
        assert_eq!(s.units_held, NonZeroUsize::new(12));
        assert_eq!(s.attempt_cap, NonZeroU32::new(3));
        assert_eq!(s.location.as_deref(), Some("s3://ops/jobs/a/"));
        assert_eq!(s.settling_window, Some(Duration::from_secs(150)));
        assert_eq!(s.backend().store_name(), Some("ops"));
        let body: Body = s.backend().deserialize_into().unwrap();
        assert_eq!(body.x, 7);

        let bare = parse(
            "memory: {}\nunits_held: null\nattempt_cap: null\nlocation: null\n\
             settling_window: null\nstore: null\n",
        )
        .unwrap();
        assert_eq!(bare.backend().store_name(), None);
        assert_eq!(bare.units_held, None);
        assert_eq!(bare.attempt_cap, None);
        assert_eq!(bare.location, None);
        assert_eq!(bare.settling_window, None);

        let built = FeedSection::new(ComponentConfig::new(
            "memory",
            serde_yaml::Value::Mapping(Default::default()),
        ));
        assert_eq!(built.location, None);
        assert_eq!(built.settling_window, None);
    }

    /// Pins the error for a section with no backend key.
    #[test]
    fn a_section_with_no_backend_is_refused() {
        let err = parse("units_held: 4\n").unwrap_err().to_string();
        assert!(err.contains("names no backend"), "{err}");
    }

    /// Pins that two backend keys are refused, naming both.
    #[test]
    fn two_backends_are_refused_naming_both() {
        let err = parse("memory: {}\nother: {}\n").unwrap_err().to_string();
        assert!(err.contains("exactly one backend"), "{err}");
        assert!(err.contains("`memory`") && err.contains("`other`"), "{err}");
    }

    /// Pins that a misspelled common key reads as a second backend, so it is
    /// refused by name and never ignored.
    #[test]
    fn a_misspelled_common_key_is_refused_by_name() {
        let err = parse("memory: {}\nunit_held: 4\n").unwrap_err().to_string();
        assert!(err.contains("`unit_held`"), "{err}");

        let err = parse("memory: {}\nlocaton: s3://ops/a/\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("`locaton`"), "{err}");
        assert!(err.contains("`location`"), "{err}");

        let err = parse("memory: {}\nsettling_windw: 5m\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("`settling_windw`"), "{err}");
        assert!(err.contains("`settling_window`"), "{err}");
    }

    /// Pins that a `settling_window` that is not a duration is refused under
    /// its own key.
    #[test]
    fn a_settling_window_that_is_not_a_duration_is_refused() {
        for value in ["[1]", "lots", "5"] {
            let err = parse(&format!("memory: {{}}\nsettling_window: {value}\n"))
                .unwrap_err()
                .to_string();
            assert!(err.starts_with("settling_window: "), "{value}: {err}");
        }
    }

    /// Pins that a section with no `settling_window` reads as five minutes,
    /// and one that sets it reads as its value.
    #[test]
    fn an_absent_settling_window_reads_as_five_minutes() {
        let s = parse("sqs: {}\n").unwrap();
        assert_eq!(s.settling_window_or_default(), Duration::from_secs(300));
        let s = parse("sqs: {}\nsettling_window: 90s\n").unwrap();
        assert_eq!(s.settling_window_or_default(), Duration::from_secs(90));
    }

    /// Pins that a section with no `attempt_cap` reads as the tenth delivery,
    /// and one that sets it reads as its value.
    #[test]
    fn an_absent_attempt_cap_reads_as_ten() {
        let s = parse("sqs: {}\n").unwrap();
        assert_eq!(s.attempt_cap_or_default().get(), 10);
        let s = parse("sqs: {}\nattempt_cap: 3\n").unwrap();
        assert_eq!(s.attempt_cap_or_default().get(), 3);
    }

    /// Pins that a backend body decodes only under its own tag, that another
    /// tag is refused at the section naming both tags, and that a body error
    /// keeps its own path.
    #[test]
    fn a_backend_body_decodes_only_under_its_tag() {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Body {
            x: u32,
        }
        let s = parse("queue: { x: 7 }\n").unwrap();
        let body: Body = s.backend_body("queue").unwrap();
        assert_eq!(body.x, 7);

        let err = s.backend_body::<Body>("log").unwrap_err();
        assert!(
            matches!(&err, ConfigError::Component { context, message }
                if context == "feed.queue"
                    && message == "names `queue`, but the component reading it takes `log`; \
                                   name it `log:`"),
            "{err}"
        );

        let s = parse("queue: { x: 7, y: 1 }\n").unwrap();
        let err = s.backend_body::<Body>("queue").unwrap_err();
        assert!(err.to_string().starts_with("feed.queue"), "{err}");
    }

    fn load(feed: &str) -> Result<crate::config::PipelineConfig, String> {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
             feed: {feed}\n"
        );
        crate::config::PipelineConfig::from_str(&yaml).map_err(|e| e.to_string())
    }

    /// Pins that loading a file refuses a zero `settling_window`.
    #[test]
    fn a_zero_settling_window_is_refused() {
        let err = load("{ sqs: {}, settling_window: 0s }").unwrap_err();
        assert_eq!(
            err,
            "invalid configuration: feed.settling_window: must be from 20s to 1day; found 0s"
        );
    }

    /// Pins the window's floor at one read interval, `20s` loading and
    /// `19s 999ms` refused, and the refusal's whole text.
    #[test]
    fn a_settling_window_below_the_floor_is_refused() {
        let cfg = load("{ sqs: {}, settling_window: 20s }").expect("the floor loads");
        assert_eq!(
            cfg.feed.unwrap().settling_window,
            Some(Duration::from_secs(20))
        );
        let err = load("{ sqs: {}, settling_window: 19s 999ms }").unwrap_err();
        assert_eq!(
            err,
            "invalid configuration: feed.settling_window: must be from 20s to 1day; found 19s 999ms"
        );
    }

    /// Pins the window's ceiling at a day: `24h` loads, a second more and a
    /// value that would overflow a deadline are refused.
    #[test]
    fn a_settling_window_above_a_day_is_refused() {
        load("{ sqs: {}, settling_window: 24h }").expect("a day loads");
        for value in ["24h 1s", "1000000years"] {
            let err = load(&format!("{{ sqs: {{}}, settling_window: {value} }}")).unwrap_err();
            assert!(
                err.starts_with(
                    "invalid configuration: feed.settling_window: must be from 20s to 1day; found "
                ),
                "{value}: {err}"
            );
        }
    }

    /// Pins that loading a file refuses a `settling_window` beside the
    /// in-process feed, naming the rule.
    #[test]
    fn a_memory_feed_with_a_settling_window_is_refused() {
        let err = load("{ memory: {}, settling_window: 1m }").unwrap_err();
        assert!(
            err.contains("`feed.settling_window`") && err.contains("`memory`"),
            "{err}"
        );
    }

    /// Pins that the in-process feed's refusal comes before the window's
    /// bounds, so a zero window beside it names `memory` and no range.
    #[test]
    fn a_memory_feed_with_a_zero_settling_window_names_memory() {
        let err = load("{ memory: {}, settling_window: 0s }").unwrap_err();
        assert!(
            err.contains("`memory`") && !err.contains("must be from"),
            "{err}"
        );
    }

    /// Pins the whole error for a misspelled common key, which lists the common
    /// keys. A wrong value beside it does not change the error.
    #[test]
    fn a_misspelled_key_is_reported_before_a_wrong_value() {
        for wrong in ["", "units_held: x\n"] {
            let err = parse(&format!("memory: {{}}\n{wrong}unit_held: 4\n")).unwrap_err();
            assert_eq!(
                err.to_string(),
                "`feed:` must name exactly one backend beside `units_held`, `attempt_cap`, \
                 `location`, `settling_window` and `store`; found `memory`, `unit_held`",
                "{wrong:?}"
            );
        }
    }

    /// Pins the whole error for a wrong value of each common key.
    #[test]
    fn a_wrong_value_is_refused_under_its_key() {
        for (keys, error) in [
            (
                "units_held: x",
                "units_held: invalid type: string \"x\", expected a nonzero usize",
            ),
            (
                "units_held: 0",
                "units_held: invalid value: integer `0`, expected a nonzero usize",
            ),
            (
                "attempt_cap: true",
                "attempt_cap: invalid type: boolean `true`, expected a nonzero u32",
            ),
            (
                "attempt_cap: 0",
                "attempt_cap: invalid value: integer `0`, expected a nonzero u32",
            ),
            (
                "location: 5",
                "location: invalid type: integer `5`, expected a string",
            ),
            (
                "settling_window: 5",
                "settling_window: invalid type: integer `5`, expected a duration",
            ),
            (
                "store: 5",
                "store: invalid type: integer `5`, expected a string",
            ),
        ] {
            let err = parse(&format!("memory: {{}}\n{keys}\n")).unwrap_err();
            assert_eq!(err.to_string(), error, "{keys}");
        }
    }

    /// Pins that the order in the file does not choose which of two wrong
    /// values is reported.
    #[test]
    fn the_first_declared_key_is_reported_in_either_order() {
        for keys in ["attempt_cap: 0\nlocation: 5", "location: 5\nattempt_cap: 0"] {
            let err = parse(&format!("memory: {{}}\n{keys}\n")).unwrap_err();
            assert_eq!(
                err.to_string(),
                "attempt_cap: invalid value: integer `0`, expected a nonzero u32",
                "{keys}"
            );
        }
    }

    /// Pins that the error of a loaded file does not quote the value.
    #[test]
    fn a_load_error_omits_a_wrong_value() {
        for key in ["units_held", "settling_window"] {
            let err = load(&format!("{{ sqs: {{}}, {key}: hunter2 }}")).unwrap_err();
            assert!(
                err.starts_with(&format!("invalid configuration at `feed`: {key}: ")),
                "{err}"
            );
            assert!(!err.contains("hunter2"), "{err}");
        }
    }

    /// Pins that a `location` that is not a string is refused under its own
    /// key.
    #[test]
    fn a_location_that_is_not_a_string_is_refused() {
        let err = parse("memory: {}\nlocation: [1]\n")
            .unwrap_err()
            .to_string();
        assert!(err.starts_with("location: "), "{err}");
    }

    /// Pins that `Debug` shows the location without its userinfo or query.
    #[test]
    fn a_section_debug_redacts_the_location() {
        let s = parse("memory: {}\nlocation: s3://u:secret@ops/jobs/a?x=1\nsettling_window: 1m\n")
            .unwrap();
        let shown = format!("{s:?}");
        assert!(shown.contains("ops/jobs/a"), "{shown}");
        assert!(shown.contains("settling_window: Some(60s)"), "{shown}");
        assert!(!shown.contains("secret"), "{shown}");
        assert!(!shown.contains("x=1"), "{shown}");
    }

    /// Pins that loading a file refuses a `location` beside the in-process
    /// feed, naming the rule.
    #[test]
    fn a_memory_feed_with_a_location_is_refused_at_load() {
        let yaml = "pipeline: { name: demo }\nsource: { memory: {} }\nsink: { memory: {} }\n\
                    feed: { memory: {}, location: s3://ops/jobs/a/ }\n";
        let err = crate::config::PipelineConfig::from_str(yaml)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("`feed.location`") && err.contains("`memory`"),
            "{err}"
        );
    }

    /// Pins that loading a file keeps a `location` beside a backend other
    /// than the in-process feed.
    #[test]
    fn a_location_beside_a_durable_backend_loads() {
        let yaml = "pipeline: { name: demo }\nsource: { memory: {} }\nsink: { memory: {} }\n\
                    feed: { sqs: {}, location: s3://ops/jobs/a/ }\n";
        let cfg = crate::config::PipelineConfig::from_str(yaml).expect("loads");
        let feed = cfg.feed.expect("feed section");
        assert_eq!(feed.location.as_deref(), Some("s3://ops/jobs/a/"));
    }

    /// Pins that `units_held: 0` is refused.
    #[test]
    fn zero_units_held_is_refused() {
        let err = parse("memory: {}\nunits_held: 0\n")
            .unwrap_err()
            .to_string();
        assert!(err.starts_with("units_held: "), "{err}");
    }

    /// Pins that loading a file refuses a `chunk:` under the backend.
    #[test]
    fn chunk_under_the_backend_is_refused() {
        let err = load("{ memory: { chunk: { target_bytes: 1MiB } } }").unwrap_err();
        assert!(err.starts_with("feed.memory.chunk: "), "{err}");
    }

    /// Pins that a `chunk:` in a body built in code is refused, as on the YAML path.
    #[test]
    fn chunk_under_a_built_backend_is_refused() {
        let base = "pipeline: { name: demo }\nsource: { memory: {} }\nsink: { memory: {} }\n";
        let mut cfg = crate::config::PipelineConfig::from_str(base).unwrap();
        let body = serde_yaml::from_str("chunk: { target_bytes: 1MiB }").unwrap();
        cfg.feed = Some(FeedSection::new(ComponentConfig::new("memory", body)));
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.starts_with("feed.memory.chunk: "), "{err}");
    }

    /// Pins that an error in the backend's body carries its path from the
    /// root, `feed.<backend>.<key>`, on the YAML path and from `new`.
    #[test]
    fn backend_errors_are_rooted_at_feed() {
        let s = parse("memory: { x: lots }\n").unwrap();
        let err = s
            .backend()
            .deserialize_into::<Body>()
            .unwrap_err()
            .to_string();
        assert!(err.starts_with("feed.memory.x"), "{err}");

        let body = serde_yaml::from_str("x: lots").unwrap();
        let built = FeedSection::new(ComponentConfig::new("memory", body));
        let err = built
            .backend()
            .deserialize_into::<Body>()
            .unwrap_err()
            .to_string();
        assert!(err.starts_with("feed.memory.x"), "{err}");
    }
}
