//! Shared pipeline-assembly helpers for the S3 source's integration suites.
// Each test binary compiles this module independently and uses a subset.
#![allow(dead_code)]

pub(crate) mod location;
pub(crate) mod scripted_store;
pub(crate) mod spy;
pub(crate) mod store;

use object_store::ObjectStoreExt as _;
use spate_core::clock::TestClock;
use spate_core::config::{ComponentConfig, PipelineConfig};
use spate_core::deser::{Attributed, BytesPassthrough, Owned, WithAttributes};
use spate_core::feed::{Feed, Unit};
use spate_core::framing::RecordFramer;
use spate_core::ops::chain;
use spate_core::pipeline::PipelineRuntime;
use spate_core::pipeline::{ExitReport, ExitState, Pipeline, RuntimeOptions, ShutdownHandle};
use spate_core::sink::KeyHashRouter;
use spate_json::JsonFormat;
use spate_object_store::s3::S3Source;
use spate_object_store::{DescriptorObject, SplitDescriptor, SplitRange};
use spate_test::{
    CaptureSink, PipelineRun, SinkScript, TestEncoder, capture_sink, chain_runtime,
    passthrough_runtime, wait_until,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub(crate) use spate_test::HANG;

/// The job location the lister and job-end suites write under.
pub(crate) const LOCATION: &str = "s3://ops/jobs/backfill-1/";
/// The fingerprint object under [`LOCATION`].
pub(crate) const FINGERPRINT_KEY: &str = "jobs/backfill-1/fingerprint";

/// A fresh `data` directory under `dir`, for a run to read objects from.
pub(crate) fn data_dir(dir: &tempfile::TempDir) -> PathBuf {
    let data = dir.path().join("data");
    fs::create_dir_all(&data).unwrap();
    data
}

/// Pipeline YAML for an S3 source feeding a capture sink, with the admin
/// server and exporter off.
///
/// Defaults to two threads, a 100ms checkpoint interval and a 1MiB split
/// target.
pub(crate) struct PipelineYaml {
    name: String,
    threads: u32,
    checkpoint: String,
    url: String,
    source: Vec<(String, String)>,
    sink: Vec<(String, String)>,
    /// The `object_store` entries of the `s3` store `data` the source names,
    /// indented eight spaces, or `None` for a source naming no store.
    store: Option<String>,
    sections: String,
    /// The test hands the source its feed in code, so the file names none.
    fed_by_code: bool,
}

impl PipelineYaml {
    /// Reads the files under `data`.
    pub(crate) fn file(name: &str, data: &Path) -> Self {
        Self::over(name, format!("file://{}/", data.display()), None)
    }

    /// Reads `data/` in the gateway's bucket.
    pub(crate) fn bucket(name: &str, gw: &store::Gateway) -> Self {
        let url = format!("s3://{}/data/", gw.bucket);
        Self::over(name, url, Some(gw.object_store_yaml()))
    }

    /// Reads `data/` in bucket `b` of the plain-HTTP S3 endpoint `endpoint`,
    /// with static test credentials.
    pub(crate) fn endpoint(name: &str, endpoint: &str) -> Self {
        let store = format!(
            "        endpoint: \"{endpoint}\"\n        allow_http: \"true\"\n        \
             access_key_id: \"AKIDTEST\"\n        secret_access_key: \"secret\"\n        \
             region: \"us-east-1\""
        );
        Self::over(name, "s3://b/data/".to_owned(), Some(store))
    }

    /// Reads the S3 `url` through an `s3` store with no options, for a test
    /// that injects the source's store or never builds it.
    pub(crate) fn s3(name: &str, url: &str) -> Self {
        Self::over(name, url.to_owned(), Some(String::new()))
    }

    /// Adds `key: value` to the `object_store` options of the store the
    /// source names.
    pub(crate) fn store_option(mut self, key: &str, value: &str) -> Self {
        let store = self.store.get_or_insert_with(String::new);
        if !store.is_empty() {
            store.push('\n');
        }
        store.push_str(&format!("        {key}: {value}"));
        self
    }

    fn over(name: &str, url: String, store: Option<String>) -> Self {
        PipelineYaml {
            name: name.to_owned(),
            threads: 2,
            checkpoint: "100ms".to_owned(),
            url,
            source: vec![("split_target_bytes".to_owned(), "1MiB".to_owned())],
            sink: Vec::new(),
            store,
            sections: String::new(),
            fed_by_code: false,
        }
    }

    pub(crate) fn threads(mut self, threads: u32) -> Self {
        self.threads = threads;
        self
    }

    pub(crate) fn checkpoint(mut self, interval: &str) -> Self {
        self.checkpoint = interval.to_owned();
        self
    }

    /// Adds `key: value` under `source.s3`.
    pub(crate) fn source(mut self, key: &str, value: &str) -> Self {
        self.source.push((key.to_owned(), value.to_owned()));
        self
    }

    /// Adds `key: value` under `sink`, beside `capture`.
    pub(crate) fn sink(mut self, key: &str, value: &str) -> Self {
        self.sink.push((key.to_owned(), value.to_owned()));
        self
    }

    /// Leaves out the in-process `feed:` section [`build`](Self::build) adds
    /// to a file naming none, for a test that passes the source a feed in code.
    pub(crate) fn fed_by_code(mut self) -> Self {
        self.fed_by_code = true;
        self
    }

    /// Appends a top-level section, written as YAML.
    pub(crate) fn section(mut self, yaml: &str) -> Self {
        self.sections.push_str(yaml.trim_end());
        self.sections.push('\n');
        self
    }

    pub(crate) fn build(&self) -> String {
        let mut yaml = format!(
            "pipeline: {{ name: {}, threads: {} }}\nadmin: {{ listen: none }}\ncheckpoint: {{ interval: {} }}\n",
            self.name, self.threads, self.checkpoint
        );
        yaml.push_str("metrics: { exporter: none }\nsource:\n  s3:\n");
        yaml.push_str(&format!("    url: \"{}\"\n", self.url));
        for (key, value) in &self.source {
            yaml.push_str(&format!("    {key}: {value}\n"));
        }
        match &self.store {
            Some(options) if options.is_empty() => {
                yaml.push_str("  store: data\nstores:\n  data:\n    s3: {}\n");
            }
            Some(options) => yaml.push_str(&format!(
                "  store: data\nstores:\n  data:\n    s3:\n      object_store:\n{options}\n"
            )),
            None => {}
        }
        yaml.push_str("sink:\n  capture: {}\n");
        for (key, value) in &self.sink {
            yaml.push_str(&format!("  {key}: {value}\n"));
        }
        yaml.push_str(&self.sections);
        if !self.fed_by_code && !self.sections.lines().any(|l| l.starts_with("feed:")) {
            yaml.push_str("feed:\n  memory: {}\n");
        }
        yaml
    }

    /// The `source:` section of the pipeline [`build`](Self::build) writes,
    /// loaded, with the store it names attached.
    pub(crate) fn source_section(&self) -> ComponentConfig {
        PipelineConfig::from_str(&self.build())
            .unwrap_or_else(|e| panic!("the pipeline does not load: {e}"))
            .source
    }
}

/// The default framer every suite gives its source: `spate-json`'s JSON Lines
/// framer under a 1 MiB record cap, which no suite reaches.
pub(crate) fn line_framer() -> Box<dyn RecordFramer> {
    JsonFormat::default().framer_factory(1 << 20)()
}

/// A pipeline running in the background plus its observation handles.
pub(crate) struct Launched {
    pub(crate) run: PipelineRun,
    pub(crate) script: SinkScript,
    pub(crate) shutdown: ShutdownHandle,
    /// The pipeline name the run got from its per-launch rename, which every
    /// metric series of the run carries as its `pipeline` label.
    pub(crate) pipeline: String,
}

/// Assemble and launch a byte-passthrough pipeline over the YAML config's
/// `source: { s3: ... }` section. `pre` runs against the sink script
/// before the pipeline starts (write scripting must be in place before
/// data can flow).
pub(crate) fn launch_scripted(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
) -> Launched {
    launch_customized(yaml, options, pre, |source, _io| source)
}

/// Like [`launch_scripted`], but `make_source` may customize the source
/// (e.g. `.with_store(...)`) before it is handed to the runtime; it receives
/// the pipeline's I/O handle. The source comes with [`line_framer`].
pub(crate) fn launch_customized(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
    make_source: impl FnOnce(S3Source, tokio::runtime::Handle) -> S3Source,
) -> Launched {
    launch_inner(
        yaml,
        options,
        pre,
        None,
        |runtime| runtime,
        line_framer,
        make_source,
        Records::Bytes,
    )
}

/// Like [`launch_scripted`], with `framer` in place of [`line_framer`].
pub(crate) fn launch_framed(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
    framer: impl Fn() -> Box<dyn RecordFramer> + Send + Sync + 'static,
) -> Launched {
    launch_inner(
        yaml,
        options,
        pre,
        None,
        |runtime| runtime,
        framer,
        |source, _io| source,
        Records::Bytes,
    )
}

/// [`launch_customized`] with `customize` applied to the runtime before it runs.
pub(crate) fn launch_customized_runtime(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
    customize: impl FnOnce(PipelineRuntime<S3Source>) -> PipelineRuntime<S3Source>,
    make_source: impl FnOnce(S3Source, tokio::runtime::Handle) -> S3Source,
) -> Launched {
    launch_inner(
        yaml,
        options,
        pre,
        None,
        customize,
        line_framer,
        make_source,
        Records::Bytes,
    )
}

/// [`launch_customized`] with the runtime's stop timed on `clock`, which the
/// test moves by hand.
pub(crate) fn launch_customized_on_clock(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
    clock: Arc<TestClock>,
    make_source: impl FnOnce(S3Source, tokio::runtime::Handle) -> S3Source,
) -> Launched {
    launch_customized_runtime(
        yaml,
        options,
        pre,
        |runtime| runtime.with_stop_clock(clock),
        make_source,
    )
}

/// [`launch_customized`] with `feed` passed to `Pipeline::with_feed`, for the
/// config's `feed:` section to name.
pub(crate) fn launch_with_feed(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
    feed: Arc<dyn Feed>,
    make_source: impl FnOnce(S3Source, tokio::runtime::Handle) -> S3Source,
) -> Launched {
    launch_inner(
        yaml,
        options,
        pre,
        Some((feed, false)),
        |runtime| runtime,
        line_framer,
        make_source,
        Records::Bytes,
    )
}

/// [`launch_customized`] with `feed` passed to `Pipeline::with_seeded_feed`, for
/// the config's `feed:` section to name.
pub(crate) fn launch_with_seeded_feed(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
    feed: Arc<dyn Feed>,
    make_source: impl FnOnce(S3Source, tokio::runtime::Handle) -> S3Source,
) -> Launched {
    launch_inner(
        yaml,
        options,
        pre,
        Some((feed, true)),
        |runtime| runtime,
        line_framer,
        make_source,
        Records::Bytes,
    )
}

/// [`launch_with_feed`] with the runtime's stop timed on `clock`, which the
/// test moves by hand.
pub(crate) fn launch_with_feed_on_clock(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
    feed: Arc<dyn Feed>,
    clock: Arc<TestClock>,
    make_source: impl FnOnce(S3Source, tokio::runtime::Handle) -> S3Source,
) -> Launched {
    launch_inner(
        yaml,
        options,
        pre,
        Some((feed, false)),
        |runtime| runtime.with_stop_clock(clock),
        line_framer,
        make_source,
        Records::Bytes,
    )
}

/// What the capture sink receives for each record.
#[derive(Clone, Copy)]
pub(crate) enum Records {
    /// The record's bytes.
    Bytes,
    /// The record's bucket, a tab, its object key, a tab, then its bytes.
    Keyed,
}

/// A runtime whose chain writes each record as its bucket, its object key and
/// its bytes, joined by tabs, read through `WithAttributes`.
fn keyed_runtime(
    pipeline: Pipeline,
    source: S3Source,
    sink: CaptureSink,
    options: RuntimeOptions,
) -> PipelineRuntime<S3Source> {
    chain_runtime(pipeline, source, sink, options, |ctx| {
        let chunk = ctx.chunk();
        chain(WithAttributes(BytesPassthrough), &ctx.pipeline, "main")
            .map_rec::<Owned<Vec<u8>>, _>(key_then_bytes)
            .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
            .build()
    })
}

/// What a keyed row holds in place of a bucket when the record reports none.
/// A bucket name cannot contain `<` or a space, so no real bucket matches it.
pub(crate) const NO_BUCKET: &str = "<no bucket>";

fn key_then_bytes(rec: Attributed<'_, Vec<u8>>) -> Vec<u8> {
    let mut row = rec
        .attributes
        .bucket()
        .unwrap_or(NO_BUCKET)
        .as_bytes()
        .to_vec();
    row.push(b'\t');
    row.extend_from_slice(rec.attributes.object().unwrap_or("").as_bytes());
    row.push(b'\t');
    row.extend_from_slice(&rec.value);
    row
}

#[expect(
    clippy::too_many_arguments,
    reason = "every launch variant passes through here"
)]
fn launch_inner(
    yaml: &str,
    options: RuntimeOptions,
    pre: impl FnOnce(&SinkScript),
    // The feed code passes in, and whether it passes it as seeded.
    feed: Option<(Arc<dyn Feed>, bool)>,
    customize: impl FnOnce(PipelineRuntime<S3Source>) -> PipelineRuntime<S3Source>,
    framer: impl Fn() -> Box<dyn RecordFramer> + Send + Sync + 'static,
    make_source: impl FnOnce(S3Source, tokio::runtime::Handle) -> S3Source,
    records: Records,
) -> Launched {
    let mut config = PipelineConfig::from_str(yaml).expect("config parses");
    // Every launch gets its own pipeline name. Metric gauge series have a
    // single live owner per process (`docs/user/07-reference/metrics.md`, "Series ownership")
    // and the pipeline name is part of every key, so two launches of one
    // config (tests running concurrently in a `cargo test` process, or a
    // multi-instance test running two workers in-process) would collide.
    config.pipeline.name = spate_test::unique_name(&config.pipeline.name);
    let name = config.pipeline.name.clone();
    let mut pipeline = Pipeline::from_config(config).expect("pipeline builds");
    pipeline = match feed {
        Some((feed, true)) => pipeline.with_seeded_feed(feed),
        Some((feed, false)) => pipeline.with_feed(feed),
        None => pipeline,
    };
    let io = pipeline.io_handle();
    let source = make_source(
        S3Source::from_component_config(&pipeline.config().source, &io, framer)
            .expect("source config"),
        io,
    );
    let (sink, script) = capture_sink(1, 1);
    pre(&script);
    let runtime = match records {
        Records::Bytes => passthrough_runtime(pipeline, source, sink, TestEncoder, options),
        Records::Keyed => keyed_runtime(pipeline, source, sink, options),
    };
    let runtime = customize(runtime);
    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());
    Launched {
        run,
        script,
        shutdown,
        pipeline: name,
    }
}

/// Trigger the shutdown of a run, wait for it to exit, and assert that it
/// completed.
pub(crate) fn stop(l: &Launched) {
    l.shutdown.trigger();
    assert_eq!(exit(l).state, ExitState::Completed);
}

/// Wait for a run to exit and return its report.
pub(crate) fn exit(l: &Launched) -> ExitReport {
    l.run
        .wait_exit(HANG)
        .expect("the run exits")
        .expect("the run starts")
}

/// Whether a run is still going.
pub(crate) fn running(l: &Launched) -> bool {
    l.run.wait_exit(Duration::ZERO).is_none()
}

/// The reason a failed run gives.
pub(crate) fn failure_reason(report: &ExitReport) -> String {
    match &report.state {
        ExitState::Failed(failure) => failure.reason.clone(),
        other => panic!("expected a failed run, got {other:?}"),
    }
}

/// Wait until the location store has answered `n` reads in all.
pub(crate) fn wait_for_gets(hooks: &location::LocationHooks, n: usize) {
    wait_until(HANG, &format!("{n} location reads"), || {
        hooks.get_calls() >= n
    });
}

/// The job fingerprint of a source over `data` with the suite's 1 MiB
/// target, written out by hand.
pub(crate) fn fingerprint(data: &Path, compression: &str, delimiter: &str) -> String {
    format!(
        "spate-s3:feed1:d2:url=file://{}/:compression={compression}:target=1048576:\
         delim={delimiter}",
        data.display()
    )
}

/// A unit whose body is a one-member descriptor over `name` under `data`,
/// with no ETag pin.
pub(crate) fn unit_over(data: &Path, name: &str) -> Unit {
    let object = DescriptorObject {
        key: key_of(data, name),
        size: fs::metadata(data.join(name)).map_or(10, |m| m.len()),
        etag: None,
        last_modified_ms: 1,
    };
    let body = SplitDescriptor::new(vec![object]).encode().unwrap();
    Unit::new(name, body)
}

/// A run over `<scheme>://b/data/` whose store is the directory `root`, so a
/// notification for bucket `b` names the file `root/<key>`.
pub(crate) fn launch_on_notifications(
    scheme: &str,
    root: &Path,
    feed: Arc<dyn Feed>,
    pre: impl FnOnce(&SinkScript),
) -> Launched {
    notifications_launch(scheme, root, feed, pre, Records::Bytes)
}

/// [`launch_on_notifications`] with each captured row the record's bucket,
/// its object key and its bytes, joined by tabs.
pub(crate) fn launch_keyed_on_notifications(
    scheme: &str,
    root: &Path,
    feed: Arc<dyn Feed>,
) -> Launched {
    notifications_launch(scheme, root, feed, |_| {}, Records::Keyed)
}

fn notifications_launch(
    scheme: &str,
    root: &Path,
    feed: Arc<dyn Feed>,
    pre: impl FnOnce(&SinkScript),
    records: Records,
) -> Launched {
    let yaml = PipelineYaml::endpoint("s3-notification-test", "http://127.0.0.1:9")
        .fed_by_code()
        .build()
        .replace("\"s3://b/data/\"", &format!("\"{scheme}://b/data/\""));
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(root).unwrap());
    launch_inner(
        &yaml,
        test_options(),
        pre,
        None,
        |runtime| runtime,
        line_framer,
        move |source, _io| source.with_store(store).with_feed(feed),
        records,
    )
}

/// A notification whose records each create the object of that size under
/// that key in bucket `b`, with no ETag, so a local file reads unpinned.
pub(crate) fn notification(objects: &[(&str, u64)]) -> Unit {
    created(
        objects
            .iter()
            .map(|(key, size)| {
                serde_json::json!({ "bucket": { "name": "b" }, "object": { "key": key, "size": size } })
            })
            .collect(),
    )
}

/// A notification that `object` was created in `bucket`, with the ETag the
/// store reports for it.
pub(crate) fn notification_of(bucket: &str, object: &object_store::ObjectMeta) -> Unit {
    let etag = object.e_tag.as_deref().expect("the store reports an ETag");
    created(vec![serde_json::json!({
        "bucket": { "name": bucket },
        "object": {
            "key": object.location.as_ref(),
            "size": object.size,
            "eTag": etag.trim_matches('"'),
        },
    })])
}

/// A notification with an `ObjectCreated:Put` record for each `s3` member.
fn created(s3: Vec<serde_json::Value>) -> Unit {
    let records: Vec<serde_json::Value> = s3
        .into_iter()
        .map(|s3| {
            serde_json::json!({
                "eventVersion": "2.1",
                "eventSource": "aws:s3",
                "eventName": "ObjectCreated:Put",
                "s3": s3,
            })
        })
        .collect();
    Unit::new(
        "notification",
        serde_json::to_vec(&serde_json::json!({ "Records": records })).unwrap(),
    )
}

/// The default `checkpoint.drain_timeout`, from which a stop's reserve
/// falls `STOP_RESERVE` early.
pub(crate) const DRAIN_TIMEOUT: Duration = Duration::from_secs(25);

/// The ETag the file store reports for the staged object `name`.
pub(crate) fn etag_of(data: &Path, name: &str) -> String {
    use object_store::ObjectStoreExt as _;
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let key = key_of(data, name);
    let meta = rt
        .block_on(object_store::local::LocalFileSystem::new().head(&key.as_str().into()))
        .unwrap();
    meta.e_tag.expect("the file store reports an ETag")
}

/// Stage `name`, an object with an ETag that the 1 MiB target cuts into two
/// ranges, and return its rows.
pub(crate) fn stage_two_ranges(data: &Path, name: &str) -> Vec<String> {
    // 1,088 lines of 1 KiB: the ranges are [0, 557056) and [557056, 1114112).
    let pad = "p".repeat(1024 - 20);
    let rows: Vec<String> = (0..1088)
        .map(|i| format!("{{\"k\":\"{i:04}\",\"p\":\"{pad}\"}}"))
        .collect();
    fs::write(data.join(name), lines_bytes(&rows)).unwrap();
    rows
}

/// Stage `big.ndjson` as [`stage_two_ranges`] does, and return a unit over
/// it pinned to its ETag, and its rows.
pub(crate) fn two_range_unit(data: &Path) -> (Unit, Vec<String>) {
    let rows = stage_two_ranges(data, "big.ndjson");
    let mut unit = unit_over(data, "big.ndjson");
    let mut descriptor = SplitDescriptor::decode(&unit.body).unwrap();
    descriptor.objects[0].etag = Some(etag_of(data, "big.ndjson"));
    unit.body = descriptor.encode().unwrap();
    (unit, rows)
}

/// [`launch`] with each captured row the record's bucket, its object key and
/// its bytes, joined by tabs.
pub(crate) fn launch_keyed(yaml: &str, options: RuntimeOptions) -> Launched {
    launch_keyed_customized(yaml, options, |source, _io| source)
}

/// [`launch_customized`] with each captured row the record's bucket, its
/// object key and its bytes, joined by tabs.
pub(crate) fn launch_keyed_customized(
    yaml: &str,
    options: RuntimeOptions,
    make_source: impl FnOnce(S3Source, tokio::runtime::Handle) -> S3Source,
) -> Launched {
    launch_inner(
        yaml,
        options,
        |_| {},
        None,
        |runtime| runtime,
        line_framer,
        make_source,
        Records::Keyed,
    )
}

pub(crate) fn launch(yaml: &str, options: RuntimeOptions) -> Launched {
    launch_scripted(yaml, options, |_| {})
}

pub(crate) fn test_options() -> RuntimeOptions {
    RuntimeOptions {
        handle_signals: false,
        ..RuntimeOptions::default()
    }
}

/// Every row the capture sink durably wrote, decoded to strings.
pub(crate) fn captured_rows(script: &SinkScript) -> Vec<String> {
    script
        .written_rows()
        .into_iter()
        .map(|r| String::from_utf8(r.into()).unwrap())
        .collect()
}

pub(crate) fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

/// `n` one-line JSON records tagged with `prefix`.
pub(crate) fn recs(prefix: &str, n: usize) -> Vec<String> {
    (0..n)
        .map(|i| format!("{{\"k\":\"{prefix}-{i}\"}}"))
        .collect()
}

/// Join lines with trailing newlines into object bytes.
pub(crate) fn lines_bytes(lines: &[String]) -> Vec<u8> {
    let mut out = Vec::new();
    for l in lines {
        out.extend_from_slice(l.as_bytes());
        out.push(b'\n');
    }
    out
}

/// The key the source's `file://` store reads `name` under `data` at.
pub(crate) fn key_of(data: &Path, name: &str) -> String {
    data.join(name)
        .to_string_lossy()
        .trim_start_matches('/')
        .to_string()
}

/// The descriptor body for the byte range `[start, end)` of the staged file
/// `name`, pinned to the ETag the `file://` store reports for it.
pub(crate) fn ranged_spec(data: &Path, name: &str, start: u64, end: u64, delimiter: u8) -> Vec<u8> {
    let key = key_of(data, name);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let meta = rt
        .block_on(object_store::local::LocalFileSystem::new().head(&key.as_str().into()))
        .unwrap();
    let etag = meta.e_tag.expect("the file store reports an ETag");
    let range = SplitRange::new(start, end, delimiter);
    let object = spate_object_store::DescriptorObject {
        key: key.clone(),
        size: meta.size,
        etag: Some(etag.clone()),
        last_modified_ms: 1,
    };
    SplitDescriptor::new_with_range(object, range)
        .encode()
        .unwrap()
}

/// Byte offset at which each line of `lines_bytes(lines)` starts.
pub(crate) fn line_starts(lines: &[String]) -> Vec<u64> {
    lines
        .iter()
        .scan(0, |at, line| {
            let start = *at;
            *at += line.len() as u64 + 1;
            Some(start)
        })
        .collect()
}
