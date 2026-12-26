//! The many-thread check's target: one run of the benchmark workload at the
//! thread count `--threads` names, read by the glibc arena probe and
//! `getrusage`.
//!
//! `cargo xtask bench threads` runs this at 8 and at 16 threads and judges
//! the readings (`spate_bench::threads`).
//!
//! # A run
//!
//! The process starts a Kafka broker, creates a topic of 32 partitions and
//! produces the corpus to it, keyed by sensor. It then runs itself again as
//! the measured process, so the producer's threads and allocations stay out
//! of the figures. That process installs
//! [`Probe`](spate_test_support::arena::Probe), runs
//! [`check`](spate_test_support::arena::check), and reads the topic through
//! one pipeline into a sink that counts each batch and drops it. It stops
//! once the sink has the rows the corpus holds, or at the deadline, and
//! prints one reading. When the reading holds every row, the first process
//! then checks that the group committed every partition up to its high
//! watermark.
//!
//! The sink takes one shard a pipeline thread, holds up to 4 batches in
//! flight on each, and seals a batch at 1,048,576 rows or 2 s.
//!
//! # Settings
//!
//! - `SPATE_THREADS_MESSAGES`: messages in the corpus, 100 events each.
//!   Default 200,000.
//! - `SPATE_THREADS_DEADLINE_SECS`: how long the measured run may take.
//!   Default 600.
//! - `SPATE_KAFKA_LANE`: the broker, as for the Kafka suites.
//!
//! # Exit codes
//!
//! 0 with a reading on stdout; `spate_bench::threads::EXIT_PROBE` when the
//! probe refuses the process; `spate_bench::threads::EXIT_DELIVERY` when the
//! broker, the corpus or the run fails, or when a run that wrote every row
//! left a partition uncommitted. A reading with fewer rows than the corpus
//! holds is the driver's to judge.
//!
//! Linux with glibc on a 64-bit target only. Elsewhere it exits
//! `spate_bench::threads::EXIT_PROBE`.

#[cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64"))]
#[global_allocator]
static ALLOC: spate_test_support::arena::Probe = spate_test_support::arena::Probe;

use std::io::Write as _;

fn main() {
    std::process::exit(run());
}

/// Writes `message` to stderr under the target's name.
fn say(message: &str) {
    let _ = writeln!(std::io::stderr().lock(), "arena_threads: {message}");
}

#[cfg(not(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64")))]
fn run() -> i32 {
    say("the probe reads glibc's heap on 64-bit Linux only");
    spate_bench::threads::EXIT_PROBE
}

#[cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64"))]
fn run() -> i32 {
    match rig::Role::from_args(std::env::args().skip(1)) {
        Ok(rig::Role::Corpus { threads }) => rig::corpus_then_measure(threads),
        Ok(rig::Role::Measured(measured)) => rig::measure(&measured),
        Err(e) => {
            say(&e.to_string());
            spate_bench::threads::EXIT_DELIVERY
        }
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64"))]
mod rig {
    use std::collections::BTreeMap;
    use std::io::Write as _;
    use std::process::{Command, Stdio};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use rdkafka::Offset;
    use rdkafka::admin::{NewTopic, TopicReplication};
    use rdkafka::producer::{BaseRecord, Producer as _};
    use spate_avro::{AvroFormat, AvroFormatConfig, AvroSchemaSection};
    use spate_bench::discard::CountWriter;
    use spate_bench::rusage;
    use spate_bench::threads::{EXIT_DELIVERY, EXIT_PROBE, Reading, THREADS_FLAG, delivered};
    use spate_clickhouse::testing::{ClickHouseNativeEncoder, NativeSchema, native_format_encoder};
    use spate_core::clock::{Clock as _, Stopwatch, SystemClock};
    use spate_core::config::PipelineConfig;
    use spate_core::ops::chain;
    use spate_core::pipeline::{ExitState, Pipeline, RuntimeOptions};
    use spate_core::sink::{KeyHashRouter, SinkParts, SinkPoolConfig};
    use spate_kafka::{KafkaSource, KafkaSourceConfig, KafkaStoreConfig};
    use spate_test_support::arena;
    use spate_test_support::sensor::SCHEMA;
    use spate_test_support::{
        KafkaBroker, SingleBroker, committed_offsets, consumer, create_topics, high_watermark,
        producer, send,
    };
    use spate_threads_bench::{
        BatchFam, COLUMNS, PARTITIONS, RowFam, expected_rows, explode, message, partition_of,
        pipeline_yaml, sensor_of, wait_until,
    };

    const TOPIC: &str = "sensor-batches";
    const GROUP: &str = "arena-threads";
    const MESSAGES: u64 = 200_000;
    const DEADLINE: Duration = Duration::from_secs(600);
    /// How long a broker request, the topic's creation and the corpus may take.
    const BROKER_BOUND: Duration = Duration::from_secs(600);

    /// What this process does, from its arguments.
    pub(crate) enum Role {
        /// Start the broker, produce the corpus and run the measured process.
        Corpus { threads: usize },
        /// Read the corpus through the pipeline and print a reading.
        Measured(Measured),
    }

    /// The measured process's arguments.
    pub(crate) struct Measured {
        threads: usize,
        bootstrap: String,
        expected: u64,
    }

    const BOOTSTRAP_FLAG: &str = "--bootstrap";
    const EXPECT_FLAG: &str = "--expect";

    impl Role {
        pub(crate) fn from_args(args: impl Iterator<Item = String>) -> Result<Role, String> {
            let mut flags = BTreeMap::new();
            let mut args = args.peekable();
            while let Some(arg) = args.next() {
                if arg.starts_with("--") && args.peek().is_some_and(|v| !v.starts_with("--")) {
                    flags.insert(arg, args.next().unwrap_or_default());
                }
            }
            let threads = flags
                .get(THREADS_FLAG)
                .ok_or_else(|| format!("no {THREADS_FLAG}"))?
                .parse::<usize>()
                .map_err(|e| format!("{THREADS_FLAG}: {e}"))?;
            match (flags.get(BOOTSTRAP_FLAG), flags.get(EXPECT_FLAG)) {
                (Some(bootstrap), Some(expected)) => Ok(Role::Measured(Measured {
                    threads,
                    bootstrap: bootstrap.clone(),
                    expected: expected
                        .parse()
                        .map_err(|e| format!("{EXPECT_FLAG}: {e}"))?,
                })),
                (None, None) => Ok(Role::Corpus { threads }),
                _ => Err(format!("{BOOTSTRAP_FLAG} and {EXPECT_FLAG} go together")),
            }
        }
    }

    fn env_u64(name: &str, default: u64) -> Result<u64, String> {
        match std::env::var(name) {
            Ok(v) => v.parse().map_err(|e| format!("{name}={v}: {e}")),
            Err(_) => Ok(default),
        }
    }

    /// Starts the broker, produces the corpus, runs the measured process and
    /// passes its reading on.
    pub(crate) fn corpus_then_measure(threads: usize) -> i32 {
        match corpus_and_run(threads) {
            Ok(code) => code,
            Err(e) => {
                super::say(&e.to_string());
                EXIT_DELIVERY
            }
        }
    }

    fn corpus_and_run(threads: usize) -> Result<i32, String> {
        let messages = env_u64("SPATE_THREADS_MESSAGES", MESSAGES)?;
        let broker = SingleBroker::start(KafkaBroker::selected())?;
        let bootstrap = broker.bootstrap();
        create_topics(
            bootstrap,
            &[NewTopic::new(TOPIC, PARTITIONS, TopicReplication::Fixed(1))],
            BROKER_BOUND,
        )?;
        let started = Stopwatch::start(&SystemClock);
        produce(bootstrap, messages)?;
        super::say(&format!(
            "produced {messages} messages in {:.1} s",
            started.elapsed(&SystemClock).as_secs_f64()
        ));
        let expected = expected_rows(messages);
        let exe = std::env::current_exe().map_err(|e| format!("this executable: {e}"))?;
        let output = Command::new(exe)
            .args([THREADS_FLAG, &threads.to_string()])
            .args([BOOTSTRAP_FLAG, bootstrap])
            .args([EXPECT_FLAG, &expected.to_string()])
            .stdin(Stdio::null())
            .stderr(Stdio::inherit())
            .output()
            .map_err(|e| format!("run the measured process: {e}"))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let _ = std::io::stdout().lock().write_all(stdout.as_bytes());
        match output.status.code() {
            Some(0) => {}
            Some(code) => return Ok(code),
            None => return Err(format!("the measured process ended by {}", output.status)),
        }
        // A reading short of its rows is the driver's to judge; the commits
        // matter only for a run that wrote them all.
        if Reading::from_stdout(&stdout).is_ok_and(|reading| delivered(&reading).is_ok()) {
            committed_every_message(bootstrap)?;
        }
        Ok(0)
    }

    fn produce(bootstrap: &str, messages: u64) -> Result<(), String> {
        let producer = producer(bootstrap)?;
        let deadline = SystemClock.now() + BROKER_BOUND;
        for batch_id in 0..messages {
            let payload = message(batch_id);
            let key = sensor_of(batch_id);
            send(
                &producer,
                BaseRecord::<String, Vec<u8>>::to(TOPIC)
                    .partition(partition_of(batch_id))
                    .key(&key)
                    .payload(&payload),
                deadline,
            )?;
        }
        producer
            .flush(deadline.saturating_duration_since(SystemClock.now()))
            .map_err(|e| format!("flush the corpus: {e}"))
    }

    fn committed_every_message(bootstrap: &str) -> Result<(), String> {
        let reader = consumer(bootstrap, &[("group.id", GROUP)])?;
        let committed: Vec<Option<i64>> =
            committed_offsets(&reader, TOPIC, PARTITIONS, BROKER_BOUND)?
                .into_iter()
                .map(|offset| match offset {
                    Offset::Offset(n) => Some(n),
                    _ => None,
                })
                .collect();
        let watermarks = (0..PARTITIONS)
            .map(|p| high_watermark(&reader, TOPIC, p, BROKER_BOUND))
            .collect::<Result<Vec<_>, _>>()?;
        spate_threads_bench::caught_up(&committed, &watermarks)
    }

    /// Runs the pipeline over the corpus and prints one reading.
    pub(crate) fn measure(measured: &Measured) -> i32 {
        if let Err(e) = arena::check() {
            super::say(&e.to_string());
            return EXIT_PROBE;
        }
        match pipeline_run(measured) {
            Ok(reading) => {
                let _ = writeln!(std::io::stdout().lock(), "{}", reading.line());
                0
            }
            Err(e) => {
                super::say(&e.to_string());
                EXIT_DELIVERY
            }
        }
    }

    fn pipeline_run(measured: &Measured) -> Result<Reading, String> {
        let deadline = env_u64("SPATE_THREADS_DEADLINE_SECS", DEADLINE.as_secs())?;
        let config = PipelineConfig::from_str(&pipeline_yaml(GROUP, measured.threads))
            .map_err(|e| format!("the configuration: {e}"))?;
        let pipeline = Pipeline::from_config(config).map_err(|e| format!("the pipeline: {e}"))?;
        let decode = AvroFormat::new(
            AvroFormatConfig::raw(AvroSchemaSection::inline(SCHEMA)),
            None,
            &pipeline.io_handle(),
        )
        .and_then(|format| format.datum_deserializer::<BatchFam>())
        .map_err(|e| format!("the decoder: {e}"))?;
        let schema =
            NativeSchema::from_columns(COLUMNS).map_err(|e| format!("the columns: {e}"))?;
        let writer = CountWriter::new();
        let written = writer.written();
        let mut pool = SinkPoolConfig::default();
        pool.batch.linger = Duration::from_secs(2);
        pool.batch.max_rows = 1_048_576;
        pool.inflight.max_per_shard = 4;
        let sink = SinkParts::new("discard", writer, vec![vec![()]; measured.threads], pool);
        let mut source = KafkaSourceConfig::new(TOPIC, GROUP);
        source.commit_interval = Duration::from_secs(1);
        source.rdkafka = BTreeMap::from([("auto.offset.reset".to_owned(), "earliest".to_owned())]);
        let source = KafkaSource::new(source, KafkaStoreConfig::new(&measured.bootstrap))
            .map_err(|e| format!("the source: {e}"))?;
        let runtime = pipeline
            .sink(sink)
            .map_err(|e| format!("the sink: {e}"))?
            .chains(move |ctx| {
                let chunk = ctx.chunk();
                chain::<BatchFam, _>(decode.clone(), &ctx.pipeline, "main")
                    .flat_map::<RowFam, _>(explode)
                    .sink(
                        native_format_encoder(ClickHouseNativeEncoder::<RowFam>::new(Arc::clone(
                            &schema,
                        ))),
                        KeyHashRouter,
                        chunk,
                        ctx.queues,
                        ctx.budget,
                    )
                    .build()
            })
            .with_options(RuntimeOptions {
                handle_signals: false,
                ..RuntimeOptions::default()
            })
            .into_runtime(source)
            .map_err(|e| format!("the runtime: {e}"))?;
        let stop = runtime.shutdown_handle();
        let ended = AtomicBool::new(false);
        let system_before = rusage::system_ns().ok_or("getrusage failed")?;
        let switches_before = rusage::voluntary_switches().ok_or("getrusage failed")?;
        let before = arena::snapshot();
        let report = std::thread::scope(|scope| {
            scope.spawn(|| {
                wait_until(
                    || written.rows() >= measured.expected || ended.load(Ordering::Relaxed),
                    Duration::from_secs(deadline),
                    Duration::from_millis(50),
                );
                stop.trigger();
            });
            let report = runtime.run();
            ended.store(true, Ordering::Relaxed);
            report
        });
        let counts = arena::snapshot().since(before);
        let report = report.map_err(|e| format!("the run did not start: {e}"))?;
        if let ExitState::Failed(e) = &report.state {
            return Err(format!("the run failed: {e}"));
        }
        Ok(Reading {
            threads: measured.threads,
            rows: written.rows(),
            expected_rows: measured.expected,
            system_ns: rusage::system_ns()
                .ok_or("getrusage failed")?
                .saturating_sub(system_before),
            voluntary_switches: rusage::voluntary_switches()
                .ok_or("getrusage failed")?
                .saturating_sub(switches_before),
            reallocs: counts.reallocs,
            foreign_reallocs: counts.foreign_reallocs,
            large_frees: counts.large_frees,
            foreign_large_frees: counts.foreign_large_frees,
        })
    }
}
