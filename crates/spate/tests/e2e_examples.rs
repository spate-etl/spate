//! The container tier of the example suite: every example that needs
//! infrastructure, driven as the shipped binary against real servers.
//!
//! The infrastructure-free examples carry `[[example]] test = true` and run on
//! every pull request. The ones whose stanza carries no `test = true` cannot:
//! they need a broker or a table, and most of them run
//! until SIGTERM. This binary runs those, one test per infrastructure
//! shape, each booting its containers once and then spawning the real example
//! binaries against them.
//!
//! What every test here holds:
//!
//! - **The shipped YAML runs unmodified.** Every endpoint in those files is an
//!   `${VAR:-default}`, so an example is pointed at a container by setting
//!   environment variables; the admin listen address is the only rewrite.
//! - **An example with no stop condition is stopped by `SIGTERM`**: wait until
//!   the expected output has landed, signal, and require exit status 0 within
//!   the drain deadline.
//! - **Exit status is never the whole assertion.** Every example is asserted on
//!   what it produced, and every example stopped by `SIGTERM` whose source
//!   keeps a watermark is additionally asserted on the watermark its drain
//!   committed. Exit status 0 does not imply one on a signal-initiated
//!   shutdown; see `Example::terminate`.
//!
//! These are `#[ignore]`d and excluded from `[profile.docker]`'s default
//! filter:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate --all-features --locked \
//!   --run-ignored ignored-only -E 'binary(e2e_examples)' --ignore-default-filter \
//!   --test-threads 1
//! ```

#[path = "e2e_support/mod.rs"]
mod support;

use apache_avro::Schema;
use apache_avro::types::Value;
use rdkafka::producer::{BaseRecord, Producer};
use spate_test::{HANG, metric_sum, wait_for_value};
use spate_test_support::{
    ACCESS_KEY, ElasticMq, REGION, S3Store, SECRET_KEY, avro_datum, from_start, producer,
    reported_executable, send, topic_partitions_once,
};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};
use support::{CH_PASSWORD, Harness, committed_total, http_get};

/// How long an example may take to reach its expected output before the test
/// gives up. Sized for a cold start against a freshly booted broker, where
/// metadata refreshes dominate the wait rather than the records themselves.
const OUTPUT_DEADLINE: Duration = Duration::from_secs(180);

/// How long a drain may take after `SIGTERM`. The shipped configs set
/// `drain_timeout: 25s`, and the runtime abandons loudly past it.
const DRAIN_DEADLINE: Duration = Duration::from_secs(90);

/// Registry id the flagship example's payloads are framed under. The harness
/// stub already serves its own `Event` schema; `OrderPlaced` gets one of its
/// own.
const ORDER_SCHEMA_ID: u32 = 77;

const ORDER_SCHEMA: &str = r#"{"type":"record","name":"OrderPlaced","namespace":"spate.datagen","fields":[
    {"name":"order_id","type":"long"},
    {"name":"customer_id","type":"int"},
    {"name":"region","type":"string"},
    {"name":"placed_at","type":{"type":"long","logicalType":"timestamp-millis"}},
    {"name":"lines","type":{"type":"array","items":
      {"type":"record","name":"OrderLine","fields":[
        {"name":"sku","type":"string"},
        {"name":"qty","type":"int"},
        {"name":"unit_cents","type":"int"}]}}}]}"#;

/// Writer schema of `kafka_avro_flatmap_clickhouse.yaml`, restated here. It
/// must stay identical to that file's `inline:` schema, or the example's
/// decoder cannot read what this test produces. It is the same `order_placed`
/// record [`ORDER_SCHEMA`] carries, in a second framing.
const PLACED_SCHEMA: &str = r#"{"type":"record","name":"OrderPlaced","namespace":"spate.datagen","fields":[
    {"name":"order_id","type":"long"},
    {"name":"customer_id","type":"int"},
    {"name":"region","type":"string"},
    {"name":"placed_at","type":{"type":"long","logicalType":"timestamp-millis"}},
    {"name":"lines","type":{"type":"array","items":
      {"type":"record","name":"OrderLine","fields":[
        {"name":"sku","type":"string"},
        {"name":"qty","type":"int"},
        {"name":"unit_cents","type":"int"}]}}}]}"#;

/// Writer schema of `multi_table_split.yaml`: the storefront event union,
/// taken from the crate that defines it rather than restated. The example
/// selects its enum variant by the union's **branch index**, so the branch
/// order is a contract, and borrowing the constant keeps this test from
/// silently disagreeing with it.
const EVENT_UNION_SCHEMA: &str = spate_datagen::EVENT_SCHEMA_JSON;

// ── Locating and running an example ────────────────────────────────────────

/// Path to a built example binary, from cargo's build report.
///
/// Cargo keeps its build directory's layout internal, so the path cannot be
/// derived from where this test binary sits. The build uses the documented
/// command's features and profile, which makes it a no-op after that command.
/// `env!("CARGO")` is the cargo that built this test, so the build runs on the
/// same toolchain. The lock is not held across the build, so a failed build
/// does not poison it.
fn example_bin(name: &str) -> PathBuf {
    static BUILT: Mutex<BTreeMap<String, PathBuf>> = Mutex::new(BTreeMap::new());
    let cached = BUILT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(name)
        .cloned();
    if let Some(bin) = cached {
        return bin;
    }
    let mut cmd = Command::new(env!("CARGO"));
    cmd.args(["build", "-p", "spate", "--example", name])
        .args([
            "--all-features",
            "--profile",
            "test",
            "--locked",
            "--offline",
        ])
        .arg("--message-format=json-render-diagnostics")
        .current_dir(env!("CARGO_MANIFEST_DIR"));
    // The test runner sets these for this crate. Cargo reruns a build script
    // that watches one, as `ring`'s does, when the nested build inherits it.
    for (key, _) in std::env::vars_os() {
        let key = key.to_string_lossy();
        if key.starts_with("CARGO_PKG_") || key.starts_with("CARGO_MANIFEST_") {
            cmd.env_remove(&*key);
        }
    }
    let out = cmd
        .output()
        .unwrap_or_else(|e| panic!("run cargo build --example {name}: {e}"));
    assert!(
        out.status.success(),
        "cargo build --example {name} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let bin = reported_executable(&String::from_utf8_lossy(&out.stdout), "example", name)
        .unwrap_or_else(|| panic!("cargo built no executable for example `{name}`"));
    BUILT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(name.to_owned(), bin.clone());
    bin
}

/// A rendered config and the admin address it names.
struct Rendered {
    path: PathBuf,
    /// `None` where the file asks for no server, as `clickhouse_aggregating_mv`
    /// does with `listen: none`.
    admin: Option<SocketAddr>,
}

/// Take a free loopback port from the kernel and give it straight back, so a
/// rendered config can name it as a literal.
///
/// Nothing holds the port between here and the example's own bind. A lost race
/// fails as `BuildError::AdminBind` naming the address, which is louder than a
/// fixed port shared across concurrent runs.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind an ephemeral port")
        .local_addr()
        .expect("local_addr")
        .port()
}

/// Copy an example's shipped YAML into `CARGO_TARGET_TMPDIR`, rebinding the
/// admin server to a free loopback port.
///
/// The listen address is the only edit. Endpoints are left alone: they
/// interpolate from the environment. Every shipped file states `admin.listen`
/// as a literal, and the ones naming a port all name the same `0.0.0.0:9090`,
/// so concurrent runs would contend for one host port. A file asking for no
/// server needs no rebinding and gets none.
///
/// The port comes from [`free_port`] rather than staying `0`, so a caller can
/// scrape the example's `/metrics` at the returned address.
fn render_config(name: &str) -> Rendered {
    // Build the example now, before a port is taken and released: the build
    // would otherwise sit between the release and the example's own bind.
    example_bin(name);
    let src = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join(format!("{name}.yaml"));
    let shipped =
        std::fs::read_to_string(&src).unwrap_or_else(|e| panic!("read {}: {e}", src.display()));
    let admin = shipped
        .contains("0.0.0.0:9090")
        .then(|| SocketAddr::from(([127, 0, 0, 1], free_port())));
    let rendered = match admin {
        Some(addr) => shipped.replace("0.0.0.0:9090", &addr.to_string()),
        None => shipped,
    };
    // Assert the section exists before asserting what it says: matching only a
    // loopback literal would pass a file that declares no `admin:` at all and
    // then takes the shared default from somewhere else in the document.
    assert!(
        rendered.contains("admin:"),
        "{name}.yaml: declares no `admin:` section, so it would take the default port"
    );
    // Match the whole default address, not the port alone: an ephemeral port
    // can itself contain `9090`.
    assert!(
        match admin {
            Some(addr) => rendered.contains(&addr.to_string()),
            None => rendered.contains("listen: none"),
        } && !rendered.contains("0.0.0.0:9090"),
        "{name}.yaml: could not rebind the admin server off the shared default port"
    );
    let dst = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}.yaml"));
    std::fs::write(&dst, rendered).expect("write rendered config");
    Rendered { path: dst, admin }
}

/// One example under test: the child process plus where its output went.
struct Example {
    name: &'static str,
    child: Child,
    log: PathBuf,
}

/// Spawn an example with `SPATE_CONFIG` pointing at its rendered config and
/// `env` carrying the container endpoints. Output is redirected to a file
/// rather than piped: these binaries log continuously, and an unread pipe
/// buffer fills and blocks the example under test.
///
/// `log_name` names the capture file, so one example driven twice in a test
/// keeps both runs.
fn spawn_as(
    name: &'static str,
    log_name: &str,
    config: Option<&Path>,
    env: &[(&str, String)],
) -> Example {
    let log = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{log_name}.log"));
    let out = std::fs::File::create(&log).expect("create example log");
    let errs = out.try_clone().expect("clone example log handle");
    let mut cmd = Command::new(example_bin(name));
    if let Some(config) = config {
        cmd.env("SPATE_CONFIG", config);
    }
    for (key, value) in env {
        cmd.env(key, value);
    }
    let child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(errs))
        .spawn()
        .unwrap_or_else(|e| panic!("spawn example `{name}`: {e}"));
    Example { name, child, log }
}

/// Spawn an example, capturing its output under its own name.
fn spawn(name: &'static str, config: Option<&Path>, env: &[(&str, String)]) -> Example {
    spawn_as(name, name, config, env)
}

/// Kill any example still running when its handle goes away. `Child` does not
/// reap on drop, so without this a panicking assertion leaves the example
/// alive after testcontainers has removed the servers under it.
impl Drop for Example {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Example {
    /// The example's captured stdout and stderr so far.
    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Read until `done` holds for the value `read` returns, and return it,
    /// failing early (and printing the log) if the example exits first. A hang
    /// prints the last value read.
    fn wait_for<T: std::fmt::Debug>(
        &mut self,
        what: &str,
        mut read: impl FnMut() -> T,
        done: impl Fn(&T) -> bool,
    ) -> T {
        let deadline = Instant::now() + OUTPUT_DEADLINE;
        loop {
            let value = read();
            if done(&value) {
                return value;
            }
            if let Some(status) = self.child.try_wait().expect("try_wait") {
                panic!(
                    "{}: exited {status} before {what}\n--- last read ---\n{value:#?}\n--- log \
                     ---\n{}",
                    self.name,
                    self.log()
                );
            }
            assert!(
                Instant::now() < deadline,
                "{}: timed out waiting for {what}\n--- last read ---\n{value:#?}\n--- log ---\n{}",
                self.name,
                self.log()
            );
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    /// Wait for an example that stops on its own, and require a clean exit.
    fn wait_exit(mut self, within: Duration) -> String {
        self.reap("exit", within)
    }

    /// Stop an example the way production does, with `SIGTERM` and then a
    /// drain, and require a clean exit within [`DRAIN_DEADLINE`].
    ///
    /// Exit status 0 is `ExitState::Completed`: the drain ran without a fatal
    /// error. It does not on its own say the tail was acknowledged. The
    /// unacknowledged-tail backstop fires only for a bounded source's drained
    /// exit, and a signal-initiated drain that abandons batches at
    /// `drain_timeout` still exits 0. Callers assert what landed, and where a
    /// source keeps a watermark, what the drain committed.
    fn terminate(mut self) -> String {
        let pid = self.child.id().to_string();
        let killed = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("run kill");
        assert!(killed.success(), "{}: SIGTERM to {pid} failed", self.name);
        self.reap("drain after SIGTERM", DRAIN_DEADLINE)
    }

    fn reap(&mut self, what: &str, within: Duration) -> String {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.child.try_wait().expect("try_wait") {
                let log = self.log();
                assert!(
                    status.success(),
                    "{}: {what} exited {status}\n--- log ---\n{log}",
                    self.name
                );
                return log;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!(
                    "{}: {what} did not finish within {within:?}\n--- log ---\n{}",
                    self.name,
                    self.log()
                );
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }
}

// ── Fixtures ───────────────────────────────────────────────────────────────

/// Run a DDL statement against the harness's ClickHouse.
fn ddl(h: &Harness, sql: &str) {
    h.rt.block_on(h.ch_client().query(sql).execute())
        .unwrap_or_else(|e| panic!("DDL failed: {e}\n{sql}"));
}

/// The endpoint environment every ClickHouse-bound example reads. The shipped
/// configs default `CLICKHOUSE_PASSWORD` to empty; the harness image sets one.
fn ch_env(h: &Harness) -> Vec<(&'static str, String)> {
    vec![
        ("KAFKA_BROKERS", h.brokers.clone()),
        ("SCHEMA_REGISTRY_URL", h.registry_url.clone()),
        ("CLICKHOUSE_URL", h.ch_url.clone()),
        ("CLICKHOUSE_PASSWORD", CH_PASSWORD.to_string()),
    ]
}

/// Produce keyed payloads to `topic`, letting the client's default partitioner
/// place them, so an example that routes on the key sees the placement a
/// real producer would give it.
fn produce_raw(brokers: &str, topic: &str, payloads: &[(Vec<u8>, Vec<u8>)]) {
    let producer = producer(brokers).unwrap_or_else(|e| panic!("{e}"));
    let deadline = Instant::now() + spate_test::HANG;
    for (key, payload) in payloads {
        let record = BaseRecord::to(topic).payload(payload).key(key);
        send(&producer, record, deadline).unwrap_or_else(|e| panic!("{e}"));
    }
    producer.flush(Duration::from_secs(30)).expect("flush");
}

fn encode(schema: &Schema, fields: Vec<(&str, Value)>) -> Vec<u8> {
    let record = Value::Record(
        fields
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    );
    avro_datum(schema, record)
}

/// Records on `topic`, summed over its partitions' high marks, read again
/// within [`HANG`].
///
/// Read from the broker's watermarks rather than by consuming: the answer is
/// exact and immediate, an empty topic answers `0` without waiting out a quiet
/// period, and there is no consumer group whose initial rebalance delay could
/// be mistaken for an exhausted topic. A topic this suite creates has no
/// record deleted, so its low mark is 0.
fn topic_count(brokers: &str, topic: &str) -> usize {
    wait_for_value(
        HANG,
        &format!("the records on {topic}"),
        || topic_count_once(brokers, topic),
        Result::is_ok,
    )
    .expect("the wait ends on a read")
}

/// [`topic_count`] as one metadata read and one read per partition, for a
/// caller whose own wait reads again. A topic no listing names holds 0.
fn topic_count_once(brokers: &str, topic: &str) -> Result<usize, String> {
    let probe = support::probe_consumer(brokers, &format!("probe-{}", std::process::id()));
    let partitions = topic_partitions_once(&probe, topic)?.unwrap_or(0);
    let ends = support::ends_once(
        &probe,
        topic,
        i32::try_from(partitions).expect("partition count"),
    )?;
    Ok(ends
        .into_iter()
        .map(|end| usize::try_from(end).expect("record count"))
        .sum())
}

// ── Kafka + schema registry + ClickHouse ───────────────────────────────────

/// The three examples that read Kafka and write ClickHouse.
/// One container set drives all three; they use disjoint topics and tables.
#[test]
#[ignore = "requires Docker"]
fn kafka_to_clickhouse_examples_deliver_and_drain() {
    let h = Harness::start();
    let env = ch_env(&h);

    // ── kafka_avro_to_clickhouse: Confluent Avro → RowBinary ───────────────
    h.register_schema(ORDER_SCHEMA_ID, ORDER_SCHEMA);
    let order_schema = Schema::parse_str(ORDER_SCHEMA).expect("order schema");
    ddl(
        &h,
        "CREATE TABLE orders (\
             order_id UInt64, customer_id UInt32, region LowCardinality(String), \
             placed_at DateTime64(3), total_cents UInt64) \
         ENGINE = MergeTree ORDER BY order_id \
         SETTINGS non_replicated_deduplication_window = 100",
    );
    h.create_topic("orders", 2);
    let orders: i64 = 500;
    // Ten orders carrying no lines. There is nothing for the example's
    // `try_map` to total, so `ErrorPolicy::Skip` drops each one. They are
    // produced, and the row count below says they never landed.
    //
    // They are produced **first**, and that ordering matters: a skipped
    // record puts no row in the table, so nothing observable would show the
    // tail had been consumed before the drain. Producing them first
    // puts each one at a lower offset than every lined order on whichever
    // partition it lands, so the wait below covers them by construction.
    let unlined: i64 = 10;
    let order_line = |sku: &str, qty: i32, unit_cents: i32| {
        Value::Record(vec![
            ("sku".into(), Value::String(sku.to_string())),
            ("qty".into(), Value::Int(qty)),
            ("unit_cents".into(), Value::Int(unit_cents)),
        ])
    };
    let payloads: Vec<(Vec<u8>, Vec<u8>)> = (0..orders + unlined)
        .map(|i| {
            let lines = if i < unlined {
                vec![]
            } else {
                vec![
                    order_line("KBD-01", 2, 7_900),
                    order_line("MSE-01", 1, 3_500),
                ]
            };
            let datum = encode(
                &order_schema,
                vec![
                    ("order_id", Value::Long(i)),
                    (
                        "customer_id",
                        Value::Int(i32::try_from(i % 1024).expect("customer")),
                    ),
                    ("region", Value::String("eu-west".into())),
                    ("placed_at", Value::Long(1_700_000_000_000 + i)),
                    ("lines", Value::Array(lines)),
                ],
            );
            // The order id is the key, as the generator sets it: a payment and
            // a refund carry only that, so it is what colocates an order's
            // events on a shard.
            (
                i.to_string().into_bytes(),
                spate_test::confluent_frame(ORDER_SCHEMA_ID, &datum),
            )
        })
        .collect();
    produce_raw(&h.brokers, "orders", &payloads);

    let config = render_config("kafka_avro_to_clickhouse");
    let mut example = spawn("kafka_avro_to_clickhouse", Some(&config.path), &env);
    let want = u64::try_from(orders).expect("orders");
    example
        .wait_for(
            "every order row",
            || h.count_once("orders"),
            |read| read.as_ref().is_ok_and(|&rows| rows >= want),
        )
        .expect("the wait ends on a read");
    example.terminate();
    // `uniqExact` holds the at-least-once claim (INV-1), that every lined
    // order landed and nothing was invented, and is by construction blind to
    // a replayed duplicate, which inflates `count`. It also says the ten
    // line-less orders were skipped rather than landed with a zero total.
    assert_eq!(
        h.scalar("SELECT uniqExact(order_id) FROM orders"),
        u64::try_from(orders).expect("orders"),
        "every lined order landed, and no line-less one did"
    );
    // The `try_map` totaled the lines: 2 x 7900 + 1 x 3500.
    assert_eq!(
        h.scalar("SELECT uniqExact(total_cents) FROM orders"),
        1,
        "every row carries the same total, summed from its lines"
    );
    assert_eq!(
        h.scalar("SELECT any(total_cents) FROM orders"),
        19_300,
        "the total is the sum of qty x unit_cents over the order's lines"
    );
    // What the drain committed, which exit status 0 does not imply on a
    // signal-initiated shutdown: the group's watermark covers every record
    // produced, the skipped ones included, so nothing was left for a restart
    // to replay. The wait above makes this reachable: every lined order
    // landing means every partition was consumed past the line-less ones
    // ahead of them.
    let committed = committed_total(&h.committed("orders", "orders-etl", 2));
    assert_eq!(
        committed,
        orders + unlined,
        "the drain committed a watermark covering every order"
    );

    // ── kafka_avro_flatmap_clickhouse: raw Avro → flat_map → Native ────────
    let placed_schema = Schema::parse_str(PLACED_SCHEMA).expect("placed schema");
    ddl(
        &h,
        // The deduplication window is what makes an exact row count assertable
        // under at-least-once (INV-1): the sink stamps a token per batch, so a
        // replayed batch is dropped by the server instead of doubling the table.
        "CREATE TABLE order_lines (\
             order_id UInt64, placed_at DateTime64(3), \
             sku LowCardinality(String), qty UInt32, unit_cents UInt32) \
         ENGINE = MergeTree ORDER BY (order_id, sku) \
         SETTINGS non_replicated_deduplication_window = 100",
    );
    // The table the example's `distributed:` block places by, over the
    // harness's one-shard cluster.
    ddl(
        &h,
        "CREATE TABLE order_lines_dist AS order_lines \
         ENGINE = Distributed('storefront', '', 'order_lines', xxHash64(order_id))",
    );
    h.create_topic("order-placed", 2);
    let placed: i64 = 100;
    let per_order: i64 = 5;
    let payloads: Vec<(Vec<u8>, Vec<u8>)> = (0..placed)
        .map(|i| {
            let lines: Vec<Value> = (0..per_order)
                .map(|l| {
                    Value::Record(vec![
                        ("sku".into(), Value::String(format!("KBD-{l:02}"))),
                        // Every line orders at least one unit, so the
                        // example's `qty > 0` filter drops none of them and
                        // the row count below is exact.
                        ("qty".into(), Value::Int(i32::try_from(l).expect("qty") + 1)),
                        ("unit_cents".into(), Value::Int(7_900)),
                    ])
                })
                .collect();
            let datum = encode(
                &placed_schema,
                vec![
                    ("order_id", Value::Long(i)),
                    (
                        "customer_id",
                        Value::Int(i32::try_from(i % 1024).expect("customer")),
                    ),
                    ("region", Value::String("eu-west".into())),
                    ("placed_at", Value::Long(1_700_000_000_000 + i)),
                    ("lines", Value::Array(lines)),
                ],
            );
            (i.to_string().into_bytes(), datum)
        })
        .collect();
    produce_raw(&h.brokers, "order-placed", &payloads);

    let rows = u64::try_from(placed * per_order).expect("line rows");
    let config = render_config("kafka_avro_flatmap_clickhouse");
    let mut example = spawn("kafka_avro_flatmap_clickhouse", Some(&config.path), &env);
    example
        .wait_for(
            "every exploded order line",
            || h.count_once("order_lines"),
            |read| read.as_ref().is_ok_and(|&lines| lines >= rows),
        )
        .expect("the wait ends on a read");
    example.terminate();
    // `flat_map` exploded each order into exactly its `per_order` lines. An
    // under-count would have hung the wait above; an over-count lands here.
    assert_eq!(
        h.count("order_lines"),
        rows,
        "each order exploded into its lines and no more"
    );
    // Every line kept its parent's order id, which is what the router shards
    // on. A distinct-id count alone would not say that, since 500 rows over
    // 100 ids holds however the ids were assigned. The producer sets
    // `placed_at = 1_700_000_000_000 + order_id`, so the pairing is checkable:
    // a line carrying another order's id breaks the identity.
    assert_eq!(
        h.scalar(
            "SELECT count() FROM order_lines \
             WHERE toUnixTimestamp64Milli(placed_at) - 1700000000000 != order_id"
        ),
        0,
        "every line carries the order id of the order it was exploded from"
    );
    assert_eq!(
        h.scalar("SELECT uniqExact(order_id) FROM order_lines"),
        u64::try_from(placed).expect("placed"),
        "the lines cover every order, one group each"
    );
    let committed = committed_total(&h.committed("order-placed", "order-lines-etl", 2));
    assert_eq!(
        committed, placed,
        "the drain committed a watermark covering every order"
    );

    // ── multi_table_split: one stream, two tables ──────────────────────────
    let event_schema = Schema::parse_str(EVENT_UNION_SCHEMA).expect("event schema");
    for (table, last) in [
        ("payments", ""),
        ("refunds", ", reason LowCardinality(String)"),
    ] {
        ddl(
            &h,
            &format!(
                // Deduplication window: see the `order_lines` DDL above.
                "CREATE TABLE {table} (\
                     order_id UInt64, amount_cents UInt64{last}) \
                 ENGINE = MergeTree ORDER BY order_id \
                 SETTINGS non_replicated_deduplication_window = 100"
            ),
        );
    }
    h.create_topic("storefront-events", 2);
    let settled: i64 = 100;
    // One event of each kind per order. The placed order matches no branch and
    // must follow the `unmatched` policy; the branch index is positional, so
    // these must be encoded against the union in its declared order.
    let payloads: Vec<(Vec<u8>, Vec<u8>)> = (0..settled)
        .flat_map(|i| {
            let placed = Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("order_id".into(), Value::Long(i)),
                    (
                        "customer_id".into(),
                        Value::Int(i32::try_from(i % 1024).expect("customer")),
                    ),
                    ("region".into(), Value::String("eu-west".into())),
                    ("placed_at".into(), Value::Long(1_700_000_000_000 + i)),
                    ("lines".into(), Value::Array(vec![])),
                ])),
            );
            let payment = Value::Union(
                1,
                Box::new(Value::Record(vec![
                    ("order_id".into(), Value::Long(i)),
                    ("amount_cents".into(), Value::Long(19_300)),
                ])),
            );
            let refund = Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("order_id".into(), Value::Long(i)),
                    ("amount_cents".into(), Value::Long(4_825)),
                    ("reason".into(), Value::String("damaged".into())),
                ])),
            );
            [placed, payment, refund].map(|value| {
                let datum = avro_datum(&event_schema, value);
                (i.to_string().into_bytes(), datum)
            })
        })
        .collect();
    produce_raw(&h.brokers, "storefront-events", &payloads);

    let per_table = u64::try_from(settled).expect("settled rows");
    let config = render_config("multi_table_split");
    let mut example = spawn("multi_table_split", Some(&config.path), &env);
    example
        .wait_for(
            "both split branches",
            || Ok::<_, String>((h.count_once("payments")?, h.count_once("refunds")?)),
            |read| {
                read.as_ref()
                    .is_ok_and(|&(payments, refunds)| payments >= per_table && refunds >= per_table)
            },
        )
        .expect("the wait ends on a read");
    // INV-7's second half: an unroutable record is dropped and counted. Scraped
    // before SIGTERM, while the admin server is still up. A floor rather than an
    // equality, because at-least-once means a replayed record is dropped again.
    let admin = config.admin.expect("the example names an admin address");
    example.wait_for(
        "the unrouted drops to be counted",
        || {
            let (status, body) = http_get(admin, "/metrics");
            status == 200
                && metric_sum(
                    &body,
                    "spate_operator_records_dropped_total",
                    &[("reason", "unrouted")],
                )
                .unwrap_or(0.0)
                    >= per_table as f64
        },
        |counted| *counted,
    );
    let log = example.terminate();
    // The placed orders must reach the split and be dropped there as
    // `unrouted` rather than fail to decode and be dropped a stage earlier.
    // Both leave the tables identical and both commit their offsets, so the
    // tables cannot tell them apart and the log does.
    assert!(
        !log.contains("payload skipped by deserializer error policy"),
        "a record was dropped by the deserializer, so the unmatched policy is \
         not what this test exercised\n--- log ---\n{log}"
    );
    // One event of each kind per order, so an equality here fails if the
    // placed orders, which match no branch and follow the `unmatched` policy,
    // had reached either table.
    assert_eq!(
        h.count("payments"),
        per_table,
        "the payments branch took the captured payments and nothing else"
    );
    assert_eq!(
        h.count("refunds"),
        per_table,
        "the refunds branch took the issued refunds and nothing else"
    );
    // The variant's payload is the row, and Native maps it positionally, so
    // the values are checked as well as the counts. A column swap or a
    // mis-selected branch keeps both counts at 100 and fails here.
    assert_eq!(
        h.scalar("SELECT count() FROM payments WHERE amount_cents = 19300"),
        per_table,
        "every payment landed with the amount it captured"
    );
    assert_eq!(
        h.scalar("SELECT uniqExact(order_id) FROM payments"),
        per_table,
        "each payment kept its own order id rather than a constant"
    );
    assert_eq!(
        h.scalar("SELECT count() FROM refunds WHERE reason = 'damaged' AND amount_cents = 4825"),
        per_table,
        "every refund landed with the reason and amount it was issued for"
    );
    // Both branches clone the source batch's ack, so the watermark advances
    // only once every table a batch's events landed in has written.
    let committed = committed_total(&h.committed("storefront-events", "storefront-split-etl", 2));
    assert_eq!(
        committed,
        settled * 3,
        "the drain committed a watermark covering every event"
    );
}

// ── Kafka only ─────────────────────────────────────────────────────────────

/// `kafka_to_kafka_split`: one region-prefixed stream fanned out to a topic
/// per region group, with an unroutable region exercising the `unmatched`
/// policy.
#[test]
#[ignore = "requires Docker"]
fn kafka_to_kafka_split_example_fans_out_and_drains() {
    // The shared harness boots ClickHouse too; this example does not use it.
    let h = Harness::start();
    for topic in ["orders", "orders-eu", "orders-us"] {
        h.create_topic(topic, 2);
    }
    let per_region: usize = 100;
    let mut payloads = Vec::new();
    // Two sub-regions per destination, so the example's prefix match is what
    // routes them rather than an exact region compare. `apac` belongs to
    // neither and must follow the `unmatched` policy.
    //
    // Order ids are disjoint across regions, as the domain has them: an order
    // is placed from one region, so reusing an id across five would be a
    // stream no generator produces. The key is the id, so this is also what
    // makes the produce key mean something: records sharing a key share a
    // partition, and here nothing shares one by accident.
    let regions = ["eu-west", "eu-north", "us-east", "us-west", "apac"];
    for i in 0..per_region {
        for (r, region) in regions.iter().enumerate() {
            let order_id = 1000 + i * regions.len() + r;
            payloads.push((
                format!("k{order_id}").into_bytes(),
                format!("{region}:{order_id}:order_placed").into_bytes(),
            ));
        }
    }
    produce_raw(&h.brokers, "orders", &payloads);

    let config = render_config("kafka_to_kafka_split");
    let env = vec![("KAFKA_BROKERS", h.brokers.clone())];
    let mut example = spawn("kafka_to_kafka_split", Some(&config.path), &env);
    // Two sub-regions land on each destination topic.
    let per_topic = per_region * 2;
    example
        .wait_for(
            "both region topics",
            || {
                Ok::<_, String>((
                    topic_count_once(&h.brokers, "orders-eu")?,
                    topic_count_once(&h.brokers, "orders-us")?,
                ))
            },
            |read| {
                read.as_ref()
                    .is_ok_and(|&(eu, us)| eu >= per_topic && us >= per_topic)
            },
        )
        .expect("the wait ends on a read");
    // INV-7's second half: an unroutable record is dropped and counted. Scraped
    // before SIGTERM, while the admin server is still up. A floor rather than an
    // equality, because at-least-once means a replayed record is dropped again.
    let admin = config.admin.expect("the example names an admin address");
    example.wait_for(
        "the unrouted drops to be counted",
        || {
            let (status, body) = http_get(admin, "/metrics");
            status == 200
                && metric_sum(
                    &body,
                    "spate_operator_records_dropped_total",
                    &[("reason", "unrouted")],
                )
                .unwrap_or(0.0)
                    >= per_region as f64
        },
        |counted| *counted,
    );
    example.terminate();
    // Equal fifths were produced, one fifth of them unroutable. Both
    // equalities fail if the `apac` records, which match no branch and follow
    // the `unmatched` policy, had reached either destination topic. An
    // under-count is caught earlier: the wait above never reaches `per_topic`
    // and times out, so a prefix match that took only one sub-region per side
    // fails there rather than here.
    assert_eq!(
        topic_count(&h.brokers, "orders-eu"),
        per_topic,
        "the eu topic holds both eu sub-regions and nothing else"
    );
    assert_eq!(
        topic_count(&h.brokers, "orders-us"),
        per_topic,
        "the us topic holds both us sub-regions and nothing else"
    );
    // Delivery reports for every derived record are what let the watermark
    // advance, so a committed offset per source record is the drain's receipt.
    let committed = committed_total(&h.committed("orders", "orders-split-etl", 2));
    assert_eq!(
        committed,
        i64::try_from(payloads.len()).expect("produced"),
        "the drain committed a watermark covering every source record"
    );
}

/// A payment as `csv_to_kafka` reads it from JSON and writes it as CSV.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
struct Payment {
    id: u64,
    account: String,
    amount_cents: i64,
    currency: String,
    note: Option<String>,
}

/// The first `n` payloads on `topic`, read from the start of each of its
/// `partitions` within [`HANG`].
fn topic_payloads(brokers: &str, topic: &str, partitions: i32, n: usize) -> Vec<Vec<u8>> {
    use rdkafka::consumer::Consumer as _;
    use rdkafka::message::Message as _;
    let all: Vec<i32> = (0..partitions).collect();
    // librdkafka refuses an assignment from a consumer with no group, though
    // nothing here joins or commits to it.
    let group = format!("read-{topic}-{}", std::process::id());
    let settings = [
        ("group.id", group.as_str()),
        ("enable.auto.commit", "false"),
    ];
    let reader = from_start(brokers, topic, &all, &settings).unwrap_or_else(|e| panic!("{e}"));
    let deadline = Instant::now() + HANG;
    let mut out = Vec::new();
    while out.len() < n {
        assert!(
            Instant::now() < deadline,
            "read {} of {n} messages on {topic}",
            out.len()
        );
        match reader.poll(Duration::from_millis(200)) {
            Some(Ok(message)) => out.push(message.payload().unwrap_or_default().to_vec()),
            Some(Err(e)) => panic!("read {topic}: {e}"),
            None => {}
        }
    }
    reader.unassign().expect("unassign");
    out
}

/// `csv_to_kafka`: JSON payments re-encoded as one CSV line per message in
/// the dialect the YAML's `encoder:` block sets, each read back by that
/// dialect's deserializer.
#[test]
#[ignore = "requires Docker"]
fn csv_to_kafka_example_writes_csv_and_drains() {
    use spate::csv::{CsvFormat, CsvFormatConfig};
    use spate::deser::Deserializer as _;
    use spate_test::{EmitCollector, ack_ref, raw_payload};

    // The shared harness boots ClickHouse too; this example does not use it.
    let h = Harness::start();
    for topic in ["payments", "payments-csv"] {
        h.create_topic(topic, 2);
    }
    // Text that needs quoting under `;`, and a `None` written as the marker.
    let notes = [
        None,
        Some("refund; partial"),
        Some("say \"hi\""),
        Some(" padded "),
        Some("two\nlines"),
    ];
    let sent: Vec<Payment> = (0..100_u64)
        .map(|id| Payment {
            id,
            account: format!("acct-{}", id % 7),
            amount_cents: i64::try_from(id).expect("small") * 125 - 3000,
            currency: if id % 2 == 0 { "EUR" } else { "USD" }.to_owned(),
            note: notes[usize::try_from(id).expect("small") % notes.len()].map(str::to_owned),
        })
        .collect();
    let payloads: Vec<_> = sent
        .iter()
        .map(|p| {
            (
                format!("k{}", p.id).into_bytes(),
                serde_json::to_vec(p).expect("json"),
            )
        })
        .collect();
    produce_raw(&h.brokers, "payments", &payloads);

    let config = render_config("csv_to_kafka");
    let env = vec![("KAFKA_BROKERS", h.brokers.clone())];
    let mut example = spawn("csv_to_kafka", Some(&config.path), &env);
    example
        .wait_for(
            "the csv topic",
            || topic_count_once(&h.brokers, "payments-csv"),
            |read| read.as_ref().is_ok_and(|&n| n >= sent.len()),
        )
        .expect("the wait ends on a read");
    example.terminate();
    assert_eq!(
        topic_count(&h.brokers, "payments-csv"),
        sent.len(),
        "one message per payment"
    );

    // The dialect the YAML's `encoder:` block sets.
    let mut dialect = CsvFormatConfig::default();
    dialect.delimiter = ';';
    let mut reader = CsvFormat::new(dialect)
        .expect("the dialect validates")
        .serde_deserializer::<Payment>();
    let mut got: Vec<Payment> = topic_payloads(&h.brokers, "payments-csv", 2, sent.len())
        .iter()
        .map(|payload| {
            assert!(
                !payload.ends_with(b"\n"),
                "no line feed after a record: {payload:?}"
            );
            let mut out = EmitCollector::new();
            reader
                .deserialize(&raw_payload(payload), &ack_ref(), &mut out)
                .unwrap_or_else(|e| panic!("{payload:?} reads back: {}", e.reason()));
            assert_eq!(out.records.len(), 1, "one record per message");
            out.records.remove(0).payload
        })
        .collect();
    got.sort_by_key(|p| p.id);
    assert_eq!(got, sent, "every payment reads back as it was sent");

    let committed = committed_total(&h.committed("payments", "payments-csv-etl", 2));
    assert_eq!(
        committed,
        i64::try_from(sent.len()).expect("produced"),
        "the drain committed a watermark covering every source record"
    );
}

// ── ClickHouse only ────────────────────────────────────────────────────────

/// `clickhouse_aggregating_mv`: rows into a `Null` landing table, aggregate
/// states built by the materialized view. This example feeds a fixed set of
/// orders and stops itself, so there is no SIGTERM to send, only a clean exit
/// and the states to read back.
#[test]
#[ignore = "requires Docker"]
fn clickhouse_aggregating_mv_example_builds_states() {
    let h = Harness::start();
    ddl(
        &h,
        "CREATE TABLE orders_agg (\
             region String, \
             first_placed_at AggregateFunction(min, DateTime), \
             last_placed_at AggregateFunction(max, DateTime), \
             qty_by_sku AggregateFunction(sumMap, Map(String, UInt64))) \
         ENGINE = AggregatingMergeTree ORDER BY region \
         SETTINGS non_replicated_deduplication_window = 100",
    );
    ddl(
        &h,
        "CREATE TABLE orders_null (\
             region String, placed_at DateTime, qty_by_sku Map(String, UInt64)) \
         ENGINE = Null",
    );
    ddl(
        &h,
        "CREATE MATERIALIZED VIEW orders_mv TO orders_agg AS \
         SELECT region, minState(placed_at) AS first_placed_at, \
                maxState(placed_at) AS last_placed_at, \
                sumMapState(qty_by_sku) AS qty_by_sku \
         FROM orders_null GROUP BY region",
    );

    let config = render_config("clickhouse_aggregating_mv");
    let env = vec![
        ("CLICKHOUSE_URL", h.ch_url.clone()),
        ("CLICKHOUSE_PASSWORD", CH_PASSWORD.to_string()),
    ];
    spawn("clickhouse_aggregating_mv", Some(&config.path), &env).wait_exit(OUTPUT_DEADLINE);

    // The view aggregated the five demo orders into their two regions, and
    // the states finalize to the values those orders carry.
    assert_eq!(
        h.scalar("SELECT uniqExact(region) FROM orders_agg"),
        2,
        "the view grouped the five orders into their two regions"
    );
    // eu-west's orders arrive out of order (1767225600, 1767229200,
    // 1767227400), so the min and max states are what put them back in it.
    assert_eq!(
        h.scalar(
            "SELECT toUInt64(maxMerge(last_placed_at)) FROM orders_agg \
             WHERE region = 'eu-west' GROUP BY region"
        ),
        1_767_229_200,
        "the max state over eu-west's three orders"
    );
    assert_eq!(
        h.scalar(
            "SELECT toUInt64(minMerge(first_placed_at)) FROM orders_agg \
             WHERE region = 'eu-west' GROUP BY region"
        ),
        1_767_225_600,
        "the min state over eu-west's three orders"
    );
    // eu-west's quantities are KBD-01=1,MSE-01=2 then KBD-01=2,MON-01=3 then
    // MSE-01=1, so the summed map is KBD-01=3,MSE-01=3,MON-01=3. Assert the
    // whole map rather than a sum over its values: `mapValues` discards the
    // keys, and every eu-west total is 3, so a key-side regression that
    // collapsed all three into one would still add to 9. Reading the map back
    // through the state holds the sink's `Map(String, UInt64)` encoding end
    // to end. The sink refuses an `AggregateFunction` column outright, which
    // is why this pipeline writes to a Null landing table and lets a
    // materialized view build the states.
    assert_eq!(
        h.scalar(
            "SELECT toUInt64(length(m) = 3 AND m['KBD-01'] = 3 \
                 AND m['MSE-01'] = 3 AND m['MON-01'] = 3) \
             FROM (SELECT sumMapMerge(qty_by_sku) AS m FROM orders_agg \
                   WHERE region = 'eu-west' GROUP BY region)"
        ),
        1,
        "the summed map over eu-west's three orders, keys included"
    );
    // The larger multi-SKU region, otherwise only counted.
    assert_eq!(
        h.scalar(
            "SELECT toUInt64(length(m) = 2 AND m['CBL-01'] = 15 AND m['DCK-01'] = 7) \
             FROM (SELECT sumMapMerge(qty_by_sku) AS m FROM orders_agg \
                   WHERE region = 'us-east' GROUP BY region)"
        ),
        1,
        "the summed map over us-east's two orders"
    );
}

/// `clickhouse_load`: a bounded datagen run into a 32-shard Native sink
/// completes and prints a summary line that echoes its configured `threads`,
/// `io_threads` and `compression`. A second run, with another thread shape
/// and codec, writes the same number of rows. The table then holds the rows
/// and column sums that the same datagen section yields in-process. The two
/// runs send at least 64 inserts, and none goes through the server's async
/// buffer.
///
/// Equal counts let two builds of the example be compared on the same work.
/// The seed is fixed, so the line count per order repeats.
#[test]
#[ignore = "requires Docker"]
fn clickhouse_load_completes_and_repeats_its_workload() {
    let h = Harness::start();
    // The DDL in the example's module doc.
    ddl(
        &h,
        "CREATE TABLE order_lines (\
             order_id UInt64, placed_at DateTime64(3), \
             sku LowCardinality(String), qty UInt32, unit_cents UInt32) \
         ENGINE = MergeTree ORDER BY (order_id, sku) \
         SETTINGS non_replicated_deduplication_window = 100",
    );
    let config = render_config("clickhouse_load");
    // The second run fixes the shape the shipped file leaves open, so each
    // summary field has a configured value to echo.
    let shaped = config.path.with_file_name("clickhouse_load.shaped.yaml");
    let rendered = std::fs::read_to_string(&config.path).expect("read rendered config");
    std::fs::write(
        &shaped,
        rendered
            .replace(
                "  name: clickhouse-load\n",
                "  name: clickhouse-load\n  threads: 2\n  io_threads: 3\n",
            )
            .replace("compression: lz4", "compression: zstd:3"),
    )
    .expect("write shaped config");
    let env = vec![
        ("CLICKHOUSE_URL", h.ch_url.clone()),
        ("CLICKHOUSE_PASSWORD", CH_PASSWORD.to_string()),
        ("SPATE_LOAD_COUNT", "20000".to_string()),
    ];

    let mut counts = Vec::new();
    for (run, path, threads, io_threads, compression) in [
        (1, &config.path, serde_json::Value::Null, 2, "lz4"),
        (2, &shaped, serde_json::json!(2), 3, "zstd:3"),
    ] {
        if run > 1 {
            ddl(&h, "TRUNCATE TABLE order_lines");
        }
        let log = spawn_as(
            "clickhouse_load",
            &format!("clickhouse_load.{run}"),
            Some(path),
            &env,
        )
        .wait_exit(OUTPUT_DEADLINE);
        let summary = load_summary(&log);
        assert_eq!(summary["state"], "completed", "run {run}: {summary}");
        assert!(summary["wall_ms"].is_u64(), "run {run}: {summary}");
        assert!(
            summary["available_parallelism"]
                .as_u64()
                .is_some_and(|n| n > 0),
            "run {run}: {summary}"
        );
        assert_eq!(summary["threads"], threads, "run {run}: {summary}");
        assert_eq!(summary["io_threads"], io_threads, "run {run}: {summary}");
        assert_eq!(summary["compression"], compression, "run {run}: {summary}");
        counts.push(h.count("order_lines"));
    }
    assert!(counts[0] > 0, "the first run wrote rows: {counts:?}");
    assert_eq!(
        counts[0], counts[1],
        "two runs of the same seed and count wrote the same rows"
    );
    let (rows, qty, cents, ids, placed_ms, sku_bytes) = expected_load(20_000);
    assert_eq!(counts[1], rows, "one row per line of every placed order");
    assert_eq!(h.scalar("SELECT sum(qty) FROM order_lines"), qty);
    assert_eq!(h.scalar("SELECT sum(unit_cents) FROM order_lines"), cents);
    assert_eq!(h.scalar("SELECT sum(order_id) FROM order_lines"), ids);
    assert_eq!(
        h.scalar("SELECT toUInt64(sum(toUnixTimestamp64Milli(placed_at))) FROM order_lines"),
        placed_ms
    );
    assert_eq!(
        h.scalar("SELECT sum(length(sku)) FROM order_lines"),
        sku_bytes
    );

    // Every shard sends at least one insert per run, and none goes through
    // the server's async buffer.
    ddl(&h, "SYSTEM FLUSH LOGS");
    let inserts = "FROM system.query_log WHERE type = 'QueryFinish' \
         AND query_kind = 'Insert' AND has(tables, 'default.order_lines')";
    let n = h.scalar(&format!("SELECT count() {inserts}"));
    assert!(n >= 64, "32 shards over two runs: {n} inserts");
    let n = h.scalar(&format!(
        "SELECT countIf(ProfileEvents['AsyncInsertQuery'] > 0) {inserts}"
    ));
    assert_eq!(n, 0, "async inserts");
}

/// Rows, then the totals of `qty`, `unit_cents`, `order_id`, `placed_at` in
/// milliseconds and `sku` length, that the shipped datagen section produces
/// for `count` events, generated in-process. The event plan does not
/// depend on the encoding, so the default JSON encoding yields the same
/// events the example decodes from Avro.
fn expected_load(count: u64) -> (u64, u64, u64, u64, u64, u64) {
    use spate::checkpoint::Checkpointer;
    use spate::source::{PayloadBatch, Source, SourceCtx, SourceEvent, SourceLane};
    use spate_datagen::{DatagenSource, DatagenSourceConfig, StorefrontEvent};
    let mut cfg = DatagenSourceConfig::default();
    cfg.partitions = 32;
    cfg.seed = 1133;
    cfg.tick_interval = Duration::ZERO;
    cfg.count = Some(count);
    let checkpointer = Checkpointer::new();
    let mut source = DatagenSource::new(cfg).expect("the config validates");
    source
        .open(SourceCtx::new(checkpointer.handle()))
        .expect("open datagen");
    let SourceEvent::LanesAssigned(mut lanes) = source
        .poll_events(Duration::from_millis(1))
        .expect("poll datagen")
    else {
        panic!("the first poll assigns every lane");
    };
    let (mut rows, mut qty, mut cents) = (0, 0, 0);
    let (mut ids, mut placed_ms, mut sku_bytes) = (0, 0, 0);
    for lane in &mut lanes {
        while let Some(mut batch) = lane
            .poll(4096, Duration::from_millis(1))
            .expect("poll lane")
        {
            while let Some(payload) = batch.next_payload() {
                if let StorefrontEvent::OrderPlaced(order) =
                    serde_json::from_slice(payload.bytes).expect("decode event")
                {
                    let at = u64::try_from(order.placed_at).expect("after the epoch");
                    for line in &order.lines {
                        rows += 1;
                        qty += u64::from(line.qty);
                        cents += u64::from(line.unit_cents);
                        ids += order.order_id;
                        placed_ms += at;
                        sku_bytes += u64::try_from(line.sku.len()).expect("fits u64");
                    }
                }
            }
        }
    }
    (rows, qty, cents, ids, placed_ms, sku_bytes)
}

/// The one JSON line in an example log that carries `wall_ms`. Panics unless
/// exactly one line does.
fn load_summary(log: &str) -> serde_json::Value {
    let summaries: Vec<serde_json::Value> = log
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|value| value.get("wall_ms").is_some())
        .collect();
    assert_eq!(
        summaries.len(),
        1,
        "expected one summary line\n--- log ---\n{log}"
    );
    summaries.into_iter().next().expect("one summary")
}

// ── ElasticMQ only ─────────────────────────────────────────────────────────

/// `s3_sqs_backfill`: a bounded job on the `sqs` feed. The example's lister
/// run writes the fingerprint and the end marker at `JOB_LOCATION`, the worker
/// reads every unit, and the job ends `Completed` on its own once the queue
/// has read empty for its settling window. Nothing reaches the dead-letter
/// queue.
#[test]
#[ignore = "requires Docker"]
fn s3_sqs_bounded_example_ends_on_its_own() {
    let mq = ElasticMq::start().expect("start ElasticMQ");
    let dead = mq
        .create_queue_with_attributes("jobs-dlq", &[("MessageRetentionPeriod", "1209600")])
        .expect("create the dead-letter queue");
    let arn = dead_letter_arn(&mq, &dead);
    let policy = format!(r#"{{"deadLetterTargetArn":"{arn}","maxReceiveCount":"5"}}"#);
    let queue = mq
        .create_queue_with_attributes("jobs", &[("RedrivePolicy", &policy)])
        .expect("create the queue");
    let jobs = tempfile::tempdir().expect("job location dir");

    let log = spawn(
        "s3_sqs_backfill",
        None,
        &[
            ("SQS_QUEUE_URL", format!("{}{queue}", mq.endpoint())),
            ("JOB_LOCATION", format!("file://{}/", jobs.path().display())),
            ("AWS_ENDPOINT_URL", mq.endpoint()),
            ("AWS_REGION", "eu-west-2".to_owned()),
            ("AWS_ACCESS_KEY_ID", "x".to_owned()),
            ("AWS_SECRET_ACCESS_KEY", "x".to_owned()),
        ],
    )
    .wait_exit(OUTPUT_DEADLINE);

    assert_eq!(
        log.lines()
            .filter(|l| *l == "pipeline exit: Completed; rows written: 240")
            .count(),
        1,
        "expected one exit line\n--- log ---\n{log}"
    );
    assert_eq!(
        log.lines()
            .filter(|l| l.contains(
                "the bounded job has read all of its work and its dead-letter \
                 destination is empty; ending the run"
            ))
            .count(),
        1,
        "the run did not end through the bounded job's end check\n--- log ---\n{log}"
    );
    for marker in ["fingerprint", "end"] {
        assert!(
            jobs.path().join(marker).is_file(),
            "the lister wrote no `{marker}` at the job location\n--- log ---\n{log}"
        );
    }
    assert_eq!(
        queue_counts(&mq, &dead),
        (0, 0),
        "a unit reached the dead-letter queue\n--- log ---\n{log}"
    );
}

/// `s3_sqs_notifications`: a continuous job on the `sqs` feed. The example
/// writes its objects to the store and publishes their `ObjectCreated`
/// notifications, the worker reads every object they announce and deletes
/// each message once its records are written, and the job runs until
/// `SIGTERM`. Nothing reaches the dead-letter queue.
#[test]
#[ignore = "requires Docker"]
fn s3_sqs_notification_example_reads_every_object_until_sigterm() {
    let mq = ElasticMq::start().expect("start ElasticMQ");
    let store = S3Store::start(None).expect("start the S3 store");
    store.create_bucket("events").expect("create the bucket");
    let dead = mq
        .create_queue_with_attributes("events-dlq", &[("MessageRetentionPeriod", "1209600")])
        .expect("create the dead-letter queue");
    let arn = dead_letter_arn(&mq, &dead);
    let policy = format!(r#"{{"deadLetterTargetArn":"{arn}","maxReceiveCount":"5"}}"#);
    let queue = mq
        .create_queue_with_attributes("events", &[("RedrivePolicy", &policy)])
        .expect("create the queue");

    let mut example = spawn(
        "s3_sqs_notifications",
        None,
        &[
            ("S3_BUCKET", "events".to_owned()),
            ("SQS_QUEUE_URL", format!("{}{queue}", mq.endpoint())),
            ("AWS_ENDPOINT_URL", store.endpoint()),
            ("AWS_ENDPOINT_URL_SQS", mq.endpoint()),
            ("AWS_ALLOW_HTTP", "true".to_owned()),
            ("AWS_REGION", REGION.to_owned()),
            ("AWS_ACCESS_KEY_ID", ACCESS_KEY.to_owned()),
            ("AWS_SECRET_ACCESS_KEY", SECRET_KEY.to_owned()),
        ],
    );
    // The queue reads empty before the example publishes, so the wait starts
    // from the publish line. A message is deleted only once the sink has
    // written every record of the object it announces.
    let log_path = example.log.clone();
    example
        .wait_for(
            "every notification deleted",
            || {
                let published = std::fs::read_to_string(&log_path)
                    .unwrap_or_default()
                    .lines()
                    .any(|l| l == "published 12 notifications");
                Ok::<_, String>((published, mq.approximate_counts(&queue)?))
            },
            |read| matches!(read, Ok((true, (0, 0)))),
        )
        .expect("the wait ends on a read");
    let log = example.terminate();

    assert_eq!(
        log.lines()
            .filter(|l| *l == "pipeline exit: Completed; rows written: 240")
            .count(),
        1,
        "expected one exit line\n--- log ---\n{log}"
    );
    assert_eq!(
        queue_counts(&mq, &dead),
        (0, 0),
        "a notification reached the dead-letter queue\n--- log ---\n{log}"
    );
    assert!(
        !log.contains("was overwritten while it was read"),
        "a notification's ETag did not match its object\n--- log ---\n{log}"
    );
    // A job with no `location` ends only at a shutdown, so the run must have
    // drained on the signal.
    assert_eq!(
        log.matches("shutdown signal received; draining").count(),
        1,
        "the job did not end on SIGTERM\n--- log ---\n{log}"
    );
}

/// The ARN of the dead-letter queue at `queue`, read again within [`HANG`].
fn dead_letter_arn(mq: &ElasticMq, queue: &str) -> String {
    wait_for_value(
        HANG,
        "the dead-letter queue ARN",
        || mq.queue_arn(queue),
        Result::is_ok,
    )
    .expect("the wait ends on a read")
}

/// The approximate visible and in-flight counts of `queue`, read again within
/// [`HANG`].
fn queue_counts(mq: &ElasticMq, queue: &str) -> (u64, u64) {
    wait_for_value(
        HANG,
        &format!("the counts of {queue}"),
        || mq.approximate_counts(queue),
        Result::is_ok,
    )
    .expect("the wait ends on a read")
}
