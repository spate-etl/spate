//! Running a shipped example as the program a user runs: building it, pointing it
//! at the harness's servers, and reading, stopping and reaping its process.

use super::{Harness, ch_password};
use apache_avro::Schema;
use apache_avro::types::Value;
use spate_test::{HANG, wait_for_value};
use spate_test_support::{admin_addr, avro_datum, reported_executable};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

/// Registry id the flagship example's payloads are framed under. The harness
/// stub already serves its own `Event` schema; `OrderPlaced` gets one of its
/// own.
pub const ORDER_SCHEMA_ID: u32 = 77;

/// Writer schema of the `OrderPlaced` record. It is also the `inline:` schema of
/// `kafka_avro_flatmap_clickhouse.yaml`, and must stay identical to it, or that
/// example's decoder cannot read what the suite produces.
pub const ORDER_SCHEMA: &str = r#"{"type":"record","name":"OrderPlaced","namespace":"spate.datagen","fields":[
    {"name":"order_id","type":"long"},
    {"name":"customer_id","type":"int"},
    {"name":"region","type":"string"},
    {"name":"placed_at","type":{"type":"long","logicalType":"timestamp-millis"}},
    {"name":"lines","type":{"type":"array","items":
      {"type":"record","name":"OrderLine","fields":[
        {"name":"sku","type":"string"},
        {"name":"qty","type":"int"},
        {"name":"unit_cents","type":"int"}]}}}]}"#;

// ── Locating and running an example ────────────────────────────────────────

/// Path to a built example binary, from cargo's build report.
///
/// Cargo keeps its build directory's layout internal, so the path cannot be
/// derived from where this test binary sits. The build uses the documented
/// command's features and profile, which makes it a no-op after that command.
/// `env!("CARGO")` is the cargo that built this test, so the build runs on the
/// same toolchain. The lock is not held across the build, so a failed build
/// does not poison it.
pub fn example_bin(name: &str, profile: &str) -> PathBuf {
    static BUILT: Mutex<BTreeMap<(String, String), PathBuf>> = Mutex::new(BTreeMap::new());
    let key = (name.to_owned(), profile.to_owned());
    let cached = BUILT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&key)
        .cloned();
    if let Some(bin) = cached {
        return bin;
    }
    let mut cmd = Command::new(env!("CARGO"));
    cmd.args(["build", "-p", "spate", "--example", name])
        .args([
            "--all-features",
            "--profile",
            profile,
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
        .insert(key, bin.clone());
    bin
}

/// Copy an example's shipped YAML into `CARGO_TARGET_TMPDIR`, with the admin
/// server on a loopback port the kernel picks. [`Example::admin`] reads it.
///
/// The listen address is the only edit. Endpoints are left alone: they
/// interpolate from the environment. Every shipped file states `admin.listen`
/// as a literal, and the ones naming a port all name the same `0.0.0.0:9090`,
/// so concurrent runs would contend for one host port. A file asking for no
/// server needs no rebinding and gets none.
pub fn render_config(name: &str) -> PathBuf {
    let src = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join(format!("{name}.yaml"));
    let shipped =
        std::fs::read_to_string(&src).unwrap_or_else(|e| panic!("read {}: {e}", src.display()));
    let rendered = shipped.replace("0.0.0.0:9090", "127.0.0.1:0");
    // A file with neither line would take the shared default port.
    assert!(
        rendered.contains("listen: 127.0.0.1:0") || rendered.contains("listen: none"),
        "{name}.yaml: could not rebind the admin server off the shared default port"
    );
    let dst = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}.yaml"));
    std::fs::write(&dst, rendered).expect("write rendered config");
    dst
}

/// One example under test: the child process plus where its output went.
pub struct Example {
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
pub fn spawn_as(
    name: &'static str,
    log_name: &str,
    config: Option<&Path>,
    env: &[(&str, String)],
) -> Example {
    spawn_built(name, "test", log_name, config, env)
}

/// [`spawn_as`], with the example built under the cargo profile `profile`.
pub fn spawn_built(
    name: &'static str,
    profile: &str,
    log_name: &str,
    config: Option<&Path>,
    env: &[(&str, String)],
) -> Example {
    let log = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{log_name}.log"));
    let out = std::fs::File::create(&log).expect("create example log");
    let errs = out.try_clone().expect("clone example log handle");
    let mut cmd = Command::new(example_bin(name, profile));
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
pub fn spawn(name: &'static str, config: Option<&Path>, env: &[(&str, String)]) -> Example {
    spawn_as(name, name, config, env)
}

/// Kill any example still running when its handle goes away. `Child` does not
/// reap on drop, so without this a panicking assertion leaves the example
/// alive after testcontainers has removed the servers under it. A failing test
/// also prints the example's log, which a wait's own panic does not carry.
impl Drop for Example {
    #[expect(
        clippy::print_stderr,
        reason = "a failing test shows the example's log in its output"
    )]
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if std::thread::panicking() {
            eprintln!("--- {} log ---\n{}", self.name, self.log());
        }
    }
}

impl Example {
    /// Where the example's stdout and stderr go, for a read made while
    /// [`Example::wait_for`] holds the example.
    pub fn log_path(&self) -> PathBuf {
        self.log.clone()
    }

    /// The example's captured stdout and stderr so far.
    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Read until `done` holds for the value `read` returns, and return it,
    /// failing early if the example exits first.
    pub fn wait_for<T: std::fmt::Debug>(
        &mut self,
        what: &str,
        mut read: impl FnMut() -> T,
        done: impl Fn(&T) -> bool,
    ) -> T {
        let name = self.name;
        let child = &mut self.child;
        wait_for_value(
            HANG,
            what,
            || {
                let value = read();
                if !done(&value)
                    && let Some(status) = child.try_wait().expect("try_wait")
                {
                    panic!("{name}: exited {status} before {what}\n--- last read ---\n{value:#?}");
                }
                value
            },
            |value| done(value),
        )
    }

    /// The address the example's admin server bound, read off its log.
    pub fn admin(&mut self) -> SocketAddr {
        let path = self.log.clone();
        self.wait_for(
            "the admin server's address",
            || {
                let log = std::fs::read_to_string(&path).unwrap_or_default();
                // The last line can still be half written.
                let whole = log.rfind('\n').map_or("", |end| &log[..end]);
                let lines: Vec<String> = whole.lines().map(str::to_owned).collect();
                admin_addr(&lines)
            },
            Option::is_some,
        )
        .expect("the wait ends on an address")
    }

    /// Wait for an example that stops on its own, and require a clean exit.
    pub fn wait_exit(mut self, within: Duration) -> String {
        self.reap("exit", within)
    }

    /// Kill an example with `SIGKILL`, so nothing in it drains.
    pub fn kill(mut self) {
        self.child.kill().expect("kill the example");
        self.child.wait().expect("reap the example");
    }

    /// Stop an example the way production does, with `SIGTERM` and then a
    /// drain, and require a clean exit.
    ///
    /// Exit status 0 is `ExitState::Completed`: the drain ran without a fatal
    /// error. It does not on its own say the tail was acknowledged. The
    /// unacknowledged-tail backstop fires only for a bounded source's drained
    /// exit, and a signal-initiated drain that abandons batches at
    /// `drain_timeout` still exits 0. Callers assert what landed, and where a
    /// source keeps a watermark, what the drain committed.
    pub fn terminate(mut self) -> String {
        let pid = self.child.id().to_string();
        let killed = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("run kill");
        assert!(killed.success(), "{}: SIGTERM to {pid} failed", self.name);
        self.reap("drain after SIGTERM", HANG)
    }

    fn reap(&mut self, what: &str, within: Duration) -> String {
        let child = &mut self.child;
        let status = wait_for_value(
            within,
            what,
            || child.try_wait().expect("try_wait"),
            Option::is_some,
        )
        .expect("the wait ends on an exit");
        let log = self.log();
        assert!(
            status.success(),
            "{}: {what} exited {status}\n--- log ---\n{log}",
            self.name
        );
        log
    }
}

// ── What the examples read ─────────────────────────────────────────────────

/// The endpoint environment every ClickHouse-bound example reads. The shipped
/// configs default `CLICKHOUSE_PASSWORD` to empty; the harness image sets one.
pub fn ch_env(h: &Harness) -> Vec<(&'static str, String)> {
    vec![
        ("KAFKA_BROKERS", h.brokers.clone()),
        ("SCHEMA_REGISTRY_URL", h.registry_url.clone()),
        ("CLICKHOUSE_URL", h.ch_url.clone()),
        ("CLICKHOUSE_PASSWORD", ch_password().to_owned()),
    ]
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

/// One line of an order.
pub fn order_line(sku: &str, qty: i32, unit_cents: i32) -> Value {
    Value::Record(vec![
        ("sku".into(), Value::String(sku.to_owned())),
        ("qty".into(), Value::Int(qty)),
        ("unit_cents".into(), Value::Int(unit_cents)),
    ])
}

/// The key and Avro datum of order `id`. The id is the key, as the generator
/// sets it: a payment and a refund carry only that, so it is what colocates an
/// order's events on a shard.
pub fn order(schema: &Schema, id: i64, lines: Vec<Value>) -> (Vec<u8>, Vec<u8>) {
    let datum = encode(
        schema,
        vec![
            ("order_id", Value::Long(id)),
            (
                "customer_id",
                Value::Int(i32::try_from(id % 1024).expect("customer")),
            ),
            ("region", Value::String("eu-west".into())),
            ("placed_at", Value::Long(1_700_000_000_000 + id)),
            ("lines", Value::Array(lines)),
        ],
    );
    (id.to_string().into_bytes(), datum)
}
