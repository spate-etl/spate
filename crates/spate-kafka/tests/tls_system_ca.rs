//! TLS against a broker whose CA exists only in a trust store the client
//! container holds.
//!
//! The clients run inside a pinned container, so the host's trust store and
//! environment play no part. One test runs this test binary, built against
//! vendored OpenSSL, with the CA in the system bundle. The other builds
//! `tls_system_client` against the system OpenSSL and puts the CA only in the
//! hashed certificate directory.
#![cfg(all(feature = "tls", target_os = "linux"))]

mod support;

use spate_test_support::{TestCa, container_image, pem};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::tls::{SYSTEM_CLIENT_DONE, raw, start_tls_broker, system_ca_clients, verifies};
use testcontainers::core::wait::ExitWaitStrategy;
use testcontainers::core::{AccessMode, Mount, WaitFor};
use testcontainers::runners::SyncRunner;
use testcontainers::{Container, ContainerRequest, CopyTargetOptions, GenericImage, ImageExt};

const BUNDLE: &str = "probe_ca_default_completes_a_tls_handshake";
const ARM: &str = "SPATE_TEST_PROBE_ARM";
const BROKERS: &str = "SPATE_TEST_PROBE_BROKERS";
const CLIENT_BINARY: &str = "/spate/client";
/// The binary the nested build makes.
const SYSTEM_CLIENT: &str = "tls_system_client";
/// The nested build's target directory inside the builder container.
const BUILDER_TARGET_DIR: &str = "/tmp/target";
const HASHED_CA: &str = "/etc/ssl/certs/spate-test-ca.pem";

/// A source, a sink and its readiness probe with the connector's CA default
/// complete a TLS handshake against a broker signed by a CA only the system
/// bundle holds, and a client naming an unrelated CA fails verification.
#[test]
#[ignore = "requires Docker"]
fn probe_ca_default_completes_a_tls_handshake() {
    if client_arm() {
        return;
    }
    let (ca_pem, kafka) = start_tls_broker();
    let brokers = kafka.bootstrap().to_owned();
    // `probe` first: it shares the broker certificate, so a certificate
    // defect fails there and cannot pass as a verification failure below.
    // `ci/debian/` pins the image, pulled by digest.
    let (image, tag) = container_image(&["--pull", "debian"]);
    for arm in ["probe", "untrusted"] {
        let client = GenericImage::new(&image, &tag)
            .with_wait_for(WaitFor::exit(ExitWaitStrategy::new()))
            .with_entrypoint(CLIENT_BINARY);
        let client = client_request(client, &std::env::current_exe().expect("test binary"))
            .with_env_var(ARM, arm)
            .with_env_var(BROKERS, &brokers)
            // The first bundle `probe` finds in this image.
            .with_copy_to(
                "/etc/ssl/certs/ca-certificates.crt",
                ca_pem.clone().into_bytes(),
            )
            .with_cmd(["--exact", BUNDLE, "--ignored", "--nocapture"])
            .start()
            .expect("run the client container");
        let stdout = succeeded(&client, arm);
        // A filter that matches nothing also exits 0.
        assert!(
            stdout.lines().any(|l| l == "running 1 test") && stdout.contains("1 passed"),
            "{arm} arm ran no test: {stdout}"
        );
    }
}

/// Built against the system OpenSSL, a source, a sink and its readiness probe
/// with the connector's CA default trust a CA found only in the hashed
/// certificate directory, which explicit `probe` does not read.
///
/// Regression for #825.
#[test]
#[ignore = "requires Docker"]
fn system_openssl_default_preserves_hashed_directory_trust() {
    // `ci/rust/` pins the image, pulled by digest. It builds the client and
    // runs it, with the system libssl the build links.
    let (image, tag) = container_image(&["--pull", "rust"]);
    let out = Scratch::new(Path::new(env!("CARGO_TARGET_TMPDIR")).join("tls_system_ca"));
    let binary = build_system_linked(&image, &tag, &out.0);
    let (ca_pem, kafka) = start_tls_broker();
    let brokers = kafka.bootstrap().to_owned();

    let client = GenericImage::new(&image, &tag)
        .with_wait_for(WaitFor::exit(ExitWaitStrategy::new()))
        .with_entrypoint("sh");
    let script = format!(
        "ldd {CLIENT_BINARY} && openssl rehash /etc/ssl/certs && \
         exec {CLIENT_BINARY} {brokers} {HASHED_CA}"
    );
    let client = client_request(client, &binary)
        .with_copy_to(HASHED_CA, ca_pem.into_bytes())
        .with_cmd(["-c", &script])
        .start()
        .expect("run the client container");
    let stdout = succeeded(&client, "system");
    assert!(
        stdout.lines().any(|l| l == SYSTEM_CLIENT_DONE),
        "the client did not reach its last check: {stdout}"
    );
    for lib in ["libssl.so.3 =>", "libcrypto.so.3 =>"] {
        assert!(
            stdout.contains(lib),
            "the client does not link {lib}: {stdout}"
        );
    }
}

/// Runs the client arm named by the environment, if any, and reports whether it did.
fn client_arm() -> bool {
    let Ok(arm) = std::env::var(ARM) else {
        return false;
    };
    let brokers = std::env::var(BROKERS).expect("broker address");
    match arm.as_str() {
        "probe" => system_ca_clients(&brokers, "probe"),
        "untrusted" => {
            let unrelated = TestCa::new("spate-kafka-test unrelated CA");
            let pem = pem("CERTIFICATE", &unrelated.der());
            assert!(
                !verifies(raw(&brokers).set("ssl.ca.pem", pem)),
                "a client naming an unrelated CA verified the broker"
            );
        }
        other => panic!("unknown arm {other}"),
    }
    true
}

/// A client container on the host network that holds `binary`.
fn client_request(image: GenericImage, binary: &Path) -> ContainerRequest<GenericImage> {
    image
        // Past the child's own deadlines, so the child reports why it failed.
        .with_startup_timeout(Duration::from_secs(300))
        .with_network("host")
        .with_copy_to(
            CopyTargetOptions::new(CLIENT_BINARY).with_mode(0o755),
            binary.to_path_buf(),
        )
}

/// Asserts that the client exited 0, and returns its stdout.
fn succeeded(client: &Container<GenericImage>, arm: &str) -> String {
    let code = client.exit_code().expect("exit code");
    let stdout = String::from_utf8_lossy(&client.stdout_to_vec().expect("stdout")).into_owned();
    assert!(
        code == Some(0),
        "{arm} arm exited {code:?}: {stdout}{}",
        String::from_utf8_lossy(&client.stderr_to_vec().expect("stderr"))
    );
    stdout
}

/// Builds [`SYSTEM_CLIENT`] against the system OpenSSL in `image`, offline and
/// from the host's cargo registry, and returns its path under `out`.
///
/// The build runs as the owner of `out`, so the test can remove what it writes.
/// The client is in a crate of its own, so the build leaves out this crate's
/// dev-dependencies.
#[allow(clippy::print_stderr)]
fn build_system_linked(image: &str, tag: &str, out: &Path) -> PathBuf {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root");
    let cargo_home = std::env::var_os("CARGO_HOME").map_or_else(
        || Path::new(&std::env::var_os("HOME").expect("HOME")).join(".cargo"),
        PathBuf::from,
    );
    let read_only = |host: &Path, container: &str| {
        Mount::bind_mount(host.display().to_string(), container)
            .with_access_mode(AccessMode::ReadOnly)
    };
    let owner = fs::metadata(out).expect("output directory");
    let script = format!(
        "set -eu
        mkdir -p \"$CARGO_HOME/registry\"
        cp -R /registry/index /registry/cache \"$CARGO_HOME/registry/\"
        cargo build -p spate-test-kafka-client --features tls --bin {SYSTEM_CLIENT} \
          --offline --locked
        cp {BUILDER_TARGET_DIR}/debug/{SYSTEM_CLIENT} /out/
        du -sh /registry/cache \"$CARGO_HOME\" {BUILDER_TARGET_DIR}
        df -h /"
    );
    let mut builder: ContainerRequest<GenericImage> = GenericImage::new(image, tag)
        .with_wait_for(WaitFor::exit(ExitWaitStrategy::new()))
        .with_entrypoint("sh")
        .with_cmd(["-c", &script])
        // A cold build of librdkafka and the client's dependencies.
        .with_startup_timeout(Duration::from_secs(1800))
        .with_network("none")
        .with_user(format!("{}:{}", owner.uid(), owner.gid()))
        .with_mount(read_only(&workspace, "/workspace"))
        .with_mount(read_only(
            &cargo_home.join("registry/index"),
            "/registry/index",
        ))
        .with_mount(read_only(
            &cargo_home.join("registry/cache"),
            "/registry/cache",
        ))
        .with_mount(Mount::bind_mount(out.display().to_string(), "/out"))
        .with_working_dir("/workspace")
        .with_env_var("OPENSSL_NO_VENDOR", "1")
        .with_env_var("CARGO_HOME", "/tmp/cargo")
        .with_env_var("HOME", "/tmp")
        .with_env_var("CARGO_TARGET_DIR", BUILDER_TARGET_DIR)
        .with_env_var("CARGO_TERM_COLOR", "never");
    for (key, value) in builder_profile_env(|key| std::env::var(key).ok()) {
        builder = builder.with_env_var(key, value);
    }
    let builder = builder.start().expect("run the builder container");
    let code = builder.exit_code().expect("exit code");
    assert_eq!(
        code,
        Some(0),
        "system OpenSSL build failed: {}",
        String::from_utf8_lossy(&builder.stderr_to_vec().expect("stderr"))
    );
    // A passing test's output is captured, so the figures reach the job log
    // only through this line and the docker profile's `success-output`.
    eprintln!(
        "nested build disk figures:\n{}",
        String::from_utf8_lossy(&builder.stdout_to_vec().expect("stdout"))
    );
    out.join(SYSTEM_CLIENT)
}

/// The debuginfo profile keys the process sets, with their values, for the
/// builder to inherit: the builder container gets none of the host's
/// environment, and cargo's default debuginfo fills the runner's disk.
fn builder_profile_env(lookup: impl Fn(&str) -> Option<String>) -> Vec<(&'static str, String)> {
    ["CARGO_PROFILE_DEV_DEBUG", "CARGO_PROFILE_TEST_DEBUG"]
        .into_iter()
        .filter_map(|key| lookup(key).map(|value| (key, value)))
        .collect()
}

/// The builder inherits exactly the two profile keys the process sets, with
/// their values, and nothing when it sets neither.
#[test]
fn builder_profile_env_forwards_the_host_level() {
    fn host(set: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |key| {
            set.iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| (*v).to_owned())
        }
    }
    assert_eq!(
        builder_profile_env(host(&[("CARGO_PROFILE_DEV_DEBUG", "line-tables-only")])),
        vec![("CARGO_PROFILE_DEV_DEBUG", "line-tables-only".to_owned())],
    );
    assert_eq!(
        builder_profile_env(host(&[
            ("CARGO_PROFILE_DEV_DEBUG", "line-tables-only"),
            ("CARGO_PROFILE_TEST_DEBUG", "full"),
        ])),
        vec![
            ("CARGO_PROFILE_DEV_DEBUG", "line-tables-only".to_owned()),
            ("CARGO_PROFILE_TEST_DEBUG", "full".to_owned()),
        ],
    );
    assert!(builder_profile_env(host(&[])).is_empty());
}

/// A directory, emptied on creation and removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    fn new(path: PathBuf) -> Self {
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create scratch directory");
        Scratch(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
