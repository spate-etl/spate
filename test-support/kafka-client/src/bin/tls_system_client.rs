//! The client `tls_system_ca` builds against the system OpenSSL and runs in a
//! container that trusts the broker's CA only through the hashed certificate
//! directory.
//!
//! Usage: `tls_system_client <brokers> <CA file>`. It exits non-zero at the
//! first check that fails, and prints [`SYSTEM_CLIENT_DONE`] after the last.

use spate_test_kafka_client::tls::{SYSTEM_CLIENT_DONE, raw, system_ca_clients, verifies};

#[expect(clippy::print_stdout, reason = "the test requires the last line")]
fn main() {
    let mut args = std::env::args().skip(1);
    let brokers = &args.next().expect("broker address");
    let ca = args.next().expect("CA file");
    for var in ["SSL_CERT_FILE", "SSL_CERT_DIR"] {
        assert!(std::env::var_os(var).is_none(), "{var} is set");
    }
    let ca = std::fs::read_to_string(ca).expect("test CA");
    assert!(
        verifies(&raw(brokers)),
        "raw default must trust the hashed directory"
    );
    assert!(
        verifies(raw(brokers).set("ssl.ca.location", "/etc/ssl/certs")),
        "explicit directory must verify"
    );
    assert!(
        verifies(raw(brokers).set("ssl.ca.pem", ca)),
        "explicit PEM must verify"
    );
    // The image's bundle is the first `probe` finds, and it lacks the CA.
    assert!(
        !verifies(raw(brokers).set("ssl.ca.location", "probe")),
        "explicit probe verified with the CA outside the bundle"
    );
    // `probe` misses the CA here, so the topic is created through the directory.
    system_ca_clients(brokers, "/etc/ssl/certs");
    println!("{SYSTEM_CLIENT_DONE}");
}
