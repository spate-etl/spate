//! The process-level contract of `cargo xtask integration-test`: the suites it
//! runs for the S3 lane `SPATE_S3_LANE` selects and the Kafka lane
//! `SPATE_KAFKA_LANE` selects.

mod support;

/// The nextest line `--explain integration-test` prints with the S3 lane
/// `s3` and the Kafka lane `kafka` selected.
fn nextest_line(s3: &str, kafka: &str) -> String {
    let out = support::run(
        &["--explain", "integration-test"],
        &["GITHUB_ACTIONS"],
        &[("SPATE_S3_LANE", s3), ("SPATE_KAFKA_LANE", kafka)],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .find(|line| line.starts_with("cargo nextest run"))
        .unwrap()
        .to_owned()
}

const ALL: &str = "cargo nextest run --profile docker --workspace --all-features --locked \
                   --run-ignored ignored-only";

/// A selected lane leaves out the suite of each capability it does not
/// declare, and one with both runs every suite.
#[test]
fn integration_test_reads_the_selected_lanes_capabilities() {
    assert_eq!(
        nextest_line("garage", "apache"),
        format!(
            "{ALL} -E 'not (package(spate-kafka) & binary(feed_notifications)) \
             & not (package(spate-object-store) & binary(store_throttling))'"
        )
    );
    assert_eq!(nextest_line("rgw", "apache"), ALL);
}

/// The `redpanda` lane leaves out the suites only the primary broker runs.
#[test]
fn integration_test_on_redpanda_leaves_out_the_primary_broker_suites() {
    assert_eq!(
        nextest_line("rgw", "redpanda"),
        format!(
            "{ALL} -E 'not ((package(spate-kafka) & (binary(feed_leader_move) | binary(feed_notifications) \
             | binary(tls_system_ca) | binary(tls_root_ca))) | (package(spate) & binary(e2e_leader_move)))'"
        )
    );
}
