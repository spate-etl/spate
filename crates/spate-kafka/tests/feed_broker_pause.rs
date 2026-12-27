//! The Kafka feed behind a broker that goes silent mid-stream for longer than
//! the member's session, on a real broker. A binary of its own: the test
//! installs a process-global log subscriber, which the feed's threads and
//! librdkafka's log through.
//!
//! The test needs Docker and is `#[ignore]`d. Run it with:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-kafka --all-features --locked \
//!   --run-ignored ignored-only --test feed_broker_pause
//! ```

mod support;

use spate_test::{HANG, LogCapture, wait_until};
use spate_test_support::{KafkaBroker, SingleBroker, pause_container, unpause_container};
use support::feed::create_topics;
use support::feed_job::{FeedJob, Mode};

/// What librdkafka logs when a member's session lapses on the client.
const LAPSED: &str = "SESSTMOUT";

/// The line the feed's consumer logs on each assignment it accepts.
const ASSIGNED: &str = "the Kafka feed accepted an assignment";

/// How many lines logged so far hold `needle`.
fn logged(capture: &LogCapture, needle: &str) -> usize {
    capture
        .lines()
        .iter()
        .filter(|line| line.contains(needle))
        .count()
}

/// Pins that a feed job whose member's session lapses behind a silent broker
/// rejoins the group once the broker answers. No commit passes a unit with a
/// row still to write, every row is written, and the job completes.
#[test]
#[ignore = "requires Docker"]
fn a_feed_job_survives_a_silent_broker() {
    let capture = LogCapture::install_global(tracing::Level::INFO);
    for mode in [Mode::Continuous, Mode::Bounded] {
        survives_a_silent_broker(&capture, mode);
    }
}

fn survives_a_silent_broker(capture: &LogCapture, mode: Mode) {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    create_topics(kafka.bootstrap());
    let mut job = FeedJob::start(kafka.bootstrap(), mode);
    job.publish_holding(12);

    let lapsed = logged(capture, LAPSED);
    let assigned = logged(capture, ASSIGNED);
    pause_container(kafka.container()).unwrap();
    // Elapsed time is the property: librdkafka's `session.timeout.ms` has to
    // pass with no answer from the broker.
    wait_until(HANG, "the member's session lapses", || {
        logged(capture, LAPSED) > lapsed
    });
    unpause_container(kafka.container()).unwrap();

    job.wait_checked();
    job.release();
    wait_until(HANG, "the feed accepts another assignment", || {
        logged(capture, ASSIGNED) > assigned
    });
    job.wait_drained();
    // The member that rejoined commits up to an unfinished unit too.
    job.publish_holding(12);
    job.release();
    job.finish();
}
