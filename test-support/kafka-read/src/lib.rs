//! Reads the messages of a topic under `spate_test`'s wait, for the Kafka
//! tests.
//!
//! This is a crate of its own because it depends on spate-test, and
//! spate-test's own tests depend on `spate-test-support`. In that crate the
//! dependency would close a cycle that builds spate-test twice.

use rdkafka::consumer::BaseConsumer;
use rdkafka::message::BorrowedMessage;
use spate_test::HANG;
use std::time::Duration;

/// How many values [`read_kept`] waits for.
#[derive(Clone, Copy, Debug)]
pub enum Take {
    /// Stop at `n`.
    Exactly(usize),
    /// Wait for `n`, then keep every message already ready, so a test sees
    /// a record written more often than it asks for.
    AtLeast(usize),
}

/// The values `keep` returns for the messages `consumer` reads, as many as
/// `take` asks for; `what` names them in a hang. A failed poll counts as
/// nothing read yet, and a hang prints the last one.
///
/// # Panics
///
/// If `take` is not met within [`HANG`].
pub fn read_kept<T>(
    consumer: &BaseConsumer,
    take: Take,
    what: &str,
    mut keep: impl FnMut(&BorrowedMessage<'_>) -> Option<T>,
) -> Vec<T> {
    let (n, exact) = match take {
        Take::Exactly(n) => (n, true),
        Take::AtLeast(n) => (n, false),
    };
    let mut got = Vec::new();
    let mut failed = None;
    spate_test::wait_for_value(
        HANG,
        what,
        || {
            while !exact || got.len() < n {
                match consumer.poll(Duration::from_millis(100)) {
                    Some(Ok(message)) => {
                        failed = None;
                        got.extend(keep(&message));
                    }
                    // Ends the turn, so error events cannot hold it open.
                    Some(Err(e)) => {
                        failed = Some(e.to_string());
                        break;
                    }
                    None => break,
                }
            }
            (got.len(), failed.clone())
        },
        |(kept, _)| *kept >= n,
    );
    got
}
