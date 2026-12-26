//! Names for Docker resources.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// A Docker-safe name that starts with `tag`, for a network or a container, or
/// for a queue, a bucket or a password inside one.
///
/// `spate_test::unique_name` is distinct within one process only. Docker
/// names are shared by every process on the host, and a run that aborts
/// leaves its containers and networks behind, so this name also carries the
/// process id and the time. The counter keeps two calls in one process apart
/// when the clock reads the same value for both, as macOS's coarse
/// `SystemTime` can.
///
/// A request left over from a removed container can reach the next one, where
/// it takes effect if the name and the login match. A name that differs between
/// runs makes the next server refuse it.
///
/// # Panics
///
/// When the system clock reads earlier than the Unix epoch.
#[must_use]
pub fn docker_name(tag: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    #[expect(
        clippy::disallowed_methods,
        reason = "this crate does without `spate-core`, which holds `wall_now`"
    )]
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_nanos();
    format!("{tag}-{}-{}-{n}", std::process::id(), nanos % 1_000_000)
}

#[cfg(test)]
mod tests {
    use super::docker_name;

    /// A name is the tag, the process id, the clock's nanoseconds within the
    /// millisecond and a counter, and two calls in a row differ.
    #[test]
    fn a_name_carries_the_process_and_differs_on_each_call() {
        let first = docker_name("net");
        let second = docker_name("net");
        assert_ne!(first, second);
        for name in [&first, &second] {
            let parts: Vec<&str> = name.split('-').collect();
            let [tag, pid, time, _counter] = parts[..] else {
                panic!("four parts in {name}");
            };
            assert_eq!(tag, "net");
            assert_eq!(pid, std::process::id().to_string());
            assert!(time.parse::<u64>().unwrap() < 1_000_000, "{name}");
        }
    }
}
