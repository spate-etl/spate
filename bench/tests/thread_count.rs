//! [`spate_bench::rusage::thread_count`] against a thread this test starts.
//!
//! A test binary of its own, because the count is process-wide: a sibling
//! test starting or ending a thread would change the answer.

use std::sync::mpsc;

use spate_bench::rusage::thread_count;

#[test]
fn a_parked_thread_raises_the_count_by_one() {
    let before = thread_count().expect("this platform reports a thread count");

    let (release, parked) = mpsc::channel::<()>();
    // The spawn returns once the OS thread exists, so it is counted from here.
    let thread = spate_core::task::spawn_thread("parked", move || {
        let _ = parked.recv();
    })
    .expect("spawn a thread");
    let during = thread_count().expect("readable");

    release
        .send(())
        .expect("the thread is parked on the channel");
    thread.join().expect("the thread exits cleanly");

    // Only the rise is asserted: macOS can still count a thread that has just
    // been joined.
    assert_eq!(
        during,
        before + 1,
        "before {before}, with one more thread {during}"
    );
}
