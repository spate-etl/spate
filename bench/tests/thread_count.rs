//! [`spate_bench::rusage::thread_count`] and [`CountedThread`] against threads
//! this test starts.
//!
//! A test binary of its own, because the count is process-wide: a sibling
//! test starting or ending a thread would change the answer.

use std::sync::mpsc;

use spate_bench::rusage::{CountedThread, thread_count};
use spate_test::{HANG, wait_until};

/// A parked thread raises the count by one and reads counted. Once joined,
/// it reads uncounted exactly when the count is back where it started, in
/// both orders of asking.
#[test]
fn a_thread_is_counted_until_the_kernel_reaps_it() {
    let before = thread_count().expect("this platform reports a thread count");

    // The count falls first: the thread then reads uncounted.
    let (mark, during, thread) = parked_thread();
    assert_eq!(
        during,
        before + 1,
        "before {before}, with one more thread {during}"
    );
    assert!(
        mark.is_counted()
            .expect("the parked thread's state is readable"),
        "a parked thread reads counted"
    );
    thread.join().expect("the thread exits cleanly");
    wait_until(HANG, "the joined thread leaves the count", || {
        thread_count() == Some(before)
    });
    assert!(
        !mark
            .is_counted()
            .expect("the reaped thread's state is readable"),
        "a thread the count has dropped reads uncounted"
    );

    // The thread reads uncounted first: the count has then fallen.
    let (mark, _, thread) = parked_thread();
    thread.join().expect("the thread exits cleanly");
    wait_until(HANG, "the joined thread reads uncounted", || {
        !mark
            .is_counted()
            .expect("the joined thread's state is readable")
    });
    assert_eq!(
        thread_count(),
        Some(before),
        "the count once the thread reads uncounted"
    );
}

/// A thread that sends its [`CountedThread`] and then parks until it is
/// released, with the count read while it is parked. Joining the handle
/// releases it.
fn parked_thread() -> (CountedThread, u64, ParkedThread) {
    let (release, parked) = mpsc::channel::<()>();
    let (send_mark, mark) = mpsc::channel();
    let handle = spate_core::task::spawn_thread("parked", move || {
        send_mark
            .send(CountedThread::current().expect("this platform names a thread"))
            .expect("the test waits for the mark");
        let _ = parked.recv();
    })
    .expect("spawn a thread");
    let mark = mark.recv().expect("the thread sends its mark");
    let during = thread_count().expect("readable");
    (mark, during, ParkedThread { release, handle })
}

/// A parked thread and the sender that releases it.
struct ParkedThread {
    release: mpsc::Sender<()>,
    handle: spate_core::task::ThreadHandle<()>,
}

impl ParkedThread {
    fn join(self) -> std::thread::Result<()> {
        self.release
            .send(())
            .expect("the thread is parked on the channel");
        self.handle.join()
    }
}
