//! `check` and the figures with `Probe` as the global allocator.
//!
//! Its own binary, because the global allocator is the binary's.

#![cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64"))]

use std::hint::black_box;
use std::sync::{Barrier, mpsc};
use std::thread;

use spate_test_support::arena::{Probe, check, snapshot};

#[global_allocator]
static ALLOC: Probe = Probe;

/// With `Probe` installed, `check` passes, and a `Vec` one thread made and
/// another grows reads as a foreign growth.
#[test]
fn an_installed_probe_passes_check_and_reads_a_foreign_growth() {
    assert_eq!(check(), Ok(()));

    let done = &Barrier::new(2);
    let (tx, rx) = mpsc::channel();
    let counts = thread::scope(|scope| {
        // The maker stays alive until the grower is done, so glibc cannot
        // hand the maker's arena to the grower.
        scope.spawn(move || {
            tx.send(Vec::<u8>::with_capacity(4096)).unwrap();
            done.wait();
        });
        let mut made = rx.recv().unwrap();
        let before = snapshot();
        scope
            .spawn(move || {
                made.reserve_exact(16 * 4096);
                black_box(&made);
                drop(made);
                done.wait();
            })
            .join()
            .unwrap();
        snapshot().since(before)
    });
    assert!(counts.foreign_reallocs >= 1, "{counts:?}");
}
