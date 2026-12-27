//! The shim writer the xtask integration tests share.
//!
//! The test reads `/proc`, so this binary is empty off Linux.
#![cfg(target_os = "linux")]

use std::io::Read;
use std::process::Command;
use std::sync::mpsc::{self, TryRecvError};
use std::time::Duration;

mod support;

/// Reaching it means the test hung.
const HANG: Duration = Duration::from_secs(60);

/// A child that another test starts inherits every file this process has open,
/// and Linux refuses to run a file that is open for writing. Regression for
/// #1840.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a scope would join a thread that a failed wait leaves blocked"
)]
fn this_process_never_holds_a_shim_open_for_writing() {
    let scratch = support::Scratch::new("spate-xtask-shim-writer").unwrap();
    let dir = scratch.dir().canonicalize().unwrap();
    let path = dir.join("tool");
    assert!(
        Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    // Read and write, so no open of the fifo waits for its other end.
    let mut fifo = std::fs::File::options()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();

    let (done, returned) = mpsc::channel();
    std::thread::spawn(move || {
        // More than the fifo holds, so the writer blocks with it open.
        support::shim(&dir, "tool", &"x".repeat(100 << 10));
        done.send(())
    });
    let (first, opened) = mpsc::channel();
    std::thread::spawn(move || {
        fifo.read_exact(&mut [0]).unwrap();
        drop(first.send(fifo));
    });
    let fifo = opened.recv_timeout(HANG).expect("the shim is written");

    let held = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.unwrap().path()).ok())
        .filter(|target| *target == path)
        .count();
    assert_eq!(
        returned.try_recv(),
        Err(TryRecvError::Empty),
        "the writer is still blocked"
    );
    assert_eq!(held, 1, "the fifo this test opened is the only one");

    let mut rest = std::fs::File::open(&path).unwrap();
    drop(fifo);
    std::io::copy(&mut rest, &mut std::io::sink()).unwrap();
    returned.recv_timeout(HANG).expect("the shim is complete");
}
