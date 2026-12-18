//! `raise_to` only raises the soft descriptor limit, up to and never past the
//! hard one, and leaves the hard limit as it found it.
//!
//! One test in its own binary: it changes the process's descriptor limits,
//! and `cargo test` shares one process across a binary.
#![cfg(unix)]

use spate_test_support::descriptors::{Limit, limit, raise_to, set_limit, set_soft_limit};

fn count(n: libc::rlim_t) -> usize {
    usize::try_from(n).expect("a descriptor count")
}

#[test]
fn raise_to_raises_the_soft_limit_up_to_the_hard_one() {
    let start = limit().expect("getrlimit");

    // A raise from below, which leaves the hard limit alone.
    set_soft_limit(start.soft - 1).expect("lower the soft limit");
    raise_to(count(start.soft)).expect("raise to the start");
    assert_eq!(limit().expect("getrlimit"), start);

    // A lower figure leaves a higher soft limit where it is.
    raise_to(count(start.soft - 1)).expect("a lower figure");
    assert_eq!(limit().expect("getrlimit"), start);

    // The hard limit at the soft one: a raise past it is refused, and names
    // both figures.
    let capped = Limit {
        soft: start.soft,
        hard: start.soft,
    };
    set_limit(capped).expect("lower the hard limit");
    let err = raise_to(count(capped.hard + 1)).expect_err("past the hard limit");
    let message = err.to_string();
    assert!(
        message.contains(&(capped.hard + 1).to_string())
            && message.contains(&capped.hard.to_string()),
        "{message}"
    );
    assert_eq!(limit().expect("getrlimit"), capped);

    // The kernel refuses a soft limit above the hard one.
    set_soft_limit(capped.hard + 1).expect_err("soft above hard");
    assert_eq!(limit().expect("getrlimit"), capped);

    // A raise to exactly the hard limit.
    set_soft_limit(capped.hard - 1).expect("lower the soft limit");
    raise_to(count(capped.hard)).expect("raise to the hard limit");
    assert_eq!(limit().expect("getrlimit"), capped);
}
