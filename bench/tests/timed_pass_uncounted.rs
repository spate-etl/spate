//! The timed pass of a measured case runs with the allocation counters still,
//! and a later pass of the same routine counts.
//!
//! A test binary of its own, because it installs the counting allocator.

use std::sync::Mutex;

use spate_bench::alloc::{self, Counting};

#[global_allocator]
static ALLOC: Counting = Counting;

/// Whether each pass of the routine moved the counters, in order.
static PASSES: Mutex<Vec<bool>> = Mutex::new(Vec::new());

#[test]
fn the_timed_pass_leaves_the_counters_still() {
    let suite = spate_bench::suite("spate-bench")
        .case(
            "allocates",
            |_, _| (),
            |b, ()| {
                b.iter(|| {
                    let before = alloc::snapshot();
                    let block = std::hint::black_box(vec![1u8; 1 << 16]);
                    let moved = alloc::snapshot().since(before).count > 0;
                    PASSES.lock().expect("unpoisoned").push(moved);
                    block
                });
            },
        )
        .done();
    let args = [
        "--run",
        "allocates",
        "--seed",
        "1",
        "--iters",
        "1",
        "--replicate",
        "0",
        "--warmup-ms",
        "0",
    ]
    .map(str::to_owned);

    let code = spate_bench::protocol::run(&suite, "spate-bench", "t", &args);

    assert_eq!(code, 0);
    assert_eq!(*PASSES.lock().expect("unpoisoned"), [false, true]);
}
