//! The location a wait's panic carries when it reaches its bound.

use spate_core::checkpoint::Checkpointer;
use spate_core::record::PartitionId;
use spate_core::source::{LaneId, Source, SourceCtx};
use spate_test::{LogCapture, scripted_source, wait_for_value, wait_until};
use std::cell::RefCell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Once;
use std::time::Duration;

thread_local! {
    static PANICKED_AT: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// The file `f` panics from. The hook is the process's, so it records on the
/// panicking thread, apart from tests running beside this one.
fn panicked_in(f: impl FnOnce()) -> String {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let default = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let file = info.location().map(|at| at.file().to_owned());
            PANICKED_AT.with(|at| *at.borrow_mut() = file);
            default(info);
        }));
    });
    catch_unwind(AssertUnwindSafe(f)).expect_err("the wait reaches its bound");
    PANICKED_AT.with(RefCell::take).expect("a location")
}

/// Pins that a wait that reaches its bound panics at its caller, which
/// tells apart two waits with one description.
#[test]
fn a_hung_wait_names_its_caller() {
    let at = panicked_in(|| wait_until(Duration::ZERO, "the flag", || false));
    assert_eq!(at, file!(), "wait_until");
    let at = panicked_in(|| {
        wait_for_value(Duration::ZERO, "the value", || 1, |_| false);
    });
    assert_eq!(at, file!(), "wait_for_value");
}

#[test]
fn a_hung_log_wait_names_its_caller() {
    let capture = LogCapture::new();
    let at = panicked_in(|| capture.wait_for(Duration::ZERO, "a line", || None));
    assert_eq!(at, file!(), "wait_for");
    let at = panicked_in(|| {
        capture.wait_for_line(Duration::ZERO, "ready");
    });
    assert_eq!(at, file!(), "wait_for_line");
}

#[test]
fn a_hung_source_wait_names_its_caller() {
    let checkpointer = Checkpointer::new();
    let (mut source, script) = scripted_source();
    source.open(SourceCtx::new(checkpointer.handle())).unwrap();
    let at = panicked_in(|| script.wait_committed(Duration::ZERO, PartitionId(0), 1));
    assert_eq!(at, file!(), "wait_committed");
    script.assign_lanes(&[(LaneId(0), PartitionId(0))]);
    let probe = script.revoke_lanes(&[LaneId(0)]);
    let at = panicked_in(|| probe.wait(Duration::ZERO));
    assert_eq!(at, file!(), "the drain probe");
}
