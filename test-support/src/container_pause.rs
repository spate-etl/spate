//! Pausing a container, for a test of what a client does with a silent server.

use futures_util::FutureExt as _;
use testcontainers::{Container, Image};

/// Freezes every process in `container`. Its sockets stay open and answer
/// nothing.
///
/// # Errors
///
/// Fails, naming the container, when the runtime cannot pause it.
///
/// # Panics
///
/// Panics when called from inside a Tokio runtime.
pub fn pause_container<I: Image>(container: &Container<I>) -> Result<(), String> {
    finished(container.pause()).map_err(|e| format!("pause container {}: {e}", container.id()))
}

/// Resumes `container` after [`pause_container`].
///
/// # Errors
///
/// Fails, naming the container, when the runtime cannot resume it.
///
/// # Panics
///
/// Panics when called from inside a Tokio runtime.
pub fn unpause_container<I: Image>(container: &Container<I>) -> Result<(), String> {
    finished(container.unpause()).map_err(|e| format!("unpause container {}: {e}", container.id()))
}

/// The output of a `Container` call that testcontainers declares `async`. The
/// call blocks on the container's own runtime, so its first poll finishes it.
fn finished<T>(call: impl Future<Output = T>) -> T {
    call.now_or_never()
        .expect("the first poll blocks until the call returns")
}
