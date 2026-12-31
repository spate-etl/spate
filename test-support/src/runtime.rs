//! A tokio runtime for a test that waits on its own thread.

/// Builds a multi-thread runtime with one worker, which runs spawned tasks
/// while the test's thread waits outside the runtime.
///
/// # Panics
///
/// When the runtime cannot be built.
pub fn one_worker_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("build a runtime with one worker")
}
