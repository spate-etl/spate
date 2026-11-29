**`spate_core::clock::tokio::SharedClock` names a shared clock on the tokio runtime** (`spate-core`)

`spate_core::clock::tokio::SharedClock` is an `Arc` of the tokio `Clock` trait that is also `RefUnwindSafe`. It does for a clock on the tokio runtime what `spate_core::clock::SharedClock` does for a clock on OS threads. A public type that holds one stays `UnwindSafe` and `RefUnwindSafe`. In previous versions a type that held a tokio clock spelled out the `Arc<dyn Clock>` itself.
