**An operator can be written as a `Stage` and added with `ChainBuilder::stage`** (`spate-core`)

`Stage` is a trait for an operator a closure cannot express: one with a hook at the end of each batch, one whose output borrows from state it holds, or a fallible step that emits zero or several records. `ChainBuilder::stage(stage, policy)` adds it to a chain. The stage receives each record's payload and writes to a `StageOutput`. `emit` forwards a payload with the record's metadata and acknowledgment, `error` reports a record-level error under the stage's `ErrorPolicy`, and `fail` stops the pipeline. The stage reports the `spate_operator_*` families under `component="<component>.<idx>_<COMPONENT_TYPE>"`, as the built-in combinators do.

The custom operators guide described implementing `Collector` and `StageLifecycle` directly, which no public API could add to a chain. It now describes `Stage`.
