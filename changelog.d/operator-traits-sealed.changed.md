**Breaking:** **`Assemble` and `StageLifecycle` are sealed, and `TypedChain` and `CollectorFor` are no longer public** (`spate-core`, `spate`)

Code outside Spate cannot implement `spate_core::ops::Assemble` or `spate_core::ops::StageLifecycle`. In previous versions it could, but no public API could add such a type to a chain. To write an operator, implement `Stage` and add it to a chain with `ChainBuilder::stage`.

`TypedChain` and `CollectorFor` are no longer exported from `spate_core::ops`, or from `spate`, which re-exports it. No public API took or returned either: a built chain is a `Box<dyn RunnableChain>`, and a `Stage` bounds its output by `Collector`.

The builder's stage types, such as `Root`, `MapPart` and `Map`, stay public, so code that writes out a builder's type still compiles.
