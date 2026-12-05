**Breaking:** **`RunnableChain` is sealed** (`spate-core`, `spate`)

Code outside Spate cannot implement `spate_core::ops::RunnableChain`. A chain comes from the chain builder, through `SinkedChain::build`, `ChainFactory::make` or `RoutedSplit::build`. In previous versions any type could implement the trait and be returned from the `Pipeline::chains` factory, but such a chain had none of the builder's handling: the deserializer error policy and metrics, and each stage's batch-end, flush and fatal-error steps. To write an operator, implement `Stage` and add it with `ChainBuilder::stage`.

Code that names `Box<dyn RunnableChain>` or calls a built chain's methods, such as `push_batch` and `flush` in a test, still compiles.
