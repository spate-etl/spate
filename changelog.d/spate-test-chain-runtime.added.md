**`chain_runtime` assembles a test pipeline around your own chain** (`spate-test`)

`spate_test::chain_runtime` builds a runtime from a pipeline, a source, a sink, the runtime options and a closure that builds the chain. Signal handling is off, as it is in `passthrough_runtime`. Use it when a test needs its own deserializer, operators, error policy or router. `passthrough_runtime` still builds a chain that passes payloads through unchanged.
