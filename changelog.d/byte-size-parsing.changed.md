**A byte size with a no-break space before its unit fails at load** (`spate-core`, `spate-kafka`, `spate-object-store`)

A byte size in the config, such as `batch.max_bytes: 64 MiB`, now accepts only ordinary spaces and tabs between the number and the unit. A no-break space, another Unicode space or a line break there is refused as an unknown unit. In previous versions these sizes loaded.

A size with a decimal point can now differ by one byte. For example, `67.1GB` is now 67100000000 bytes and was 67099999999. The difference can be larger from `PB` up. Whole-number sizes are unchanged.

A size copied from a web page can carry a no-break space. If a size is refused, retype the space or remove it.
