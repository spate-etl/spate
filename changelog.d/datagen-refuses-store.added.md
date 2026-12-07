**The datagen source refuses a `store:`** (`spate-datagen`)

A `store:` beside `datagen:` fails with an error at `source.store` when the source is built from its section, before the pipeline starts. The datagen source connects to nothing, so it has no settings to read from a store. Keep its settings in the `datagen:` body.
