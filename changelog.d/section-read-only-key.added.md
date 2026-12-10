**`SectionPath::read_only` refuses a key only reading uses** (`spate-core`)

A format's `encoder()` returns `SectionPath::read_only(field)` for a key only its deserializers read, when the key is set away from its default. The error sits at `<path>.<field>` and its text holds for any section the encoder was built from.
