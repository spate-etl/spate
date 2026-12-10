**A `Secret` type holds a credential from a configuration** (`spate-core`)

`spate::config::Secret` holds a password, a token or a passthrough value that may carry one. It decodes from a YAML string. Its `Debug` prints `<redacted>`, it implements neither `Display` nor `Serialize`, and `Secret::expose` returns the value. A config type that holds a credential as `Option<Secret>`, or a passthrough map as `BTreeMap<String, Secret>`, can derive `Debug` and keep the value out of its output. A `Secret` does not clear its memory when dropped.
