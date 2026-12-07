**A connector config can carry a `skip` or `fail` key** (`spate-core`, `spate`)

`spate_core::config::ErrorPolicyWire` is the config form of `ErrorPolicy`, spelled `skip` or `fail`. A connector's config type deserializes it and converts it with `ErrorPolicy::from`. It has no default, so each field states its own. The `chunk.encode_policy` key reads it, and its spelling and default are unchanged.
