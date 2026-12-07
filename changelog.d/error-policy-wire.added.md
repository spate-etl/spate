**One shared config type for a `skip | fail` key** (`spate-core`, `spate`)

`spate_core::config::ErrorPolicyWire` is the config form of `ErrorPolicy`, spelled `skip` or `fail`. A connector's config type can read its own `skip | fail` key into it, in place of an enum of its own, and convert it with `ErrorPolicy::from`. The stage that reads the key says what `skip` and `fail` do there. The type has no default, so each field states its own. The `chunk.encode_policy` key reads it, and its spelling and default are unchanged.
