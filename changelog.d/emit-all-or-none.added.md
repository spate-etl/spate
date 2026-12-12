**A deserializer can emit all of a payload's records or none of them** (`spate-core`, `spate`)

`spate_core::deser::emit_all_or_none` takes the decoded records of one payload and emits them only when none failed. On the first error it returns that error at once, with no record of the payload emitted and no later record read. A deserializer that splits a payload into records uses it to fail the whole payload: a payload that fails after emitting some records loses the rest under the chain's `Skip` policy.
