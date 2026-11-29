**A raw payload at a chosen offset for deserializer tests** (`spate-test`)

`spate_test::raw_payload_at` builds the same keyless payload as `raw_payload`, with the offset you pass. A test can use it to check that a deserializer copies the source offset onto each record it emits.
