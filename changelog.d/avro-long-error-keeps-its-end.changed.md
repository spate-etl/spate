**A long Avro schema error keeps its start and its end** (`spate-avro`)

When the reason a registry schema cannot be used is longer than 512 characters, Spate shows its first 256 and last 256 characters with `…` between them. The error for a registry reply that does not parse is cut the same way. In previous versions both showed the first 512 characters. These errors can quote a schema or a reply and then say what is wrong with it, so the end was lost. For example, the refusal of a `duration` field with a long `doc` now ends with the deserializers that support it.
