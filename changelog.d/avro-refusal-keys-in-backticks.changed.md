**The Avro deserializer's refusals put other keys in backticks** (`spate-avro`)

A missing `schema` in mode `raw` or `single_object` now names the other keys in backticks, and reads ``deserializer.avro.schema: is required in mode `raw` (`inline` or `path`)``. The same values are refused as before.
