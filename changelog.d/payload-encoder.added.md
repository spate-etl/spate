**`PayloadEncoder` writes one record as one self-contained payload** (`spate-core`)

`sink::PayloadEncoder` encodes one record as a payload that a reader decodes on its own, such as a message body, with no delimiter, key or headers. A message sink can wrap it to write any format that implements it. Its errors are classed as `ChunkEncoder`'s are. `BytesPassthrough` implements it and writes each payload as it came.
