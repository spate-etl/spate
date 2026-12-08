**`PayloadEncoder` writes one record as one self-contained payload** (`spate-core`)

`sink::PayloadEncoder` encodes one record as a payload that a reader decodes on its own, such as a message body, with no delimiter, key or headers. A format implements it once and a message sink wraps it, so the sink can write any format. Its errors are classed as `RowEncoder`'s are. `BytesPassthrough` implements it and writes each payload as it came.
