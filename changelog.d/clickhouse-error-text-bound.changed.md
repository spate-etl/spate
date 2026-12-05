**ClickHouse sink errors carry at most 512 characters of the client's text** (`spate-clickhouse`)

When an insert, a probe or a startup read fails, the sink's error carries at most 512 characters of the ClickHouse client's error text, with `…` where the text was cut. Logs and the pipeline's failure reason show the same bounded text. In previous versions the error carried the whole text, which holds the server's reply body, so a large reply from the server or a proxy in front of it reached every log line that reported the error.

When startup refuses a column type, the refusal shows at most 256 characters of it, with `…` where it was cut. In previous versions three refusals showed the type whole: an `AggregateFunction` column, a type name the Native format does not know, and the inner type of a `LowCardinality` column it cannot write.
