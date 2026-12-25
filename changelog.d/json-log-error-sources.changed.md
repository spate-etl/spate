**JSON logs list the causes of an error** (`spate-core`)

With JSON logs, an error recorded as a `dyn Error` field now adds a `<field>.sources` list with the message of each cause. In previous versions the log line held only the message of the error itself. Text logs are unchanged.
