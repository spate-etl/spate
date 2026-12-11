**Breaking:** **A ClickHouse replica or `distributed_check.endpoint` URL with a query fails at load** (`spate-clickhouse`)

The client replaces a URL's query on every request, so a `?user=`, `?password=` or any other parameter in these URLs was never sent. A `?database=` set the database only when the sink set none. Such a URL, and one ending in a bare `?`, now fails at load with `carries a query; …`, naming the store's `username` and `password` and the sink's `database` and `settings`. Move each parameter to the key that refusal names.
