**Breaking:** **A schema registry `url` with a query fails at load** (`spate-avro`)

The registry client never sent a query from the store's `url`, so a `?token=` or any other parameter there was dropped on every request. Such a URL, and one ending in a bare `?`, now fails at load with `carries a query; …`, naming the store's `username` and `password`. Remove the query, and move a login to those keys.
