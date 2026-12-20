**A failed ClickHouse readiness probe says it was running `SELECT 1`** (`spate-clickhouse`)

When a ClickHouse replica answers its readiness probe's `SELECT 1` with an error, that error now reads `running SELECT 1`, followed by the client's error. In previous versions it read `probing the replica`. A trust-store failure still adds its hint after `running SELECT 1`.
