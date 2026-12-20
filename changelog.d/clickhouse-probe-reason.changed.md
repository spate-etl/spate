**A failed ClickHouse readiness probe says it was running `SELECT 1`** (`spate-clickhouse`)

The error of a ClickHouse replica that fails its readiness probe now reads `running SELECT 1`, followed by the client's error, such as `running SELECT 1: bad response: Service Unavailable`. In previous versions it read `probing the replica`. A log search or alert that matches `probing the replica` needs updating. A trust-store failure still adds its hint after the reason.
