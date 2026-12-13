use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[clickhouse(crate = "not a path")]
struct Order {
    id: u64,
}

fn main() {}
