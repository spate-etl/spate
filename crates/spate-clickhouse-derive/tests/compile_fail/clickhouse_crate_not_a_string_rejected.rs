use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[clickhouse(crate = 5)]
struct Order {
    id: u64,
}

fn main() {}
