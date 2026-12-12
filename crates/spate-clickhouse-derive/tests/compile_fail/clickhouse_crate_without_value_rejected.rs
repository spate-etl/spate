use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[clickhouse(crate)]
struct Order {
    id: u64,
}

fn main() {}
