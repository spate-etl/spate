use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[serde(transparent)]
struct Order {
    order_id: u64,
}

fn main() {}
