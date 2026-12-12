use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[serde(tag = "kind")]
struct Order {
    order_id: u64,
}

fn main() {}
