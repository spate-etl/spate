use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[serde(into = "OrderWire")]
struct Order {
    order_id: u64,
}

fn main() {}
