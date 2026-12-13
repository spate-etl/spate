use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[clickhouse(krate = "nope", schema = "nope")]
#[clickhouse]
struct Order {
    id: u64,
    #[clickhouse(rename = "wire")]
    #[serde(flatten)]
    extra: Extra,
}

struct Extra {
    region: String,
}

fn main() {}
