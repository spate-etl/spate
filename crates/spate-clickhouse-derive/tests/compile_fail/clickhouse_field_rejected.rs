use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[clickhouse(crate = "crate::facade")]
struct Order {
    id: u64,
    #[clickhouse(rename = "wire")]
    name: String,
}

mod facade {
    pub trait ClickHouseRow {
        const COLUMNS: &'static [&'static str];
    }
}

fn main() {}
