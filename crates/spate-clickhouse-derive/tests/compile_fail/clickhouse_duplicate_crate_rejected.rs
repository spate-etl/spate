use spate_clickhouse_derive::ClickHouseRow;

#[derive(ClickHouseRow)]
#[clickhouse(crate = "crate::facade", crate = "crate::other")]
#[clickhouse(crate = "crate::other")]
struct Order {
    id: u64,
}

mod facade {
    pub trait ClickHouseRow {
        const COLUMNS: &'static [&'static str];
    }
}

fn main() {}
