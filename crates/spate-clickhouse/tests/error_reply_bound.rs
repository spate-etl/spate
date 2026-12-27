//! A replica's error reply of any size reaches the error a pipeline's
//! ClickHouse sink fails to connect with cut to the shared bound.

use spate_clickhouse::{ClickHouseRow, ClickHouseSinkBuilder};
use spate_core::config::PipelineConfig;
use spate_core::deser::Owned;
use spate_core::error::{ClientError, ConnectError, REPLY_TEXT_MAX_CHARS, chain, find_source};
use spate_core::pipeline::Pipeline;

#[derive(Clone, Debug, serde::Serialize, ClickHouseRow)]
struct Row {
    id: u64,
}

/// The error `connect` returns for a sink whose one replica answers the schema
/// read with `500` and `body`.
fn connect_error(body: String) -> ConnectError {
    let url = spate_test_support::reply_server("500 Internal Server Error", body);
    let config = format!(
        r#"
pipeline: {{ name: error-reply-bound, threads: 1, io_threads: 1 }}
admin: {{ listen: none }}
metrics: {{ exporter: none }}
source: {{ scripted: {{}} }}
stores:
  warehouse:
    clickhouse:
      shards:
        - replicas: ["{url}"]
sink:
  store: warehouse
  clickhouse:
    table: orders
    compression: none
"#
    );
    let pipeline =
        Pipeline::from_config(PipelineConfig::from_str(&config).expect("config")).expect("builder");
    let section = pipeline
        .config()
        .sink_config("default")
        .expect("sink config");
    let builder = ClickHouseSinkBuilder::from_component_config(section).expect("sink");
    match pipeline.block_on(builder.connect::<Owned<Row>>()) {
        Ok(_) => panic!("a 500 on the schema read must fail startup"),
        Err(err) => err,
    }
}

/// The text of the client's error `err` holds.
fn held_text(err: &ConnectError) -> String {
    find_source::<ClientError>(err)
        .expect("the client's error is held")
        .to_string()
}

/// An error reply of `len` characters and then the error's name and the
/// version, as ClickHouse ends one.
fn reply(len: usize) -> String {
    format!("{}{REPLY_END}", "x".repeat(len))
}

const REPLY_END: &str = ". (UNKNOWN_IDENTIFIER) (version 26.8.70.13 (official build))";

#[test]
fn a_large_error_reply_is_cut_in_the_connect_error() {
    let err = connect_error(reply(1 << 20));
    let held = held_text(&err);
    assert_eq!(held.chars().count(), REPLY_TEXT_MAX_CHARS + 1, "{held}");
    assert!(held.contains("x…x"), "{held}");
    assert!(held.ends_with(REPLY_END), "{held}");
    let shown = chain(&err);
    assert!(shown.ends_with(&format!(": {held}")), "{shown}");
    let uncut = "x".repeat(REPLY_TEXT_MAX_CHARS);
    for text in [&shown, &format!("{err:?}")] {
        assert!(!text.contains(&uncut), "{} bytes", text.len());
    }
    assert_eq!(held_text(&connect_error(reply(10 << 20))), held);
}
