use super::*;
use crate::{ClickHouseRow, test_startup};
use clickhouse::test::{Mock, handlers};
use serde::Serialize;
use spate_core::clock::SyncClock;
use spate_core::config::ComponentConfig;
use spate_core::deser::Owned;

mod credentials;
mod recheck;
mod requests;
mod router;
mod settings;
mod startup;
mod tls;

/// The `clickhouse` store most sections name: one `http://` replica.
const STORE: &str = "shards: [{replicas: [\"http://a:8123\"]}]\n";

/// `body` as the `sink: { clickhouse: ... }` section of a loaded
/// pipeline config, naming a `ch` store holding [`STORE`], so its errors
/// start at `sink.clickhouse`.
fn component(body: &str) -> ComponentConfig {
    placed(STORE, body)
}

/// `body` as the `sink:` section, naming a `ch` store holding `store`.
fn placed(store: &str, body: &str) -> ComponentConfig {
    loaded(store, "sink:\n  store: ch\n  clickhouse:\n", "    ", body)
        .sink_config("default")
        .expect("declared")
        .clone()
}

/// `body` as the `sinks: { eu: { clickhouse: ... } }` entry of a loaded
/// pipeline config, naming a `ch` store holding `store`.
fn sinks_entry_over(store: &str, body: &str) -> ComponentConfig {
    loaded(
        store,
        "sinks:\n  eu:\n    store: ch\n    clickhouse:\n",
        "      ",
        body,
    )
    .sink_config("eu")
    .expect("declared")
    .clone()
}

fn loaded(
    store: &str,
    header: &str,
    indent: &str,
    body: &str,
) -> spate_core::config::PipelineConfig {
    let indent_by =
        |text: &str, by: &str| -> String { text.lines().map(|l| format!("{by}{l}\n")).collect() };
    spate_core::config::PipelineConfig::from_str(&format!(
        "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n\
         stores:\n  ch:\n    clickhouse:\n{}{header}{}",
        indent_by(store, "      "),
        indent_by(body, indent),
    ))
    .expect("loads")
}

/// A store built in code over one shard of `urls`.
fn store(urls: &[&str]) -> ClickHouseStoreConfig {
    shards(&[urls])
}

/// A store built in code with one shard per entry of `urls`.
fn shards(urls: &[&[&str]]) -> ClickHouseStoreConfig {
    ClickHouseStoreConfig::new(
        urls.iter()
            .map(|replicas| {
                ClickHouseShardSection::new(replicas.iter().map(|&u| u.into()).collect())
            })
            .collect(),
    )
}

/// [`ClickHouseSinkBuilder::new`] with `system_roots` standing in for the
/// host's trust store.
fn build(
    cfg: ClickHouseSinkConfig,
    store: &ClickHouseStoreConfig,
    system_roots: impl FnOnce() -> SystemRoots,
) -> Result<ClickHouseSinkBuilder, ConfigError> {
    store.validate()?;
    build_with(
        cfg,
        &SectionPath::sink(COMPONENT_TYPE),
        store,
        &SectionPath::unplaced(COMPONENT_TYPE),
        system_roots,
    )
}

/// The text of a refusal, which must be a [`ConfigError::Component`].
fn refusal<T: std::fmt::Debug>(result: Result<T, ConfigError>) -> String {
    let err = result.expect_err("must be refused");
    assert!(matches!(err, ConfigError::Component { .. }), "{err:?}");
    err.to_string()
}

#[derive(Serialize, ClickHouseRow)]
struct IdOnly {
    id: u64,
}

#[derive(Serialize, ClickHouseRow)]
struct IdName {
    id: u64,
    name: String,
}

const MINIMAL: &str = "table: orders\n";

fn id_column() -> Vec<crate::schema::ColumnRow> {
    crate::testing::system_columns(&[("id", "UInt64", "")])
}

/// One `system.tables` row of a `Distributed` table, as a mock answers it.
#[derive(Serialize, clickhouse::Row)]
struct EngineRow {
    engine: String,
    engine_full: String,
}

/// Queues the table engine and the cluster at `weights`, as the endpoint
/// answers the start of a re-read.
fn answer_listing(mock: &Mock, weights: &[u32]) {
    mock.add(handlers::provide([EngineRow {
        engine: "Distributed".into(),
        engine_full: "Distributed('prod', '', 't', xxHash64(id))".into(),
    }]));
    mock.add(handlers::provide(crate::testing::system_clusters(
        weights, None,
    )));
}

fn with_check_endpoint(mut cfg: ClickHouseSinkConfig, url: &str) -> ClickHouseSinkConfig {
    let mut block = ClickHouseDistributedSection::new("db.t_dist");
    block.endpoint = Some(url.into());
    cfg.distributed = Some(block);
    cfg
}
