use super::*;

/// A sink connected to two replicas, each on its mock, that answer each
/// `distributed` query for `t_dist`, a two-shard `Distributed` table over
/// `t` sharded by `expr`, with weights 9 and 10.
async fn distributed_sink<F: crate::ClickHouseRowFamily>(expr: &str) -> ClickHouseSink {
    let mocks = [Mock::new(), Mock::new()];
    for mock in &mocks {
        mock.add(handlers::provide(id_column()));
        mock.add(handlers::provide::<u8>([1u8]));
    }
    let mock = &mocks[0];
    mock.add(handlers::provide([EngineRow {
        engine: "Distributed".into(),
        engine_full: format!("Distributed('prod', '', 't', {expr})"),
    }]));
    mock.add(handlers::provide(crate::testing::system_clusters(
        &[9, 10],
        None,
    )));
    mock.add(handlers::provide(crate::testing::system_columns(&[
        ("id", "UInt64", ""),
        ("name", "String", ""),
    ])));
    for (shard, mock) in mocks.iter().enumerate() {
        mock.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(shard),
        )));
    }
    let section = placed(
        &format!(
            "shards: [{{replicas: [\"{}\"]}}, {{replicas: [\"{}\"]}}]",
            mocks[0].url(),
            mocks[1].url()
        ),
        "table: t\ndistributed: { table: t_dist }",
    );
    ClickHouseSinkBuilder::from_component_config(&section)
        .unwrap()
        .connect::<F>()
        .await
        .expect("the mock answers every query")
}

/// The router places by the table's expression and the cluster's
/// weights as `connect` read them.
#[tokio::test]
async fn the_router_follows_the_placement_connect_read() {
    let sink = distributed_sink::<Owned<IdOnly>>("intHash64(id)").await;
    let router = sink.router::<Owned<IdOnly>>().expect("id is a row column");
    assert_eq!(router.shard_count(), 2);
    // Weights 9 and 10: remainder 8 is shard 0 and 9 is shard 1.
    assert_eq!((router.shard_for_hash(8), router.shard_for_hash(9)), (0, 1));
    let value = crate::testing::shard_hash(&router, &IdOnly { id: 42 });
    assert_eq!(value, Some(crate::hash::int_hash64(42)));
}

/// `router` names a key column the row does not have.
#[tokio::test]
async fn the_router_refuses_a_row_without_the_key_column() {
    let sink = distributed_sink::<Owned<IdOnly>>("cityHash64(name)").await;
    let err = sink.router::<Owned<IdOnly>>().unwrap_err().to_string();
    assert_eq!(
        err,
        "sink.clickhouse.distributed: sharding column `name` of `t_dist` is not among the \
         row's columns [\"id\"]"
    );
}

/// `router` without a `distributed` block is an error that names the
/// block.
#[tokio::test]
async fn the_router_needs_a_distributed_block() {
    let mock = Mock::new();
    mock.add(handlers::provide(id_column()));
    mock.add(handlers::provide::<u8>([1u8]));
    let section = placed(
        &format!("shards: [{{replicas: [\"{}\"]}}]", mock.url()),
        "table: t\n",
    );
    let sink = ClickHouseSinkBuilder::from_component_config(&section)
        .unwrap()
        .connect::<Owned<IdOnly>>()
        .await
        .unwrap();
    let err = sink.router::<Owned<IdOnly>>().unwrap_err().to_string();
    assert!(
        err.starts_with("sink.clickhouse.distributed: is not set;"),
        "{err}"
    );
}
