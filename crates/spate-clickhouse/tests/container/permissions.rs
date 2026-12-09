// ---- what the sink's account actually needs ------------------------------------
//
// The permissions page tells an operator which grants to hand the writer, and
// a claim there that is too generous costs a real deployment a grant it did
// not need. `system.columns` is row-filtered by what the user can already see,
// so `INSERT` on the target table is enough to introspect it. `system.tables`
// is filtered the same way, and `SHOW COLUMNS` on a `Distributed` table lets
// the `distributed_check` guard read its definition. This holds that page to a
// server rather than to reasoning.

use super::*;

/// A user granted only `INSERT` on one table reads that table's columns from
/// `system.columns`, sees nothing of a table it has no grant on, and inserts.
#[tokio::test]
#[ignore = "requires Docker"]
async fn insert_alone_reaches_system_columns() {
    let srv = Server::start_bare("admin-secret").await;
    for ddl in [
        "CREATE TABLE orders (id UInt64, name String, amount Nullable(Float64)) \
         ENGINE = MergeTree ORDER BY id \
         SETTINGS non_replicated_deduplication_window = 100",
        "CREATE TABLE ledger (id UInt64, name String, amount Nullable(Float64)) \
         ENGINE = MergeTree ORDER BY id",
        "CREATE USER writer IDENTIFIED BY 'writer-secret'",
        // The only grant. Notably not `SELECT ON system.columns`.
        "GRANT INSERT ON default.orders TO writer",
    ] {
        srv.admin.query(ddl).execute().await.expect("ddl");
    }

    let as_writer = async |table: &str| {
        try_sink_with::<Owned<Order>>(
            &srv.url,
            table,
            "username: writer\npassword: writer-secret\n",
            "",
        )
        .await
    };

    // The grant it holds: the fetch reads the table's columns and validates.
    let sink = as_writer("orders")
        .await
        .expect("INSERT alone reads system.columns");

    // And the write the grant is for goes through, managed settings included.
    let mut encoder = sink.encoder::<Owned<Order>>();
    let batch = encode_batch(
        &mut encoder,
        vec![Order {
            id: 1,
            name: "x".into(),
            amount: Some(2.5),
        }],
        "perm-1",
    )
    .expect("first-record check");
    sink.writer
        .write_batch(&sink.endpoints[0][0], &batch)
        .await
        .expect("write");
    let landed: u64 = srv
        .admin
        .query("SELECT count() FROM orders")
        .fetch_one()
        .await
        .expect("count");
    assert_eq!(landed, 1);

    // The grant it does not hold: `system.columns` returns no rows rather than
    // an error, so the table reads as absent.
    let err = as_writer("ledger")
        .await
        .expect_err("a table the writer cannot see");
    let msg = err.to_string();
    assert!(
        msg.contains("not found (or not visible to this user)"),
        "row filtering should read as an absent table, got: {msg}"
    );
}

/// Three accounts against one `Distributed` table. `SELECT ON system.tables`
/// leaves its row filtered out, `SHOW COLUMNS` on the table makes its
/// definition readable, and the topology read needs
/// `SELECT ON system.clusters`.
///
/// Regression for #415.
#[tokio::test]
#[ignore = "requires Docker"]
async fn distributed_check_sees_the_table_through_a_grant_on_it() {
    let srv = Server::start_bare("admin-secret").await;
    let cluster = single_shard_cluster(&srv.admin).await;

    let mut ddl = vec![
        "CREATE TABLE orders (id UInt64, name String, amount Nullable(Float64)) \
         ENGINE = MergeTree ORDER BY id"
            .to_owned(),
        format!(
            "CREATE TABLE orders_dist AS orders ENGINE = \
             Distributed('{cluster}', currentDatabase(), 'orders', xxHash64(name))"
        ),
    ];
    for (user, grants) in [
        (
            "sys_reader",
            ["SELECT ON system.clusters", "SELECT ON system.tables"].as_slice(),
        ),
        (
            "obj_reader",
            [
                "SELECT ON system.clusters",
                "SHOW COLUMNS ON default.orders_dist",
            ]
            .as_slice(),
        ),
        (
            "no_clusters",
            ["SHOW COLUMNS ON default.orders_dist"].as_slice(),
        ),
    ] {
        ddl.push(format!("CREATE USER {user} IDENTIFIED BY '{user}-secret'"));
        // Each account needs INSERT on the local table for the sink to build
        // at all, before the guard runs.
        ddl.push(format!("GRANT INSERT ON default.orders TO {user}"));
        for grant in grants {
            ddl.push(format!("GRANT {grant} TO {user}"));
        }
    }
    for stmt in &ddl {
        srv.admin.query(stmt).execute().await.expect("ddl");
    }

    let guard = async |user: &str| {
        try_sink_with::<Owned<Order>>(
            &srv.url,
            "orders",
            &format!("username: {user}\npassword: {user}-secret\n"),
            &format!(
                r#"
distributed_check:
  cluster: {cluster}
  table: orders_dist
  sharding_key: name
"#
            ),
        )
        .await
    };

    // The row stays filtered out, so the guard reports the table as absent.
    let err = guard("sys_reader")
        .await
        .expect_err("SELECT ON system.tables must not reveal the Distributed table");
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    let Some(spate_clickhouse::DistributedCheckError::Mismatch(msg)) = find_source(&err) else {
        panic!("the topology read must succeed, leaving the table as the failure: {err}");
    };
    assert!(
        msg.contains("`orders_dist`") && msg.contains("not found (or not visible to this user)"),
        "row filtering should read as an absent Distributed table, got: {msg}"
    );

    // The grant the page names, holding nothing on `system.tables`.
    guard("obj_reader")
        .await
        .expect("SHOW COLUMNS on the Distributed table must make its DDL readable");

    // `system.clusters` is not reached by any object grant.
    let err = guard("no_clusters")
        .await
        .expect_err("the topology read needs SELECT ON system.clusters");
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    let Some(spate_clickhouse::DistributedCheckError::Fetch { what, source, .. }) =
        find_source(&err)
    else {
        panic!("the topology read should be refused for lack of the grant, got: {err}");
    };
    assert_eq!(
        *what, "cluster topology",
        "the guard failed at the wrong query"
    );
    let reason = source.to_string();
    assert!(
        reason.contains("ACCESS_DENIED"),
        "the server should refuse the read outright, got: {reason}"
    );
    assert!(
        reason.contains("SELECT ON system.clusters"),
        "the refusal should name the grant the page prescribes, got: {reason}"
    );
}

/// A user granted only `INSERT` on one table passes the startup settings
/// check, which sends `SELECT 1` carrying `settings`.
#[tokio::test]
#[ignore = "requires Docker"]
async fn insert_alone_passes_the_settings_check() {
    let srv = Server::start_bare("admin-secret").await;
    for ddl in [
        "CREATE TABLE orders (id UInt64, name String, amount Nullable(Float64)) \
         ENGINE = MergeTree ORDER BY id",
        "CREATE USER writer IDENTIFIED BY 'writer-secret'",
        "GRANT INSERT ON default.orders TO writer",
    ] {
        srv.admin.query(ddl).execute().await.expect("ddl");
    }
    try_sink_with::<Owned<Order>>(
        &srv.url,
        "orders",
        "username: writer\npassword: writer-secret\n",
        "settings: { insert_quorum: \"0\" }\n",
    )
    .await
    .expect("INSERT alone passes the settings check");
}
