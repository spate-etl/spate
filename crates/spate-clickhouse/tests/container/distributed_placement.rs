// ---- placement against the server's own Distributed inserts ----------------
//
// One server hosts three-shard clusters whose shards are all `localhost`,
// each with its own `default_database` (`s1`, `s2`, `s3`), so a `Distributed`
// table over a database argument of `''` places each row in that shard's
// database, and `_shard_num` reads the placement back. The clusters differ
// only in weight: `w111` (1, 1, 1), `w125` (1, 2, 5) and `w025` (0, 2, 5).
// The `cluster` macro names `w125`.
//
// One more cluster, `swap`, lists this server as its shard_num 2 and an
// address it does not listen on as shard_num 1, with no `default_database`,
// so the server marks shard_num 2 as itself.
//
// For each sharding expression and cluster, rows go in through the
// `Distributed` table with `distributed_foreground_insert = 1`, so ClickHouse
// places them; then the router a connected sink hands out must pick
// `_shard_num - 1` for every row it reads back.

use super::*;
use spate_clickhouse::DateDays;
use spate_core::error::ErrorClass;
use spate_core::sink::{RecordRouter, SinkBundle, SinkCheckFn};
use testcontainers_modules::testcontainers::core::{CmdWaitFor, ExecCommand};

const PW: &str = "placement-secret";

/// The three clusters, by name and weights.
const CLUSTERS: [(&str, [u32; 3]); 3] = [
    ("w111", [1, 1, 1]),
    ("w125", [1, 2, 5]),
    ("w025", [0, 2, 5]),
];

const COLUMNS: &str = "i32 Int32, i64 Int64, u8 UInt8, s String, u32 UInt32, d Date";

/// A row of every table here.
#[derive(Debug, Serialize, ClickHouseRow)]
struct Row {
    i32: i32,
    i64: i64,
    u8: u8,
    s: Text,
    u32: u32,
    d: DateDays,
}

/// A `String` value written through `serialize_bytes`, so a key that is not
/// UTF-8 is still one.
#[derive(Debug)]
struct Text(Vec<u8>);

impl Serialize for Text {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(&self.0)
    }
}

fn cluster_xml() -> String {
    cluster_xml_with(&CLUSTERS)
}

/// The cluster config with `clusters` in place of [`CLUSTERS`].
fn cluster_xml_with(clusters: &[(&str, [u32; 3])]) -> String {
    let shard = |weight: u32, db: &str| {
        format!(
            "<shard><weight>{weight}</weight><internal_replication>true</internal_replication>\
             <replica><host>localhost</host><port>9000</port><user>default</user>\
             <password>{PW}</password><default_database>{db}</default_database></replica>\
             </shard>"
        )
    };
    let clusters: String = clusters
        .iter()
        .map(|(name, w)| {
            format!(
                "<{name}>{}{}{}</{name}>",
                shard(w[0], "s1"),
                shard(w[1], "s2"),
                shard(w[2], "s3")
            )
        })
        .collect();
    let swap = |port: u16| {
        format!(
            "<shard><replica><host>localhost</host><port>{port}</port><user>default</user>\
             <password>{PW}</password></replica></shard>"
        )
    };
    format!(
        "<clickhouse><macros><cluster>w125</cluster></macros>\
         <remote_servers>{clusters}<swap>{}{}</swap></remote_servers></clickhouse>",
        swap(9001),
        swap(9000)
    )
}

/// A server with the three clusters and their shard databases.
async fn start() -> Server {
    let (name, tag) = lane_image();
    let container = started_only(
        ClickHouse::default()
            .with_name(name)
            .with_tag(tag)
            .with_env_var("CLICKHOUSE_USER", "default")
            .with_env_var("CLICKHOUSE_PASSWORD", PW)
            .with_env_var("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
            .with_copy_to(
                "/etc/clickhouse-server/config.d/zz-cluster.xml",
                cluster_xml().into_bytes(),
            ),
    )
    .start()
    .await
    .expect("start clickhouse");
    let (url, admin) = answering(&container, PW, "clickhouse")
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for db in ["s1", "s2", "s3"] {
        exec(&admin, &format!("CREATE DATABASE {db}")).await;
    }
    Server {
        container,
        url,
        admin,
    }
}

async fn exec(admin: &clickhouse::Client, sql: &str) {
    admin
        .query(sql)
        .execute()
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Creates local table `t` in the sink's database and each shard's, and
/// `t_dist` over it on `cluster` sharded by `expr`.
async fn create(srv: &Server, t: &str, cluster: &str, expr: &str) {
    for db in ["default", "s1", "s2", "s3"] {
        exec(
            &srv.admin,
            &format!("CREATE TABLE {db}.{t} ({COLUMNS}) ENGINE = MergeTree ORDER BY tuple()"),
        )
        .await;
    }
    exec(
        &srv.admin,
        &format!(
            "CREATE TABLE default.{t}_dist ({COLUMNS}) \
             ENGINE = Distributed('{cluster}', '', '{t}', {expr})"
        ),
    )
    .await;
}

/// A sink over three shards on `srv` writing `t`, placed by `t_dist`.
async fn sink(srv: &Server, t: &str) -> Result<ClickHouseSink, ConnectError> {
    let cfg: ClickHouseSinkConfig =
        serde_yaml::from_str(&format!("table: {t}\ndistributed: {{ table: {t}_dist }}\n"))
            .expect("config yaml");
    let url = &srv.url;
    let store: ClickHouseStoreConfig = serde_yaml::from_str(&format!(
        "shards:\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n\
         username: default\npassword: {PW}\n"
    ))
    .expect("store yaml");
    ClickHouseSinkBuilder::new(cfg, store)
        .expect("valid sink config")
        .connect::<Owned<Row>>()
        .await
}

/// Inserts edge rows and random ones through `t_dist`, then checks that the
/// sink's router picks the shard ClickHouse put each row on. Returns the
/// number of rows per shard.
async fn placed_alike(srv: &Server, t: &str) -> [usize; 3] {
    let router = sink(srv, t)
        .await
        .unwrap_or_else(|e| panic!("{t}: {e}"))
        .router::<Owned<Row>>()
        .unwrap_or_else(|e| panic!("{t}: {e}"));
    let foreground = "SETTINGS distributed_foreground_insert = 1";
    exec(
        &srv.admin,
        &format!(
            "INSERT INTO default.{t}_dist {foreground} VALUES \
             (-1, -1, 255, '', 4294967295, 0), \
             (0, 0, 0, 'a', 0, 1), \
             (2147483647, 2147483648, 127, 'abc', 2147483648, 65535), \
             (-2147483648, -2147483648, 128, 'hello world', 7, 20000), \
             (1, 4294967296, 1, 'é\\0', 1, 2)"
        ),
    )
    .await;
    exec(
        &srv.admin,
        &format!(
            "INSERT INTO default.{t}_dist {foreground} SELECT toInt32(rand()), toInt64(rand64()), \
             toUInt8(rand()), randomString(number % 70), rand(), toDate(toUInt16(rand())) \
             FROM numbers(1000)"
        ),
    )
    .await;
    let rows = srv
        .admin
        .query(&format!(
            "SELECT _shard_num, i32, i64, u8, hex(s), u32, toUInt16(d) FROM default.{t}_dist"
        ))
        .fetch_all::<(u32, i32, i64, u8, String, u32, u16)>()
        .await
        .unwrap_or_else(|e| panic!("{t}: {e}"));
    assert_eq!(rows.len(), 1005, "{t}");
    let mut per_shard = [0usize; 3];
    for (shard_num, i32, i64, u8, s, u32, d) in rows {
        let s = (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect();
        let row = Row {
            i32,
            i64,
            u8,
            s: Text(s),
            u32,
            d: DateDays(d),
        };
        let want = shard_num as usize - 1;
        let shown = format!("{row:?}");
        assert_eq!(router.route_record(&record(row), 3), want, "{t}: {shown}");
        per_shard[want] += 1;
    }
    per_shard
}

/// Each form the router reproduces, at each weight split, places every row
/// on the shard ClickHouse's own insert chose.
#[tokio::test]
#[ignore = "requires Docker"]
async fn the_router_places_rows_as_distributed_inserts_do() {
    let srv = start().await;
    let exprs = [
        "i32",
        "i64",
        "u8",
        "intHash64(i64)",
        "intHash64(d)",
        "xxHash64(s)",
        "cityHash64(s)",
        "cityHash64(s, u32)",
        "xxHash64(u32, i64, d)",
    ];
    for (c, (cluster, weights)) in CLUSTERS.iter().enumerate() {
        for (e, expr) in exprs.iter().enumerate() {
            let t = format!("t_{c}_{e}");
            create(&srv, &t, cluster, expr).await;
            let per_shard = placed_alike(&srv, &t).await;
            // A shard of weight 0 takes no rows; the others take some.
            for (shard, (&n, &w)) in per_shard.iter().zip(weights).enumerate() {
                assert_eq!(n == 0, w == 0, "{cluster} {expr}: shard {shard} took {n}");
            }
        }
    }
}

/// A table over the `cluster` macro reads the cluster it names.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_macro_cluster_places_by_the_cluster_it_names() {
    let srv = start().await;
    create(&srv, "t_macro", "{cluster}", "xxHash64(s)").await;
    let per_shard = placed_alike(&srv, "t_macro").await;
    assert!(per_shard.iter().all(|&n| n > 0), "{per_shard:?}");
}

/// A sharding expression the router cannot reproduce is refused at connect,
/// and one it can is followed: `cityHash64(s)` was accepted and routed by
/// `xxHash64` before.
#[tokio::test]
#[ignore = "requires Docker"]
async fn an_expression_the_router_cannot_reproduce_is_refused() {
    let srv = start().await;
    create(&srv, "t_sip", "w111", "sipHash64(s)").await;
    let err = sink(&srv, "t_sip").await.expect_err("sipHash64 is refused");
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert_eq!(
        err.to_string(),
        "the ClickHouse sink cannot start: sink.clickhouse.distributed: `t_sip_dist` is \
         sharded by `sipHash64(s)`, which the router cannot reproduce; supported: <column>, \
         intHash64(<column>), xxHash64(<columns>), cityHash64(<columns>), rand()"
    );
}

/// A store whose first shard is the server that names itself the cluster's
/// shard_num 2 is refused at connect.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_store_out_of_cluster_order_is_refused() {
    let srv = start().await;
    create(&srv, "t_swap", "swap", "xxHash64(s)").await;
    let cfg: ClickHouseSinkConfig =
        serde_yaml::from_str("table: t_swap\ndistributed: { table: t_swap_dist }\n").unwrap();
    let url = &srv.url;
    let store: ClickHouseStoreConfig = serde_yaml::from_str(&format!(
        "shards:\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n\
         username: default\npassword: {PW}\n"
    ))
    .unwrap();
    let err = ClickHouseSinkBuilder::new(cfg, store)
        .unwrap()
        .connect::<Owned<Row>>()
        .await
        .expect_err("store shard 0 is the cluster's shard_num 2");
    assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
    assert_eq!(
        err.to_string(),
        format!(
            "the ClickHouse sink cannot start: sink.clickhouse.distributed: store shard 0 \
             (replica {url}) answers that it is shard_num 2 of cluster `swap`, but its place \
             in the store's `shards` makes it shard_num 1; list the store's shards in the \
             cluster's `remote_servers` order"
        )
    );
}

/// A bare `Int8` key is refused: ClickHouse places a negative value on a
/// shard its pruned reads do not look at.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_bare_small_signed_key_is_refused() {
    let srv = start().await;
    for db in ["default", "s1", "s2", "s3"] {
        exec(
            &srv.admin,
            &format!("CREATE TABLE {db}.t_i8 (k Int8) ENGINE = MergeTree ORDER BY tuple()"),
        )
        .await;
    }
    exec(
        &srv.admin,
        "CREATE TABLE default.t_i8_dist (k Int8) ENGINE = Distributed('w111', '', 't_i8', k)",
    )
    .await;
    #[derive(Serialize, ClickHouseRow)]
    struct K {
        k: i8,
    }
    let cfg: ClickHouseSinkConfig =
        serde_yaml::from_str("table: t_i8\ndistributed: { table: t_i8_dist }\n").unwrap();
    let url = &srv.url;
    let store: ClickHouseStoreConfig = serde_yaml::from_str(&format!(
        "shards:\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n\
         username: default\npassword: {PW}\n"
    ))
    .unwrap();
    let err = ClickHouseSinkBuilder::new(cfg, store)
        .unwrap()
        .connect::<Owned<K>>()
        .await
        .expect_err("a bare Int8 key is refused");
    assert!(
        err.to_string().contains("sharding column `k` is Int8"),
        "{err}"
    );
}

/// A table over the `cluster` macro needs `SELECT ON system.macros` on
/// ClickHouse 26.11, and the refusal without it names the grant. Earlier
/// releases expand the macro for an account without it.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_macro_cluster_needs_select_on_system_macros() {
    let srv = start().await;
    create(&srv, "t_grant", "{cluster}", "xxHash64(s)").await;
    for stmt in [
        "CREATE USER writer IDENTIFIED BY 'writer-secret'",
        "GRANT INSERT ON default.t_grant TO writer",
        "GRANT SHOW COLUMNS ON default.t_grant_dist TO writer",
        "GRANT SELECT ON system.clusters TO writer",
    ] {
        exec(&srv.admin, stmt).await;
    }
    let as_writer = async || {
        let cfg: ClickHouseSinkConfig =
            serde_yaml::from_str("table: t_grant\ndistributed: { table: t_grant_dist }\n").unwrap();
        let url = &srv.url;
        let store: ClickHouseStoreConfig = serde_yaml::from_str(&format!(
            "shards:\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n\
             username: writer\npassword: writer-secret\n"
        ))
        .unwrap();
        ClickHouseSinkBuilder::new(cfg, store)
            .unwrap()
            .connect::<Owned<Row>>()
            .await
    };
    if let Err(err) = as_writer().await {
        assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
        let Some(spate_clickhouse::DistributedError::Fetch { what, source, .. }) =
            find_source(&err)
        else {
            panic!("the macro read should be refused for lack of the grant, got: {err}");
        };
        assert_eq!(
            *what,
            "a cluster macro (grant SELECT ON system.macros to this user)"
        );
        assert!(source.to_string().contains("ACCESS_DENIED"), "{source}");
    }
    exec(&srv.admin, "GRANT SELECT ON system.macros TO writer").await;
    as_writer()
        .await
        .expect("the grant the page names is enough");
}

/// The check a sink over `t`, placed by `t_dist`, attaches, once it passes.
async fn passing_check(srv: &Server, t: &str) -> SinkCheckFn {
    let check = sink(srv, t)
        .await
        .unwrap_or_else(|e| panic!("{t}: {e}"))
        .into_parts()
        .check
        .expect("a distributed block attaches a check");
    check().await.expect("the placement holds");
    check
}

/// The reason `check` fails with, which must be Fatal.
async fn drift(check: &SinkCheckFn) -> String {
    let err = check().await.expect_err("the placement changed");
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    err.reason().to_string()
}

/// Rewrites the cluster config with `w125` at `weights`, reloads it, and
/// waits until the server lists them.
async fn reweight(srv: &Server, weights: [u32; 3]) {
    let clusters = CLUSTERS.map(|(name, w)| (name, if name == "w125" { weights } else { w }));
    let xml = cluster_xml_with(&clusters);
    assert!(!xml.contains('\''), "the config is quoted whole");
    let write = ExecCommand::new([
        "sh".to_string(),
        "-c".to_string(),
        format!("printf '%s' '{xml}' > /etc/clickhouse-server/config.d/zz-cluster.xml"),
    ])
    .with_cmd_ready_condition(CmdWaitFor::exit());
    let written = srv.container.exec(write).await.expect("exec");
    assert_eq!(written.exit_code().await.expect("exit code"), Some(0));
    exec(&srv.admin, "SYSTEM RELOAD CONFIG").await;
    let listed = async {
        loop {
            let now = srv
                .admin
                .query("SELECT shard_weight FROM system.clusters WHERE cluster = 'w125' ORDER BY shard_num")
                .fetch_all::<u32>()
                .await
                .expect("system.clusters");
            if now == weights {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(spate_test::HANG, listed)
        .await
        .expect("the server lists the new weights");
}

/// A weight change reloaded while the sink runs moves ClickHouse's own
/// inserts to the new weights, and the sink's check fails on it.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_reloaded_weight_change_fails_the_check() {
    let srv = start().await;
    create(&srv, "t_rw", "w125", "xxHash64(s)").await;
    let check = passing_check(&srv, "t_rw").await;
    reweight(&srv, [5, 2, 1]).await;

    exec(
        &srv.admin,
        "INSERT INTO default.t_rw_dist SETTINGS distributed_foreground_insert = 1 \
         SELECT 0, 0, 0, toString(number), 0, 0 FROM numbers(1000)",
    )
    .await;
    let rows = srv
        .admin
        .query("SELECT _shard_num, s FROM default.t_rw_dist")
        .fetch_all::<(u32, String)>()
        .await
        .expect("read back");
    assert_eq!(rows.len(), 1000);
    let columns: Vec<(&str, &str)> = COLUMNS
        .split(", ")
        .map(|c| c.split_once(' ').expect("name and type"))
        .collect();
    let reweighted = spate_clickhouse::testing::distributed_router::<Owned<Row>>(
        "xxHash64(s)",
        &columns,
        &[5, 2, 1],
        spate_clickhouse::ClickHouseFormat::RowBinary,
    )
    .expect("a supported placement");
    for (shard_num, s) in rows {
        let row = Row {
            i32: 0,
            i64: 0,
            u8: 0,
            s: Text(s.into_bytes()),
            u32: 0,
            d: DateDays(0),
        };
        assert_eq!(
            reweighted.route_record(&record(row), 3),
            shard_num as usize - 1
        );
    }

    assert_eq!(
        drift(&check).await,
        "sink.clickhouse.distributed: the shard weights of cluster `w125` changed since the \
         sink connected, from 1, 2, 5 to 5, 2, 1"
    );
}

/// A table dropped and recreated with another sharding expression fails the
/// check. Each lane prints the new definition alike.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_recreated_table_with_another_expression_fails_the_check() {
    let srv = start().await;
    create(&srv, "t_re", "w111", "xxHash64(s)").await;
    let check = passing_check(&srv, "t_re").await;
    exec(&srv.admin, "DROP TABLE default.t_re_dist").await;
    exec(
        &srv.admin,
        &format!(
            "CREATE TABLE default.t_re_dist ({COLUMNS}) \
             ENGINE = Distributed('w111', '', 't_re', cityHash64(s, u32))"
        ),
    )
    .await;
    let full = srv
        .admin
        .query("SELECT engine_full FROM system.tables WHERE database = 'default' AND name = 't_re_dist'")
        .fetch_one::<String>()
        .await
        .expect("engine_full");
    assert_eq!(full, "Distributed('w111', '', 't_re', cityHash64(s, u32))");
    assert_eq!(
        drift(&check).await,
        "sink.clickhouse.distributed: the sharding expression of `t_re_dist` changed since \
         the sink connected, from `xxHash64(s)` to `cityHash64(s, u32)`"
    );
}

/// `SHOW COLUMNS` revoked on the key column after `connect` holds readiness
/// and fails nothing. Before 26.11 it hides the column from
/// `system.columns`. 26.11 blanks the whole definition.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_revoked_key_column_grant_cannot_tell() {
    let srv = start().await;
    create(&srv, "t_cg", "w111", "xxHash64(s)").await;
    for stmt in [
        "CREATE USER cg IDENTIFIED BY 'cg-secret'",
        "GRANT INSERT ON default.t_cg TO cg",
        "GRANT SHOW COLUMNS ON default.t_cg_dist TO cg",
        "GRANT SELECT ON system.clusters TO cg",
    ] {
        exec(&srv.admin, stmt).await;
    }
    let cfg: ClickHouseSinkConfig =
        serde_yaml::from_str("table: t_cg\ndistributed: { table: t_cg_dist }\n").unwrap();
    let url = &srv.url;
    let store: ClickHouseStoreConfig = serde_yaml::from_str(&format!(
        "shards:\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n  - replicas: [\"{url}\"]\n\
         username: cg\npassword: cg-secret\n"
    ))
    .unwrap();
    let check = ClickHouseSinkBuilder::new(cfg, store)
        .unwrap()
        .connect::<Owned<Row>>()
        .await
        .unwrap_or_else(|e| panic!("connect: {e}"))
        .into_parts()
        .check
        .expect("a distributed block attaches a check");
    check().await.expect("the placement holds");
    exec(
        &srv.admin,
        "REVOKE SHOW COLUMNS(s) ON default.t_cg_dist FROM cg",
    )
    .await;
    let err = check().await.expect_err("the account no longer sees `s`");
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
}
