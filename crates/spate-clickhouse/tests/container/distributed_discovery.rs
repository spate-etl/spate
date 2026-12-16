// ---- a restart under cluster discovery --------------------------------------
//
// Two nodes on a shared docker network form the discovery cluster `disc`, each
// with its own `<shard>`, so the cluster has two single-node shards. Node 0
// runs an embedded Keeper, and node 1 starts once that Keeper answers. Each
// node registers itself with an ephemeral Keeper node, so while node 1 is
// stopped the cluster lists one shard.
//
// The store reaches node 1 through a relay, which a restarted node 1 is
// repointed behind when it comes back on another host port.

use super::proxy::Proxy;
use super::*;
use spate_core::error::ErrorClass;
use spate_core::sink::{SinkBundle, SinkCheckFn};
use spate_test_support::docker_name;

const PW: &str = "discovery-secret";

#[derive(Debug, Serialize, ClickHouseRow)]
struct Row {
    s: String,
}

/// The config of the node at `host`, shard `shard` of `disc`, with the
/// Keeper on `keeper`, which runs it when `host` is `keeper`.
fn node_xml(keeper: &str, host: &str, shard: u32) -> String {
    let keeper_server = if host == keeper {
        format!(
            "<keeper_server><tcp_port>9181</tcp_port><server_id>1</server_id>\
             <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>\
             <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots\
             </snapshot_storage_path><raft_configuration><server><id>1</id>\
             <hostname>{keeper}</hostname><port>9234</port></server>\
             </raft_configuration></keeper_server>"
        )
    } else {
        String::new()
    };
    format!(
        "<clickhouse>{keeper_server}\
         <zookeeper><node><host>{keeper}</host><port>9181</port></node></zookeeper>\
         <allow_experimental_cluster_discovery>1</allow_experimental_cluster_discovery>\
         <remote_servers><disc><discovery><path>/clickhouse/discovery/disc</path>\
         <shard>{shard}</shard><my_hostname>{host}</my_hostname><user>default</user>\
         <password>{PW}</password></discovery></disc></remote_servers></clickhouse>"
    )
}

struct Node {
    container: ContainerAsync<ClickHouse>,
    url: String,
    admin: clickhouse::Client,
}

impl Node {
    async fn start(net: &str, host: &str, xml: String) -> Node {
        let (image, tag) = lane_image();
        let container = started_only(
            ClickHouse::default()
                .with_name(image)
                .with_tag(tag)
                .with_env_var("CLICKHOUSE_USER", "default")
                .with_env_var("CLICKHOUSE_PASSWORD", PW)
                .with_network(net)
                .with_container_name(host)
                .with_copy_to(
                    "/etc/clickhouse-server/config.d/discovery.xml",
                    xml.into_bytes(),
                ),
        )
        .start()
        .await
        .unwrap_or_else(|e| panic!("start clickhouse node {host}: {e}"));
        let (url, admin) = answering(&container, PW, host)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        Node {
            container,
            url,
            admin,
        }
    }
}

/// Polls `until` on `admin` until it holds, under [`spate_test::HANG`].
async fn wait_until<T>(
    admin: &clickhouse::Client,
    what: &str,
    query: &str,
    until: impl Fn(&T) -> bool,
) where
    T: clickhouse::RowOwned + clickhouse::RowRead,
{
    let wait = async {
        loop {
            if let Ok(rows) = admin.query(query).fetch_all::<T>().await
                && rows.first().is_some_and(&until)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(spate_test::HANG, wait)
        .await
        .unwrap_or_else(|_| panic!("{what}"));
}

/// The distinct shards `admin` lists for `disc`.
const LISTED: &str = "SELECT uniqExact(shard_num) FROM system.clusters WHERE cluster = 'disc'";

/// The check a sink over node 0 and `node1` attaches, writing `t` and
/// placed by `t_dist`, which it reads from node 0.
async fn check(node0: &str, node1: &str) -> SinkCheckFn {
    let cfg: ClickHouseSinkConfig =
        serde_yaml::from_str("table: t\ndistributed: { table: t_dist }\n").expect("config yaml");
    let store: ClickHouseStoreConfig = serde_yaml::from_str(&format!(
        "shards:\n  - replicas: [\"{node0}\"]\n  - replicas: [\"{node1}\"]\n\
         username: default\npassword: {PW}\n"
    ))
    .expect("store yaml");
    ClickHouseSinkBuilder::new(cfg, store)
        .expect("valid sink config")
        .connect::<Owned<Row>>()
        .await
        .unwrap_or_else(|e| panic!("connect: {e}"))
        .into_parts()
        .check
        .expect("a distributed block attaches a check")
}

/// While the only node of a discovery shard is stopped, the cluster lists
/// one shard fewer, and the sink's check holds readiness without failing
/// the run. From the restart until the node has registered again, no round
/// fails the run, and the check then passes.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_restarted_discovery_node_holds_readiness() {
    let net = docker_name("spate-disc-net");
    let h0 = docker_name("spate-disc0");
    let h1 = docker_name("spate-disc1");
    let node0 = Node::start(&net, &h0, node_xml(&h0, &h0, 1)).await;
    wait_until::<u8>(
        &node0.admin,
        "node 0's Keeper answers",
        "SELECT 1 FROM system.zookeeper WHERE path = '/'",
        |_| true,
    )
    .await;
    let node1 = Node::start(&net, &h1, node_xml(&h0, &h1, 2)).await;
    wait_until::<u64>(&node0.admin, "node 0 lists two shards", LISTED, |&n| n == 2).await;
    for node in [&node0, &node1] {
        for sql in [
            "CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY s",
            "CREATE TABLE t_dist (s String) \
             ENGINE = Distributed('disc', 'default', 't', xxHash64(s))",
        ] {
            node.admin
                .query(sql)
                .execute()
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }
    let relay = Proxy::start(&node1.url, false).await;
    let check = check(&node0.url, relay.url()).await;
    check().await.expect("the placement holds");

    node1.container.stop().await.expect("stop node 1");
    wait_until::<u64>(&node0.admin, "node 0 lists one shard", LISTED, |&n| n == 1).await;
    let err = check().await.expect_err("node 1 is down");
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");

    node1.container.start().await.expect("start node 1");
    let (url, node1_admin) = answering(&node1.container, PW, &h1)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    relay.repoint(&url);
    let back = async {
        loop {
            match check().await {
                Ok(()) => return,
                Err(e) => assert_eq!(e.class(), ErrorClass::Retryable, "{e}"),
            }
        }
    };
    tokio::time::timeout(spate_test::HANG, back)
        .await
        .expect("the check passes once node 1 has registered again");
    wait_until::<u64>(&node1_admin, "node 1 lists two shards", LISTED, |&n| n == 2).await;
}
