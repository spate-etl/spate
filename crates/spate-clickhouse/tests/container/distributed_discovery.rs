// ---- a restart under cluster discovery --------------------------------------
//
// Nodes on a shared docker network form the discovery cluster `disc`, each
// with its own `<shard>`, so each shard has a single node. Node 0 runs an
// embedded Keeper, and the other nodes start once that Keeper answers. Each
// node registers itself with an ephemeral Keeper node, so while a node is
// stopped the cluster lists one shard fewer.
//
// The store reaches each node but node 0 through a relay, which a restarted
// node is repointed behind when it comes back on another host port.

use super::proxy::Proxy;
use super::*;
use spate_core::clock::{SyncClock, TestClock};
use spate_core::error::{ErrorClass, SinkError};
use spate_core::sink::{SinkBundle, SinkCheckFn};
use spate_test_support::docker_name;
use std::sync::Arc;

const PW: &str = "discovery-secret";

#[derive(Debug, Serialize, ClickHouseRow)]
struct Row {
    s: String,
}

/// Each node's Keeper session timeout, Keeper's own minimum. A node killed
/// without a graceful stop stays registered until its session expires.
const SESSION_MS: u32 = 10_000;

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
         <zookeeper><node><host>{keeper}</host><port>9181</port></node>\
         <session_timeout_ms>{SESSION_MS}</session_timeout_ms></zookeeper>\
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

/// A URL that refuses every connection, for a node that has closed its
/// sockets.
const REFUSED: &str = "http://127.0.0.1:1";

/// Starts node 0, with the Keeper, and waits until the Keeper answers.
async fn keeper_node(net: &str, host: &str) -> Node {
    let node = Node::start(net, host, node_xml(host, host, 1)).await;
    wait_until::<u8>(
        &node.admin,
        "node 0's Keeper answers",
        "SELECT 1 FROM system.zookeeper WHERE path = '/'",
        |_| true,
    )
    .await;
    node
}

/// Creates `t` and `t_dist` over `disc` on `node`.
async fn create_tables(node: &Node) {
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

/// Restarts `node` behind `relay`, returning once it answers HTTP.
async fn restart_behind(node: &Node, host: &str, relay: &Proxy) -> clickhouse::Client {
    node.container.start().await.expect("start the node");
    let (url, admin) = answering(&node.container, PW, host)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    relay.repoint(&url);
    admin
}

/// Runs `check` until it passes, under [`spate_test::HANG`], asserting that
/// no round fails the run.
async fn until_it_passes(check: &SinkCheckFn, what: &str) {
    passes_once(check, what, async || true).await;
}

/// Runs `check` until a round passes once `done` holds, under
/// [`spate_test::HANG`], asserting that no round fails the run.
async fn passes_once(check: &SinkCheckFn, what: &str, done: impl AsyncFn() -> bool) {
    let last = std::sync::Mutex::new(String::from("no round ended"));
    let back = async {
        loop {
            match check().await {
                Ok(()) if done().await => return,
                Ok(()) => *last.lock().expect("last round") = "passed".into(),
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
                    *last.lock().expect("last round") = spate_core::error::chain(&e);
                }
            }
        }
    };
    if tokio::time::timeout(spate_test::HANG, back).await.is_err() {
        panic!("{what}; last round: {}", last.lock().expect("last round"));
    }
}

/// Asserts that a round of `check` holds readiness.
async fn holds(check: &SinkCheckFn, what: &str) {
    let err = check().await.expect_err(what);
    assert_eq!(err.class(), ErrorClass::Retryable, "{what}: {err}");
}

/// The check a sink over `replicas`, one per shard in order, attaches,
/// writing `t` and placed by `t_dist`, which it reads from `endpoint`, or
/// else from the first. With a `clock`, its bounds read that clock.
async fn check(
    replicas: &[&str],
    endpoint: Option<&str>,
    clock: Option<&SyncClock>,
) -> SinkCheckFn {
    check_with(replicas, endpoint, clock, "").await
}

/// [`check`] with `extra` lines in the sink's config.
async fn check_with(
    replicas: &[&str],
    endpoint: Option<&str>,
    clock: Option<&SyncClock>,
    extra: &str,
) -> SinkCheckFn {
    let endpoint = endpoint.map_or_else(String::new, |url| format!(", endpoint: \"{url}\""));
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        "table: t\ndistributed: {{ table: t_dist{endpoint} }}\n{extra}"
    ))
    .expect("config yaml");
    let shards: String = replicas
        .iter()
        .map(|url| format!("  - replicas: [\"{url}\"]\n"))
        .collect();
    let store: ClickHouseStoreConfig = serde_yaml::from_str(&format!(
        "shards:\n{shards}username: default\npassword: {PW}\n"
    ))
    .expect("store yaml");
    let builder = ClickHouseSinkBuilder::new(cfg, store).expect("valid sink config");
    let builder = match clock {
        Some(clock) => builder.with_clock(clock.clone()),
        None => builder,
    };
    builder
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
    let node0 = keeper_node(&net, &h0).await;
    let node1 = Node::start(&net, &h1, node_xml(&h0, &h1, 2)).await;
    wait_until::<u64>(&node0.admin, "node 0 lists two shards", LISTED, |&n| n == 2).await;
    for node in [&node0, &node1] {
        create_tables(node).await;
    }
    let relay = Proxy::start(&node1.url, false).await;
    let check = check(&[&node0.url, relay.url()], None, None).await;
    check().await.expect("the placement holds");

    node1.container.stop().await.expect("stop node 1");
    wait_until::<u64>(&node0.admin, "node 0 lists one shard", LISTED, |&n| n == 1).await;
    holds(&check, "node 1 is down").await;

    let node1_admin = restart_behind(&node1, &h1, &relay).await;
    until_it_passes(&check, "the check passes once node 1 has registered again").await;
    wait_until::<u64>(&node1_admin, "node 1 lists two shards", LISTED, |&n| n == 2).await;
}

/// In a rolling restart each node is held to its own bound. Node 2
/// restarts, and node 1 stops straight after it is back, with no passing
/// round between: the one round between them reads every shard while node 1
/// has closed its sockets and is still registered. Node 1 has been missing
/// for a minute when the first restart began more than 5 minutes ago, on the
/// sink's clock, and the round holds readiness.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_rolling_restart_holds_each_discovery_node_to_its_own_bound() {
    let net = docker_name("spate-roll-net");
    let h0 = docker_name("spate-roll0");
    let h1 = docker_name("spate-roll1");
    let h2 = docker_name("spate-roll2");
    let node0 = keeper_node(&net, &h0).await;
    let node1 = Node::start(&net, &h1, node_xml(&h0, &h1, 2)).await;
    let node2 = Node::start(&net, &h2, node_xml(&h0, &h2, 3)).await;
    wait_until::<u64>(&node0.admin, "node 0 lists three shards", LISTED, |&n| {
        n == 3
    })
    .await;
    for node in [&node0, &node1, &node2] {
        create_tables(node).await;
    }
    let relay1 = Proxy::start(&node1.url, false).await;
    let relay2 = Proxy::start(&node2.url, false).await;
    let clock = TestClock::frozen();
    let given = SyncClock::new(Arc::clone(&clock) as _);
    let check = check(
        &[&node0.url, relay1.url(), relay2.url()],
        None,
        Some(&given),
    )
    .await;
    check().await.expect("the placement holds");

    node2.container.stop().await.expect("stop node 2");
    wait_until::<u64>(&node0.admin, "node 0 lists two shards", LISTED, |&n| n == 2).await;
    holds(&check, "node 2 is down").await;
    clock.advance(Duration::from_secs(240));
    restart_behind(&node2, &h2, &relay2).await;
    wait_until::<u64>(&node0.admin, "node 2 is listed again", LISTED, |&n| n == 3).await;

    relay1.repoint(REFUSED);
    holds(&check, "node 1 no longer answers").await;
    node1.container.stop().await.expect("stop node 1");
    wait_until::<u64>(&node0.admin, "node 1 is no longer listed", LISTED, |&n| {
        n == 2
    })
    .await;
    clock.advance(Duration::from_secs(61));
    holds(&check, "node 1 has been missing for 61s").await;

    restart_behind(&node1, &h1, &relay1).await;
    until_it_passes(&check, "the check passes once node 1 has registered again").await;
}

// ---- other restart shapes -----------------------------------------------------

/// Two discovery nodes with `t` and `t_dist` on each, node 1 behind a relay.
struct Pair {
    node0: Node,
    node1: Node,
    h1: String,
    relay: Proxy,
}

impl Pair {
    async fn start(tag: &str) -> Pair {
        let net = docker_name(&format!("spate-{tag}-net"));
        let h0 = docker_name(&format!("spate-{tag}0"));
        let h1 = docker_name(&format!("spate-{tag}1"));
        let node0 = keeper_node(&net, &h0).await;
        let node1 = Node::start(&net, &h1, node_xml(&h0, &h1, 2)).await;
        wait_until::<u64>(&node0.admin, "node 0 lists two shards", LISTED, |&n| n == 2).await;
        for node in [&node0, &node1] {
            create_tables(node).await;
        }
        let relay = Proxy::start(&node1.url, false).await;
        Pair {
            node0,
            node1,
            h1,
            relay,
        }
    }
}

/// The server UUID that names `admin`'s discovery registration.
async fn server_uuid(admin: &clickhouse::Client) -> String {
    admin
        .query("SELECT toString(serverUUID())")
        .fetch_one::<String>()
        .await
        .expect("the server UUID")
}

/// The Keeper session that owns the registration named `uuid`, as the node
/// behind `admin` reads it.
async fn owner(admin: &clickhouse::Client, uuid: &str) -> Option<i64> {
    admin
        .query(
            "SELECT ephemeralOwner FROM system.zookeeper \
             WHERE path = '/clickhouse/discovery/disc/shards' AND name = ?",
        )
        .bind(uuid)
        .fetch_optional::<i64>()
        .await
        .ok()
        .flatten()
}

/// A node killed with no graceful stop stays registered until its Keeper
/// session expires. After it starts again its shard drops out once more
/// when the old session expires, and comes back when the node registers on
/// its new session. No round fails the run.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_killed_discovery_node_holds_readiness() {
    let pair = Pair::start("kill").await;
    let check = check(&[&pair.node0.url, pair.relay.url()], None, None).await;
    check().await.expect("the placement holds");
    let uuid = server_uuid(&pair.node1.admin).await;
    let before = owner(&pair.node0.admin, &uuid)
        .await
        .expect("node 1 is registered");

    // Frozen first, the node cannot run its shutdown, which closes its
    // Keeper session.
    pair.node1.container.pause().await.expect("freeze node 1");
    pair.node1
        .container
        .stop_with_timeout(Some(0))
        .await
        .expect("kill node 1");
    // SIGKILL's exit code: the node ran no shutdown, so it did not close its
    // Keeper session.
    assert_eq!(
        pair.node1
            .container
            .exit_code()
            .await
            .expect("node 1's exit code"),
        Some(137),
        "node 1 was killed"
    );
    holds(&check, "node 1 is down").await;

    restart_behind(&pair.node1, &pair.h1, &pair.relay).await;
    let registered_again = async || {
        owner(&pair.node0.admin, &uuid)
            .await
            .is_some_and(|now| now != before)
    };
    passes_once(
        &check,
        "node 1 has registered on a new session",
        registered_again,
    )
    .await;
}

/// The endpoint node loses its Keeper session while it keeps answering. Its
/// own registration expires with the old session and it registers again on
/// the new one. No round fails the run.
#[tokio::test]
#[ignore = "requires Docker"]
async fn an_endpoint_losing_its_keeper_session_holds_readiness() {
    let pair = Pair::start("sess").await;
    let check = check(&[&pair.node0.url, pair.relay.url()], None, None).await;
    check().await.expect("the placement holds");
    let uuid = server_uuid(&pair.node0.admin).await;
    let before = owner(&pair.node0.admin, &uuid)
        .await
        .expect("node 0 is registered");

    // The next Keeper request node 0 sends throws in its send thread, which
    // drops the connection without closing the session.
    pair.node0
        .admin
        .query("SYSTEM ENABLE FAILPOINT zk_send_thread_request_window_throw")
        .execute()
        .await
        .expect("enable the failpoint");
    let _ = pair
        .node0
        .admin
        .query("SELECT count() FROM system.zookeeper WHERE path = '/'")
        .fetch_one::<u64>()
        .await;
    let registered_again = async || {
        owner(&pair.node0.admin, &uuid)
            .await
            .is_some_and(|now| now != before)
    };
    passes_once(
        &check,
        "node 0 has registered on a new session",
        registered_again,
    )
    .await;
}

/// The endpoint node restarts. While it is down the check holds readiness,
/// and it passes once the node is back.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_restarted_endpoint_node_holds_readiness() {
    let pair = Pair::start("endp").await;
    let check = check(
        &[&pair.node0.url, pair.relay.url()],
        Some(pair.relay.url()),
        None,
    )
    .await;
    check().await.expect("the placement holds");

    pair.node1.container.stop().await.expect("stop node 1");
    holds(&check, "the endpoint is down").await;
    restart_behind(&pair.node1, &pair.h1, &pair.relay).await;
    until_it_passes(&check, "the check passes once the endpoint is back").await;
}

/// Node A runs the Keeper, and node B is behind a relay, each with its own
/// `<shard>`. Node C, with a third, joins only at [`Swap::swap`].
struct Swap {
    net: String,
    keeper: String,
    a: Node,
    b: Node,
    relay_b: Proxy,
    c_shard: u32,
}

impl Swap {
    async fn start(tag: &str, a: u32, b: u32, c_shard: u32) -> Swap {
        let net = docker_name(&format!("spate-{tag}-net"));
        let keeper = docker_name(&format!("spate-{tag}a"));
        let hb = docker_name(&format!("spate-{tag}b"));
        let node_a = Node::start(&net, &keeper, node_xml(&keeper, &keeper, a)).await;
        wait_until::<u8>(
            &node_a.admin,
            "node A's Keeper answers",
            "SELECT 1 FROM system.zookeeper WHERE path = '/'",
            |_| true,
        )
        .await;
        let node_b = Node::start(&net, &hb, node_xml(&keeper, &hb, b)).await;
        for node in [&node_a, &node_b] {
            wait_until::<u64>(&node.admin, "A and B list two shards", LISTED, |&n| n == 2).await;
            create_tables(node).await;
        }
        let relay_b = Proxy::start(&node_b.url, false).await;
        Swap {
            net,
            keeper,
            a: node_a,
            b: node_b,
            relay_b,
            c_shard,
        }
    }

    /// B stops and C joins. Returns C once A lists two shards again.
    async fn swap(&self) -> Node {
        self.b.container.stop().await.expect("stop node B");
        wait_until::<u64>(&self.a.admin, "A lists one shard", LISTED, |&n| n == 1).await;
        let hc = docker_name("spate-swapc");
        let c = Node::start(&self.net, &hc, node_xml(&self.keeper, &hc, self.c_shard)).await;
        wait_until::<u64>(&self.a.admin, "A lists two shards again", LISTED, |&n| {
            n == 2
        })
        .await;
        c
    }
}

/// Runs `check` until a round fails the run, under [`spate_test::HANG`],
/// asserting that every round before it holds readiness. Returns the
/// error's chain.
async fn until_it_fails(check: &SinkCheckFn, what: &str) -> String {
    let last = std::sync::Mutex::new(String::from("no round ended"));
    let fails = async {
        loop {
            match check().await {
                Err(e) if e.class() == ErrorClass::Fatal => return spate_core::error::chain(&e),
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
                    *last.lock().expect("last round") = spate_core::error::chain(&e);
                }
                Ok(()) => *last.lock().expect("last round") = "passed".into(),
            }
        }
    };
    match tokio::time::timeout(spate_test::HANG, fails).await {
        Ok(reason) => reason,
        Err(_) => panic!("{what}; last round: {}", last.lock().expect("last round")),
    }
}

/// A shard leaves and another joins with a lower `<shard>`, so the cluster
/// lists two shards again and node A is shard_num 2. A's answer fails the
/// run while B, its old shard's node, does not answer.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_shard_swapped_under_the_store_fails_the_run() {
    let swap = Swap::start("swap", 2, 3, 1).await;
    let check = check(&[&swap.a.url, swap.relay_b.url()], None, None).await;
    check().await.expect("the placement holds");
    let _c = swap.swap().await;
    let reason = until_it_fails(&check, "A's new shard_num fails the run").await;
    assert!(
        reason.contains("store shard 0 (replica ")
            && reason.contains("answers that it is shard_num 2 of cluster `disc`"),
        "{reason}"
    );
}

/// The same swap when B is the block's endpoint, as the first replica of
/// store shard 0: C joins with a higher `<shard>`, and A is shard_num 1.
/// While B does not answer, A's own listing holds readiness, and fails the
/// run once it has lasted past the 5 minutes a restarting node is given.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_swap_behind_a_departed_endpoint_fails_the_run() {
    let swap = Swap::start("lend", 2, 1, 3).await;
    let clock = TestClock::frozen();
    let given = SyncClock::new(Arc::clone(&clock) as _);
    let check = check(&[swap.relay_b.url(), &swap.a.url], None, Some(&given)).await;
    check().await.expect("the placement holds");
    let _c = swap.swap().await;
    // Rounds hold readiness until one finds A's listing.
    let found = async {
        loop {
            let err = check().await.expect_err("B does not answer");
            assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
            let reason = spate_core::error::chain(&err);
            if reason.contains("answers that it is shard_num 1") {
                return reason;
            }
        }
    };
    let reason = tokio::time::timeout(spate_test::HANG, found)
        .await
        .expect("a round finds A's listing");
    assert!(
        reason.contains("did not answer, and store shard 1 (replica ")
            && reason.contains("of the 300s a restarting node is given"),
        "{reason}"
    );
    clock.advance(Duration::from_secs(301));
    let reason = until_it_fails(&check, "A's new shard_num fails the run past 5 minutes").await;
    assert!(
        reason.contains("did not answer, and store shard 1 (replica ")
            && reason.contains("answers that it is shard_num 1 of cluster `disc`")
            && reason.contains("past the 300s a restarting node is given"),
        "{reason}"
    );
}

/// A listener that takes each connection and never answers, as an address
/// that drops requests after the node behind it left. Dropping the handle
/// closes it.
async fn silent() -> (String, spate_core::task::TaskHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let url = format!("http://{}", listener.local_addr().expect("the address"));
    let task = spate_core::task::spawn("silent-node", async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    (url, task)
}

/// No re-read request may wait past the test on its own bound, so only the
/// round's shares end a silent one.
const PAST_HANG: &str = "startup_timeout: 120s\n";

/// The first round of `check`, which must end under [`spate_test::HANG`].
async fn first_round(check: &SinkCheckFn) -> SinkError {
    tokio::time::timeout(spate_test::HANG, check())
        .await
        .expect("the round ends within its 30s")
        .expect_err("the cluster changed")
}

/// The swap of [`a_shard_swapped_under_the_store_fails_the_run`] while B's
/// address takes requests and never answers. The first round after the
/// swap fails the run on A's answer.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_swap_behind_a_silent_node_fails_the_run() {
    let swap = Swap::start("sil", 2, 3, 1).await;
    let check = check_with(&[&swap.a.url, swap.relay_b.url()], None, None, PAST_HANG).await;
    check().await.expect("the placement holds");
    let _c = swap.swap().await;
    let (url, _silent) = silent().await;
    swap.relay_b.repoint(&url);
    let err = first_round(&check).await;
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    let reason = spate_core::error::chain(&err);
    assert!(
        reason.contains("store shard 0 (replica ")
            && reason.contains("answers that it is shard_num 2 of cluster `disc`"),
        "{reason}"
    );
}

/// The swap of [`a_swap_behind_a_departed_endpoint_fails_the_run`] while B,
/// the endpoint, takes requests and never answers. The first round after
/// the swap holds readiness on A's own listing.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_swap_behind_a_silent_endpoint_holds() {
    let swap = Swap::start("sile", 2, 1, 3).await;
    let check = check_with(&[swap.relay_b.url(), &swap.a.url], None, None, PAST_HANG).await;
    check().await.expect("the placement holds");
    let _c = swap.swap().await;
    let (url, _silent) = silent().await;
    swap.relay_b.repoint(&url);
    let err = first_round(&check).await;
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    let reason = spate_core::error::chain(&err);
    assert!(
        reason.contains("did not answer, and store shard 1 (replica ")
            && reason.contains("answers that it is shard_num 1 of cluster `disc`"),
        "{reason}"
    );
}
