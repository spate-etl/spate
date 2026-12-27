//! A Kafka broker in a container, chosen by `SPATE_KAFKA_LANE`: the
//! listeners a client reaches it on, and the settings a suite asks of it.
//! [`SingleBroker`] starts one, and [`KafkaCluster`] runs three of them as
//! one cluster.
//!
//! Each lane under `ci/kafka/` is a broker, and each broker has an arm in
//! [`Broker`] holding how it starts, alone or as a cluster node.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
#[cfg(feature = "kafka-client")]
use std::time::Duration;

#[cfg(feature = "kafka-client")]
use rdkafka::consumer::Consumer as _;

#[cfg(feature = "kafka-client")]
use crate::kafka_client::{METADATA_TIMEOUT, metadata_probe};

use testcontainers::bollard::models::HostConfig;
use testcontainers::core::{CmdWaitFor, ContainerPort, ContainerState, ExecCommand, WaitFor};
use testcontainers::runners::SyncRunner;
use testcontainers::{Container, ContainerRequest, Image, ImageExt, TestcontainersError};

use crate::container_log::{container_output, container_tails, exit_clause};
use crate::{container_image, free_port, free_ports, selected_lane};

/// The container port of the listener a client on the host reaches.
pub const KAFKA_PORT: ContainerPort = ContainerPort::Tcp(9092);

/// The broker address another container reaches from inside the broker's
/// network namespace: the listener the broker advertises to other containers.
pub const BROKER_FROM_INSIDE: &str = "localhost:9093";

/// The address a cluster node asks for a name Docker does not know. Nothing
/// listens on it, so the lookup fails at once.
const NO_UPSTREAM: &str = "127.0.0.1";

/// The container port of a Redpanda node's admin API.
const REDPANDA_ADMIN_PORT: u16 = 9644;

/// How long an `rpk` command a cluster runs may take. `rpk` retries a request
/// on its own, and the `docker` profile ends no slow test.
const RPK_TIMEOUT: &str = "20";

/// The flag that turns Redpanda's leader balancer on.
const LEADER_BALANCER: &str = "enable_leader_balancer";

/// The container port Apache Kafka's KRaft controllers reach each other on.
const CONTROLLER_PORT: u16 = 9094;

/// The container port Redpanda nodes reach each other on. It sits below
/// Linux's default ephemeral range, 32768 to 60999, so no socket the
/// container opens with a kernel-chosen port can take it before the node
/// listens.
const REDPANDA_RPC_PORT: u16 = 9095;
const _: () = assert!(
    REDPANDA_RPC_PORT < 32_768,
    "REDPANDA_RPC_PORT is inside the ephemeral range"
);

/// One started broker, and the address a client on the host reaches it at.
#[derive(Debug)]
pub struct SingleBroker {
    container: Container<KafkaBroker>,
    port: u16,
    bootstrap: String,
}

impl SingleBroker {
    /// Starts `request`: a [`KafkaBroker`], or a request built from one with
    /// the container settings a test asks of it. [`KAFKA_PORT`] is mapped to a
    /// [`free_port`], unless the request maps ports itself, and then
    /// [`KAFKA_PORT`] has to be one of them.
    ///
    /// # Errors
    ///
    /// Fails, naming the broker, when the container does not start or its
    /// host port cannot be read, and when no host port can be chosen.
    pub fn start(
        request: impl Into<ContainerRequest<KafkaBroker>>,
    ) -> Result<SingleBroker, String> {
        let request = with_client_port(request.into())?;
        let broker = request.image().broker();
        let container = request
            .start()
            .map_err(|e| format!("start {broker} container: {e}"))?;
        let port = container
            .get_host_port_ipv4(KAFKA_PORT)
            .map_err(|e| format!("read {broker}'s host port: {e}"))?;
        Ok(SingleBroker {
            container,
            port,
            bootstrap: format!("127.0.0.1:{port}"),
        })
    }

    /// The broker's client address, for `bootstrap.servers`.
    #[must_use]
    pub fn bootstrap(&self) -> &str {
        &self.bootstrap
    }

    /// The host port mapped to [`KAFKA_PORT`].
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The broker's container, for a test that pauses, restarts or joins it.
    #[must_use]
    pub fn container(&self) -> &Container<KafkaBroker> {
        &self.container
    }
}

/// How many nodes a [`KafkaCluster`] runs. Node ids run from 1 to this.
pub const CLUSTER_NODES: i32 = 3;

/// The service whose lanes are brokers.
const SERVICE: &str = "kafka";

/// Where the container's command waits for [`KafkaBroker::start_script`]. The
/// advertised port is only known once the container runs, so the broker starts
/// after the script is written.
const START_SCRIPT: &str = "/tmp/spate_broker_start.sh";

/// The line Apache Kafka logs to stdout once it serves clients.
const APACHE_READY: &str = "Kafka Server started";

/// The line Redpanda logs to stderr once it serves clients.
const REDPANDA_READY: &str = "Successfully started Redpanda!";

/// A broker a Kafka lane runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Broker {
    /// Apache Kafka in KRaft mode, each node a combined broker and controller.
    Apache,
    /// Redpanda in dev-container mode.
    Redpanda,
}

impl Broker {
    /// The broker a lane directory under `ci/kafka/` names.
    ///
    /// # Errors
    ///
    /// Fails, naming the lane, when no broker has that lane.
    pub fn from_lane(lane: &str) -> Result<Broker, String> {
        match lane {
            "apache" => Ok(Broker::Apache),
            "redpanda" => Ok(Broker::Redpanda),
            other => Err(format!(
                "no broker runs Kafka lane `{other}`; each ci/kafka/ lane needs its arm in `Broker`"
            )),
        }
    }

    /// The broker the selected lane runs: the one `SPATE_KAFKA_LANE` names, or
    /// the primary lane.
    ///
    /// # Errors
    ///
    /// Fails as [`Broker::from_lane`] does.
    ///
    /// # Panics
    ///
    /// Panics as [`selected_lane`] does.
    pub fn selected() -> Result<Broker, String> {
        Broker::from_lane(&selected_lane(SERVICE))
    }

    /// The lane directory this broker runs under `ci/kafka/`.
    #[must_use]
    pub fn lane(self) -> &'static str {
        match self {
            Broker::Apache => "apache",
            Broker::Redpanda => "redpanda",
        }
    }
}

impl fmt::Display for Broker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Broker::Apache => "Apache Kafka",
            Broker::Redpanda => "Redpanda",
        })
    }
}

/// One broker on the image the selected lane pins, as a testcontainers
/// [`Image`]. A client on the host reaches it on [`KAFKA_PORT`], which the
/// image exposes itself, and another container in its network namespace on
/// [`BROKER_FROM_INSIDE`].
///
/// On Apache Kafka, `ImageExt::with_env_var` on the request sets broker
/// configuration over the defaults here, as the image's own environment does.
/// Redpanda reads no configuration from its environment, so a setting both
/// brokers need is a method here.
#[derive(Clone, Debug)]
pub struct KafkaBroker {
    broker: Broker,
    name: String,
    tag: String,
    env: BTreeMap<String, String>,
    advertised: Option<SocketAddr>,
    member: Option<Member>,
}

/// A broker's place in a [`KafkaCluster`].
#[derive(Clone, Debug)]
struct Member {
    network: String,
    node: i32,
}

impl Member {
    /// The container name, which other nodes resolve on the cluster network.
    fn host(&self) -> String {
        node_host(&self.network, self.node)
    }

    /// Each node's address on `port`, in node order.
    fn peers(&self, port: u16) -> impl Iterator<Item = (i32, String)> + '_ {
        node_addresses(&self.network, port)
    }
}

fn node_host(network: &str, node: i32) -> String {
    format!("{network}-k{node}")
}

/// Each node's id and address on `port` for a cluster on `network`, in node
/// order.
fn node_addresses(network: &str, port: u16) -> impl Iterator<Item = (i32, String)> + '_ {
    (1..=CLUSTER_NODES).map(move |node| (node, format!("{}:{port}", node_host(network, node))))
}

/// Every node's address on `port` for a cluster on `network`, comma-separated
/// in node order.
fn node_list(network: &str, port: u16) -> String {
    node_addresses(network, port)
        .map(|(_, address)| address)
        .collect::<Vec<_>>()
        .join(",")
}

/// The `rpk` option for the admin API of the node a command runs on.
fn local_admin() -> String {
    format!("admin.hosts=localhost:{REDPANDA_ADMIN_PORT}")
}

impl KafkaBroker {
    /// The broker the selected lane runs, on its image pulled by digest.
    ///
    /// # Panics
    ///
    /// Panics when the selected lane names no broker, and as
    /// [`container_image`] does.
    #[must_use]
    pub fn selected() -> KafkaBroker {
        let broker = Broker::selected().unwrap_or_else(|e| panic!("{e}"));
        let (name, tag) = container_image(&["--pull", SERVICE]);
        KafkaBroker::new(broker, name, tag)
    }

    fn new(broker: Broker, name: String, tag: String) -> KafkaBroker {
        let env = match broker {
            Broker::Apache => apache_env(),
            Broker::Redpanda => BTreeMap::new(),
        };
        KafkaBroker {
            broker,
            name,
            tag,
            env,
            advertised: None,
            member: None,
        }
    }

    /// Node `node` of a [`KafkaCluster`] on `network`. Apache Kafka's internal
    /// topics go on all three nodes, and an `acks=all` write needs two in
    /// sync. Redpanda keeps its internal topics on three replicas by default.
    fn member(mut self, network: &str, node: i32) -> KafkaBroker {
        let member = Member {
            network: network.to_owned(),
            node,
        };
        if self.broker == Broker::Apache {
            let voters = member
                .peers(CONTROLLER_PORT)
                .map(|(id, address)| format!("{id}@{address}"))
                .collect::<Vec<_>>()
                .join(",");
            for (key, value) in [
                ("KAFKA_BROKER_ID", node.to_string()),
                ("KAFKA_CONTROLLER_QUORUM_VOTERS", voters),
                ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "3".to_owned()),
                (
                    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR",
                    "3".to_owned(),
                ),
                ("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "2".to_owned()),
                ("KAFKA_MIN_INSYNC_REPLICAS", "2".to_owned()),
                ("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0".to_owned()),
            ] {
                self.env.insert(key.to_owned(), value);
            }
        }
        self.member = Some(member);
        self
    }

    /// The listener address another container reaches this broker on. A
    /// cluster node is reached by its container name.
    fn inside(&self) -> String {
        self.member.as_ref().map_or_else(
            || BROKER_FROM_INSIDE.to_owned(),
            |m| BROKER_FROM_INSIDE.replacen("localhost", &m.host(), 1),
        )
    }

    /// The broker this image runs.
    #[must_use]
    pub fn broker(&self) -> Broker {
        self.broker
    }

    /// Able to run transactions on its one node. Apache Kafka's transaction
    /// state log asks for three replicas by default, so this puts it on one.
    /// Redpanda runs them on one node as it starts.
    #[must_use]
    pub fn transactional(mut self) -> KafkaBroker {
        if self.broker == Broker::Apache {
            for key in [
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR",
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR",
            ] {
                self.env.insert(key.to_owned(), "1".to_owned());
            }
        }
        self
    }

    /// With no delay before a new group's first rebalance. Redpanda's
    /// dev-container mode starts with none.
    #[must_use]
    pub fn without_rebalance_delay(mut self) -> KafkaBroker {
        if self.broker == Broker::Apache {
            self.env.insert(
                "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS".to_owned(),
                "0".to_owned(),
            );
        }
        self
    }

    /// Advertising `address` to clients in place of the host port mapped to
    /// [`KAFKA_PORT`], so a client reaches the broker through whatever listens
    /// there.
    #[must_use]
    pub fn advertised_at(mut self, address: SocketAddr) -> KafkaBroker {
        self.advertised = Some(address);
        self
    }

    /// The script that starts the broker once `host_port` is mapped to
    /// [`KAFKA_PORT`].
    fn start_script(&self, host_port: u16) -> String {
        let client = self
            .advertised
            .map_or_else(|| format!("127.0.0.1:{host_port}"), |a| a.to_string());
        let inside = self.inside();
        match self.broker {
            Broker::Apache => format!(
                "export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{client},BROKER://{inside}\n\
                 exec /etc/kafka/docker/run\n"
            ),
            Broker::Redpanda => {
                // Redpanda numbers nodes from 0 when none is set, and a
                // cluster's callers name nodes by the ids in its metadata.
                let (node_id, cluster) = self.member.as_ref().map_or_else(
                    || (String::new(), String::new()),
                    |m| {
                        let seeds = node_list(&m.network, REDPANDA_RPC_PORT);
                        (
                            format!("rpk redpanda config set redpanda.node_id {} && ", m.node),
                            format!(
                                "--seeds {seeds} --advertise-rpc-addr {}:{REDPANDA_RPC_PORT} ",
                                m.host()
                            ),
                        )
                    },
                );
                format!(
                    "{node_id}exec rpk redpanda start --mode dev-container --smp 1 --memory 1G \
                     --overprovisioned --rpc-addr 0.0.0.0:{REDPANDA_RPC_PORT} {cluster}\
                     --kafka-addr PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093 \
                     --advertise-kafka-addr PLAINTEXT://{client},BROKER://{inside}\n"
                )
            }
        }
    }

    /// The commands run once the broker is ready, each expected to exit 0.
    /// A cluster node runs none: a restart runs them again, before the node
    /// has rejoined.
    fn after_ready(&self) -> Vec<Vec<String>> {
        if self.member.is_some() {
            return Vec::new();
        }
        match self.broker {
            Broker::Apache => Vec::new(),
            // Dev-container mode raises a topic's `segment.ms` to at least ten
            // minutes and compacts every ten seconds, and the compaction suites
            // roll a segment and wait for the cleaner within the test. A
            // bootstrap file would replace every setting the mode applies, so
            // these are set once the node runs.
            Broker::Redpanda => vec![
                [
                    "rpk",
                    "cluster",
                    "config",
                    "set",
                    "log_segment_ms_min=100",
                    "log_compaction_interval_ms=500",
                ]
                .map(str::to_owned)
                .to_vec(),
            ],
        }
    }

    /// What the start waits for. A cluster node waits for nothing, since it
    /// cannot finish starting before the other nodes are up.
    fn ready_conditions_after_start(&self) -> Vec<WaitFor> {
        if self.member.is_some() {
            return Vec::new();
        }
        vec![match self.broker {
            Broker::Apache => WaitFor::message_on_stdout(APACHE_READY),
            Broker::Redpanda => WaitFor::message_on_stderr(REDPANDA_READY),
        }]
    }
}

/// One KRaft node acting as broker and controller, with a `PLAINTEXT`
/// listener for the host, a `BROKER` listener for other containers, and
/// internal topics on one replica.
fn apache_env() -> BTreeMap<String, String> {
    [
        (
            "KAFKA_LISTENERS",
            format!(
                "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://0.0.0.0:{CONTROLLER_PORT}"
            ),
        ),
        ("CLUSTER_ID", "5L6g3nShT-eMCtK--X86sw".to_owned()),
        ("KAFKA_PROCESS_ROLES", "broker,controller".to_owned()),
        ("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER".to_owned()),
        (
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "BROKER:PLAINTEXT,PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT".to_owned(),
        ),
        ("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER".to_owned()),
        ("KAFKA_BROKER_ID", "1".to_owned()),
        ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1".to_owned()),
        (
            "KAFKA_CONTROLLER_QUORUM_VOTERS",
            format!("1@localhost:{CONTROLLER_PORT}"),
        ),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect()
}

impl Image for KafkaBroker {
    fn name(&self) -> &str {
        &self.name
    }

    fn tag(&self) -> &str {
        &self.tag
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        Vec::new()
    }

    fn entrypoint(&self) -> Option<&str> {
        Some("bash")
    }

    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        &self.env
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        [
            "-c".to_owned(),
            format!("while [ ! -f {START_SCRIPT} ]; do sleep 0.1; done; exec bash {START_SCRIPT}"),
        ]
    }

    fn exec_after_start(
        &self,
        cs: ContainerState,
    ) -> Result<Vec<ExecCommand>, TestcontainersError> {
        let script = self.start_script(cs.host_port_ipv4(KAFKA_PORT)?);
        // Written whole and then renamed, so the waiting command never runs a
        // partial script. The script holds no single quote, which would end the
        // quoting here.
        let write = format!(
            "printf '%s' '{script}' > {START_SCRIPT}.part && mv {START_SCRIPT}.part {START_SCRIPT}"
        );
        let mut commands = vec![
            ExecCommand::new(["sh".to_owned(), "-c".to_owned(), write])
                .with_container_ready_conditions(self.ready_conditions_after_start()),
        ];
        commands.extend(self.after_ready().into_iter().map(|command| {
            ExecCommand::new(command).with_cmd_ready_condition(CmdWaitFor::exit_code(0))
        }));
        Ok(commands)
    }
}

/// Three nodes of the broker the selected lane runs, as one cluster. Node ids
/// run from 1 to [`CLUSTER_NODES`], as the cluster's metadata reports them.
///
/// Each node advertises a host port chosen before it starts. A stopped and
/// restarted node keeps its port, its id and its data, so it rejoins at the
/// address clients already hold. The nodes start with no ready condition, so
/// the caller waits until a client sees all three, which
/// `KafkaCluster::await_brokers` does under the `kafka-client` feature. It
/// then turns Redpanda's leader balancer off, so a leader moves only when a
/// test moves it or stops its node.
///
/// A node has no DNS server outside Docker, so it finds a peer once the peer
/// runs, whatever resolver the host has. A cluster dropped while its thread
/// panics writes each node's state, Redpanda's view of the cluster's health,
/// and the tail of each node's output to stderr.
#[derive(Debug)]
pub struct KafkaCluster {
    broker: Broker,
    nodes: Vec<Container<KafkaBroker>>,
    bootstrap: String,
    network: String,
}

impl KafkaCluster {
    /// Starts three nodes on `network`, a Docker network the caller names and
    /// no other test uses, such as one from `docker_name`.
    ///
    /// # Errors
    ///
    /// Fails, naming the node, when a host port cannot be chosen or a
    /// container does not start.
    ///
    /// # Panics
    ///
    /// Panics as [`KafkaBroker::selected`] does.
    pub fn start(network: &str) -> Result<KafkaCluster, String> {
        let template = KafkaBroker::selected();
        let broker = template.broker();
        let ports = free_ports((1..=CLUSTER_NODES).count())?;
        let nodes = (1..=CLUSTER_NODES)
            .zip(&ports)
            .map(|(node, &port)| {
                template
                    .clone()
                    .member(network, node)
                    .advertised_at(SocketAddr::from(([127, 0, 0, 1], port)))
                    .with_network(network)
                    .with_container_name(node_host(network, node))
                    .with_mapped_port(port, KAFKA_PORT)
                    .with_host_config_modifier(no_upstream_dns)
                    .start()
                    .map_err(|e| format!("start {broker} node {node}: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let bootstrap = ports
            .iter()
            .map(|port| format!("127.0.0.1:{port}"))
            .collect::<Vec<_>>()
            .join(",");
        Ok(KafkaCluster {
            broker,
            nodes,
            bootstrap,
            network: network.to_owned(),
        })
    }

    /// Every node's client address, for `bootstrap.servers`.
    #[must_use]
    pub fn bootstrap(&self) -> &str {
        &self.bootstrap
    }

    /// Stops node `node` as a rolling restart does, and returns its exit code.
    /// The two-minute timeout lets a broker under load finish its controlled
    /// shutdown, where the runtime's default could end in a kill.
    ///
    /// # Errors
    ///
    /// Fails when the runtime cannot stop the container or read its exit code,
    /// and when it had to kill the node, which then never finished its
    /// controlled shutdown.
    ///
    /// # Panics
    ///
    /// Panics when `node` is not a node id of the cluster.
    pub fn stop(&self, node: i32) -> Result<i64, String> {
        let container = self.node(node);
        container
            .stop_with_timeout(Some(120))
            .map_err(|e| format!("stop {} node {node}: {e}", self.broker))?;
        let code = container
            .exit_code()
            .map_err(|e| format!("exit code of {} node {node}: {e}", self.broker))?
            .ok_or_else(|| format!("{} node {node} stopped with no exit code", self.broker))?;
        stopped(&format!("{} node {node}", self.broker), code)
    }

    /// Starts node `node` again after [`KafkaCluster::stop`].
    ///
    /// # Errors
    ///
    /// Fails when the container does not start.
    ///
    /// # Panics
    ///
    /// Panics when `node` is not a node id of the cluster.
    pub fn restart(&self, node: i32) -> Result<(), String> {
        self.node(node)
            .start()
            .map_err(|e| format!("start {} node {node}: {e}", self.broker))
    }

    /// Begins moving the leadership of `topic`'s `partition` to node `node`.
    ///
    /// # Errors
    ///
    /// Fails on Apache Kafka, which has no transfer a test can ask for. Fails
    /// when the command fails, naming its exit code and the tail of its
    /// output, and when `rpk` exits 0 without beginning the transfer, with
    /// what it printed.
    ///
    /// # Panics
    ///
    /// Panics when `node` is not a node id of the cluster.
    pub fn transfer_leadership(
        &self,
        topic: &str,
        partition: i32,
        node: i32,
    ) -> Result<(), String> {
        let command = transfer_command(self.broker, &self.network, topic, partition, node)?;
        let what = format!("move {topic}/{partition} to {} node {node}", self.broker);
        let stdout = self.run(node, &what, command)?;
        transfer_began(&what, &stdout)
    }

    /// Whether Redpanda's leader balancer is on, as node 1 reads the cluster's
    /// configuration, or `None` on Apache Kafka. Apache Kafka's controller
    /// moves a leader back to its preferred replica on its own, and a cluster
    /// leaves that on.
    ///
    /// # Errors
    ///
    /// Fails when the command fails, naming its exit code and the tail of its
    /// output, and when it prints neither `true` nor `false`.
    pub fn leader_balancer(&self) -> Result<Option<bool>, String> {
        let Some(command) = balancer_command(self.broker, &["get", LEADER_BALANCER]) else {
            return Ok(None);
        };
        let what = format!("read {}'s leader balancer flag", self.broker);
        let stdout = self.run(1, &what, command)?;
        balancer_flag(&what, &stdout).map(Some)
    }

    /// The first node whose container has stopped, named with its exit code
    /// and the tail of its output, or `None` while every node runs. A node
    /// [`KafkaCluster::stop`] stopped counts, so a caller asks while every
    /// node should be running. A node whose state Docker cannot report counts
    /// as running.
    #[must_use]
    pub fn exited(&self) -> Option<String> {
        let (node, code) = self.first_exited()?;
        let container = self.node(node);
        Some(exited_message(
            &format!("{} node {node}", self.broker),
            code,
            &container_output(container.stdout_to_vec()),
            &container_output(container.stderr_to_vec()),
        ))
    }

    /// The id and exit code of the first node whose container has stopped,
    /// as [`KafkaCluster::exited`] finds it.
    fn first_exited(&self) -> Option<(i32, Option<i64>)> {
        (1..=CLUSTER_NODES).find_map(|node| {
            let container = self.node(node);
            (!container.is_running().unwrap_or(true))
                .then(|| (node, container.exit_code().ok().flatten()))
        })
    }

    /// Waits until a client on [`KafkaCluster::bootstrap`] sees every node,
    /// since none of them is ready alone, then turns Redpanda's leader
    /// balancer off. The flag outlives a node's restart. `timeout` catches a
    /// hung wait, and the command runs under a 20-second `timeout` of its own.
    ///
    /// # Errors
    ///
    /// Fails when the metadata client cannot be created, when a node exits
    /// first, naming the node, and when `timeout` passes, with the last
    /// metadata read's error or the node ids it listed. Fails when the
    /// balancer command fails, naming its exit code and the tail of its
    /// output. A cluster dropped while the caller panics on the error writes
    /// each node's state and log.
    #[cfg(feature = "kafka-client")]
    pub fn await_brokers(&self, timeout: Duration) -> Result<(), String> {
        let probe = metadata_probe(&self.bootstrap)?;
        crate::started::wait(
            &self.broker.to_string(),
            timeout,
            || {
                probe
                    .fetch_metadata(None, METADATA_TIMEOUT)
                    .map_err(|e| e.to_string())
                    .and_then(|metadata| {
                        all_listed(metadata.brokers().iter().map(|b| b.id()).collect())
                    })
            },
            || {
                self.first_exited()
                    .map(|(node, code)| format!("node {node} {}", exit_clause(code)))
            },
        )?;
        match balancer_command(self.broker, &["set", LEADER_BALANCER, "false"]) {
            Some(command) => {
                let what = format!("turn off {}'s leader balancer", self.broker);
                self.run(1, &what, command).map(drop)
            }
            None => Ok(()),
        }
    }

    /// Each partition of `topic` as the cluster's metadata reports it, or
    /// `None` while no node answers for all of them.
    #[cfg(feature = "kafka-client")]
    #[must_use]
    pub fn partition_states(&self, topic: &str) -> Option<Vec<PartitionState>> {
        let metadata = metadata_probe(&self.bootstrap)
            .ok()?
            .fetch_metadata(Some(topic), METADATA_TIMEOUT)
            .ok()?;
        let states: Vec<PartitionState> = metadata
            .topics()
            .first()?
            .partitions()
            .iter()
            .map(|p| PartitionState {
                id: p.id(),
                leader: p.leader(),
                in_sync: p.isr().len(),
            })
            .collect();
        (!states.is_empty()).then_some(states)
    }

    /// Each node's state, Redpanda's view of the cluster's health from each
    /// running node, and the tail of each node's output. Every Docker read
    /// that fails is shown as text, since this runs while a test unwinds.
    fn report(&self) -> String {
        (1..=CLUSTER_NODES)
            .map(|node| {
                let container = self.node(node);
                let what = format!("{} node {node}", self.broker);
                let running = container.is_running().unwrap_or(true);
                let health = health_command(self.broker)
                    .filter(|_| running)
                    .map(|command| {
                        self.run(node, &format!("rpk cluster health on {what}"), command)
                            .unwrap_or_else(|e| e)
                    });
                node_report(
                    &what,
                    running,
                    container.exit_code().ok().flatten(),
                    health.as_deref(),
                    &container_output(container.stdout_to_vec()),
                    &container_output(container.stderr_to_vec()),
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Runs `command` on node `node` until it exits, and gives its stdout, or
    /// an error naming `what` with the exit code and both streams.
    fn run(&self, node: i32, what: &str, command: Vec<String>) -> Result<String, String> {
        run_in(self.node(node), what, command)
    }

    fn node(&self, node: i32) -> &Container<KafkaBroker> {
        &self.nodes[node_index(node)]
    }
}

impl Drop for KafkaCluster {
    #[expect(
        clippy::print_stderr,
        reason = "a failed cluster test's node report is read from the test's output"
    )]
    fn drop(&mut self) {
        if let Some(report) = report_on_drop(std::thread::panicking(), || self.report()) {
            eprintln!("{report}");
        }
    }
}

/// One partition as a [`KafkaCluster`]'s metadata reports it.
#[cfg(feature = "kafka-client")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionState {
    /// The partition's id.
    pub id: i32,
    /// The node id, negative while the partition has no leader.
    pub leader: i32,
    /// How many replicas are in sync.
    pub in_sync: usize,
}

/// Whether metadata listing `ids` sees every node of a cluster, or the ids
/// it listed.
#[cfg(feature = "kafka-client")]
fn all_listed(mut ids: Vec<i32>) -> Result<(), String> {
    ids.sort_unstable();
    if ids == (1..=CLUSTER_NODES).collect::<Vec<_>>() {
        Ok(())
    } else {
        Err(format!("metadata listed nodes {ids:?}"))
    }
}

/// The exit code `code` of the node `what` names, or an error when the
/// runtime had to kill it.
fn stopped(what: &str, code: i64) -> Result<i64, String> {
    if code == KILLED {
        Err(format!(
            "{what} was killed (exit code {code}) before its controlled shutdown finished"
        ))
    } else {
        Ok(code)
    }
}

/// The exit code of a container the runtime had to kill: 128 + SIGKILL.
const KILLED: i64 = 137;

/// The report a dropped cluster writes: one only while its thread panics.
fn report_on_drop(panicking: bool, report: impl FnOnce() -> String) -> Option<String> {
    panicking.then(report)
}

/// Leaves Docker's embedded DNS no server to forward a name to. A node looks
/// up a peer before the peer starts and while it is stopped, and Docker then
/// answers with a server failure, which Redpanda does not cache. Some host
/// resolvers answer with a not-found that Redpanda keeps for up to an hour.
fn no_upstream_dns(host: &mut HostConfig) {
    host.dns = Some(vec![NO_UPSTREAM.to_owned()]);
}

/// Runs `command` in `container` until it exits, and gives its stdout, or an
/// error naming `what` with the exit code and both streams.
pub(crate) fn run_in<I: Image>(
    container: &Container<I>,
    what: &str,
    command: Vec<String>,
) -> Result<String, String> {
    let mut exec = container
        .exec(ExecCommand::new(command).with_cmd_ready_condition(CmdWaitFor::exit()))
        .map_err(|e| format!("{what}: {e}"))?;
    let stdout = container_output(exec.stdout_to_vec());
    let stderr = container_output(exec.stderr_to_vec());
    exec_result(what, exec.exit_code().ok().flatten(), &stdout, &stderr)
}

/// What a command `what` names gives once it ends with `code`: its stdout on
/// 0, otherwise an error with the code and both streams.
fn exec_result(
    what: &str,
    code: Option<i64>,
    stdout: &str,
    stderr: &str,
) -> Result<String, String> {
    if code == Some(0) {
        return Ok(stdout.to_owned());
    }
    let heading = code.map_or_else(
        || format!("{what}: no exit code"),
        |code| format!("{what}: exit code {code}"),
    );
    Err(with_tails(&heading, what, stdout, stderr))
}

/// One node's part of [`KafkaCluster::report`].
fn node_report(
    what: &str,
    running: bool,
    code: Option<i64>,
    health: Option<&str>,
    stdout: &str,
    stderr: &str,
) -> String {
    let state = if running {
        format!("{what} is running")
    } else {
        ended(what, code)
    };
    let heading = health.map_or_else(
        || state.clone(),
        |health| format!("{state}\n---- cluster health from {what} ----\n{health}"),
    );
    with_tails(&heading, what, stdout, stderr)
}

/// What [`KafkaCluster::exited`] says of the node `what` names.
fn exited_message(what: &str, code: Option<i64>, stdout: &str, stderr: &str) -> String {
    with_tails(&ended(what, code), what, stdout, stderr)
}

/// That the node `what` names has stopped, with its exit code when Docker
/// gave one.
fn ended(what: &str, code: Option<i64>) -> String {
    format!("{what} {}", exit_clause(code))
}

/// `heading` over the tail of each of `what`'s streams.
fn with_tails(heading: &str, what: &str, stdout: &str, stderr: &str) -> String {
    format!("{heading}\n{}", container_tails(what, stdout, stderr))
}

/// Where node `node` sits in [`KafkaCluster`]'s nodes.
///
/// # Panics
///
/// Panics when `node` is not a node id of the cluster.
fn node_index(node: i32) -> usize {
    (1..=CLUSTER_NODES)
        .contains(&node)
        .then(|| usize::try_from(node - 1).ok())
        .flatten()
        .unwrap_or_else(|| panic!("no node {node} in a {CLUSTER_NODES}-node cluster"))
}

/// The command a node of a cluster on `network` runs to move `topic`'s
/// `partition` to node `node`. `rpk` sends the move to the current leader's
/// admin API, and finds it only among the hosts it is given. The command runs
/// under [`RPK_TIMEOUT`]. Apache Kafka moves a leader by reordering a
/// partition's replicas and electing the first, and neither its image nor
/// rdkafka can ask for that.
fn transfer_command(
    broker: Broker,
    network: &str,
    topic: &str,
    partition: i32,
    node: i32,
) -> Result<Vec<String>, String> {
    match broker {
        Broker::Redpanda => Ok([
            "timeout".to_owned(),
            RPK_TIMEOUT.to_owned(),
            "rpk".to_owned(),
            "cluster".to_owned(),
            "partitions".to_owned(),
            "transfer-leadership".to_owned(),
            "-X".to_owned(),
            format!("admin.hosts={}", node_list(network, REDPANDA_ADMIN_PORT)),
            "--partition".to_owned(),
            format!("{topic}/{partition}:{node}"),
        ]
        .to_vec()),
        Broker::Apache => Err(format!(
            "{broker} has no leadership transfer a test can run"
        )),
    }
}

/// What a transfer `what` names gives once `rpk` exits 0 with `stdout`. `rpk`
/// prints a refused or failed transfer and still exits 0, so only its line
/// for a transfer that began counts.
fn transfer_began(what: &str, stdout: &str) -> Result<(), String> {
    if stdout.contains("Successfully began the partition leadership transfer") {
        Ok(())
    } else {
        Err(format!("{what}: rpk began no transfer\n{stdout}"))
    }
}

/// The command a node runs to reach Redpanda's leader balancer flag through
/// `rpk cluster config` with `action`, under [`RPK_TIMEOUT`], or `None` on
/// Apache Kafka.
fn balancer_command(broker: Broker, action: &[&str]) -> Option<Vec<String>> {
    match broker {
        Broker::Redpanda => Some(
            ["timeout", RPK_TIMEOUT, "rpk", "cluster", "config"]
                .iter()
                .chain(action)
                .map(|arg| (*arg).to_owned())
                .chain(["-X".to_owned(), local_admin()])
                .collect(),
        ),
        Broker::Apache => None,
    }
}

/// The flag `rpk cluster config get` printed as `stdout`, for the read `what`
/// names.
fn balancer_flag(what: &str, stdout: &str) -> Result<bool, String> {
    match stdout.trim() {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(format!("{what}: rpk printed {other:?}")),
    }
}

/// The command a node runs to report the cluster's health, under
/// [`RPK_TIMEOUT`], since a report runs while a test fails. Apache Kafka's
/// image has no such command.
fn health_command(broker: Broker) -> Option<Vec<String>> {
    match broker {
        Broker::Redpanda => Some(
            ["timeout", RPK_TIMEOUT, "rpk", "cluster", "health", "-X"]
                .map(str::to_owned)
                .into_iter()
                .chain([local_admin()])
                .collect(),
        ),
        Broker::Apache => None,
    }
}

/// `request` with [`KAFKA_PORT`] mapped to a [`free_port`], or as it is when it
/// maps a port already.
fn with_client_port(
    request: ContainerRequest<KafkaBroker>,
) -> Result<ContainerRequest<KafkaBroker>, String> {
    if request.ports().is_some_and(|ports| !ports.is_empty()) {
        return Ok(request);
    }
    Ok(request.with_mapped_port(free_port()?, KAFKA_PORT))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_port::mapped;

    fn apache() -> KafkaBroker {
        KafkaBroker::new(Broker::Apache, "apache/kafka-native".into(), "1".into())
    }

    fn redpanda() -> KafkaBroker {
        KafkaBroker::new(Broker::Redpanda, "redpandadata/redpanda".into(), "1".into())
    }

    const REDPANDA_START: &str = "exec rpk redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned \
         --rpc-addr 0.0.0.0:9095 --kafka-addr PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093 \
         --advertise-kafka-addr PLAINTEXT://ADDRESS,BROKER://localhost:9093\n";

    /// A client on the host is advertised the port mapped to [`KAFKA_PORT`],
    /// and a container in the namespace the inside listener.
    #[test]
    fn the_start_script_advertises_the_mapped_port_and_the_inside_listener() {
        assert_eq!(
            apache().start_script(31092),
            "export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:31092,BROKER://localhost:9093\n\
             exec /etc/kafka/docker/run\n"
        );
    }

    #[test]
    fn an_advertised_address_replaces_the_mapped_port() {
        let proxy = SocketAddr::from(([127, 0, 0, 1], 40001));
        assert_eq!(
            apache().advertised_at(proxy).start_script(31092),
            "export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:40001,BROKER://localhost:9093\n\
             exec /etc/kafka/docker/run\n"
        );
    }

    /// Redpanda advertises the same two listeners.
    #[test]
    fn redpanda_advertises_the_same_listeners() {
        assert_eq!(
            redpanda().start_script(31092),
            REDPANDA_START.replace("ADDRESS", "127.0.0.1:31092")
        );
        let proxy = SocketAddr::from(([127, 0, 0, 1], 40001));
        assert_eq!(
            redpanda().advertised_at(proxy).start_script(31092),
            REDPANDA_START.replace("ADDRESS", "127.0.0.1:40001")
        );
    }

    /// `exec_after_start` writes the script inside single quotes.
    #[test]
    fn no_start_script_holds_a_single_quote() {
        for lane in crate::lane_dirs(SERVICE) {
            let broker = Broker::from_lane(&lane).unwrap();
            let single = KafkaBroker::new(broker, "image".into(), "1".into());
            for script in [
                single.start_script(31092),
                node_two(single).start_script(31092),
            ] {
                assert!(!script.contains('\''), "{lane}: {script}");
            }
        }
    }

    /// Once ready, Redpanda lowers the floors the compaction suites run under,
    /// and Apache Kafka runs nothing.
    #[test]
    fn redpanda_lowers_its_compaction_floors_once_ready() {
        assert!(apache().after_ready().is_empty());
        assert_eq!(
            redpanda().after_ready(),
            [[
                "rpk",
                "cluster",
                "config",
                "set",
                "log_segment_ms_min=100",
                "log_compaction_interval_ms=500",
            ]]
        );
    }

    /// Each broker is waited on for the stream it logs its ready line to.
    #[test]
    fn each_broker_is_ready_on_its_own_stream() {
        let debug = |w: Vec<WaitFor>| format!("{w:?}");
        assert_eq!(
            debug(apache().ready_conditions_after_start()),
            debug(vec![WaitFor::message_on_stdout(APACHE_READY)])
        );
        assert_eq!(
            debug(redpanda().ready_conditions_after_start()),
            debug(vec![WaitFor::message_on_stderr(REDPANDA_READY)])
        );
    }

    /// Node 2 of a cluster on network `net`.
    fn node_two(broker: KafkaBroker) -> KafkaBroker {
        broker
            .member("net", 2)
            .advertised_at(SocketAddr::from(([127, 0, 0, 1], 40002)))
    }

    /// A Redpanda node takes its id, seeds every node, and advertises its host
    /// port to clients and its container name to the other nodes.
    #[test]
    fn a_redpanda_cluster_node_names_its_id_seeds_and_listeners() {
        assert_eq!(
            node_two(redpanda()).start_script(31092),
            "rpk redpanda config set redpanda.node_id 2 && \
             exec rpk redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned \
             --rpc-addr 0.0.0.0:9095 --seeds net-k1:9095,net-k2:9095,net-k3:9095 \
             --advertise-rpc-addr net-k2:9095 \
             --kafka-addr PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093 \
             --advertise-kafka-addr PLAINTEXT://127.0.0.1:40002,BROKER://net-k2:9093\n"
        );
    }

    /// An exited node is named with its exit code, when Docker gave one, and
    /// the tail of each of its streams.
    #[test]
    fn an_exited_node_names_itself_its_code_and_its_output() {
        let tails = "---- last 200 lines of Redpanda node 2 stdout ----\nout line\n\
                     ---- last 200 lines of Redpanda node 2 stderr ----\nerr line";
        assert_eq!(
            exited_message("Redpanda node 2", Some(1), "out line", "err line"),
            format!("Redpanda node 2 exited with code 1\n{tails}")
        );
        assert_eq!(
            exited_message("Redpanda node 2", None, "out line", "err line"),
            format!("Redpanda node 2 exited\n{tails}")
        );
    }

    /// An Apache Kafka node takes its id, votes with every node, and keeps
    /// its internal topics on all three.
    #[test]
    fn an_apache_cluster_node_names_its_id_voters_and_replicas() {
        let node = node_two(apache());
        assert_eq!(
            node.start_script(31092),
            "export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:40002,BROKER://net-k2:9093\n\
             exec /etc/kafka/docker/run\n"
        );
        let mut expected = apache_env();
        for (key, value) in [
            ("KAFKA_BROKER_ID", "2"),
            (
                "KAFKA_CONTROLLER_QUORUM_VOTERS",
                "1@net-k1:9094,2@net-k2:9094,3@net-k3:9094",
            ),
            ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "3"),
            ("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "3"),
            ("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "2"),
            ("KAFKA_MIN_INSYNC_REPLICAS", "2"),
            ("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0"),
        ] {
            expected.insert(key.to_owned(), value.to_owned());
        }
        assert_eq!(node.env, expected);
    }

    /// Redpanda reads no `KAFKA_*` variable, so a node sets none.
    #[test]
    fn a_redpanda_cluster_node_takes_no_environment() {
        assert!(node_two(redpanda()).env.is_empty());
    }

    /// A node cannot finish starting before the others are up, and a restart
    /// runs its after-ready commands again, so a node has neither.
    #[test]
    fn a_cluster_node_waits_for_nothing_and_runs_nothing_once_ready() {
        for broker in [apache(), redpanda()] {
            let node = node_two(broker);
            assert!(
                node.ready_conditions_after_start().is_empty(),
                "{}",
                node.broker
            );
            assert!(node.after_ready().is_empty(), "{}", node.broker);
        }
    }

    /// Redpanda moves a leader through rpk with every node's admin API, and
    /// Apache Kafka refuses, naming itself.
    #[test]
    fn only_redpanda_transfers_leadership() {
        assert_eq!(
            transfer_command(Broker::Redpanda, "net", "t", 4, 3).unwrap(),
            [
                "timeout",
                "20",
                "rpk",
                "cluster",
                "partitions",
                "transfer-leadership",
                "-X",
                "admin.hosts=net-k1:9644,net-k2:9644,net-k3:9644",
                "--partition",
                "t/4:3",
            ]
        );
        let err = transfer_command(Broker::Apache, "net", "t", 4, 3).unwrap_err();
        assert!(err.contains("Apache Kafka"), "{err}");
    }

    /// Each node's address on a port comes in node order, one per node.
    #[test]
    fn node_addresses_run_in_node_order() {
        assert_eq!(
            node_addresses("net", 9095).collect::<Vec<_>>(),
            [
                (1, "net-k1:9095".to_owned()),
                (2, "net-k2:9095".to_owned()),
                (3, "net-k3:9095".to_owned()),
            ]
        );
    }

    /// Only rpk's line for a transfer that began counts. A refusal it prints
    /// while exiting 0 is an error naming the move and carrying the output.
    #[test]
    fn only_a_begun_transfer_counts() {
        let began = "Successfully began the partition leadership transfer(s).\n\n\
                     Check the new leader assignment with 'rpk topic describe -p TOPIC'.\n";
        assert_eq!(transfer_began("move t/0 to Redpanda node 3", began), Ok(()));
        let refused = "failed to transfer the partition leader: unable to get broker URL: \
                       failed to map brokerID 2 to URL\n";
        assert_eq!(
            transfer_began("move t/0 to Redpanda node 3", refused),
            Err(format!(
                "move t/0 to Redpanda node 3: rpk began no transfer\n{refused}"
            ))
        );
        assert!(transfer_began("move t/0 to Redpanda node 3", "").is_err());
    }

    /// Redpanda reaches its leader balancer flag through rpk under a bound,
    /// and Apache Kafka has no command for it.
    #[test]
    fn only_redpanda_has_a_leader_balancer_flag() {
        assert_eq!(
            balancer_command(Broker::Redpanda, &["set", LEADER_BALANCER, "false"]).unwrap(),
            [
                "timeout",
                "20",
                "rpk",
                "cluster",
                "config",
                "set",
                "enable_leader_balancer",
                "false",
                "-X",
                "admin.hosts=localhost:9644",
            ]
        );
        assert_eq!(
            balancer_command(Broker::Redpanda, &["get", LEADER_BALANCER]).unwrap(),
            [
                "timeout",
                "20",
                "rpk",
                "cluster",
                "config",
                "get",
                "enable_leader_balancer",
                "-X",
                "admin.hosts=localhost:9644",
            ]
        );
        assert_eq!(
            balancer_command(Broker::Apache, &["get", LEADER_BALANCER]),
            None
        );
    }

    /// The flag reads as rpk prints it, and any other output is an error
    /// naming the read and the output.
    #[test]
    fn the_balancer_flag_reads_as_printed() {
        assert_eq!(balancer_flag("read", "true\n"), Ok(true));
        assert_eq!(balancer_flag("read", "false\n"), Ok(false));
        assert_eq!(
            balancer_flag("read", "no such property\n"),
            Err("read: rpk printed \"no such property\"".to_owned())
        );
    }

    /// A cluster node's lookups of a name Docker does not know go nowhere,
    /// and nothing else in its host config changes.
    #[test]
    fn a_cluster_node_has_no_dns_server_outside_docker() {
        let mut host = HostConfig::default();
        no_upstream_dns(&mut host);
        assert_eq!(
            host,
            HostConfig {
                dns: Some(vec!["127.0.0.1".to_owned()]),
                ..HostConfig::default()
            }
        );
    }

    /// A command that exits 0 gives its stdout. Any other code, or none, is an
    /// error naming the command, the code and both streams.
    #[test]
    fn a_command_exit_decides_its_result() {
        assert_eq!(
            exec_result("move t/0 to Redpanda node 1", Some(0), "out", "err"),
            Ok("out".to_owned())
        );
        let tails = "---- last 200 lines of move t/0 to Redpanda node 1 stdout ----\nout\n\
                     ---- last 200 lines of move t/0 to Redpanda node 1 stderr ----\nerr";
        assert_eq!(
            exec_result("move t/0 to Redpanda node 1", Some(1), "out", "err"),
            Err(format!("move t/0 to Redpanda node 1: exit code 1\n{tails}"))
        );
        assert_eq!(
            exec_result("move t/0 to Redpanda node 1", None, "out", "err"),
            Err(format!(
                "move t/0 to Redpanda node 1: no exit code\n{tails}"
            ))
        );
    }

    /// Redpanda reports the cluster's health through rpk under a bound, and
    /// Apache Kafka has no command for it.
    #[test]
    fn only_redpanda_reports_cluster_health() {
        assert_eq!(
            health_command(Broker::Redpanda).unwrap(),
            [
                "timeout",
                "20",
                "rpk",
                "cluster",
                "health",
                "-X",
                "admin.hosts=localhost:9644",
            ]
        );
        assert_eq!(health_command(Broker::Apache), None);
    }

    /// A dropped cluster reports only while its thread panics, and builds no
    /// report otherwise.
    #[test]
    fn a_report_prints_only_while_panicking() {
        assert_eq!(
            report_on_drop(false, || panic!("a passing test built a report")),
            None
        );
        assert_eq!(
            report_on_drop(true, || "the report".to_owned()),
            Some("the report".to_owned())
        );
    }

    /// A running node's part carries the cluster's health, and a stopped
    /// node's its exit code, each over the tail of the node's streams.
    #[test]
    fn a_node_report_carries_its_state_health_and_log() {
        let tails = "---- last 200 lines of Redpanda node 2 stdout ----\nout line\n\
                     ---- last 200 lines of Redpanda node 2 stderr ----\nerr line";
        assert_eq!(
            node_report(
                "Redpanda node 2",
                true,
                None,
                Some("Nodes down: [1]"),
                "out line",
                "err line"
            ),
            format!(
                "Redpanda node 2 is running\n\
                 ---- cluster health from Redpanda node 2 ----\nNodes down: [1]\n{tails}"
            )
        );
        assert_eq!(
            node_report(
                "Redpanda node 2",
                false,
                Some(1),
                None,
                "out line",
                "err line"
            ),
            format!("Redpanda node 2 exited with code 1\n{tails}")
        );
    }

    /// Node ids run from 1, and an id outside the cluster names no node.
    /// A stopped node gives its exit code, unless the runtime killed it.
    #[test]
    fn a_killed_node_fails_its_stop() {
        assert_eq!(stopped("Apache Kafka node 2", 143), Ok(143));
        assert_eq!(stopped("Redpanda node 1", 0), Ok(0));
        assert_eq!(
            stopped("Apache Kafka node 3", 137),
            Err(
                "Apache Kafka node 3 was killed (exit code 137) before its controlled \
                 shutdown finished"
                    .to_owned()
            )
        );
    }

    /// Metadata sees the cluster once it lists every node id, in any order.
    #[cfg(feature = "kafka-client")]
    #[test]
    fn metadata_sees_the_cluster_once_it_lists_every_node() {
        assert_eq!(all_listed(vec![3, 1, 2]), Ok(()));
        assert_eq!(
            all_listed(vec![2, 1]),
            Err("metadata listed nodes [1, 2]".to_owned())
        );
        assert_eq!(
            all_listed(vec![1, 2, 4]),
            Err("metadata listed nodes [1, 2, 4]".to_owned())
        );
        assert_eq!(
            all_listed(Vec::new()),
            Err("metadata listed nodes []".to_owned())
        );
    }

    #[test]
    fn node_ids_index_the_nodes_from_one() {
        assert_eq!(node_index(1), 0);
        assert_eq!(node_index(3), 2);
        for outside in [0, 4] {
            let err = std::panic::catch_unwind(|| node_index(outside)).unwrap_err();
            let message = err.downcast_ref::<String>().unwrap();
            assert_eq!(*message, format!("no node {outside} in a 3-node cluster"));
        }
    }

    /// One Apache Kafka broker is a KRaft quorum of one, with the inside
    /// listener on 9093 and its controller on 9094.
    #[test]
    fn a_single_apache_broker_is_its_own_quorum() {
        let env = apache().env;
        assert_eq!(
            env["KAFKA_LISTENERS"],
            "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://0.0.0.0:9094"
        );
        assert_eq!(env["KAFKA_CONTROLLER_QUORUM_VOTERS"], "1@localhost:9094");
        assert_eq!(env["KAFKA_BROKER_ID"], "1");
        assert_eq!(env["KAFKA_PROCESS_ROLES"], "broker,controller");
        assert_eq!(env["KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR"], "1");
        assert_eq!(env.len(), 9, "{env:?}");
    }

    /// A request that maps no port has the client port mapped to a chosen host
    /// port. One that maps a port is left as it is.
    #[test]
    fn a_broker_maps_its_client_port_unless_the_request_maps_one() {
        let request = with_client_port(apache().into()).unwrap();
        assert_eq!(mapped(&request), [KAFKA_PORT]);

        let request = with_client_port(apache().with_mapped_port(19092, KAFKA_PORT)).unwrap();
        let ports = request.ports().expect("mapped ports");
        assert_eq!(ports.len(), 1);
        assert_eq!(ports[0].host_port(), 19092);
    }

    #[test]
    fn a_transactional_broker_keeps_its_transaction_state_on_one_replica() {
        let env = apache().transactional().env;
        assert_eq!(env["KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR"], "1");
        assert_eq!(env["KAFKA_TRANSACTION_STATE_LOG_MIN_ISR"], "1");
        assert!(
            !apache()
                .env
                .contains_key("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR")
        );
    }

    #[test]
    fn a_broker_without_a_rebalance_delay_sets_it_to_zero_on_apache() {
        let env = apache().without_rebalance_delay().env;
        assert_eq!(env["KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS"], "0");
        assert!(
            !apache()
                .env
                .contains_key("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS")
        );
    }

    /// Redpanda takes no `KAFKA_*` variable, so neither option sets one.
    #[test]
    fn redpanda_takes_no_environment() {
        assert!(
            redpanda()
                .transactional()
                .without_rebalance_delay()
                .env
                .is_empty()
        );
    }

    #[test]
    fn an_unknown_kafka_lane_is_rejected_naming_it() {
        let err = Broker::from_lane("nope").unwrap_err();
        assert!(err.contains("`nope`"), "{err}");
    }

    /// A lane added under `ci/kafka/` without its startup code fails here,
    /// without Docker.
    #[test]
    fn every_kafka_lane_names_a_known_broker() {
        let lanes = crate::lane_dirs(SERVICE);
        assert!(!lanes.is_empty(), "no lanes under ci/kafka/");
        for lane in lanes {
            assert_eq!(Broker::from_lane(&lane).unwrap().lane(), lane);
        }
    }

    /// A failed start names the broker.
    #[test]
    fn a_broker_displays_its_product_name() {
        assert_eq!(Broker::Apache.to_string(), "Apache Kafka");
        assert_eq!(Broker::Redpanda.to_string(), "Redpanda");
    }
}
