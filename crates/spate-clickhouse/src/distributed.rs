//! The `distributed:` block: what `connect` reads from the server to place
//! rows as the named `Distributed` table does.
//!
//! The table's `engine_full` names its cluster, its shard-local table and its
//! sharding expression. The cluster name may hold `{macro}` groups, expanded
//! with `getMacro`. `system.clusters` gives each shard's weight, and the
//! table's own columns give each key column's type. Anything the router
//! cannot reproduce is refused, because under `optimize_skip_unused_shards`
//! a misplaced row is a silently wrong read.
//!
//! Store shard `i` must be the cluster's `shard_num = i + 1`. HTTP replica
//! URLs do not map onto the cluster's native `host:port` entries, so each
//! replica is asked which shard it is: `is_local` in its own
//! `system.clusters`. A replica that names only other shards refuses the
//! store.
//!
//! The server never marks an entry with a `default_database`, a host that
//! resolves to an address not on the server, or another port. A replica can
//! therefore answer nothing. In a cluster with any `default_database` entry
//! it can miss its own entry, so a replica there that names another shard
//! leaves its shard unconfirmed. A replica can also name several shards, or
//! list the cluster differently from the endpoint, which warns. A shard no
//! replica confirms falls back to a hostname comparison that only warns.
//! Once the store's order is checked, one info line names what was read and
//! which store shards a replica confirmed.
//!
//! While the sink runs, [`Recheck`] reads the block again and compares each
//! value with what `connect` read as soon as it reads it. A change is
//! [`Stop::Declared`] and fails the run, and an answer that does not resolve
//! is [`Stop::Unresolved`] and only holds readiness. A key column missing from
//! the table's columns is unresolved, since ClickHouse refuses to drop one.
//!
//! A cluster that lists fewer shards than the store is a change only when
//! every replica of the store lists that same count. Under cluster discovery
//! a restarting node's shard is missing until the node registers again, and
//! the node refuses requests, or may answer with no rows, until then. Such a
//! re-read is [`Stop::Short`], which holds readiness. Once the endpoint has
//! listed fewer shards for longer than [`SHORT_FOR`], the re-read fails the
//! run.
//!
//! `connect` and a re-read ask the replicas up to [`REPLICAS_AT_ONCE`] at a
//! time. Each replica's listing is reduced to its verdict in its request's
//! task, and that request closes its connection once answered. A re-read
//! asks in the order an [`AskOrder`] learns from the rounds before, and
//! judges every answer, so a replica that answers it is another shard fails
//! the run while another cannot be reached. A replica that fails warns once
//! until it answers again. A shard with no replica that answers is
//! [`Stop::Replica`]. A replica the re-read does not reach within its share
//! holds nothing. The next re-read asks it right after one answering replica
//! of each shard, so in a store too large to ask in full every replica is
//! heard in turn, and the first re-read of a streak that leaves one warns.
//!
//! While the endpoint does not answer, each replica is asked for its own
//! listing of the cluster `connect` read. One that names another shard than
//! its place holds readiness, and fails the run once that has lasted longer
//! than [`SHORT_FOR`]. A shard whose only node leaves while another joins
//! can renumber the cluster with its count unchanged. Otherwise a round
//! whose endpoint failed transiently passes, with one warning, while every
//! shard has a replica that lists the cluster with the weights `connect`
//! read. Each re-read ends within [`CHECK_TIMEOUT`], by [`Round`].

use crate::http::{Classed, PastShare, StartupBound, StartupFailure};
use crate::placement::{self, ExprError, Form, KeyArg, MAX_ARGS, Placement, SUPPORTED_FORMS};
use crate::schema::typeparse::{self, ChType};
use crate::schema::{
    RowSchema, SHOWN_TYPE, SchemaCheck, SchemaError, Wire, display_target, split_target,
};
use crate::writer::ClickHouseEndpoint;
use serde::{Deserialize, Serialize};
use spate_core::error::ErrorClass;
use spate_core::error::{REPLY_TEXT_MAX_CHARS, SinkError, chain, cut_to};
use spate_core::sink::{AskOrder, CHECK_TIMEOUT, REPLICAS_AT_ONCE, SinkCheckFn};
use spate_core::task::try_at_once;
use std::convert::Infallible;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The `distributed:` block could not be resolved. It is the source of the
/// [`ConnectError`](spate_core::error::ConnectError) that
/// [`connect`](crate::ClickHouseSinkBuilder::connect) returns: a `Mismatch`
/// is refused, and a `Fetch` is refused or unavailable by the failure behind
/// it. While the sink runs, a `Fetch` that leaves its check without an
/// answer is the source of the check's error: Retryable, or Fatal once a
/// replica has named another shard than its place for longer than 5
/// minutes. A replica's `Fetch` stops a check only when no other replica of
/// its shard answers. A Retryable `Fetch` from the endpoint stops none while
/// every shard has a replica that lists the cluster with the weights
/// `connect` read, unless the endpoint has listed fewer shards than the
/// store, or a replica has named another shard, since it last answered. A
/// replica's `Fetch` while the cluster lists fewer shards than the store is
/// not a source either: the check's error keeps its text and its client
/// error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DistributedError {
    /// A query for the block failed.
    #[error(
        "{at}: could not fetch {what} from {url}{}",
        crate::http::hint_suffix(source)
    )]
    Fetch {
        /// The block's place in the config, such as
        /// `sink.clickhouse.distributed`.
        at: String,
        /// What was being fetched, such as `cluster topology`.
        what: &'static str,
        /// The URL queried: the block's endpoint, or a replica of the
        /// store.
        url: String,
        /// The client's error, held with its text cut to 512 characters, or
        /// the bound that ended the request, `startup_timeout` or a
        /// re-read's share, or the failure to start its timing thread. Its type can change when Spate updates its
        /// ClickHouse client.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The server's answer cannot be followed: the table, cluster, sharding
    /// expression or a key column is one the router does not reproduce, a
    /// replica of the store is another shard of the cluster than its place in
    /// `shards` makes it, or the account cannot read what the block needs.
    /// The text starts at the block's place in the config.
    #[error("{0}")]
    Mismatch(String),
}

/// One replica row of `system.clusters`, as one server lists the cluster.
// `pub` for the `testing` re-export. The `distributed` module is private, so
// without that feature nothing outside the crate can name this.
#[cfg_attr(not(feature = "testing"), allow(unreachable_pub))]
#[derive(Clone, Debug, PartialEq, Eq, clickhouse::Row, Deserialize, Serialize)]
pub struct ClusterReplicaRow {
    pub(crate) shard_num: u32,
    pub(crate) shard_weight: u32,
    pub(crate) host_name: String,
    pub(crate) default_database: String,
    /// 1 on the row that names the answering server itself.
    pub(crate) is_local: u8,
}

/// The rows of a cluster in `shard_num`, then replica, order.
const TOPOLOGY: &str = "SELECT shard_num, shard_weight, host_name, default_database, is_local \
                        FROM system.clusters WHERE cluster = ? ORDER BY shard_num, replica_num";

/// The most `shard_num`s one message quotes.
pub(crate) const MAX_SHOWN_SHARDS: usize = 4;

/// The engine of the `Distributed` table, crate-private.
#[derive(Clone, Debug, clickhouse::Row, Deserialize)]
pub(crate) struct TableEngineRow {
    pub(crate) engine: String,
    pub(crate) engine_full: String,
}

/// The most `{macro}` groups a cluster argument may hold. Each one is a query.
pub(crate) const MAX_MACROS: usize = 8;

/// What `ClickHouseSinkBuilder::new` captures for `connect` to resolve.
#[derive(Debug)]
pub(crate) struct Distributed {
    /// The block's place in the config, for messages.
    pub(crate) at: String,
    /// The endpoint to query (`distributed.endpoint`, defaulting to the first
    /// replica of shard 0).
    pub(crate) endpoint: ClickHouseEndpoint,
    /// The bound on each query, `startup_timeout`. A re-read bounds its
    /// queries by [`Round`].
    pub(crate) startup: StartupBound,
    /// The sink's `database`, for an unqualified table.
    pub(crate) database: Option<String>,
    /// The `Distributed` table, optionally `db.table`-qualified.
    pub(crate) table: String,
    /// The sink's own `table`, optionally `db.table`-qualified.
    pub(crate) sink_table: String,
    /// The store's shard count.
    pub(crate) shards: usize,
}

/// Why a read of the block stopped short of a placement.
#[derive(Debug)]
pub(crate) enum Stop {
    /// A request failed.
    Fetch(Classed<DistributedError>),
    /// The answer does not resolve to a placement: the table, its definition,
    /// its columns, the cluster or a macro cannot be read, or the cluster's
    /// numbering cannot be mapped. `connect` refuses it, and a re-read
    /// cannot tell from it whether the placement still holds.
    Unresolved(String),
    /// The answer declares a placement the store or the router cannot
    /// follow, or one that differs from the placement `connect` read.
    Declared(String),
    /// A re-read asked the replicas of the store, none answered that it is
    /// another shard than its place, and a shard has no replica that
    /// answered. `source` is the error of the failed replica of that shard
    /// asked last, and is `None` when none of its replicas was asked.
    Replica {
        reason: String,
        source: Option<DistributedError>,
    },
    /// A re-read found the cluster listing fewer shards than the store, and
    /// a replica of the store failed or listed another count. `source` is
    /// the client error of a replica that failed.
    Short {
        reason: String,
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
}

impl From<Stop> for Classed<DistributedError> {
    fn from(stop: Stop) -> Self {
        match stop {
            Stop::Fetch(failed) => failed,
            Stop::Unresolved(text)
            | Stop::Declared(text)
            | Stop::Short { reason: text, .. }
            | Stop::Replica { reason: text, .. } => DistributedError::Mismatch(text).into(),
        }
    }
}

/// What a read of the block found.
#[derive(Debug)]
pub(crate) struct Read {
    pub(crate) placement: Placement,
    /// Each key column's type as the `Distributed` table declares it, whole,
    /// in argument order.
    pub(crate) key_types: Vec<String>,
    /// The cluster's rows as the endpoint lists them.
    rows: Arc<[ClusterReplicaRow]>,
    pub(crate) order: ShardOrder,
    /// `[shard][replica]`: whether the replica answered this read.
    answered: Vec<Vec<bool>>,
}

/// The placement `connect` read, which a re-read compares against.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Prior<'a> {
    pub(crate) placement: &'a Placement,
    /// [`Read::key_types`] as `connect` read them.
    pub(crate) key_types: &'a [String],
    /// When a re-read first found fewer shards than the store, since the
    /// last re-read that found as many.
    pub(crate) short_since: &'a Mutex<Option<Instant>>,
    /// The bounds on this re-read's requests.
    pub(crate) round: &'a Round,
    /// How the re-reads ask the replicas.
    pub(crate) reach: &'a Reach,
}

/// What the re-reads keep across rounds about asking the replicas.
#[derive(Debug)]
pub(crate) struct Reach {
    /// The order the re-reads ask the replicas in.
    order: Arc<Mutex<AskOrder>>,
    /// The replicas that failed a re-read when last asked.
    failing: Mutex<Vec<(usize, usize)>>,
    /// The replicas that answered a re-read when last asked.
    answered: Mutex<Vec<(usize, usize)>>,
    /// The replicas the last re-read did not reach, other than failing ones,
    /// each with how many re-reads in a row did not reach it. The next re-read
    /// asks them right after one replica of each shard, those left unreached
    /// longest first, so in a store too large to ask in full within the share
    /// every replica is heard in turn.
    unreached: Mutex<Vec<((usize, usize), usize)>>,
    /// Whether a re-read since the last that reached every replica, failing
    /// ones aside, warned that it did not.
    unreached_warned: Mutex<bool>,
}

impl Reach {
    /// Nothing asked yet of the replicas of `store`.
    fn new<E>(store: &[Vec<E>]) -> Reach {
        Reach {
            order: Arc::new(Mutex::new(AskOrder::new(store))),
            failing: Mutex::new(Vec::new()),
            answered: Mutex::new(Vec::new()),
            unreached: Mutex::new(Vec::new()),
            unreached_warned: Mutex::new(false),
        }
    }

    /// A round of the order, with those `skip` refuses left out, in three
    /// groups: the first replica of each shard that answered when last asked,
    /// then the replicas the last re-read did not reach, longest unreached
    /// first, then the rest. Each group otherwise keeps the order's own
    /// order. The first group covers
    /// each shard it can, so the replicas not reached cannot crowd out a
    /// shard's answer.
    fn round(&self, skip: impl Fn((usize, usize)) -> bool) -> Vec<(usize, usize)> {
        let round: Vec<(usize, usize)> = self
            .order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .round()
            .into_iter()
            .filter(|&place| !skip(place))
            .collect();
        let answered = self.answered.lock().unwrap_or_else(PoisonError::into_inner);
        let unreached = self
            .unreached
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut covering: Vec<(usize, usize)> = Vec::new();
        for &place in &round {
            if answered.contains(&place) && !covering.iter().any(|&(shard, _)| shard == place.0) {
                covering.push(place);
            }
        }
        let mut aged: Vec<((usize, usize), usize)> = round
            .iter()
            .filter(|place| !covering.contains(place))
            .filter_map(|&place| {
                unreached
                    .iter()
                    .find(|&&(at, _)| at == place)
                    .map(|&(_, rounds)| (place, rounds))
            })
            .collect();
        aged.sort_by_key(|&(_, rounds)| std::cmp::Reverse(rounds));
        let next: Vec<(usize, usize)> = aged.into_iter().map(|(place, _)| place).collect();
        let rest: Vec<(usize, usize)> = round
            .into_iter()
            .filter(|place| !covering.contains(place) && !next.contains(place))
            .collect();
        covering.extend(next);
        covering.extend(rest);
        covering
    }

    /// Records `unreached` as the replicas a re-read did not reach, each one
    /// a re-read older if the last re-read did not reach it either.
    fn left(&self, unreached: &[(usize, usize)]) {
        let mut queue = self
            .unreached
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *queue = unreached
            .iter()
            .map(|&place| {
                let before = queue.iter().find(|&&(at, _)| at == place);
                (place, before.map_or(1, |&(_, rounds)| rounds + 1))
            })
            .collect();
    }
}

/// The bounds a re-read puts on its requests, counted from its start, so the
/// whole read ends within [`CHECK_TIMEOUT`]. Each request also keeps
/// `startup_timeout`, and the sooner of the two ends it.
#[derive(Debug)]
pub(crate) struct Round {
    /// The endpoint's requests end by the first third of the round.
    endpoint: StartupBound,
    /// Each replica's request ends by the second third. The last third is
    /// left for the judgement and the bound thread's lateness.
    replicas: StartupBound,
}

impl Round {
    /// The bounds of a re-read that starts now on `startup`'s clock.
    pub(crate) fn start(startup: &StartupBound) -> Round {
        let start = startup.clock.now();
        let third = CHECK_TIMEOUT / 3;
        Round {
            endpoint: startup.by(start, third),
            replicas: startup.by(start, third * 2),
        }
    }
}

impl Distributed {
    fn target(&self) -> (Option<&str>, &str) {
        split_target(&self.table, self.database.as_deref())
    }

    fn display_table(&self) -> String {
        display_target(self.target())
    }

    fn unresolved(&self, detail: String) -> Stop {
        Stop::Unresolved(format!("{}: {detail}", self.at))
    }

    fn declared(&self, detail: String) -> Stop {
        Stop::Declared(format!("{}: {detail}", self.at))
    }

    /// A [`Stop::Declared`] for `what`, which read `now` where `connect`
    /// read `was`.
    fn changed(&self, what: String, was: &str, now: &str) -> Stop {
        self.declared(format!(
            "{what} changed since the sink connected, from {was} to {now}"
        ))
    }

    fn fetch(&self, what: &'static str, source: StartupFailure) -> DistributedError {
        DistributedError::Fetch {
            at: self.at.clone(),
            what,
            url: self.endpoint.display_url().to_string(),
            source,
        }
    }

    /// Read the table's placement, check the store's order against it, and
    /// log what was read. `local` is the sink table's schema as `connect`
    /// read it.
    pub(crate) async fn resolve(
        &self,
        local: &RowSchema,
        replicas: &[Vec<ClickHouseEndpoint>],
    ) -> Result<Read, Classed<DistributedError>> {
        let read = self.read(local, replicas, None).await?;
        let cluster = &read.placement.cluster;
        self.warn_drifted(cluster, replicas, &read.order.drifted);
        self.warn_cross_wired(&read.rows, replicas, &read.order.confirmed);
        log_placement(&self.at, &read.placement, &read.order.confirmed);
        Ok(read)
    }

    /// Read the table's placement and check the store's order against it,
    /// logging nothing. With a `prior`, a value that differs from it stops
    /// the read as soon as it is read. Query order is fixed at table engine,
    /// macros, cluster topology, columns, then the cluster as each replica of
    /// `replicas` lists it, and the mock tests depend on it. A re-read that
    /// finds fewer shards than the store stops after the topology, and asks
    /// the replicas first while it is within [`SHORT_FOR`]. The replicas are
    /// asked up to [`REPLICAS_AT_ONCE`] at a time: a re-read in its
    /// [`AskOrder`] under [`Round`]'s bounds, judging every answer and
    /// stopping only for a shard with no replica that answers, and `connect`
    /// stopping at the first that fails.
    pub(crate) async fn read(
        &self,
        local: &RowSchema,
        replicas: &[Vec<ClickHouseEndpoint>],
        prior: Option<Prior<'_>>,
    ) -> Result<Read, Stop> {
        let bound = prior.map_or(&self.startup, |prior| &prior.round.endpoint);
        let args = self.engine_args(bound).await?;
        let text = &args[3];
        if let Some(prior) = prior
            && *text != prior.placement.expression
        {
            return Err(self.changed(
                format!("the sharding expression of {}", self.display_table()),
                &format!(
                    "`{}`",
                    cut_to(&prior.placement.expression, REPLY_TEXT_MAX_CHARS)
                ),
                &format!("`{}`", cut_to(text, REPLY_TEXT_MAX_CHARS)),
            ));
        }
        let cluster = self.expand_macros(&unquote(&args[0]), bound).await?;
        if let Some(prior) = prior
            && cluster != prior.placement.cluster
        {
            return Err(self.changed(
                format!("the cluster of {}", self.display_table()),
                &format!("`{}`", cut_to(&prior.placement.cluster, SHOWN_TYPE)),
                &format!("`{}`", cut_to(&cluster, SHOWN_TYPE)),
            ));
        }
        let (weights, rows) = self.weights(&cluster, replicas, prior, bound).await?;

        let expr = placement::parse_expr(text).map_err(|e| match e {
            ExprError::Unsupported => self.declared(format!(
                "{} is sharded by `{}`, which the router cannot reproduce; supported: \
                 {SUPPORTED_FORMS}",
                self.display_table(),
                cut_to(text, REPLY_TEXT_MAX_CHARS)
            )),
            ExprError::TooManyArgs(n) => self.declared(format!(
                "{} is sharded by a call with {n} arguments; the router reads at most \
                 {MAX_ARGS}",
                self.display_table()
            )),
        })?;
        let (args, key_types) = if expr.form == Form::Rand {
            (Vec::new(), Vec::new())
        } else {
            self.key_args(expr.form, &expr.args, local, prior, bound)
                .await?
        };
        let rows: Arc<[ClusterReplicaRow]> = rows.into();
        let expected = Arc::clone(&rows);
        let (views, failed) = match prior {
            // A re-read asks past a failed replica: one that answers it is
            // another shard is a change even while another cannot be
            // reached.
            Some(prior) => {
                let heard = ask_in_order(
                    replicas,
                    prior.reach.round(|_| false),
                    &cluster,
                    &self.at,
                    &prior.round.replicas,
                    prior.reach,
                    move |_, view| placed(&view, &expected),
                )
                .await;
                self.note_failing(&prior.reach.failing, replicas, &heard);
                views_of(replicas, heard)
            }
            None => views_of(
                replicas,
                ask_at_once(
                    replicas,
                    every_replica(replicas, |_| true),
                    &cluster,
                    &self.at,
                    &self.startup,
                    move |place, answer| answer.map(|view| (place, Ok(placed(&view, &expected)))),
                )
                .await
                .map_err(Stop::Fetch)?,
            ),
        };
        let order = shard_order(&rows, &views)
            .map_err(|wrong| self.declared(wrong_shard_text(&wrong, replicas, &cluster)))?;
        if let Some(shard) = views
            .iter()
            .position(|shard| shard.iter().all(Option::is_none))
        {
            return Err(self.uncovered(shard, failed));
        }
        let answered = views
            .iter()
            .map(|shard| shard.iter().map(Option::is_some).collect())
            .collect();
        Ok(Read {
            placement: Placement {
                table: self.display_table(),
                expression: text.clone(),
                cluster,
                form: expr.form,
                args,
                weights,
            },
            key_types,
            rows,
            order,
            answered,
        })
    }

    /// The stop for store shard `shard`, which no replica answered, by the
    /// error of the last of its replicas in `failed`. With none, no replica
    /// of it was asked within the round's share.
    fn uncovered(&self, shard: usize, failed: Vec<Failed>) -> Stop {
        let last = failed.into_iter().rev().find(|&((at, _), _)| at == shard);
        match last {
            Some((_, error)) => {
                let text = error.to_string();
                // The error's text starts at the block's place too.
                let cause = text
                    .strip_prefix(&format!("{}: ", self.at))
                    .unwrap_or(&text);
                Stop::Replica {
                    reason: format!(
                        "{}: store shard {shard} has no replica that answers; {cause}",
                        self.at
                    ),
                    source: Some(error),
                }
            }
            None => Stop::Replica {
                reason: format!(
                    "{}: store shard {shard} has no replica that answers; none of its replicas \
                     was asked within the re-read's share of the round",
                    self.at
                ),
                source: None,
            },
        }
    }

    /// Warn for each replica in `heard` whose request failed and that is not
    /// in `failing`, and keep `failing` as the replicas that failed when last
    /// asked. A replica that answered leaves it, and one not asked keeps its
    /// place.
    fn note_failing<T>(
        &self,
        failing: &Mutex<Vec<(usize, usize)>>,
        replicas: &[Vec<ClickHouseEndpoint>],
        heard: &[Heard<T>],
    ) {
        let mut failing = failing.lock().unwrap_or_else(PoisonError::into_inner);
        for &(place, ref answer) in heard {
            let known = failing.iter().position(|&at| at == place);
            match (answer, known) {
                (Ok(_), Some(at)) => {
                    failing.swap_remove(at);
                }
                (Err(failed), None) => {
                    let (shard, replica) = place;
                    tracing::warn!(
                        config_shard = shard,
                        replica = %replicas[shard][replica].display_url(),
                        error = %chain(&failed.error),
                        "{}: store shard {shard} replica failed the placement re-read; it \
                         holds no readiness while another replica of its shard answers",
                        self.at,
                    );
                    failing.push(place);
                }
                _ => {}
            }
        }
    }

    /// The `Distributed` engine's arguments, at least four, with the local
    /// table checked against the sink's.
    async fn engine_args(&self, bound: &StartupBound) -> Result<Vec<String>, Stop> {
        let (db, table) = self.target();
        let query = match db {
            Some(db) => self
                .endpoint
                .client()
                .query(
                    "SELECT engine, engine_full FROM system.tables \
                     WHERE database = ? AND name = ?",
                )
                .bind(db)
                .bind(table),
            None => self
                .endpoint
                .client()
                .query(
                    "SELECT engine, engine_full FROM system.tables \
                     WHERE database = currentDatabase() AND name = ?",
                )
                .bind(table),
        };
        let engines = bound
            .request(query.fetch_all::<TableEngineRow>())
            .await
            .map_err(|failed| {
                Stop::Fetch(failed.map(|source| self.fetch("table engine", source)))
            })?;
        let Some(row) = engines.first() else {
            return Err(self.unresolved(format!(
                "table {} not found (or not visible to this user) on {}",
                self.display_table(),
                self.endpoint.display_url()
            )));
        };
        if row.engine != "Distributed" {
            return Err(self.declared(format!(
                "table {} exists but its engine is {}, not Distributed",
                self.display_table(),
                cut_to(&row.engine, REPLY_TEXT_MAX_CHARS)
            )));
        }
        // From 26.11, ClickHouse lists the row to any grant on the table but
        // blanks `engine_full` without `SHOW COLUMNS`.
        if row.engine_full.is_empty() {
            return Err(self.unresolved(format!(
                "table {} is visible but its definition is not: grant SHOW COLUMNS \
                 on it to this user on {}",
                self.display_table(),
                self.endpoint.display_url()
            )));
        }
        let Some(args) = engine_args(&row.engine_full) else {
            return Err(self.unresolved(format!(
                "could not parse the Distributed engine arguments of {}; raw \
                 engine_full: {}",
                self.display_table(),
                cut_to(&row.engine_full, REPLY_TEXT_MAX_CHARS)
            )));
        };
        if args.len() < 4 {
            return Err(self.declared(format!(
                "the Distributed table {} declares no sharding key, so there is no \
                 placement to follow. Raw engine_full: {}",
                self.display_table(),
                cut_to(&row.engine_full, REPLY_TEXT_MAX_CHARS)
            )));
        }

        // The sink writes the shard-local table, so the Distributed table must
        // read that same table.
        let (sink_db, sink_table) = split_target(&self.sink_table, self.database.as_deref());
        let local_table = unquote(&args[2]);
        if local_table != sink_table {
            return Err(self.declared(format!(
                "the Distributed table {} reads `{}` on each shard, but the sink writes \
                 `{sink_table}`",
                self.display_table(),
                cut_to(&local_table, SHOWN_TYPE)
            )));
        }
        // An empty database is each replica's default database. With no
        // database of its own, the sink writes its login's default database,
        // which this endpoint cannot tell for each replica.
        let local_db = unquote(&args[1]);
        if let Some(sink_db) = sink_db
            && !local_db.is_empty()
            && local_db != sink_db
        {
            return Err(self.declared(format!(
                "the Distributed table {} reads database `{}` on each shard, but the \
                 sink writes database `{sink_db}`",
                self.display_table(),
                cut_to(&local_db, SHOWN_TYPE)
            )));
        }
        Ok(args)
    }

    /// `cluster` with each `{name}` group replaced by `getMacro(name)` on the
    /// endpoint.
    async fn expand_macros(&self, cluster: &str, bound: &StartupBound) -> Result<String, Stop> {
        let groups = macro_groups(cluster).ok_or_else(|| {
            self.unresolved(format!(
                "the cluster argument of {} has an unclosed `{{` or an empty macro name: {}",
                self.display_table(),
                cut_to(cluster, SHOWN_TYPE)
            ))
        })?;
        if groups.len() > MAX_MACROS {
            return Err(self.unresolved(format!(
                "the cluster argument of {} holds more than {MAX_MACROS} macros, the most \
                 the sink expands",
                self.display_table()
            )));
        }
        let mut expanded = String::with_capacity(cluster.len());
        let mut last = 0;
        for (start, end) in groups {
            let name = &cluster[start + 1..end - 1];
            let query = self
                .endpoint
                .client()
                .query("SELECT getMacro(?)")
                .bind(name)
                .fetch_one::<String>();
            let value = bound.request(query).await.map_err(|failed| {
                if exception_code(&failed) == Some(NO_ELEMENTS_IN_CONFIG) {
                    return self.unresolved(format!(
                        "the cluster argument of {} names the macro `{}`, which {} does \
                         not define",
                        self.display_table(),
                        cut_to(name, SHOWN_TYPE),
                        self.endpoint.display_url()
                    ));
                }
                Stop::Fetch(fetch_failed(
                    failed,
                    &self.at,
                    &self.endpoint.display_url().to_string(),
                    "a cluster macro",
                    "a cluster macro (grant SELECT ON system.macros to this user)",
                ))
            })?;
            expanded.push_str(&cluster[last..start]);
            expanded.push_str(&value);
            last = end;
        }
        expanded.push_str(&cluster[last..]);
        Ok(expanded)
    }

    /// Each shard's weight in `shard_num` order, checked against the store
    /// and any `prior`, and the cluster's rows as the endpoint lists them.
    /// With a `prior` and fewer shards than the store, each of `store` is
    /// asked how many it lists, while that is within [`SHORT_FOR`].
    async fn weights(
        &self,
        cluster: &str,
        store: &[Vec<ClickHouseEndpoint>],
        prior: Option<Prior<'_>>,
        bound: &StartupBound,
    ) -> Result<(Vec<u32>, Vec<ClusterReplicaRow>), Stop> {
        let rows = cluster_rows(&self.endpoint, Connection::Keep, cluster, &self.at, bound)
            .await
            .map_err(Stop::Fetch)?;
        let shown_cluster = cut_to(cluster, SHOWN_TYPE);
        if rows.is_empty() {
            return Err(self.unresolved(format!(
                "cluster `{shown_cluster}` of {} not found in system.clusters on {}",
                self.display_table(),
                self.endpoint.display_url()
            )));
        }

        let weights = listed_weights(&rows).map_err(|numbering| {
            self.unresolved(match numbering {
                Numbering::OutOfRange(n) => format!(
                    "cluster `{shown_cluster}` reports an unexpected shard_num {n} — cannot \
                     map shards positionally"
                ),
                Numbering::Weights(n) => {
                    format!("cluster `{shown_cluster}` shard_num {n} reports inconsistent weights")
                }
                Numbering::Gap(n) => format!(
                    "cluster `{shown_cluster}` shard numbering is not consecutive at \
                     shard_num {n}"
                ),
            })
        })?;

        if let Some(prior) = prior {
            if weights.len() < self.shards {
                self.short(cluster, weights.len(), store, prior).await?;
            } else {
                *prior
                    .short_since
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = None;
            }
        }
        if weights.len() != self.shards {
            return Err(self.declared(format!(
                "the store has {} shard(s) but cluster `{shown_cluster}` has {}",
                self.shards,
                weights.len()
            )));
        }
        // Both lists are as long as the store's `shards`, so neither is
        // capped.
        if let Some(prior) = prior
            && weights != prior.placement.weights
        {
            let list = |w: &[u32]| w.iter().map(u32::to_string).collect::<Vec<_>>().join(", ");
            return Err(self.changed(
                format!("the shard weights of cluster `{shown_cluster}`"),
                &list(&prior.placement.weights),
                &list(&weights),
            ));
        }
        // ClickHouse refuses to insert through a cluster whose weights are all
        // zero, and the total is the router's divisor.
        if weights.iter().all(|&w| w == 0) {
            return Err(self.declared(format!(
                "every shard of cluster `{shown_cluster}` has weight 0, so no shard \
                 takes rows"
            )));
        }
        Ok((weights, rows))
    }

    /// Whether every replica of `store` lists `listed` shards of `cluster`,
    /// as the endpoint does. A restarting discovery node may answer before
    /// it registers again, with no rows or with another count.
    ///
    /// Once the endpoint has listed fewer shards for longer than
    /// [`SHORT_FOR`], counted from `since`, the cluster has changed whatever
    /// the replicas answer, so none is asked. The time starts before the
    /// replicas are asked, so a round cut short by a replica that does not
    /// answer still counts toward it. The replicas are asked up to
    /// [`REPLICAS_AT_ONCE`] at a time, under the round's bound for replicas.
    /// The first that fails ends the round, and with none, the first in
    /// store order that lists another count is named.
    async fn short(
        &self,
        cluster: &str,
        listed: usize,
        store: &[Vec<ClickHouseEndpoint>],
        prior: Prior<'_>,
    ) -> Result<(), Stop> {
        let since = prior.short_since;
        let counts = format!(
            "cluster `{}` lists {listed} of the store's {} shard(s)",
            cut_to(cluster, SHOWN_TYPE),
            self.shards
        );
        let now = self.startup.clock.now();
        let first = *since
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(now);
        let held = now.saturating_duration_since(first);
        if held > SHORT_FOR {
            return Err(self.declared(format!(
                "{counts}, for {}s, past the {}s a restarting node is given",
                held.as_secs(),
                SHORT_FOR.as_secs()
            )));
        }
        let listings = ask_at_once(
            store,
            every_replica(store, |_| true),
            cluster,
            &self.at,
            &prior.round.replicas,
            // Rows come in `shard_num` order.
            |place, answer| {
                answer.map(|view| {
                    (
                        place,
                        view.chunk_by(|a, b| a.shard_num == b.shard_num).count(),
                    )
                })
            },
        )
        .await;
        let listings = match listings {
            Ok(listings) => listings,
            Err(failed) => {
                let reason = format!("{}; {counts}", failed.error);
                let source = match failed.error {
                    DistributedError::Fetch { source, .. } => Some(source),
                    DistributedError::Mismatch(_) => None,
                };
                return Err(Stop::Short { reason, source });
            }
        };
        match listings.into_iter().find(|&(_, theirs)| theirs != listed) {
            Some(((shard, replica), theirs)) => Err(Stop::Short {
                reason: format!(
                    "{}: {counts}, but store shard {shard} (replica {}) lists {theirs}",
                    self.at,
                    store[shard][replica].display_url()
                ),
                source: None,
            }),
            None => Ok(()),
        }
    }

    /// What the replicas of `store` say while the endpoint does not answer
    /// a re-read, each by its own listing of `placement`'s cluster. A replica
    /// at the endpoint's URL or in `drifted` is not asked, and the others are
    /// asked in `order` up to [`REPLICAS_AT_ONCE`] at a time under `bound`,
    /// each that fails noted in `failing`. One that fails, or whose listing
    /// does not hold `placement`'s weights, places nothing and covers
    /// nothing. No table, macro or column is read from a replica, since the
    /// table may live on a front node alone.
    async fn without_endpoint(
        &self,
        placement: &Placement,
        store: &[Vec<ClickHouseEndpoint>],
        drifted: &[(usize, usize)],
        bound: &StartupBound,
        reach: &Reach,
    ) -> Without {
        let asked = reach.round(|(shard, replica)| {
            drifted.contains(&(shard, replica))
                || store[shard][replica].url() == self.endpoint.url()
        });
        let weights: Arc<[u32]> = placement.weights.as_slice().into();
        let mut heard = ask_in_order(
            store,
            asked,
            &placement.cluster,
            &self.at,
            bound,
            reach,
            move |(shard, replica), view| {
                let holds = matches!(listed_weights(&view), Ok(listed) if *listed == *weights);
                (holds, wrong_shard(&view, &weights, shard, replica))
            },
        )
        .await;
        self.note_failing(&reach.failing, store, &heard);
        // Answers come in ask order, and the first replica in store order is
        // named.
        heard.sort_by_key(|&(place, _)| place);
        let mut covered = vec![false; store.len()];
        let mut wrong = None;
        for ((shard, _), answer) in heard {
            match answer {
                Ok((_, Some(found))) => {
                    wrong.get_or_insert(found);
                }
                Ok((true, None)) => covered[shard] = true,
                Ok((false, None)) | Err(_) => {}
            }
        }
        Without {
            moved: wrong.map(|wrong| {
                format!(
                    "{}: {} did not answer, and {}",
                    self.at,
                    self.endpoint.display_url(),
                    wrong_shard_text(&wrong, store, &placement.cluster)
                )
            }),
            uncovered: covered.iter().position(|&covered| !covered),
        }
    }

    /// Warn for each `(shard, replica)` in `drifted`, which lists `cluster`
    /// differently from the endpoint.
    fn warn_drifted(
        &self,
        cluster: &str,
        replicas: &[Vec<ClickHouseEndpoint>],
        drifted: &[(usize, usize)],
    ) {
        let shown_cluster = cut_to(cluster, SHOWN_TYPE);
        for &(shard, replica) in drifted {
            tracing::warn!(
                config_shard = shard,
                replica = %replicas[shard][replica].display_url(),
                "{}: store shard {shard} replica lists cluster `{shown_cluster}` differently \
                 from {}, so its place in the cluster cannot be confirmed",
                self.at,
                self.endpoint.display_url(),
            );
        }
    }

    /// Advisory only, for a shard no replica placed: exact-hostname hits
    /// under the wrong `shard_num` suggest cross-wiring.
    fn warn_cross_wired(
        &self,
        rows: &[ClusterReplicaRow],
        replicas: &[Vec<ClickHouseEndpoint>],
        confirmed: &[bool],
    ) {
        for (i, shard) in replicas.iter().enumerate() {
            if confirmed[i] {
                continue;
            }
            for host in shard.iter().filter_map(|e| host_of(e.url())) {
                let expected_num = (i + 1) as u32;
                let under_expected = rows
                    .iter()
                    .any(|r| r.shard_num == expected_num && r.host_name == host);
                let elsewhere: Vec<u32> = rows
                    .iter()
                    .filter(|r| r.host_name == host && r.shard_num != expected_num)
                    .map(|r| r.shard_num)
                    .collect();
                if !under_expected && !elsewhere.is_empty() {
                    tracing::warn!(
                        host = host.as_str(),
                        config_shard = i,
                        cluster_shard_nums = %shown_shard_nums(&elsewhere),
                        "{}: store shard {i} replica host appears under a different cluster \
                         shard_num — the store's shards: list may not be in remote_servers \
                         order",
                        self.at,
                    );
                }
            }
        }
    }

    /// Each argument's column, typed from the `Distributed` table and checked
    /// against any `prior` and the sink table's own column, with its whole
    /// type text.
    async fn key_args(
        &self,
        form: Form,
        names: &[String],
        local: &RowSchema,
        prior: Option<Prior<'_>>,
        bound: &StartupBound,
    ) -> Result<(Vec<KeyArg>, Vec<String>), Stop> {
        let check = SchemaCheck {
            wire: local.wire,
            database: self.database.clone(),
            table: self.table.clone(),
            columns: &[],
        };
        let columns = crate::schema::fetch_columns(&self.endpoint, &check, bound)
            .await
            .map_err(|failed| match failed.error {
                SchemaError::Fetch { source, .. } => Stop::Fetch(Classed {
                    class: failed.class,
                    error: self.fetch("table columns", source),
                }),
                other => Stop::Unresolved(format!("{}: {other}", self.at)),
            })?;
        if columns.is_empty() {
            return Err(self.unresolved(format!(
                "the columns of {} not found (or not visible to this user) on {}",
                self.display_table(),
                self.endpoint.display_url()
            )));
        }
        let mut args = Vec::with_capacity(names.len());
        let mut types = Vec::with_capacity(names.len());
        for (i, name) in names.iter().enumerate() {
            let shown = cut_to(name, SHOWN_TYPE);
            // ClickHouse refuses to drop a column the sharding key names, and
            // a re-read compares the expression first, so there a missing
            // column is one `system.columns` hides from the account.
            let Some(column) = columns.iter().find(|c| c.name == *name) else {
                return Err(self.unresolved(format!(
                    "sharding column `{shown}` is not a column of {}",
                    self.display_table()
                )));
            };
            let raw = column.type_.as_str();
            if let Some(was) = prior.and_then(|p| p.key_types.get(i))
                && was != raw
            {
                return Err(self.changed(
                    format!(
                        "the type of sharding column `{shown}` of {}",
                        self.display_table()
                    ),
                    &cut_to(was, SHOWN_TYPE),
                    &cut_to(raw, SHOWN_TYPE),
                ));
            }
            let ty = match local.columns.iter().find(|(n, ..)| n == name) {
                // Compared as text before any parse: the local type
                // already passed the bounds check.
                Some((_, ty, local_raw)) if local_raw == raw => ty.clone(),
                Some((.., local_raw)) => {
                    return Err(self.declared(format!(
                        "sharding column `{shown}` is {} in {} but {} in the sink's \
                         table; declare it alike in both",
                        cut_to(raw, SHOWN_TYPE),
                        self.display_table(),
                        cut_to(local_raw, SHOWN_TYPE)
                    )));
                }
                // Not among the row's columns; `router` refuses it.
                None => {
                    if let Some(why) = typeparse::out_of_bounds(raw) {
                        return Err(self.declared(format!(
                            "sharding column `{shown}` of {} {why}",
                            self.display_table()
                        )));
                    }
                    typeparse::parse(raw)
                }
            };
            let arg = key_arg(form, name, raw, &ty, local.wire).map_err(|why| {
                self.declared(format!(
                    "sharding column `{shown}` is {}; {why}",
                    cut_to(raw, SHOWN_TYPE)
                ))
            })?;
            args.push(arg);
            types.push(raw.to_string());
        }
        Ok((args, types))
    }
}

/// What the replicas say while the endpoint does not answer a re-read.
#[derive(Debug)]
struct Without {
    /// The refusal for the first replica, in store order, that names another
    /// shard than its place.
    moved: Option<String>,
    /// The first store shard with no replica whose listing holds the
    /// placement's weights and places it.
    uncovered: Option<usize>,
}

/// The check a sink with a `distributed` block attaches. Each round reads the
/// block again from its endpoint, asks each replica over the sink's probe
/// clients, and compares what it reads with what `connect` read. A round
/// whose endpoint does not answer asks each replica for its listing alone.
/// A round passes while every shard has a replica that answers it.
#[derive(Debug)]
pub(crate) struct Recheck {
    distributed: Distributed,
    /// The placement the router follows.
    placement: Arc<Placement>,
    /// [`Read::key_types`] as `connect` read them.
    key_types: Vec<String>,
    /// The sink table's schema as `connect` read it.
    local: Arc<RowSchema>,
    replicas: Arc<Vec<Vec<ClickHouseEndpoint>>>,
    /// The replicas that listed the cluster differently from the endpoint
    /// when last asked.
    drifted: Mutex<Vec<(usize, usize)>>,
    /// [`Prior::short_since`] across rounds.
    short_since: Mutex<Option<Instant>>,
    /// When a re-read whose endpoint did not answer first found a replica
    /// naming another shard, since the last re-read the endpoint answered.
    moved_since: Mutex<Option<Instant>>,
    /// Whether a re-read passed without the endpoint since it last answered.
    endpoint_unread: Mutex<bool>,
    /// [`Prior::reach`] across rounds.
    reach: Reach,
}

impl Recheck {
    /// The check for `distributed`, from what `connect` read: `placement`,
    /// which the router holds, the key columns' whole types and the drifted
    /// replicas. `replicas` are the store's probe clients.
    pub(crate) fn new(
        distributed: Distributed,
        placement: Arc<Placement>,
        key_types: Vec<String>,
        drifted: Vec<(usize, usize)>,
        local: Arc<RowSchema>,
        replicas: Arc<Vec<Vec<ClickHouseEndpoint>>>,
    ) -> Recheck {
        Recheck {
            distributed,
            placement,
            key_types,
            local,
            reach: Reach::new(&replicas),
            replicas,
            drifted: Mutex::new(drifted),
            short_since: Mutex::new(None),
            moved_since: Mutex::new(None),
            endpoint_unread: Mutex::new(false),
        }
    }

    /// The check as the core runs it.
    pub(crate) fn check_fn(self: Arc<Self>) -> SinkCheckFn {
        Box::new(move || {
            let recheck = Arc::clone(&self);
            Box::pin(async move { recheck.run().await })
        })
    }

    /// Read the block again. A placement that differs from what `connect`
    /// read is a Fatal error, and a read that cannot tell is a Retryable one.
    async fn run(&self) -> Result<(), SinkError> {
        let round = Round::start(&self.distributed.startup);
        let prior = Prior {
            placement: &self.placement,
            key_types: &self.key_types,
            short_since: &self.short_since,
            round: &round,
            reach: &self.reach,
        };
        let read = self
            .distributed
            .read(&self.local, &self.replicas, Some(prior))
            .await;
        // In a re-read, only the endpoint's requests stop it with `Fetch`.
        if !matches!(read, Err(Stop::Fetch(_))) {
            *self
                .moved_since
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = None;
            *self
                .endpoint_unread
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = false;
        }
        let read = match read {
            Ok(read) => read,
            Err(Stop::Declared(text)) => return Err(SinkError::fatal(text)),
            Err(Stop::Unresolved(text)) => return Err(SinkError::retryable(text)),
            Err(Stop::Short { reason, source }) => {
                let err = SinkError::retryable(reason);
                return Err(match source {
                    // `with_source` takes a sized error.
                    Some(source) => err.with_source(std::io::Error::other(source)),
                    None => err,
                });
            }
            // A grant revoked since `connect` on every replica of a shard
            // cannot tell either.
            Err(Stop::Replica { reason, source }) => {
                let err = SinkError::retryable(reason);
                return Err(match source {
                    Some(source) => err.with_source(source),
                    None => err,
                });
            }
            Err(Stop::Fetch(failed)) => return self.without_endpoint(failed, &round).await,
        };
        let mut drifted = self.drifted.lock().unwrap_or_else(PoisonError::into_inner);
        let new: Vec<(usize, usize)> = read
            .order
            .drifted
            .iter()
            .filter(|d| !drifted.contains(d))
            .copied()
            .collect();
        self.distributed
            .warn_drifted(&read.placement.cluster, &self.replicas, &new);
        // A drifted replica that did not answer stays drifted.
        drifted.retain(|&(shard, replica)| !read.answered[shard][replica]);
        drifted.extend(read.order.drifted);
        drifted.sort_unstable();
        Ok(())
    }

    /// The end of a round whose endpoint `failed`. A replica that names
    /// another shard holds readiness, as does a failure that is not
    /// Retryable, or one inside a streak of the endpoint listing fewer shards
    /// or of a replica naming another shard. Otherwise the round passes, with
    /// a warning on the first such round since the endpoint answered, while
    /// every shard has a replica whose listing holds the placement's weights.
    async fn without_endpoint(
        &self,
        failed: Classed<DistributedError>,
        round: &Round,
    ) -> Result<(), SinkError> {
        let drifted = self
            .drifted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let without = self
            .distributed
            .without_endpoint(
                &self.placement,
                &self.replicas,
                &drifted,
                &round.replicas,
                &self.reach,
            )
            .await;
        if let Some(moved) = without.moved {
            return Err(self.moved(&moved).with_source(failed.error));
        }
        let in_streak = self
            .moved_since
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
            || self
                .short_since
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some();
        if failed.class != ErrorClass::Retryable || in_streak {
            return Err(cannot_tell(failed));
        }
        if let Some(shard) = without.uncovered {
            return Err(SinkError::retryable(format!(
                "{}; no replica of store shard {shard} answered the re-read with a listing of \
                 the cluster that holds the weights the sink connected with",
                failed.error
            ))
            .with_source(failed.error));
        }
        let mut unread = self
            .endpoint_unread
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !*unread {
            *unread = true;
            tracing::warn!(
                error = %chain(&failed.error),
                "{}: {} did not answer the placement re-read, so the table's definition is not \
                 read again until it does; every store shard has a replica that lists cluster \
                 `{}` with the weights the sink connected with, so the sink stays ready and \
                 writes by the placement it connected with",
                self.distributed.at,
                self.distributed.endpoint.display_url(),
                cut_to(&self.placement.cluster, SHOWN_TYPE),
            );
        }
        Ok(())
    }
}

impl Recheck {
    /// The error for a replica that names another shard while the endpoint
    /// does not answer, by `moved`'s text. A restarting endpoint can leave
    /// one replica listing the cluster as it was, so this holds readiness
    /// and fails the run once it has lasted longer than [`SHORT_FOR`] with
    /// no round in which the endpoint answered. The round that starts it
    /// warns, since the core logs only the first round of a failing streak.
    fn moved(&self, moved: &str) -> SinkError {
        let now = self.distributed.startup.clock.now();
        let first = {
            let mut since = self
                .moved_since
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match *since {
                Some(first) => first,
                None => {
                    *since = Some(now);
                    tracing::warn!(
                        "{moved}; the sink holds readiness, and the run fails if this lasts \
                         longer than {}s",
                        SHORT_FOR.as_secs()
                    );
                    now
                }
            }
        };
        let held = now.saturating_duration_since(first);
        if held > SHORT_FOR {
            return SinkError::fatal(format!(
                "{moved}, for {}s, past the {}s a restarting node is given",
                held.as_secs(),
                SHORT_FOR.as_secs()
            ));
        }
        SinkError::retryable(format!(
            "{moved}, for {}s of the {}s a restarting node is given",
            held.as_secs(),
            SHORT_FOR.as_secs()
        ))
    }
}

/// The Retryable error of a round that `failed` stopped.
fn cannot_tell(failed: Classed<DistributedError>) -> SinkError {
    SinkError::retryable(failed.error.to_string()).with_source(failed.error)
}

/// The time a restarting node is given. The run fails once the endpoint has
/// listed fewer shards than the store for longer, whatever the replicas
/// answer, and once a replica has named another shard for longer while the
/// endpoint does not answer. Cluster discovery drops a restarting node's
/// shard until it registers again.
const SHORT_FOR: Duration = Duration::from_secs(300);

/// `getMacro` with an unknown name.
const NO_ELEMENTS_IN_CONFIG: u32 = 139;
/// A grant the account lacks.
const ACCESS_DENIED: u32 = 497;

/// The server exception code behind a failed startup request.
fn exception_code(failed: &Classed<StartupFailure>) -> Option<u32> {
    crate::error::exception_code(&failed.error.to_string())
}

/// A failed request to the replica at `url` as a
/// [`DistributedError::Fetch`] of `what`, or of `denied`, which names the
/// grant, when the server refused the account.
fn fetch_failed(
    failed: Classed<StartupFailure>,
    at: &str,
    url: &str,
    what: &'static str,
    denied: &'static str,
) -> Classed<DistributedError> {
    let what = if exception_code(&failed) == Some(ACCESS_DENIED) {
        denied
    } else {
        what
    };
    failed.map(|source| DistributedError::Fetch {
        at: at.to_string(),
        what,
        url: url.to_string(),
        source,
    })
}

/// What a listing request does with its connection once answered.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Connection {
    /// Leaves it in the client's pool for the next request.
    Keep,
    /// Closes it. A replica's listing is its last request of a round or of
    /// `connect`, and an idle connection would keep the listing's read buffer
    /// until the pool drops it.
    Close,
}

/// `cluster`'s rows as the server behind `endpoint` lists them, in
/// `shard_num`, then replica, order. `at` is the block's place in the config.
/// The request borrows nothing, so it can run as a task of its own.
pub(crate) fn cluster_rows(
    endpoint: &ClickHouseEndpoint,
    connection: Connection,
    cluster: &str,
    at: &str,
    startup: &StartupBound,
) -> impl Future<Output = Answer> + Send + 'static {
    let closing;
    let client = match connection {
        Connection::Keep => endpoint.client(),
        Connection::Close => {
            closing = endpoint.client().clone().with_header("connection", "close");
            &closing
        }
    };
    let query = client
        .query(TOPOLOGY)
        .bind(cluster)
        .fetch_all::<ClusterReplicaRow>();
    let (url, at, startup) = (
        endpoint.display_url().to_string(),
        at.to_owned(),
        startup.clone(),
    );
    async move {
        startup.request(query).await.map_err(|failed| {
            fetch_failed(
                failed,
                &at,
                &url,
                "cluster topology",
                "cluster topology (grant SELECT ON system.clusters to this user)",
            )
        })
    }
}

/// Why a cluster's rows do not map onto shards by position.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Numbering {
    /// A `shard_num` of 0 or past the row count.
    OutOfRange(u32),
    /// Two replicas of one shard with different weights.
    Weights(u32),
    /// A `shard_num` that skips one.
    Gap(u32),
}

/// Each shard's weight in `shard_num` order, from a cluster's rows, which
/// come in `shard_num` order. A `shard_num` is 1-based and consecutive in
/// cluster-config order.
pub(crate) fn listed_weights(rows: &[ClusterReplicaRow]) -> Result<Vec<u32>, Numbering> {
    let mut weights: Vec<u32> = Vec::new();
    for row in rows {
        let idx = row.shard_num as usize;
        if idx == 0 || idx > rows.len() {
            return Err(Numbering::OutOfRange(row.shard_num));
        }
        if idx == weights.len() + 1 {
            weights.push(row.shard_weight);
        } else if idx <= weights.len() {
            // Another replica of an already-seen shard.
            if weights[idx - 1] != row.shard_weight {
                return Err(Numbering::Weights(row.shard_num));
            }
        } else {
            return Err(Numbering::Gap(row.shard_num));
        }
    }
    Ok(weights)
}

/// What each replica's listing of a cluster says about its place,
/// `[shard][replica]`. `None` marks a replica whose request failed.
pub(crate) type Views = Vec<Vec<Option<Placed>>>;

/// What one replica's listing says about its place, kept in place of its
/// rows.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Placed {
    /// It lists the cluster differently from the endpoint, so its answer is
    /// in another numbering.
    Drifted,
    /// The `shard_num`s it marks `is_local`, each once.
    Marks(Vec<u32>),
}

/// `view`, one replica's listing, reduced to what [`shard_order`] reads from
/// it: whether it lists each `(shard_num, shard_weight, host_name)` as
/// `expected`, the endpoint's listing, does, and if so its marks.
fn placed(view: &[ClusterReplicaRow], expected: &[ClusterReplicaRow]) -> Placed {
    let same = view.len() == expected.len()
        && view.iter().zip(expected).all(|(seen, listed)| {
            seen.shard_num == listed.shard_num
                && seen.shard_weight == listed.shard_weight
                && seen.host_name == listed.host_name
        });
    if same {
        Placed::Marks(marked(view))
    } else {
        Placed::Drifted
    }
}

/// The replica at `(shard, replica)` of the store, by `view`, its own
/// listing, when that listing holds `weights` and names other shards than its
/// place only.
fn wrong_shard(
    view: &[ClusterReplicaRow],
    weights: &[u32],
    shard: usize,
    replica: usize,
) -> Option<WrongShard> {
    if !matches!(listed_weights(view), Ok(listed) if listed == weights) {
        return None;
    }
    // At most the cluster's shard count, itself a `u32`.
    let own = (shard + 1) as u32;
    let answered = marked(view);
    contradicts(&answered, own, hides_entries(view)).then_some(WrongShard {
        shard,
        replica,
        answered,
    })
}

/// One replica's listing of a cluster, or why it has none.
type Answer = Result<Vec<ClusterReplicaRow>, Classed<DistributedError>>;

/// Each `(shard, replica)` of `store` that `pick` keeps, in store order.
fn every_replica(
    store: &[Vec<ClickHouseEndpoint>],
    pick: impl Fn((usize, usize)) -> bool,
) -> Vec<(usize, usize)> {
    store
        .iter()
        .enumerate()
        .flat_map(|(shard, replicas)| (0..replicas.len()).map(move |replica| (shard, replica)))
        .filter(|&at| pick(at))
        .collect()
}

/// `cluster`'s rows as each of `asked` lists it, up to [`REPLICAS_AT_ONCE`]
/// at a time, each answer passed through `judge` in its request's task, with
/// the results in the order of `asked`. Only what `judge` returns outlives
/// the task, and each request closes its connection once answered. A replica
/// that does not answer holds its place only until `startup` ends its
/// request. The first `Err` from `judge` ends the asking and aborts every
/// request still running, as dropping the future does.
async fn ask_at_once<T, E, J>(
    store: &[Vec<ClickHouseEndpoint>],
    asked: Vec<(usize, usize)>,
    cluster: &str,
    at: &str,
    startup: &StartupBound,
    judge: J,
) -> Result<Vec<T>, E>
where
    T: Send + 'static,
    E: Send + 'static,
    J: Fn((usize, usize), Answer) -> Result<T, E> + Send + Sync + 'static,
{
    let judge = Arc::new(judge);
    replicas_at_once(asked, |place| {
        let request = listing(store, place, cluster, at, startup);
        let judge = Arc::clone(&judge);
        async move { judge(place, request.await) }
    })
    .await
}

/// `work` for each of `asked`, up to [`REPLICAS_AT_ONCE`] at a time, as
/// [`try_at_once`] runs it.
async fn replicas_at_once<T, E, W, F>(asked: Vec<(usize, usize)>, work: W) -> Result<Vec<T>, E>
where
    T: Send + 'static,
    E: Send + 'static,
    W: FnMut((usize, usize)) -> F,
    F: Future<Output = Result<T, E>> + Send + 'static,
{
    try_at_once("spate-clickhouse-replicas", REPLICAS_AT_ONCE, asked, work).await
}

/// The request for `cluster`'s rows as the replica at `place` of `store`
/// lists them, closing its connection once answered.
fn listing(
    store: &[Vec<ClickHouseEndpoint>],
    (shard, replica): (usize, usize),
    cluster: &str,
    at: &str,
    startup: &StartupBound,
) -> impl Future<Output = Answer> + Send + 'static {
    cluster_rows(
        &store[shard][replica],
        Connection::Close,
        cluster,
        at,
        startup,
    )
}

/// Whether `error` is a request the end of the re-read's share cut off.
fn past_share(error: &DistributedError) -> bool {
    matches!(error, DistributedError::Fetch { source, .. } if source.is::<PastShare>())
}

/// A replica's `(shard, replica)` with why its request failed.
type Failed = ((usize, usize), DistributedError);

/// One asked replica's `(shard, replica)`, with what was judged from its
/// listing or why it has none.
type Heard<T> = ((usize, usize), Result<T, Classed<DistributedError>>);

/// [`ask_at_once`] for a re-read: `asked` comes from `reach`'s round, and
/// each request is recorded on its order as it starts and ends. The re-read
/// did not reach a replica it sent no request to before the share ended, or
/// one whose request the share cut off when it had less than half the time
/// left that the share had as the re-read began asking. Such a replica is not
/// recorded as ending, so the order keeps its state, and it is left out of
/// what was heard. Those not reached that did not fail when last asked are
/// asked early next time, and the first re-read to leave any warns. The
/// replicas heard come in the order of `asked`, each listing passed through
/// `judge`.
async fn ask_in_order<T, J>(
    store: &[Vec<ClickHouseEndpoint>],
    asked: Vec<(usize, usize)>,
    cluster: &str,
    at: &str,
    startup: &StartupBound,
    reach: &Reach,
    judge: J,
) -> Vec<Heard<T>>
where
    T: Send + 'static,
    J: Fn((usize, usize), Vec<ClusterReplicaRow>) -> T + Send + Sync + 'static,
{
    let judge = Arc::new(judge);
    let order = &reach.order;
    // A request with less than half of this left had too little time to show
    // its replica is silent.
    let given = startup.share_left();
    let replies = replicas_at_once(asked, |place| {
        // The next request starts as one ends, so this runs as it would be
        // sent.
        let left = startup.share_left();
        let request = (left != Some(Duration::ZERO)).then(|| {
            order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .started(place.0, place.1);
            listing(store, place, cluster, at, startup)
        });
        let late = matches!((left, given), (Some(left), Some(given)) if left < given / 2);
        let (judge, order) = (Arc::clone(&judge), Arc::clone(order));
        async move {
            let Some(request) = request else {
                return Ok::<_, Infallible>(Err(place));
            };
            let answer = request.await;
            {
                let mut order = order.lock().unwrap_or_else(PoisonError::into_inner);
                match &answer {
                    Ok(_) => order.answered(place.0, place.1),
                    Err(failed) if late && past_share(&failed.error) => return Ok(Err(place)),
                    Err(_) => order.failed(place.0, place.1),
                }
            }
            Ok(Ok((place, answer.map(|view| judge(place, view)))))
        }
    })
    .await
    .unwrap_or_else(|never| match never {});
    let (mut heard, mut unreached) = (Vec::new(), Vec::new());
    {
        // A replica that keeps failing covers nothing, so the re-read can
        // leave it unreached.
        let failing = reach.failing.lock().unwrap_or_else(PoisonError::into_inner);
        for reply in replies {
            match reply {
                Ok(one) => heard.push(one),
                Err(place) if !failing.contains(&place) => unreached.push(place),
                Err(_) => {}
            }
        }
    }
    {
        let mut answered = reach
            .answered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (place, answer) in &heard {
            let known = answered.iter().position(|at| at == place);
            match (answer, known) {
                (Ok(_), None) => answered.push(*place),
                (Err(_), Some(at)) => {
                    answered.swap_remove(at);
                }
                _ => {}
            }
        }
    }
    let mut warned = reach
        .unreached_warned
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    match unreached.iter().min() {
        Some(&(shard, replica)) if !*warned => {
            tracing::warn!(
                unreached = unreached.len(),
                config_shard = shard,
                replica = %store[shard][replica].display_url(),
                "{at}: the placement re-read did not reach {} replicas within its share of the \
                 round, the first store shard {shard}; the next re-read asks them early",
                unreached.len(),
            );
            *warned = true;
        }
        Some(_) => {}
        None => *warned = false,
    }
    drop(warned);
    reach.left(&unreached);
    heard
}

/// [`Views`] of `store` from `answers`, in any order, and each replica in
/// `answers` that failed, with its error, in the order of `answers`. A
/// replica not in `answers` has no view.
fn views_of(
    store: &[Vec<ClickHouseEndpoint>],
    answers: Vec<Heard<Placed>>,
) -> (Views, Vec<Failed>) {
    let mut views: Views = store
        .iter()
        .map(|replicas| replicas.iter().map(|_| None).collect())
        .collect();
    let mut failed = Vec::new();
    for ((shard, replica), answer) in answers {
        match answer {
            Ok(view) => views[shard][replica] = Some(view),
            Err(failure) => failed.push(((shard, replica), failure.error)),
        }
    }
    (views, failed)
}

/// Where the replicas place the store's shards in the cluster.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ShardOrder {
    /// Per store shard: a replica answered that it is this shard and no
    /// other.
    pub(crate) confirmed: Vec<bool>,
    /// `(shard, replica)` of each replica that lists the cluster differently
    /// from the endpoint, so its answer is in another numbering.
    pub(crate) drifted: Vec<(usize, usize)>,
}

/// A replica that answers it is another shard of the cluster than its place
/// in the store.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct WrongShard {
    pub(crate) shard: usize,
    pub(crate) replica: usize,
    /// The `shard_num`s it marks `is_local`.
    pub(crate) answered: Vec<u32>,
}

/// Match each replica's `is_local` answer against its place in the store.
/// `rows` is the cluster as the endpoint lists it, and `views` each
/// replica's listing as [`placed`] reduced it against `rows`,
/// `[shard][replica]`.
///
/// A replica places its store shard `i` when it marks exactly
/// `shard_num = i + 1`. It contradicts the store when it marks other shards
/// only, unless the cluster has an entry with a `default_database`: the
/// server never marks such an entry, so its answer may be missing its own
/// shard. No mark, several marks including `i + 1`, a listing that differs
/// from the endpoint's, or a failed request place nothing.
///
/// # Errors
///
/// The first replica, in store order, that contradicts the store.
pub(crate) fn shard_order(
    rows: &[ClusterReplicaRow],
    views: &Views,
) -> Result<ShardOrder, WrongShard> {
    let hidden_entries = hides_entries(rows);
    let mut order = ShardOrder {
        confirmed: vec![false; views.len()],
        drifted: Vec::new(),
    };
    for (shard, replicas) in views.iter().enumerate() {
        // At most the cluster's shard count, itself a `u32`.
        let own = (shard + 1) as u32;
        for (replica, view) in replicas.iter().enumerate() {
            let answered = match view {
                None => continue,
                Some(Placed::Drifted) => {
                    order.drifted.push((shard, replica));
                    continue;
                }
                Some(Placed::Marks(answered)) => answered,
            };
            if *answered == [own] {
                order.confirmed[shard] = true;
            } else if contradicts(answered, own, hidden_entries) {
                return Err(WrongShard {
                    shard,
                    replica,
                    answered: answered.clone(),
                });
            }
        }
    }
    Ok(order)
}

/// Whether `rows` hold an entry with a `default_database`, which the server
/// never marks `is_local`.
fn hides_entries(rows: &[ClusterReplicaRow]) -> bool {
    rows.iter().any(|r| !r.default_database.is_empty())
}

/// The `shard_num`s `view` marks `is_local`, each once.
fn marked(view: &[ClusterReplicaRow]) -> Vec<u32> {
    let mut answered: Vec<u32> = view
        .iter()
        .filter(|r| r.is_local != 0)
        .map(|r| r.shard_num)
        .collect();
    answered.dedup();
    answered
}

/// Whether a replica that marks `answered` names other shards than `own`
/// only. With `hidden_entries` its own entry may be the one it cannot mark.
fn contradicts(answered: &[u32], own: u32, hidden_entries: bool) -> bool {
    !answered.is_empty() && !answered.contains(&own) && !hidden_entries
}

/// The refusal for `wrong`, a replica of `replicas` that answers it is
/// another shard of `cluster`.
fn wrong_shard_text(
    wrong: &WrongShard,
    replicas: &[Vec<ClickHouseEndpoint>],
    cluster: &str,
) -> String {
    format!(
        "store shard {} (replica {}) answers that it is shard_num {} of cluster `{}`, but \
         its place in the store's `shards` makes it shard_num {}; list the store's shards in \
         the cluster's `remote_servers` order",
        wrong.shard,
        replicas[wrong.shard][wrong.replica].display_url(),
        shown_shard_nums(&wrong.answered),
        cut_to(cluster, SHOWN_TYPE),
        wrong.shard + 1
    )
}

/// `nums` as a message quotes them: at most [`MAX_SHOWN_SHARDS`], then a
/// count of the rest.
pub(crate) fn shown_shard_nums(nums: &[u32]) -> String {
    let shown: Vec<String> = nums
        .iter()
        .take(MAX_SHOWN_SHARDS)
        .map(u32::to_string)
        .collect();
    let text = shown.join(", ");
    match nums.len().checked_sub(MAX_SHOWN_SHARDS) {
        Some(rest) if rest > 0 => format!("{text} and {rest} more"),
        _ => text,
    }
}

/// Log the placement `connect` read and which store shards a replica
/// confirmed, `confirmed` being [`ShardOrder::confirmed`].
pub(crate) fn log_placement(at: &str, placement: &Placement, confirmed: &[bool]) {
    // At most `MAX_ARGS` columns.
    let key_columns = crate::schema::column_list(
        placement
            .args
            .iter()
            .map(|a| (a.column.as_str(), a.raw_type.as_str(), "")),
    );
    let shards = |want: bool| -> Vec<String> {
        (0..confirmed.len())
            .filter(|&i| confirmed[i] == want)
            .map(|i| i.to_string())
            .collect()
    };
    let weights: Vec<String> = placement.weights.iter().map(u32::to_string).collect();
    // The weights and both shard lists are as long as the store's `shards`,
    // which `connect` has checked against the cluster, so none is capped.
    tracing::info!(
        table = %placement.table,
        expression = %cut_to(&placement.expression, REPLY_TEXT_MAX_CHARS),
        key_columns = %or_none(key_columns),
        cluster = %cut_to(&placement.cluster, SHOWN_TYPE),
        weights = %or_none(weights.join(", ")),
        confirmed_config_shards = %or_none(shards(true).join(", ")),
        unconfirmed_config_shards = %or_none(shards(false).join(", ")),
        "{at}: read the Distributed table's placement and checked the store's shard order",
    );
}

/// `text`, or `none` when it is empty.
fn or_none(text: String) -> String {
    if text.is_empty() {
        "none".to_string()
    } else {
        text
    }
}

/// The key argument for column `name` of type `ty` under `form`, or why the
/// router cannot place by it.
pub(crate) fn key_arg(
    form: Form,
    name: &str,
    raw: &str,
    ty: &ChType,
    wire: Wire,
) -> Result<KeyArg, &'static str> {
    Ok(KeyArg {
        column: name.to_string(),
        raw_type: cut_to(raw, SHOWN_TYPE),
        key: placement::key_type(form, ty)?,
        write: placement::key_write(ty, wire),
    })
}

/// A placement from a sharding expression, the `(name, type)` of the columns
/// it may name, and shard weights, through the parse and type checks
/// `connect` runs, with no server. Its error is the reason without a config
/// path.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn offline_placement(
    text: &str,
    columns: &[(&str, &str)],
    weights: &[u32],
    wire: Wire,
) -> Result<Placement, String> {
    if weights.iter().all(|&w| w == 0) {
        return Err("no shard has a weight above 0".into());
    }
    let expr = placement::parse_expr(text).map_err(|e| format!("{e:?}: `{text}`"))?;
    let args = expr
        .args
        .iter()
        .map(|name| {
            let (_, raw) = columns
                .iter()
                .find(|(n, _)| n == name)
                .ok_or_else(|| format!("sharding column `{name}` is not among the columns"))?;
            if let Some(why) = typeparse::out_of_bounds(raw) {
                return Err(format!("sharding column `{name}` {why}"));
            }
            key_arg(expr.form, name, raw, &typeparse::parse(raw), wire)
                .map_err(|why| format!("sharding column `{name}` is {raw}; {why}"))
        })
        .collect::<Result<_, String>>()?;
    Ok(Placement {
        table: "`offline`".into(),
        cluster: "offline".into(),
        expression: text.to_string(),
        form: expr.form,
        args,
        weights: weights.to_vec(),
    })
}

/// The byte ranges of each `{name}` group in `s`, braces included, or `None`
/// when a `{` is unclosed or a name is empty.
fn macro_groups(s: &str) -> Option<Vec<(usize, usize)>> {
    let mut groups = Vec::new();
    let mut rest = 0;
    while let Some(open) = s[rest..].find('{') {
        let start = rest + open;
        let close = s[start + 1..].find(['{', '}'])?;
        let end = start + 1 + close;
        if s.as_bytes()[end] != b'}' || close == 0 {
            return None;
        }
        groups.push((start, end + 1));
        rest = end + 1;
        // Stop counting once past the cap; the caller refuses with the count.
        if groups.len() > MAX_MACROS {
            break;
        }
    }
    Some(groups)
}

/// Split the top-level arguments of `Distributed(...)` out of an
/// `engine_full` string: a quote- and paren-aware scanner (not a regex) so
/// nested calls in the sharding expression, 5-argument policy forms, and a
/// trailing ` SETTINGS ...` suffix all parse. Returns `None` on any shape
/// that is not `Distributed(...)` with balanced delimiters.
fn engine_args(engine_full: &str) -> Option<Vec<String>> {
    let rest = engine_full.trim().strip_prefix("Distributed")?.trim_start();
    let rest = rest.strip_prefix('(')?;
    let mut args = Vec::new();
    let mut cur = String::new();
    let mut depth = 0usize;
    let mut in_str = false;
    let mut chars = rest.chars().peekable();
    while let Some(c) = chars.next() {
        if in_str {
            cur.push(c);
            match c {
                '\\' => {
                    // Backslash escape: consume the escaped char verbatim.
                    if let Some(next) = chars.next() {
                        cur.push(next);
                    }
                }
                '\'' => {
                    // `''` is an escaped quote, anything else ends the string.
                    if chars.peek() == Some(&'\'') {
                        cur.push(chars.next().expect("peeked"));
                    } else {
                        in_str = false;
                    }
                }
                _ => {}
            }
            continue;
        }
        match c {
            '\'' => {
                in_str = true;
                cur.push(c);
            }
            '(' => {
                depth += 1;
                cur.push(c);
            }
            ')' => {
                if depth == 0 {
                    // The matching close of `Distributed(`. Anything after
                    // (e.g. ` SETTINGS fsync_after_insert = 1`) is ignored.
                    args.push(cur.trim().to_string());
                    return Some(args);
                }
                depth -= 1;
                cur.push(c);
            }
            ',' if depth == 0 => {
                args.push(cur.trim().to_string());
                cur.clear();
            }
            _ => cur.push(c),
        }
    }
    None
}

/// Strip one level of quoting from an engine argument: a `'string'` literal,
/// with `''` and `\'` unescaped, or a `` `quoted` `` or `"quoted"`
/// identifier. A bare argument passes through trimmed.
fn unquote(arg: &str) -> String {
    let t = arg.trim();
    let quoted = |q: char| t.len() >= 2 && t.starts_with(q) && t.ends_with(q);
    if quoted('\'') {
        t[1..t.len() - 1]
            .replace("\\'", "'")
            .replace("''", "'")
            .replace("\\\\", "\\")
    } else if quoted('`') || quoted('"') {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

/// The hostname of an `http(s)://host[:port][/...]` replica URL, for the
/// advisory cross-check. Bracketed IPv6 hosts yield the bare address (no
/// brackets), matching `system.clusters.host_name` formatting.
pub(crate) fn host_of(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    if let Some(v6) = rest.strip_prefix('[') {
        let host = &v6[..v6.find(']')?];
        return (!host.is_empty()).then(|| host.to_string());
    }
    let end = rest.find([':', '/']).unwrap_or(rest.len());
    let host = &rest[..end];
    (!host.is_empty()).then(|| host.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engine_full_fourth_argument_is_the_sharding_expression() {
        let args =
            engine_args("Distributed('prod', 'analytics', 'events_local', xxHash64(sensor))")
                .unwrap();
        assert_eq!(args.len(), 4);
        assert_eq!(unquote(&args[0]), "prod");
        assert_eq!(unquote(&args[1]), "analytics");
        assert_eq!(unquote(&args[2]), "events_local");
        assert_eq!(args[3], "xxHash64(sensor)");
    }

    #[test]
    fn engine_full_with_policy_arg_and_settings_suffix_still_parses() {
        let args = engine_args(
            "Distributed('prod', 'db', 't', xxHash64(id), 'default') \
             SETTINGS fsync_after_insert = 1",
        )
        .unwrap();
        assert_eq!(args.len(), 5);
        assert_eq!(args[3], "xxHash64(id)");
        assert_eq!(unquote(&args[4]), "default");
    }

    #[test]
    fn engine_full_with_quoted_and_bare_arguments_unquotes() {
        // Both AST formattings ClickHouse has used, and both identifier
        // quoting styles.
        for full in [
            "Distributed('prod', 'db', 't', xxHash64(sensor))",
            "Distributed(prod, db, t, xxHash64(sensor))",
            "Distributed(`prod`, `db`, `t`, xxHash64(`sensor`))",
            "Distributed(\"prod\", \"db\", \"t\", xxHash64(\"sensor\"))",
        ] {
            let args = engine_args(full).unwrap();
            assert_eq!(unquote(&args[0]), "prod", "for {full}");
            assert_eq!(unquote(&args[2]), "t", "for {full}");
            assert_eq!(
                placement::parse_expr(&args[3]).map(|e| e.args),
                Ok(vec!["sensor".to_string()]),
                "for {full}"
            );
        }
        assert_eq!(unquote("'it''s'"), "it's");
        assert_eq!(unquote("''"), "");
        // A quote at one end only is no quoting.
        assert_eq!(unquote("ab'"), "ab'");
        assert_eq!(unquote("`ab"), "`ab");
    }

    #[test]
    fn engine_full_without_a_sharding_key_is_parsed_as_three_arguments() {
        let args = engine_args("Distributed('prod', 'db', 't')").unwrap();
        assert_eq!(args.len(), 3, "no sharding key → fewer than 4 args");
    }

    #[test]
    fn engine_full_with_nested_calls_and_quoted_commas_stays_top_level() {
        let args =
            engine_args("Distributed('pr,od', 'db', 't', cityHash64(concat(a, ',', b)))").unwrap();
        assert_eq!(args.len(), 4);
        assert_eq!(unquote(&args[0]), "pr,od", "commas inside quotes survive");
        assert_eq!(
            args[3], "cityHash64(concat(a, ',', b))",
            "nested parens stay one argument"
        );
    }

    #[test]
    fn engine_full_that_is_not_distributed_or_unbalanced_returns_none() {
        assert!(engine_args("MergeTree ORDER BY id").is_none());
        assert!(engine_args("Distributed('prod', 'db', 't'").is_none());
    }

    #[test]
    fn macro_groups_are_found_with_their_braces() {
        assert_eq!(macro_groups("prod"), Some(vec![]));
        assert_eq!(macro_groups("{cluster}"), Some(vec![(0, 9)]));
        assert_eq!(macro_groups("a{x}b{yy}"), Some(vec![(1, 4), (5, 9)]));
        assert_eq!(macro_groups("{ключ}").map(|g| g.len()), Some(1));
        assert_eq!(macro_groups("{unclosed"), None);
        assert_eq!(macro_groups("{}"), None);
        assert_eq!(macro_groups("{a{b}"), None);
        let eight = "{a}{b}{c}{d}{e}{f}{g}{h}";
        assert_eq!(macro_groups(eight).map(|g| g.len()), Some(MAX_MACROS));
        let many = "{a}".repeat(50);
        assert_eq!(
            macro_groups(&many).map(|g| g.len()),
            Some(MAX_MACROS + 1),
            "the scan stops one past the cap"
        );
    }

    #[test]
    fn host_of_extracts_the_hostname_from_replica_urls() {
        assert_eq!(host_of("http://ch-0:8123").as_deref(), Some("ch-0"));
        assert_eq!(
            host_of("https://ch.example.com/x").as_deref(),
            Some("ch.example.com")
        );
        assert_eq!(host_of("http://ch-1").as_deref(), Some("ch-1"));
        assert_eq!(host_of("not-a-url"), None);
    }

    #[test]
    fn host_of_unwraps_bracketed_ipv6_hosts() {
        assert_eq!(host_of("http://[::1]:8123").as_deref(), Some("::1"));
        assert_eq!(
            host_of("https://[2001:db8::2]/db").as_deref(),
            Some("2001:db8::2")
        );
        assert_eq!(host_of("http://[]:8123"), None, "empty brackets");
        assert_eq!(host_of("http://[::1"), None, "unclosed bracket");
    }

    /// `weights`' rows as the server that is `seen_from` lists them.
    fn view(weights: &[u32], seen_from: Option<usize>) -> Vec<ClusterReplicaRow> {
        crate::testing::system_clusters(weights, seen_from)
    }

    /// [`shard_order`] with every replica answering its `views` entry, each
    /// reduced by [`placed`] as its request's task does.
    fn order_of(
        rows: &[ClusterReplicaRow],
        views: &[Vec<Vec<ClusterReplicaRow>>],
    ) -> Result<ShardOrder, WrongShard> {
        let views: Views = views
            .iter()
            .map(|shard| shard.iter().map(|view| Some(placed(view, rows))).collect())
            .collect();
        shard_order(rows, &views)
    }

    /// Each store shard answering with its own position, one replica each.
    fn in_order(weights: &[u32]) -> Vec<Vec<Vec<ClusterReplicaRow>>> {
        (0..weights.len())
            .map(|i| vec![view(weights, Some(i))])
            .collect()
    }

    #[test]
    fn a_store_in_cluster_order_is_confirmed_shard_by_shard() {
        let rows = view(&[1, 2, 5], None);
        assert_eq!(
            order_of(&rows, &in_order(&[1, 2, 5])),
            Ok(ShardOrder {
                confirmed: vec![true, true, true],
                drifted: vec![],
            })
        );
    }

    /// A server listed twice as replicas of its own shard marks that shard
    /// twice, and still confirms it.
    #[test]
    fn a_server_listed_twice_in_its_own_shard_is_confirmed() {
        let twice = |local: bool| {
            vec![
                crate::testing::cluster_row(1, 1, "a", local),
                crate::testing::cluster_row(1, 1, "a", local),
            ]
        };
        assert_eq!(
            order_of(&twice(false), &[vec![twice(true)]]),
            Ok(ShardOrder {
                confirmed: vec![true],
                drifted: vec![],
            })
        );
    }

    #[test]
    fn a_replica_naming_another_shard_is_the_first_wrong_one() {
        let rows = view(&[1, 1, 1], None);
        // Shards 1 and 2 are swapped; shard 1 is met first.
        let views = vec![
            vec![view(&[1, 1, 1], Some(0))],
            vec![view(&[1, 1, 1], Some(2))],
            vec![view(&[1, 1, 1], Some(1))],
        ];
        assert_eq!(
            order_of(&rows, &views),
            Err(WrongShard {
                shard: 1,
                replica: 0,
                answered: vec![3],
            })
        );
        // Each of several marks names another shard.
        let mut several = view(&[1, 1, 1], Some(1));
        several[2].is_local = 1;
        let views = vec![
            vec![several],
            vec![view(&[1, 1, 1], Some(1))],
            vec![view(&[1, 1, 1], Some(2))],
        ];
        assert_eq!(
            order_of(&rows, &views),
            Err(WrongShard {
                shard: 0,
                replica: 0,
                answered: vec![2, 3],
            })
        );
    }

    #[test]
    fn one_wrong_replica_refuses_its_shard_even_when_another_confirms_it() {
        let rows = view(&[1, 1], None);
        let views = vec![
            vec![view(&[1, 1], Some(0)), view(&[1, 1], Some(1))],
            vec![view(&[1, 1], Some(1))],
        ];
        assert_eq!(
            order_of(&rows, &views),
            Err(WrongShard {
                shard: 0,
                replica: 1,
                answered: vec![2],
            })
        );
    }

    #[test]
    fn no_mark_or_several_marks_including_its_own_place_nothing() {
        let rows = view(&[1, 1], None);
        let mut both = view(&[1, 1], Some(1));
        both[0].is_local = 1;
        let views = vec![vec![view(&[1, 1], None)], vec![both]];
        assert_eq!(
            order_of(&rows, &views),
            Ok(ShardOrder {
                confirmed: vec![false, false],
                drifted: vec![],
            })
        );
    }

    #[test]
    fn a_cluster_with_a_default_database_entry_never_refuses() {
        // The server's own entry may be the one it never marks.
        let mut rows = view(&[1, 1], None);
        rows[0].default_database = "s1".into();
        let mut other = view(&[1, 1], Some(1));
        other[0].default_database = "s1".into();
        let mut own = view(&[1, 1], Some(1));
        own[0].default_database = "s1".into();
        let views = vec![vec![other], vec![own]];
        assert_eq!(
            order_of(&rows, &views),
            Ok(ShardOrder {
                confirmed: vec![false, true],
                drifted: vec![],
            })
        );
    }

    #[test]
    fn a_replica_listing_the_cluster_differently_places_nothing() {
        let rows = view(&[1, 1], None);
        // Its own numbering puts the hosts the other way round, so its mark
        // for shard_num 1 says nothing about the endpoint's shard_num 2.
        let mut swapped = view(&[1, 1], Some(0));
        swapped[0].host_name = "ch-1".into();
        swapped[1].host_name = "ch-0".into();
        let mut reweighted = view(&[1, 1], Some(0));
        reweighted[1].shard_weight = 3;
        let views = vec![vec![reweighted], vec![swapped]];
        assert_eq!(
            order_of(&rows, &views),
            Ok(ShardOrder {
                confirmed: vec![false, false],
                drifted: vec![(0, 0), (1, 0)],
            })
        );
        // A replica row fewer is a different listing too.
        let views = vec![vec![view(&[1], Some(0))], vec![view(&[1, 1], Some(1))]];
        assert_eq!(order_of(&rows, &views).map(|o| o.drifted), Ok(vec![(0, 0)]));
        // So is the same hosts and weights under other shard numbers: here
        // both hosts as replicas of one shard.
        let mut merged = view(&[1, 1], Some(1));
        merged[1].shard_num = 1;
        let views = vec![vec![view(&[1, 1], Some(0))], vec![merged]];
        assert_eq!(order_of(&rows, &views).map(|o| o.drifted), Ok(vec![(1, 0)]));
    }

    /// Among the replicas the last re-reads did not reach, those left
    /// unreached longest go first, after one answering replica of each shard.
    /// Replicas left unreached as long keep the order's own order, which in
    /// its first round is replica-major.
    /// A replica the re-reads leave unreached twice in a row goes ahead of
    /// one left unreached once, which the order alone would put first.
    #[test]
    fn a_replica_left_unreached_again_goes_ahead_of_one_left_once() {
        let store = vec![vec![(); 2]; 4];
        let reach = Reach::new(&store);
        reach.left(&[(3, 0)]);
        reach.left(&[(1, 0), (3, 0)]);
        assert_eq!(reach.round(|_| false)[..2], [(3, 0), (1, 0)]);
    }

    #[test]
    fn the_longest_unreached_replicas_go_first() {
        let store = vec![vec![(); 2]; 4];
        let reach = Reach::new(&store);
        reach
            .answered
            .lock()
            .expect("unpoisoned")
            .extend([(0, 1), (2, 0)]);
        reach.unreached.lock().expect("unpoisoned").extend([
            ((1, 0), 1),
            ((3, 0), 2),
            ((0, 1), 1),
            ((1, 1), 1),
        ]);
        assert_eq!(
            reach.round(|_| false),
            [
                (2, 0),
                (0, 1),
                (3, 0),
                (1, 0),
                (1, 1),
                (0, 0),
                (2, 1),
                (3, 1)
            ]
        );
    }

    /// Answers in another order than the store's land at their own places,
    /// a replica with no answer has no view, and each failure keeps its
    /// place.
    #[test]
    fn views_land_at_their_places_in_any_order() {
        let at = |url: &str| {
            ClickHouseEndpoint::new(clickhouse::Client::default().with_url(url), url.to_string())
        };
        let store = vec![
            vec![at("http://a0"), at("http://a1"), at("http://a2")],
            vec![at("http://b0")],
        ];
        let failure = |text: &str| Classed {
            class: spate_core::error::ErrorClass::Retryable,
            error: DistributedError::Mismatch(text.to_string()),
        };
        let answers = vec![
            ((1, 0), Ok(Placed::Marks(vec![2]))),
            ((0, 2), Err(failure("a2"))),
            ((0, 1), Ok(Placed::Drifted)),
        ];
        let (views, failed) = views_of(&store, answers);
        assert_eq!(
            views,
            vec![
                vec![None, Some(Placed::Drifted), None],
                vec![Some(Placed::Marks(vec![2]))],
            ]
        );
        let failed: Vec<((usize, usize), String)> = failed
            .into_iter()
            .map(|(place, error)| (place, error.to_string()))
            .collect();
        assert_eq!(failed, [((0, 2), "a2".to_string())]);
    }

    #[test]
    fn shard_nums_are_quoted_up_to_the_cap_then_counted() {
        assert_eq!(shown_shard_nums(&[7]), "7");
        assert_eq!(shown_shard_nums(&[1, 2, 3]), "1, 2, 3");
        assert_eq!(shown_shard_nums(&[1, 2, 3, 4]), "1, 2, 3, 4");
        assert_eq!(shown_shard_nums(&[1, 2, 3, 4, 5]), "1, 2, 3, 4 and 1 more");
        assert_eq!(
            shown_shard_nums(&(1..=40).collect::<Vec<_>>()),
            "1, 2, 3, 4 and 36 more"
        );
    }

    /// The one line [`log_placement`] logs for `placement` and `confirmed`.
    fn placement_line(placement: &Placement, confirmed: &[bool]) -> String {
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            log_placement("sink.clickhouse.distributed", placement, confirmed);
        });
        assert_eq!(lines.len(), 1, "{lines:#?}");
        lines[0].clone()
    }

    /// A placement over `prod` by `expr`, with `columns` and `weights`.
    fn prod(expr: &str, columns: &[(&str, &str)], weights: &[u32]) -> Placement {
        let mut placement = offline_placement(expr, columns, weights, Wire::RowBinary).unwrap();
        placement.cluster = "prod".into();
        placement
    }

    /// The placement line up to its fields.
    const PLACEMENT_LINE: &str = " INFO spate_clickhouse::distributed: sink.clickhouse.distributed: \
                                  read the Distributed table's placement and checked the store's \
                                  shard order";

    /// Each value `connect` read, and each store shard under the outcome
    /// its replica gave.
    #[test]
    fn the_placement_line_names_what_connect_read() {
        let placement = prod(
            "xxHash64(a, b)",
            &[("a", "UInt64"), ("b", "String")],
            &[1, 2, 5],
        );
        assert_eq!(
            placement_line(&placement, &[true, false, true]),
            format!(
                "{PLACEMENT_LINE} table=`offline` expression=xxHash64(a, b) \
                 key_columns=a UInt64, b String cluster=prod weights=1, 2, 5 \
                 confirmed_config_shards=0, 2 unconfirmed_config_shards=1"
            )
        );
    }

    /// `rand()` reads no column, and a store no replica confirmed lists none.
    #[test]
    fn an_empty_list_reads_none() {
        let placement = prod("rand()", &[], &[1, 1]);
        assert_eq!(
            placement_line(&placement, &[false, false]),
            format!(
                "{PLACEMENT_LINE} table=`offline` expression=rand() key_columns=none \
                 cluster=prod weights=1, 1 confirmed_config_shards=none \
                 unconfirmed_config_shards=0, 1"
            )
        );
    }

    /// The weights and shard lists are as long as the store's `shards`, so
    /// the line lists each one.
    #[test]
    fn the_placement_line_lists_every_shard() {
        let placement = prod("intHash64(a)", &[("a", "UInt64")], &[1, 2, 3, 4, 5, 6]);
        assert_eq!(
            placement_line(&placement, &[false; 6]),
            format!(
                "{PLACEMENT_LINE} table=`offline` expression=intHash64(a) \
                 key_columns=a UInt64 cluster=prod weights=1, 2, 3, 4, 5, 6 \
                 confirmed_config_shards=none unconfirmed_config_shards=0, 1, 2, 3, 4, 5"
            )
        );
    }

    /// The line cuts each value the server sent.
    #[test]
    fn the_placement_line_cuts_each_server_value() {
        let column = "c".repeat(300);
        let mut placement = prod("intHash64(a)", &[("a", "UInt64")], &[1]);
        placement.cluster = "k".repeat(600);
        placement.expression = format!("intHash64({})", "e".repeat(600));
        placement.args[0].column = column.clone();
        assert_eq!(
            placement_line(&placement, &[true]),
            format!(
                "{PLACEMENT_LINE} table=`offline` expression={} key_columns={} UInt64 \
                 cluster={} weights=1 confirmed_config_shards=0 \
                 unconfirmed_config_shards=none",
                cut_to(&placement.expression, REPLY_TEXT_MAX_CHARS),
                cut_to(&column, SHOWN_TYPE),
                cut_to(&placement.cluster, SHOWN_TYPE),
            )
        );
        assert!(
            cut_to(&placement.cluster, SHOWN_TYPE).ends_with('…'),
            "the cluster is long enough to cut"
        );
    }

    /// The first query to an endpoint whose certificate does not verify
    /// names the rejection.
    #[tokio::test]
    async fn an_unverified_certificate_names_its_cause() {
        use crate::test_tls::{TestCa, endpoint_trusting, serve};
        let (server, other) = (TestCa::new("server"), TestCa::new("other"));
        let url = serve(&server, None).await;
        let distributed = Distributed {
            at: "sink.clickhouse.distributed".into(),
            endpoint: endpoint_trusting(&other, &url),
            startup: StartupBound::new(None),
            database: None,
            table: "t_dist".into(),
            sink_table: "t".into(),
            shards: 1,
        };
        let local = RowSchema {
            wire: Wire::RowBinary,
            table: "t".into(),
            columns: Vec::new(),
        };
        let Classed { class, error: err } = distributed.resolve(&local, &[]).await.unwrap_err();
        assert_eq!(class, spate_core::error::ErrorClass::Fatal, "{err:?}");
        assert!(matches!(err, DistributedError::Fetch { .. }), "{err:?}");
        assert!(
            err.to_string()
                .starts_with("sink.clickhouse.distributed: could not fetch table engine"),
            "{err}"
        );
        assert!(
            err.to_string()
                .ends_with("; add the issuing CA to the system trust store or `tls.root_ca`"),
            "{err}"
        );
        let shown = spate_core::error::chain(&err);
        assert_eq!(shown.matches("UnknownIssuer").count(), 1, "{shown}");
    }

    /// While the endpoint does not answer, a replica in a cluster with a
    /// `default_database` entry that marks only another shard places
    /// nothing: its own entry may be the one the server never marks.
    #[tokio::test]
    async fn a_default_database_cluster_places_nothing_without_the_endpoint() {
        use clickhouse::test::{Mock, handlers};
        // One mock per replica, since the replicas are asked at once.
        let mocks = [Mock::new(), Mock::new()];
        let at = |url: &str| {
            ClickHouseEndpoint::new(clickhouse::Client::default().with_url(url), url.to_string())
        };
        let distributed = Distributed {
            at: "sink.clickhouse.distributed".into(),
            endpoint: at("http://127.0.0.1:1"),
            startup: StartupBound::new(None),
            database: None,
            table: "t_dist".into(),
            sink_table: "t".into(),
            shards: 2,
        };
        let placement = prod("xxHash64(a)", &[("a", "UInt64")], &[1, 1]);
        // Each store shard's server holds shard 1 under a `default_database`,
        // unmarked, and marks shard 2: a circular layout.
        for mock in &mocks {
            let mut circular = view(&[1, 1], Some(1));
            circular[0].default_database = "s1".into();
            mock.add(handlers::provide(circular));
        }
        let store = Arc::new(vec![vec![at(mocks[0].url())], vec![at(mocks[1].url())]]);
        let without = distributed
            .without_endpoint(
                &placement,
                &store,
                &[],
                &distributed.startup,
                &Reach::new(&store),
            )
            .await;
        assert_eq!(without.moved, None);
    }
}
