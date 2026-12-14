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
//! What stays the operator's contract: that store shard `i` is the cluster's
//! `shard_num = i + 1`. HTTP replica URLs do not map reliably onto the
//! cluster's native `host:port` entries (proxies, DNS aliases, the 8123/9000
//! port split), so a hostname cross-check only warns.

use crate::http::{Classed, StartupBound, StartupFailure};
use crate::placement::{self, ExprError, Form, KeyArg, MAX_ARGS, Placement, SUPPORTED_FORMS};
use crate::schema::typeparse::{self, ChType};
use crate::schema::{RowSchema, SHOWN_TYPE, SchemaCheck, SchemaError, Wire};
use crate::writer::ClickHouseEndpoint;
use serde::Deserialize;
use spate_core::error::{REPLY_TEXT_MAX_CHARS, cut_to};

/// The `distributed:` block could not be resolved. It is the source of the
/// [`ConnectError`](spate_core::error::ConnectError) that
/// [`connect`](crate::ClickHouseSinkBuilder::connect) returns: a `Mismatch`
/// is refused, and a `Fetch` is refused or unavailable by the failure behind
/// it.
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
        /// The endpoint URL queried.
        url: String,
        /// The client's error, held with its text cut to 512 characters, or
        /// the `startup_timeout` bound when it passes or its timing thread
        /// does not start. Its type can change when Spate updates its
        /// ClickHouse client.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The server's answer cannot be followed: the table, cluster, sharding
    /// expression or a key column is one the router does not reproduce, or
    /// the account cannot read what the block needs. The text starts at the
    /// block's place in the config.
    #[error("{0}")]
    Mismatch(String),
}

/// One replica row of `system.clusters`, crate-private.
#[derive(Clone, Debug, clickhouse::Row, Deserialize)]
pub(crate) struct ClusterReplicaRow {
    pub(crate) shard_num: u32,
    pub(crate) shard_weight: u32,
    pub(crate) host_name: String,
}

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
    /// The bound on each query, `startup_timeout`.
    pub(crate) startup: StartupBound,
    /// The sink's `database`, for an unqualified table.
    pub(crate) database: Option<String>,
    /// The `Distributed` table, optionally `db.table`-qualified.
    pub(crate) table: String,
    /// The sink's own `table`, optionally `db.table`-qualified.
    pub(crate) sink_table: String,
    /// The store's shard count.
    pub(crate) shards: usize,
    /// Configured replica URL hostnames per shard, for the advisory
    /// cross-check.
    pub(crate) replica_hosts: Vec<Vec<String>>,
}

/// `(database, bare table)` of a name that may be `db.table`-qualified.
fn split_target<'a>(table: &'a str, database: Option<&'a str>) -> (Option<&'a str>, &'a str) {
    match table.split_once('.') {
        Some((db, tbl)) => (Some(db), tbl),
        None => (database, table),
    }
}

impl Distributed {
    fn target(&self) -> (Option<&str>, &str) {
        split_target(&self.table, self.database.as_deref())
    }

    fn display_table(&self) -> String {
        match self.target() {
            (Some(db), tbl) => format!("`{db}`.`{tbl}`"),
            (None, tbl) => format!("`{tbl}`"),
        }
    }

    fn mismatch(&self, detail: String) -> Classed<DistributedError> {
        DistributedError::Mismatch(format!("{}: {detail}", self.at)).into()
    }

    fn fetch(&self, what: &'static str, source: StartupFailure) -> DistributedError {
        DistributedError::Fetch {
            at: self.at.clone(),
            what,
            url: self.endpoint.display_url().to_string(),
            source,
        }
    }

    /// Read the table's placement. Query order is fixed at table engine,
    /// macros, cluster topology, then columns, and the mock tests depend on
    /// it. `local` is the sink table's schema as `connect` read it.
    pub(crate) async fn resolve(
        &self,
        local: &RowSchema,
    ) -> Result<Placement, Classed<DistributedError>> {
        let args = self.engine_args().await?;
        let cluster = self.expand_macros(&unquote(&args[0])).await?;
        let weights = self.weights(&cluster).await?;

        let text = &args[3];
        let expr = placement::parse_expr(text).map_err(|e| match e {
            ExprError::Unsupported => self.mismatch(format!(
                "{} is sharded by `{}`, which the router cannot reproduce; supported: \
                 {SUPPORTED_FORMS}",
                self.display_table(),
                cut_to(text, REPLY_TEXT_MAX_CHARS)
            )),
            ExprError::TooManyArgs(n) => self.mismatch(format!(
                "{} is sharded by a call with {n} arguments; the router reads at most \
                 {MAX_ARGS}",
                self.display_table()
            )),
        })?;
        let args = if expr.form == Form::Rand {
            Vec::new()
        } else {
            self.key_args(expr.form, &expr.args, local).await?
        };
        Ok(Placement {
            table: self.display_table(),
            form: expr.form,
            args,
            weights,
        })
    }

    /// The `Distributed` engine's arguments, at least four, with the local
    /// table checked against the sink's.
    async fn engine_args(&self) -> Result<Vec<String>, Classed<DistributedError>> {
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
        let engines = self
            .startup
            .request(query.fetch_all::<TableEngineRow>())
            .await
            .map_err(|failed| failed.map(|source| self.fetch("table engine", source)))?;
        let Some(row) = engines.first() else {
            return Err(self.mismatch(format!(
                "table {} not found (or not visible to this user) on {}",
                self.display_table(),
                self.endpoint.display_url()
            )));
        };
        if row.engine != "Distributed" {
            return Err(self.mismatch(format!(
                "table {} exists but its engine is {}, not Distributed",
                self.display_table(),
                cut_to(&row.engine, REPLY_TEXT_MAX_CHARS)
            )));
        }
        // From 26.11, ClickHouse lists the row to any grant on the table but
        // blanks `engine_full` without `SHOW COLUMNS`.
        if row.engine_full.is_empty() {
            return Err(self.mismatch(format!(
                "table {} is visible but its definition is not: grant SHOW COLUMNS \
                 on it to this user on {}",
                self.display_table(),
                self.endpoint.display_url()
            )));
        }
        let Some(args) = engine_args(&row.engine_full) else {
            return Err(self.mismatch(format!(
                "could not parse the Distributed engine arguments of {}; raw \
                 engine_full: {}",
                self.display_table(),
                cut_to(&row.engine_full, REPLY_TEXT_MAX_CHARS)
            )));
        };
        if args.len() < 4 {
            return Err(self.mismatch(format!(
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
            return Err(self.mismatch(format!(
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
            return Err(self.mismatch(format!(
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
    async fn expand_macros(&self, cluster: &str) -> Result<String, Classed<DistributedError>> {
        let groups = macro_groups(cluster).ok_or_else(|| {
            self.mismatch(format!(
                "the cluster argument of {} has an unclosed `{{` or an empty macro name: {}",
                self.display_table(),
                cut_to(cluster, SHOWN_TYPE)
            ))
        })?;
        if groups.len() > MAX_MACROS {
            return Err(self.mismatch(format!(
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
            let value = self.startup.request(query).await.map_err(|failed| {
                let reason = failed.error.to_string();
                match crate::error::exception_code(&reason) {
                    Some(NO_ELEMENTS_IN_CONFIG) => self.mismatch(format!(
                        "the cluster argument of {} names the macro `{}`, which {} does \
                         not define",
                        self.display_table(),
                        cut_to(name, SHOWN_TYPE),
                        self.endpoint.display_url()
                    )),
                    Some(ACCESS_DENIED) => failed.map(|source| DistributedError::Fetch {
                        at: self.at.clone(),
                        what: "a cluster macro (grant SELECT ON system.macros to this user)",
                        url: self.endpoint.display_url().to_string(),
                        source,
                    }),
                    _ => failed.map(|source| self.fetch("a cluster macro", source)),
                }
            })?;
            expanded.push_str(&cluster[last..start]);
            expanded.push_str(&value);
            last = end;
        }
        expanded.push_str(&cluster[last..]);
        Ok(expanded)
    }

    /// Each shard's weight in `shard_num` order, checked against the store.
    async fn weights(&self, cluster: &str) -> Result<Vec<u32>, Classed<DistributedError>> {
        let topology = self
            .endpoint
            .client()
            .query(
                "SELECT shard_num, shard_weight, host_name FROM system.clusters \
                 WHERE cluster = ? ORDER BY shard_num, replica_num",
            )
            .bind(cluster)
            .fetch_all::<ClusterReplicaRow>();
        let replicas = self
            .startup
            .request(topology)
            .await
            .map_err(|failed| failed.map(|source| self.fetch("cluster topology", source)))?;
        let shown_cluster = cut_to(cluster, SHOWN_TYPE);
        if replicas.is_empty() {
            return Err(self.mismatch(format!(
                "cluster `{shown_cluster}` of {} not found in system.clusters on {}",
                self.display_table(),
                self.endpoint.display_url()
            )));
        }

        // Collapse replica rows to per-shard weights; shard_num is 1-based
        // and consecutive in cluster-config order.
        let mut weights: Vec<u32> = Vec::new();
        for row in &replicas {
            let idx = row.shard_num as usize;
            if idx == 0 || idx > replicas.len() {
                return Err(self.mismatch(format!(
                    "cluster `{shown_cluster}` reports an unexpected shard_num {} — cannot \
                     map shards positionally",
                    row.shard_num
                )));
            }
            if idx == weights.len() + 1 {
                weights.push(row.shard_weight);
            } else if idx <= weights.len() {
                // Another replica of an already-seen shard.
                if weights[idx - 1] != row.shard_weight {
                    return Err(self.mismatch(format!(
                        "cluster `{shown_cluster}` shard_num {} reports inconsistent weights",
                        row.shard_num
                    )));
                }
            } else {
                return Err(self.mismatch(format!(
                    "cluster `{shown_cluster}` shard numbering is not consecutive at \
                     shard_num {}",
                    row.shard_num
                )));
            }
        }

        if weights.len() != self.shards {
            return Err(self.mismatch(format!(
                "the store has {} shard(s) but cluster `{shown_cluster}` has {}",
                self.shards,
                weights.len()
            )));
        }
        // ClickHouse refuses to insert through a cluster whose weights are all
        // zero, and the total is the router's divisor.
        if weights.iter().all(|&w| w == 0) {
            return Err(self.mismatch(format!(
                "every shard of cluster `{shown_cluster}` has weight 0, so no shard \
                 takes rows"
            )));
        }

        // Advisory only: exact-hostname hits under the wrong shard_num
        // suggest cross-wiring.
        for (i, hosts) in self.replica_hosts.iter().enumerate() {
            for host in hosts {
                let expected_num = (i + 1) as u32;
                let under_expected = replicas
                    .iter()
                    .any(|r| r.shard_num == expected_num && r.host_name == *host);
                let elsewhere: Vec<u32> = replicas
                    .iter()
                    .filter(|r| r.host_name == *host && r.shard_num != expected_num)
                    .map(|r| r.shard_num)
                    .collect();
                if !under_expected && !elsewhere.is_empty() {
                    tracing::warn!(
                        host,
                        config_shard = i,
                        cluster_shard_nums = ?elsewhere,
                        "{}: store shard {i} replica host appears under a different cluster \
                         shard_num — the store's shards: list may not be in remote_servers \
                         order",
                        self.at,
                    );
                }
            }
        }
        Ok(weights)
    }

    /// Each argument's column, typed from the `Distributed` table and checked
    /// against the sink table's own column.
    async fn key_args(
        &self,
        form: Form,
        names: &[String],
        local: &RowSchema,
    ) -> Result<Vec<KeyArg>, Classed<DistributedError>> {
        let (db, table) = self.target();
        let check = SchemaCheck {
            wire: local.wire,
            database: db.map(str::to_string),
            table: table.to_string(),
            columns: &[],
        };
        let columns = crate::schema::fetch_columns(&self.endpoint, &check, &self.startup)
            .await
            .map_err(|failed| {
                failed.map(|e| match e {
                    SchemaError::Fetch { source, .. } => self.fetch("table columns", source),
                    other => DistributedError::Mismatch(format!("{}: {other}", self.at)),
                })
            })?;
        if columns.is_empty() {
            return Err(self.mismatch(format!(
                "the columns of {} not found (or not visible to this user) on {}",
                self.display_table(),
                self.endpoint.display_url()
            )));
        }
        names
            .iter()
            .map(|name| {
                let shown = cut_to(name, SHOWN_TYPE);
                let Some(column) = columns.iter().find(|c| c.name == *name) else {
                    return Err(self.mismatch(format!(
                        "sharding column `{shown}` is not a column of {}",
                        self.display_table()
                    )));
                };
                let raw = column.type_.as_str();
                let ty = match local.columns.iter().find(|(n, ..)| n == name) {
                    // Compared as text before any parse: the local type
                    // already passed the bounds check.
                    Some((_, ty, local_raw)) if local_raw == raw => ty.clone(),
                    Some((.., local_raw)) => {
                        return Err(self.mismatch(format!(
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
                            return Err(self.mismatch(format!(
                                "sharding column `{shown}` of {} {why}",
                                self.display_table()
                            )));
                        }
                        typeparse::parse(raw)
                    }
                };
                key_arg(form, name, raw, &ty, local.wire).map_err(|why| {
                    self.mismatch(format!(
                        "sharding column `{shown}` is {}; {why}",
                        cut_to(raw, SHOWN_TYPE)
                    ))
                })
            })
            .collect()
    }
}

/// `getMacro` with an unknown name.
const NO_ELEMENTS_IN_CONFIG: u32 = 139;
/// A grant the account lacks.
const ACCESS_DENIED: u32 = 497;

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
            replica_hosts: vec![vec!["127.0.0.1".into()]],
        };
        let local = RowSchema {
            wire: Wire::RowBinary,
            table: "t".into(),
            columns: Vec::new(),
        };
        let Classed { class, error: err } = distributed.resolve(&local).await.unwrap_err();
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
}
