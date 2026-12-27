//! Startup schema validation: fetch the target table's columns from every
//! replica, fail fast (with a readable diff) when the row type's declared
//! columns cannot work, and hand the encoders a parsed, struct-ordered schema
//! for their row check and their wire header.
//!
//! Two moments, two checks:
//!
//! - **Startup** (`validate`): [`ClickHouseRow::COLUMNS`](crate::ClickHouseRow::COLUMNS)
//!   against `system.columns` on every replica of every shard, catching
//!   missing columns, non-insertable (MATERIALIZED/ALIAS) columns, and
//!   inter-replica drift.
//!   Declaration order differing from *table* order is not an error: the
//!   `INSERT` column list maps by name.
//! - **As values appear** ([`RowCheck`], driven by both encoders): the row
//!   struct's recorded field names, order and type classes against the
//!   declared columns, and a nested struct's field names against its named
//!   `Tuple`. The type check covers a wire wrapper's scale against the
//!   column's declared parameters (`DateTime64Millis` into `DateTime64(6)`,
//!   or `Decimal64<4>` into `Decimal(18, 2)`, fail here). This still needs
//!   real records: `COLUMNS` is names and order alone, and a shape needs a
//!   value to record. The first record settles most of it, and what is inside
//!   a `None` or an empty `Vec` waits for the first record that holds one. It
//!   also still catches a hand-written `ClickHouseRowFamily` impl (see
//!   [`crate::ClickHouseRowFamily`]) or a hand-written `Serialize` whose
//!   emission order disagrees with the columns it declared.
//!
//! The server never sees the struct's types, only the table's, so the type
//! check has no server-side counterpart: a `Decimal64<2>` field against a
//! `Decimal(9, 2)` column is caught here or not at all.

pub(crate) mod probe;
pub(crate) mod typeparse;

use crate::http::{Classed, StartupBound};
use crate::native::leaf::{put_leb128, put_string};
use crate::writer::ClickHouseEndpoint;
use bytes::{Bytes, BytesMut};
pub(crate) use probe::Wire;
use probe::{FieldShape, Misfit, ProbeError, Shape, compatible};
use serde::{Deserialize, Serialize};
use spate_core::error::{SinkError, capped_list, cut_to};
use spate_core::sink::REPLICAS_AT_ONCE;
use spate_core::task::try_at_once;
use std::fmt::Write as _;
use std::future::Future;
use std::sync::Arc;
use typeparse::ChType;

/// A check against the replicas failed at sink startup. It is the source of
/// the [`ConnectError`](spate_core::error::ConnectError) that
/// [`connect`](crate::ClickHouseSinkBuilder::connect) returns: a `Fetch` or
/// `Settings` failure is refused or unavailable by the failure behind it, and
/// a `Mismatch` or `Columns` is refused.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SchemaError {
    /// A replica's schema could not be fetched. The sink writes to every
    /// replica, so one that cannot answer at startup is a degraded
    /// deployment; the message keeps "could not fetch" and "mismatch"
    /// distinguishable at a glance.
    #[error(
        "sink.clickhouse: could not fetch schema for {table} from {url}{}",
        crate::http::hint_suffix(source)
    )]
    Fetch {
        /// The (possibly database-qualified) table.
        table: String,
        /// The replica URL.
        url: String,
        /// The client's error, held with its text cut to 512 characters, or
        /// the `startup_timeout` bound when it passes or its timing thread
        /// does not start. Its type can change when Spate updates its
        /// ClickHouse client.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The configuration does not match the live table (pre-formatted
    /// multi-line diff).
    #[error("{0}")]
    Mismatch(String),
    /// A replica answered the `SELECT 1` that carries `deduplicate_insert` and
    /// the `settings` passthrough with an error, or gave no answer within
    /// `startup_timeout`. The usual cause is a setting it refuses, by name
    /// or by value, or a constraint pinning `deduplicate_insert`.
    #[error(
        "sink.clickhouse: replica {url} failed the settings check{}",
        crate::http::hint_suffix(source)
    )]
    Settings {
        /// The replica URL, redacted.
        url: String,
        /// The client's error, such as the server's answer, held with its
        /// text cut to 512 characters, or the `startup_timeout` bound when it
        /// passes or its timing thread does not start. Its type can change when Spate updates its ClickHouse
        /// client.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The declared column list cannot produce an `INSERT`. Reachable only
    /// from a hand-written [`ClickHouseRowFamily`](crate::ClickHouseRowFamily)
    /// impl; the derive rejects the same problems at compile time.
    #[error("{0}")]
    Columns(String),
}

/// The validated, struct-ordered expected schema, produced by
/// [`connect`](crate::ClickHouseSinkBuilder::connect). The encoders' row check
/// and the writer's wire header read it.
#[derive(Debug)]
pub(crate) struct RowSchema {
    /// Which encoder's rules the row check applies.
    pub(crate) wire: Wire,
    pub(crate) table: String,
    /// `(column name, parsed type, raw type string)` in **struct** order.
    pub(crate) columns: Vec<(String, ChType, String)>,
}

impl RowSchema {
    /// A schema of `(name, type)` pairs in row order, for a test or a bench
    /// with no table.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn from_columns(wire: Wire, table: &str, specs: &[(&str, &str)]) -> RowSchema {
        RowSchema {
            wire,
            table: table.into(),
            columns: specs
                .iter()
                .map(|(n, t)| ((*n).to_string(), typeparse::parse(t), (*t).to_string()))
                .collect(),
        }
    }

    /// A schema with no columns, for the bench-only unchecked encoder.
    #[cfg(feature = "testing")]
    pub(crate) fn empty() -> RowSchema {
        RowSchema {
            wire: Wire::RowBinary,
            table: "<unchecked>".into(),
            columns: Vec::new(),
        }
    }

    /// The `RowBinaryWithNamesAndTypes` header: a column count, then every
    /// name, then every type, each length-prefixed.
    ///
    /// The type text is `system.columns`' own, sent back verbatim, so the
    /// server compares its table against a string it produced.
    pub(crate) fn header(&self) -> Bytes {
        let mut buf = BytesMut::new();
        put_leb128(&mut buf, self.columns.len() as u64);
        for (name, ..) in &self.columns {
            put_string(&mut buf, name.as_bytes());
        }
        for (.., raw) in &self.columns {
            put_string(&mut buf, raw.as_bytes());
        }
        buf.freeze()
    }
}

/// What [`crate::ClickHouseSinkBuilder::connect`] captures for a
/// schema fetch.
#[derive(Clone, Debug)]
pub(crate) struct SchemaCheck {
    pub(crate) wire: Wire,
    pub(crate) database: Option<String>,
    pub(crate) table: String,
    pub(crate) columns: &'static [&'static str],
}

/// One row of `system.columns`, crate-private.
// `pub` for the `testing` re-export. The `schema` module is private, so
// without that feature nothing outside the crate can name this.
#[cfg_attr(not(feature = "testing"), allow(unreachable_pub))]
#[derive(Clone, Debug, PartialEq, Eq, clickhouse::Row, Deserialize, Serialize)]
pub struct ColumnRow {
    /// The column name.
    pub name: String,
    /// The declared ClickHouse type, verbatim.
    #[serde(rename = "type")]
    pub type_: String,
    /// `DEFAULT`, `MATERIALIZED`, `ALIAS`, or empty.
    pub default_kind: String,
}

/// `(database, bare table)` of a name that may be `db.table`-qualified. A
/// `db.table` qualification wins over the config's `database` field,
/// mirroring how the INSERT resolves.
pub(crate) fn split_target<'a>(
    table: &'a str,
    database: Option<&'a str>,
) -> (Option<&'a str>, &'a str) {
    match table.split_once('.') {
        Some((db, tbl)) => (Some(db), tbl),
        None => (database, table),
    }
}

/// The table as an error message names it, backtick-quoted.
pub(crate) fn display_target((db, tbl): (Option<&str>, &str)) -> String {
    match db {
        Some(db) => format!("`{db}`.`{tbl}`"),
        None => format!("`{tbl}`"),
    }
}

impl SchemaCheck {
    fn target(&self) -> (Option<&str>, &str) {
        split_target(&self.table, self.database.as_deref())
    }

    fn display_table(&self) -> String {
        display_target(self.target())
    }
}

/// Fetch one replica's view of the table. The request borrows nothing, so it
/// can run as a task of its own.
pub(crate) fn fetch_columns(
    endpoint: &ClickHouseEndpoint,
    check: &SchemaCheck,
    startup: &StartupBound,
) -> impl Future<Output = Result<Vec<ColumnRow>, Classed<SchemaError>>> + Send + 'static {
    let (db, table) = check.target();
    let query = match db {
        Some(db) => endpoint
            .client()
            .query(
                "SELECT name, type, default_kind FROM system.columns \
                 WHERE database = ? AND table = ? ORDER BY position",
            )
            .bind(db)
            .bind(table),
        None => endpoint
            .client()
            .query(
                "SELECT name, type, default_kind FROM system.columns \
                 WHERE database = currentDatabase() AND table = ? ORDER BY position",
            )
            .bind(table),
    };
    let request = query.fetch_all::<ColumnRow>();
    let (table, url, startup) = (
        check.display_table(),
        endpoint.display_url().to_string(),
        startup.clone(),
    );
    async move {
        startup
            .request(request)
            .await
            .map_err(|failed| failed.map(|source| SchemaError::Fetch { table, url, source }))
    }
}

/// The refusal for a replica at `url` that lists no columns of the table.
fn not_found(check: &SchemaCheck, url: &str) -> Classed<SchemaError> {
    SchemaError::Mismatch(format!(
        "sink.clickhouse: table {} not found (or not visible to this user) on replica {url}",
        check.display_table(),
    ))
    .into()
}

/// The refusal for a replica at `url` whose columns `cols` differ from
/// `reference`, which the replica at `ref_url` lists. Each list starts at the
/// first column that differs, so the cap on a list never hides the difference.
/// When that column reads the same in both, because each part is cut to
/// [`SHOWN_TYPE`] characters, the text says where the difference is.
fn disagreement(
    check: &SchemaCheck,
    (ref_url, reference): (&str, &[ColumnRow]),
    (url, cols): (&str, &[ColumnRow]),
) -> SchemaError {
    let same = reference
        .iter()
        .zip(cols)
        .take_while(|(a, b)| a == b)
        .count();
    let rest = |cols: &[ColumnRow]| match &cols[same..] {
        [] => "no more columns".to_owned(),
        rest => table_column_list(rest),
    };
    let first = |cols: &[ColumnRow]| table_column_list(cols[same..].first());
    let hidden = if first(reference) == first(cols) {
        format!(", which differs past the {SHOWN_TYPE} characters shown")
    } else {
        String::new()
    };
    SchemaError::Mismatch(format!(
        "sink.clickhouse: replicas disagree on the schema of {} from column {}{hidden}:\n  \
         {ref_url}: {}\n  {url}: {}",
        check.display_table(),
        same + 1,
        rest(reference),
        rest(cols),
    ))
}

fn table_column_list<'a>(
    cols: impl IntoIterator<Item = &'a ColumnRow, IntoIter: ExactSizeIterator>,
) -> String {
    column_list(
        cols.into_iter()
            .map(|c| (c.name.as_str(), c.type_.as_str(), c.default_kind.as_str())),
    )
}

/// `(name, type, default kind)` columns as a message lists them: at most
/// [`MAX_SHOWN_COLUMNS`], then a count of the rest. Each part is cut to
/// [`SHOWN_TYPE`] characters, and an empty default kind is left out.
pub(crate) fn column_list<'a>(
    cols: impl ExactSizeIterator<Item = (&'a str, &'a str, &'a str)>,
) -> String {
    let shown = cols.map(|(name, ty, default_kind)| {
        let name = cut_to(name, SHOWN_TYPE);
        let ty = cut_to(ty, SHOWN_TYPE);
        if default_kind.is_empty() {
            format!("{name} {ty}")
        } else {
            format!("{name} {ty} {}", cut_to(default_kind, SHOWN_TYPE))
        }
    });
    capped_list(shown, MAX_SHOWN_COLUMNS)
}

/// The most columns one list in a message names.
const MAX_SHOWN_COLUMNS: usize = 64;

/// The characters of a column's name, type or default kind from
/// `system.columns` that a message shows before it cuts the value with `…`.
/// The server sets no limit on their length.
pub(crate) const SHOWN_TYPE: usize = 256;

/// If a declared column's type is an `AggregateFunction(...)`, return an
/// actionable error explaining the correct ingestion path.
///
/// The sink cannot write aggregate *states* directly: their wire form is the
/// opaque, unframed, version-dependent internal serialization, and
/// reproducing it client-side would couple us to one ClickHouse serialization
/// version. A sink pointed straight at such a column is therefore a
/// misconfiguration. The supported pattern is to INSERT raw rows into an
/// `ENGINE = Null` landing table and let a `MATERIALIZED VIEW` build the
/// states into the target.
///
/// Matched on the exact constructor name so `SimpleAggregateFunction(...)`,
/// which stores the raw value and *is* directly insertable, is not flagged.
fn aggregate_function_remedy(col: &str, type_: &str) -> Option<String> {
    let ctor = type_.split_once('(').map(|(name, _)| name.trim())?;
    if ctor != "AggregateFunction" {
        return None;
    }
    Some(format!(
        "declared column `{col}` has type `{}`: the sink cannot write \
         aggregate states directly (their wire format is opaque and \
         version-dependent). Insert raw rows into an `ENGINE = Null` landing \
         table and let a `MATERIALIZED VIEW` compute the states \
         (minState/maxState/sumMapState/...) into this table. Client-side \
         aggregate-state serialization is not supported.",
        cut_to(type_, SHOWN_TYPE)
    ))
}

/// Startup validation against every replica of every shard.
///
/// The first replica in store order is read alone, as the reference. The
/// others are read up to [`REPLICAS_AT_ONCE`] at a time, and each compares
/// its columns with the reference as it answers, so only a list that differs
/// is kept. The first failed request ends the reading, and with none, the
/// first replica in store order that differs is refused.
///
/// # Panics
///
/// When called outside a tokio runtime, since each replica's read runs as a
/// task.
pub(crate) async fn validate(
    check: &SchemaCheck,
    endpoints: &[Vec<ClickHouseEndpoint>],
    startup: &StartupBound,
) -> Result<Arc<RowSchema>, Classed<SchemaError>> {
    // Every replica must agree: shard-local tables drift independently,
    // and a broken replica should surface now, not at its first rotated
    // write.
    let mut replicas = endpoints.iter().flatten();
    let first = replicas
        .next()
        .expect("config validation guarantees at least one replica");
    let ref_url = first.display_url().to_string();
    let reference = Arc::new(fetch_columns(first, check, startup).await?);
    if reference.is_empty() {
        return Err(not_found(check, &ref_url));
    }
    let differing = try_at_once(
        "spate-clickhouse-schema",
        REPLICAS_AT_ONCE,
        replicas,
        |endpoint| {
            let request = fetch_columns(endpoint, check, startup);
            let (reference, url) = (Arc::clone(&reference), endpoint.display_url().to_string());
            async move {
                let cols = request.await?;
                Ok::<_, Classed<SchemaError>>((cols != *reference).then_some((url, cols)))
            }
        },
    )
    .await?;
    if let Some((url, cols)) = differing.into_iter().flatten().next() {
        if cols.is_empty() {
            return Err(not_found(check, &url));
        }
        return Err(disagreement(check, (&ref_url, &reference), (&url, &cols)).into());
    }
    let table_cols: &[ColumnRow] = &reference;

    let mut findings = Vec::new();
    for &col in check.columns {
        match table_cols.iter().find(|c| c.name == col) {
            None => findings.push(format!(
                "declared column `{col}` does not exist in the table"
            )),
            Some(c) if c.default_kind == "MATERIALIZED" || c.default_kind == "ALIAS" => {
                findings.push(format!(
                    "declared column `{col}` is {} and cannot be inserted into",
                    c.default_kind
                ));
            }
            Some(c) => {
                // The bound comes first: the parse and the Native layout
                // recurse once per nesting level of a type the server sent.
                if let Some(why) = typeparse::out_of_bounds(&c.type_) {
                    findings.push(format!("declared column `{col}` {why}"));
                } else if let Some(msg) = aggregate_function_remedy(col, &c.type_) {
                    findings.push(msg);
                } else if check.wire == Wire::Native
                    && !crate::native::lays_out(&typeparse::parse(&c.type_))
                {
                    findings.push(format!(
                        "declared column `{col}` has type `{}`, which the Native format \
                         does not support",
                        cut_to(&c.type_, SHOWN_TYPE)
                    ));
                }
            }
        }
    }
    let undeclared: Vec<&ColumnRow> = table_cols
        .iter()
        .filter(|c| !check.columns.contains(&c.name.as_str()) && c.default_kind.is_empty())
        .collect();
    if !undeclared.is_empty() {
        tracing::warn!(
            table = %check.display_table(),
            columns = %table_column_list(undeclared),
            "table columns are not in the declared insert columns and have no DEFAULT; \
             the server will fill type-default values"
        );
    }

    if !findings.is_empty() {
        let mut msg = format!(
            "sink.clickhouse: schema validation failed for {} (replica {ref_url}):\n",
            check.display_table()
        );
        for f in &findings {
            let _ = writeln!(msg, "  - {f}");
        }
        let _ = writeln!(
            msg,
            "  table columns:      {}",
            table_column_list(table_cols)
        );
        let _ = write!(msg, "  declared columns:   {}", check.columns.join(", "));
        return Err(SchemaError::Mismatch(msg).into());
    }

    let columns = check
        .columns
        .iter()
        .map(|&name| {
            let c = table_cols
                .iter()
                .find(|c| c.name == name)
                .expect("checked above");
            (
                name.to_string(),
                typeparse::parse(&c.type_),
                c.type_.clone(),
            )
        })
        .collect();
    Ok(Arc::new(RowSchema {
        wire: check.wire,
        table: check.display_table(),
        columns,
    }))
}

/// One encoder's check of its rows against the table.
///
/// It holds the shape recorded so far and compares it each time a record adds
/// to it, so each part of a column is compared on the first record that holds
/// a value for it. Once every part is seen, [`check`](Self::check) is one
/// branch.
#[derive(Debug)]
pub(crate) struct RowCheck {
    /// [`Shape::Unknown`] until a record is recorded whole.
    row: Shape,
    /// Nothing is left to compare.
    done: bool,
    /// The recorded row does not match, so every record is refused.
    refused: bool,
}

impl RowCheck {
    /// A check that has seen no record, or one that never runs when `enabled`
    /// is false.
    pub(crate) fn new(enabled: bool) -> RowCheck {
        RowCheck {
            row: Shape::Unknown,
            done: !enabled,
            refused: false,
        }
    }

    /// Compare what `row` is the first to show, before it is encoded.
    ///
    /// # Errors
    ///
    /// `Fatal` when the row does not match `schema`. Also `Fatal`, under
    /// [`Wire::RowBinary`], when the first record is no struct or newtype
    /// around one, or holds a type the format cannot write. The Native encoder
    /// takes tuple rows and refuses what it cannot write itself, so there the
    /// check stops instead.
    ///
    /// An error of the row's own `Serialize` is not returned: encoding the
    /// same record meets it again and classes it.
    #[inline]
    pub(crate) fn check<T: Serialize + ?Sized>(
        &mut self,
        schema: &RowSchema,
        row: &T,
    ) -> Result<(), SinkError> {
        if self.done {
            return Ok(());
        }
        self.see(schema, row)
    }

    #[inline(never)]
    fn see<T: Serialize + ?Sized>(&mut self, schema: &RowSchema, row: &T) -> Result<(), SinkError> {
        let first = matches!(self.row, Shape::Unknown);
        let (added, result) = probe::record(&mut self.row, row);
        if first && let Err(e) = result {
            // Compare nothing of a first record that failed, even one that
            // failed after its last field. The next record is then the first.
            self.row = Shape::Unknown;
            return match e {
                ProbeError::Custom(_) => Ok(()),
                e => self.unreadable(schema, &e),
            };
        }
        // A newtype around a row is the row, whatever its name.
        let mut seen = &mut self.row;
        while let Shape::Newtype(_, inner) = seen {
            seen = inner;
        }
        // A later record that failed is still compared for what it added.
        let fields = match seen {
            Shape::Struct(fields) => fields,
            other => {
                let e = ProbeError::NotAStruct(probe::kind_name(other));
                return self.unreadable(schema, &e);
            }
        };
        if !added && !self.refused {
            return Ok(());
        }
        self.refused = true;
        check_row(schema, fields)?;
        self.refused = false;
        let types = schema.columns.iter().map(|(_, ty, _)| ty);
        self.done = !probe::mark_open_fields(fields, types);
        Ok(())
    }

    /// The outcome of a first record with no field shapes to compare.
    fn unreadable(&mut self, schema: &RowSchema, e: &ProbeError) -> Result<(), SinkError> {
        self.row = Shape::Unknown;
        match schema.wire {
            Wire::RowBinary => Err(SinkError::fatal(format!(
                "schema validation could not probe the row struct: {e}"
            ))),
            Wire::Native => {
                self.done = true;
                Ok(())
            }
        }
    }
}

/// Field names and order against the declared columns, plus class-based type
/// compatibility per position. A nested struct's field names are held to its
/// named `Tuple` column the same way. A mismatch fails `Fatal`, with the
/// pre-formatted diff as its reason.
///
/// This is not made redundant by `ClickHouseRow::COLUMNS` being a compile-time
/// const: it compares that declared list against what the struct's `Serialize`
/// impl *actually* emits, which is a real, independent check for a
/// hand-written `Serialize` whose field order disagrees with declaration
/// order, a hand-written `ClickHouseRowFamily` impl (see
/// [`crate::ClickHouseRowFamily`]), or a nested struct, which no column list
/// describes.
pub(crate) fn check_row(schema: &RowSchema, fields: &[FieldShape]) -> Result<(), SinkError> {
    let mut findings = Vec::new();
    if fields.len() != schema.columns.len() {
        findings.push(format!(
            "row struct serialized {} field(s) but {} column(s) are declared",
            fields.len(),
            schema.columns.len()
        ));
    }
    for (i, (field, (col, ty, ty_str))) in fields.iter().zip(&schema.columns).enumerate() {
        if field.name != col {
            findings.push(format!(
                "position {i}: struct field `{}` vs declared column `{col}`",
                field.name
            ));
            continue;
        }
        match compatible(&field.shape, ty, schema.wire) {
            Ok(()) => {}
            Err(Misfit::Type) => findings.push(format!(
                "position {i}: struct field `{}` ({}) is not compatible with `{col}` {}",
                field.name,
                shape_desc(&field.shape),
                cut_to(ty_str, SHOWN_TYPE),
            )),
            Err(Misfit::Name {
                field: nested,
                element,
            }) => findings.push(format!(
                "position {i}: nested struct field `{nested}` vs Tuple element `{}` in \
                 column `{col}`",
                shown_name(&element),
            )),
        }
    }
    if findings.is_empty() {
        return Ok(());
    }
    let mut msg = format!(
        "row struct does not match declared columns for {}:\n",
        schema.table
    );
    for f in &findings {
        let _ = writeln!(msg, "  - {f}");
    }
    let _ = writeln!(
        msg,
        "  struct fields (declaration order): {}",
        fields.iter().map(|f| f.name).collect::<Vec<_>>().join(", ")
    );
    let _ = write!(
        msg,
        "  declared columns:                  {}",
        schema
            .columns
            .iter()
            .map(|(name, ..)| name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    );
    Err(SinkError::fatal(msg))
}

/// A `Tuple` element's name for a message: control characters escaped, then
/// cut to [`SHOWN_TYPE`] characters.
fn shown_name(name: &str) -> String {
    let mut shown = String::with_capacity(name.len());
    for c in name.chars() {
        if c.is_control() {
            shown.extend(c.escape_default());
        } else {
            shown.push(c);
        }
    }
    cut_to(&shown, SHOWN_TYPE)
}

fn shape_desc(shape: &Shape) -> String {
    match shape {
        Shape::Bool => "bool".into(),
        Shape::I8 => "i8".into(),
        Shape::I16 => "i16".into(),
        Shape::I32 => "i32".into(),
        Shape::I64 => "i64".into(),
        Shape::I128 => "i128".into(),
        Shape::U8 => "u8".into(),
        Shape::U16 => "u16".into(),
        Shape::U32 => "u32".into(),
        Shape::U64 => "u64".into(),
        Shape::U128 => "u128".into(),
        Shape::F32 => "f32".into(),
        Shape::F64 => "f64".into(),
        Shape::Str => "String".into(),
        Shape::Bytes => "bytes".into(),
        Shape::Option(inner) => format!("Option<{}>", shape_desc(inner)),
        Shape::Seq(inner) => format!("Vec<{}>", shape_desc(inner)),
        Shape::Map(k, v) => format!("Map<{}, {}>", shape_desc(k), shape_desc(v)),
        Shape::Tuple(elems) => format!(
            "({})",
            elems
                .iter()
                .map(|e| shape_desc(&e.shape))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Shape::Struct(fields) => format!(
            "struct {{ {} }}",
            fields
                .iter()
                .map(|f| f.name.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Shape::Newtype(name, _) => (*name).to_string(),
        Shape::Variant => "enum variant".into(),
        Shape::Unknown => "_".into(),
    }
}

#[cfg(test)]
mod check_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use probe::probe_row;
    use serde::Serialize;
    use spate_core::error::ErrorClass;

    fn schema(cols: &[(&str, &str)]) -> RowSchema {
        RowSchema::from_columns(Wire::RowBinary, "`orders`", cols)
    }

    #[derive(Serialize)]
    struct Row {
        id: u64,
        amount: i64,
        name: String,
    }

    fn fields() -> Vec<FieldShape> {
        probe_row(&Row {
            id: 1,
            amount: 2,
            name: "x".into(),
        })
        .unwrap()
    }

    #[test]
    fn matching_struct_passes() {
        let s = schema(&[("id", "UInt64"), ("amount", "Int64"), ("name", "String")]);
        assert!(check_row(&s, &fields()).is_ok());
    }

    /// The reason `check_row` fails `s` with, after asserting it is
    /// `Fatal`.
    fn mismatch(s: &RowSchema) -> String {
        let err = check_row(s, &fields()).unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        err.reason().to_owned()
    }

    #[test]
    fn field_order_mismatch_is_reported_per_position() {
        let s = schema(&[("id", "UInt64"), ("name", "String"), ("amount", "Int64")]);
        let err = mismatch(&s);
        assert!(err.contains("position 1: struct field `amount` vs declared column `name`"));
        assert!(err.contains("position 2: struct field `name` vs declared column `amount`"));
        assert!(err.contains("struct fields (declaration order): id, amount, name"));
        assert!(err.contains("declared columns:                  id, name, amount"));
    }

    #[test]
    fn a_type_mismatch_is_reported_per_position() {
        let s = schema(&[
            ("id", "UInt64"),
            ("amount", "DateTime"), // i64 field is not a u32 DateTime
            ("name", "String"),
        ]);
        let err = mismatch(&s);
        assert!(
            err.contains("struct field `amount` (i64) is not compatible with `amount` DateTime"),
            "{err}"
        );
    }

    /// Pins that a type mismatch quotes the column's type cut to
    /// [`SHOWN_TYPE`] characters, since the server sent it.
    #[test]
    fn a_type_mismatch_quotes_a_long_type_cut() {
        // An i64 field is not a DateTime, whatever its zone.
        let long = format!("DateTime('{}')", "T".repeat(400));
        let s = schema(&[("id", "UInt64"), ("amount", &long), ("name", "String")]);
        let err = mismatch(&s);
        assert!(
            err.contains(&format!(
                "is not compatible with `amount` {}\n",
                cut_to(&long, SHOWN_TYPE)
            )),
            "{err}"
        );
    }

    /// Pins the column list a refusal prints: each name, type and default
    /// kind is cut to [`SHOWN_TYPE`] characters, counted as characters, and a
    /// value of exactly that length is whole.
    #[test]
    fn the_column_list_cuts_each_value_past_the_bound() {
        let exact = "N".repeat(SHOWN_TYPE);
        let wide = "é".repeat(SHOWN_TYPE + 1);
        let (name, ty, kind) = ("M".repeat(400), "T".repeat(400), "K".repeat(400));
        let row = |name: &str, type_: &str, default_kind: &str| ColumnRow {
            name: name.to_owned(),
            type_: type_.to_owned(),
            default_kind: default_kind.to_owned(),
        };
        let cols = [
            row(&exact, "UInt64", ""),
            row(&wide, "UInt64", ""),
            row(&name, &ty, &kind),
        ];
        let cut = |v: &str| cut_to(v, SHOWN_TYPE);
        assert_eq!(
            table_column_list(&cols),
            format!(
                "{exact} UInt64, {} UInt64, {} {} {}",
                cut(&wide),
                cut(&name),
                cut(&ty),
                cut(&kind)
            )
        );
        assert_eq!(cut(&wide), format!("{}…", "é".repeat(SHOWN_TYPE)));
    }

    /// [`validate_replicas`] for a store of one replica.
    fn validate_against(
        columns: &'static [&'static str],
        rows: Vec<ColumnRow>,
    ) -> (Result<(), String>, Vec<String>) {
        let ([_], outcome, lines) = validate_replicas(columns, [rows]);
        (outcome, lines)
    }

    /// Runs `validate` for `columns` against one shard of mock replicas that
    /// answer `system.columns` with `rows` in order. Returns their URLs, the
    /// outcome and the WARN lines it logged.
    fn validate_replicas<const N: usize>(
        columns: &'static [&'static str],
        rows: [Vec<ColumnRow>; N],
    ) -> ([String; N], Result<(), String>, Vec<String>) {
        use clickhouse::test::{Mock, handlers};
        let io = crate::test_startup::runtime();
        let _in = io.enter();
        let mocks = rows.map(|rows| {
            let mock = Mock::new();
            mock.add(handlers::provide(rows));
            mock
        });
        let urls = mocks.each_ref().map(|mock| mock.url().to_owned());
        let shard = urls
            .iter()
            .map(|url| {
                let client = clickhouse::Client::default().with_url(url);
                ClickHouseEndpoint::new(client, url.clone())
            })
            .collect();
        let check = SchemaCheck {
            wire: Wire::RowBinary,
            database: None,
            table: "t".into(),
            columns,
        };
        let mut outcome = None;
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            let validated = io.block_on(validate(&check, &[shard], &StartupBound::new(None)));
            outcome = Some(validated.map(drop).map_err(|e| e.error.to_string()));
        });
        (urls, outcome.expect("validate ran"), lines)
    }

    /// The columns the one WARN line in `lines` lists, its last field.
    fn warned_columns(lines: &[String]) -> &str {
        let [line] = lines else {
            panic!("one line: {lines:#?}");
        };
        line.split_once(" columns=").expect(line).1
    }

    /// `n` columns named `c1` up, each a `UInt64`.
    fn numbered(n: usize) -> Vec<ColumnRow> {
        (1..=n)
            .map(|i| column(&format!("c{i}"), "UInt64"))
            .collect()
    }

    /// Columns `from` to `to` of [`numbered`] as a message lists them.
    fn listed(from: usize, to: usize) -> String {
        let shown: Vec<String> = (from..=to).map(|i| format!("c{i} UInt64")).collect();
        shown.join(", ")
    }

    fn column(name: &str, type_: &str) -> ColumnRow {
        ColumnRow {
            name: name.to_owned(),
            type_: type_.to_owned(),
            default_kind: String::new(),
        }
    }

    /// The refusal lists a table of [`MAX_SHOWN_COLUMNS`] columns whole, and
    /// a longer one up to that many and a count of the rest.
    #[test]
    fn the_refusal_lists_at_most_the_shown_columns() {
        for (columns, list) in [
            (64, listed(1, 64)),
            (65, format!("{} and 1 more", listed(1, 64))),
            (2000, format!("{} and 1936 more", listed(1, 64))),
        ] {
            let (outcome, _) = validate_against(&["absent"], numbered(columns));
            let msg = outcome.unwrap_err();
            assert!(
                msg.contains(&format!("  table columns:      {list}\n")),
                "{columns} columns: {msg}"
            );
        }
    }

    /// Replicas that differ are listed from the first column that differs,
    /// each up to [`MAX_SHOWN_COLUMNS`] columns.
    #[test]
    fn a_disagreement_is_listed_from_the_first_difference() {
        let mut drifted = numbered(300);
        drifted[199].type_ = "UInt32".into();
        let ([a, b], outcome, _) = validate_replicas(&["c1"], [numbered(300), drifted]);
        assert_eq!(
            outcome.unwrap_err(),
            format!(
                "sink.clickhouse: replicas disagree on the schema of `t` from column 200:\n  \
                 {a}: {} and 37 more\n  \
                 {b}: c200 UInt32, {} and 37 more",
                listed(200, 263),
                listed(201, 263)
            )
        );
    }

    /// A replica whose columns end where the other's go on says so, whichever
    /// of the two it is.
    #[test]
    fn a_disagreement_names_the_replica_with_no_more_columns() {
        for (counts, lists) in [
            ([2, 3], ["no more columns", "c3 UInt64"]),
            ([3, 2], ["c3 UInt64", "no more columns"]),
        ] {
            let ([a, b], outcome, _) = validate_replicas(&["c1"], counts.map(numbered));
            assert_eq!(
                outcome.unwrap_err(),
                format!(
                    "sink.clickhouse: replicas disagree on the schema of `t` from column 3:\n  \
                     {a}: {}\n  {b}: {}",
                    lists[0], lists[1]
                )
            );
        }
    }

    /// A first difference that the cut on a value hides is named in words,
    /// since both replicas' lists read the same.
    #[test]
    fn a_disagreement_past_the_cut_says_so() {
        let long = "T".repeat(SHOWN_TYPE);
        let cols = |end: &str| vec![column("id", "UInt64"), column("v", &format!("{long}{end}"))];
        let ([a, b], outcome, _) = validate_replicas(&["id"], [cols("a"), cols("b")]);
        assert_eq!(
            outcome.unwrap_err(),
            format!(
                "sink.clickhouse: replicas disagree on the schema of `t` from column 2, which \
                 differs past the 256 characters shown:\n  {a}: v {long}…\n  {b}: v {long}…"
            )
        );
    }

    /// The columns the row does not declare share one warning, which lists
    /// up to [`MAX_SHOWN_COLUMNS`]. A declared column and one with a `DEFAULT`
    /// are not among them.
    #[test]
    fn the_undeclared_columns_share_one_warning() {
        let mut cols = numbered(68);
        cols[1].default_kind = "DEFAULT".into();
        let (outcome, lines) = validate_against(&["c1"], cols);
        outcome.unwrap();
        assert_eq!(
            warned_columns(&lines),
            format!("{} and 2 more", listed(3, 66))
        );
    }

    /// A table whose every other column has a `DEFAULT` logs no warning.
    #[test]
    fn columns_with_a_default_are_not_warned_about() {
        let mut cols = numbered(2);
        cols[1].default_kind = "DEFAULT".into();
        let (outcome, lines) = validate_against(&["c1"], cols);
        outcome.unwrap();
        assert!(lines.is_empty(), "{lines:?}");
    }

    /// Pins the warning for a table column the row does not declare: its
    /// name and type are cut to [`SHOWN_TYPE`] characters, since the server
    /// sent them.
    #[test]
    fn the_undeclared_column_warning_cuts_a_long_name_and_type() {
        let (name, ty) = ("N".repeat(400), "T".repeat(400));
        let (outcome, lines) =
            validate_against(&["id"], vec![column("id", "UInt64"), column(&name, &ty)]);
        outcome.unwrap();
        assert_eq!(
            warned_columns(&lines),
            format!("{} {}", cut_to(&name, SHOWN_TYPE), cut_to(&ty, SHOWN_TYPE))
        );
    }

    /// Pins that the checks compare a column's whole name: a declared name
    /// past [`SHOWN_TYPE`] characters that the table has passes, with no
    /// finding and no warning.
    #[test]
    fn a_long_declared_name_the_table_has_passes() {
        let name: &'static str = Box::leak("N".repeat(400).into_boxed_str());
        let columns: &'static [&'static str] = Box::leak(vec![name].into_boxed_slice());
        let (outcome, lines) = validate_against(columns, vec![column(name, "UInt64")]);
        outcome.unwrap();
        assert!(lines.is_empty(), "{lines:?}");
    }

    /// The header names each column and its type, in struct order, each
    /// length-prefixed behind one count.
    #[test]
    fn the_header_names_every_column_then_every_type() {
        let s = schema(&[("id", "UInt64"), ("name", "String")]);
        assert_eq!(
            s.header().as_ref(),
            b"\x02\x02id\x04name\x06UInt64\x06String".as_slice(),
        );
    }

    /// The count finding gives both counts and guesses at no cause: a skipped
    /// field, a hand-written list and a different row type all raise it.
    #[test]
    fn field_count_mismatch_gives_both_counts() {
        let s = schema(&[("id", "UInt64")]);
        let err = mismatch(&s);
        assert!(
            err.lines()
                .any(|l| l == "  - row struct serialized 3 field(s) but 1 column(s) are declared"),
            "{err}"
        );
    }

    #[test]
    fn aggregate_function_columns_are_flagged_with_the_null_mv_remedy() {
        for ty in [
            "AggregateFunction(min, DateTime)",
            "AggregateFunction(max, DateTime)",
            "AggregateFunction(sumMap, Map(String, UInt64))",
        ] {
            let msg = aggregate_function_remedy("agg", ty)
                .unwrap_or_else(|| panic!("`{ty}` should be flagged"));
            assert!(msg.contains(ty), "{msg}");
            assert!(msg.contains("Null"), "{msg}");
            assert!(msg.contains("MATERIALIZED VIEW"), "{msg}");
        }
    }

    /// The flagged type is shown cut to [`SHOWN_TYPE`] characters, since the
    /// server sent it.
    #[test]
    fn a_long_aggregate_function_type_is_shown_cut() {
        let ty = format!("AggregateFunction(sum, {})", "X".repeat(400));
        let msg = aggregate_function_remedy("agg", &ty).expect("flagged");
        assert!(msg.contains("X…`"), "{msg}");
        assert!(!msg.contains(&"X".repeat(SHOWN_TYPE)), "{msg}");
    }

    #[test]
    fn directly_insertable_types_are_not_flagged() {
        for ty in [
            // SimpleAggregateFunction stores the raw value, so it is
            // insertable.
            "SimpleAggregateFunction(sum, UInt64)",
            "SimpleAggregateFunction(sumMap, Map(String, UInt64))",
            "UInt64",
            "Map(String, UInt64)",
            "DateTime",
        ] {
            assert_eq!(aggregate_function_remedy("c", ty), None, "{ty}");
        }
    }

    /// A schema fetch from a replica whose certificate does not verify names
    /// the rejection.
    ///
    /// Regression for #627.
    #[tokio::test]
    async fn an_unverified_certificate_names_its_cause_at_startup() {
        use crate::test_tls::{TestCa, endpoint_trusting, serve};
        let (server, other) = (TestCa::new("server"), TestCa::new("other"));
        let url = serve(&server, None).await;
        let check = SchemaCheck {
            wire: Wire::RowBinary,
            database: None,
            table: "t".into(),
            columns: &["id"],
        };
        let Classed { class, error: err } = validate(
            &check,
            &[vec![endpoint_trusting(&other, &url)]],
            &StartupBound::new(None),
        )
        .await
        .unwrap_err();
        assert_eq!(class, spate_core::error::ErrorClass::Fatal, "{err:?}");
        assert!(matches!(err, SchemaError::Fetch { .. }), "{err:?}");
        assert!(
            err.to_string()
                .ends_with("; add the issuing CA to the system trust store or `tls.root_ca`"),
            "{err}"
        );
        let shown = spate_core::error::chain(&err);
        assert_eq!(shown.matches("UnknownIssuer").count(), 1, "{shown}");
    }

    /// A TLS 1.3 replica that refuses the client after the handshake fails
    /// startup `Fatal` and names the alert, on every fresh connection.
    ///
    /// The alert can close the connection before its first request is
    /// written. Only another worker thread can do that in time, so the
    /// runtime has several, and each attempt starts a new connection pool.
    /// Without the guard in `http::client` as few as one attempt in 1,000
    /// loses the alert, and each attempt holds a local port for the TCP
    /// `TIME_WAIT`.
    ///
    /// Regression for #834.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_refused_client_certificate_fails_startup_with_its_alert() {
        use crate::test_tls::{TestCa, endpoint_trusting, serve};
        let server = TestCa::new("server");
        let url = serve(&server, Some(&TestCa::new("clients"))).await;
        let check = SchemaCheck {
            wire: Wire::RowBinary,
            database: None,
            table: "t".into(),
            columns: &["id"],
        };
        const ATTEMPTS: usize = 2000;
        let mut lost = Vec::new();
        let attempts = async {
            for _ in 0..ATTEMPTS {
                let Classed { class, error: err } = validate(
                    &check,
                    &[vec![endpoint_trusting(&server, &url)]],
                    &StartupBound::new(None),
                )
                .await
                .unwrap_err();
                let shown = spate_core::error::chain(&err);
                if class != spate_core::error::ErrorClass::Fatal
                    || !shown.contains("CertificateRequired")
                {
                    lost.push(format!("{class:?}: {shown}"));
                }
            }
        };
        tokio::time::timeout(spate_test::HANG, attempts)
            .await
            .expect("every attempt is refused within `HANG`");
        assert!(
            lost.is_empty(),
            "{} of {ATTEMPTS}, first: {}",
            lost.len(),
            lost[0]
        );
    }
}
