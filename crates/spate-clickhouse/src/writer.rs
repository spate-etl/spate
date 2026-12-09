//! The I/O half of the sink: writing sealed batches to replica endpoints.

use crate::codec::BlockMethod;
use crate::error::{CANNOT_DECOMPRESS, classify_client_error, exception_code};
use bytes::Bytes;
use spate_core::config::{Denylist, redact};
use spate_core::error::{ClientError, ErrorClass, SinkError};
use spate_core::sink::{SealedBatch, ShardWriter};
use std::borrow::Cow;
use std::fmt;
use std::time::Duration;

/// One connected ClickHouse replica. Wraps a `clickhouse::Client` (its own
/// hyper connection pool). The crate type stays private so its 0.x
/// breaking releases never become ours.
pub struct ClickHouseEndpoint {
    client: clickhouse::Client,
    url: String,
}

impl ClickHouseEndpoint {
    pub(crate) fn new(client: clickhouse::Client, url: String) -> Self {
        ClickHouseEndpoint { client, url }
    }

    /// The replica URL this endpoint writes to.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// [`url`](Self::url) with its userinfo, query and fragment redacted, for
    /// error text and metric labels.
    pub(crate) fn display_url(&self) -> impl fmt::Display + '_ {
        redact::url(&self.url)
    }

    /// Crate-internal access for schema validation queries; the client
    /// type stays out of the public API.
    pub(crate) fn client(&self) -> &clickhouse::Client {
        &self.client
    }
}

impl fmt::Debug for ClickHouseEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseEndpoint")
            .field("url", &redact::url(&self.url))
            .finish_non_exhaustive()
    }
}

/// Decides insert deduplication from ClickHouse 26.2, over
/// `insert_deduplicate`. [`ClickHouseWriter::check_settings`] carries it as
/// well, so a replica that refuses [`DEDUPLICATE_INSERT_ON`] fails the build.
const DEDUPLICATE_INSERT: &str = "deduplicate_insert";
const DEDUPLICATE_INSERT_ON: &str = "enable";
const INSERT_DEDUPLICATE: &str = "insert_deduplicate";
const WAIT_END_OF_QUERY: &str = "wait_end_of_query";
const INSERT_DEDUPLICATION_TOKEN: &str = "insert_deduplication_token";
const NAMES_USE_HEADER: &str = "input_format_with_names_use_header";
const TYPES_USE_HEADER: &str = "input_format_with_types_use_header";
const DECOMPRESS: &str = "decompress";
const DATABASE: &str = "database";

/// The request parameters the sink puts on an insert, each with the reason
/// the `settings` passthrough may not name it. [`owned_settings`] sets all but
/// `database`, and [`RESERVED`] refuses them all.
const OWNED: [(&str, &str); 8] = [
    (
        INSERT_DEDUPLICATION_TOKEN,
        "minted per sealed batch, so a retried batch carries the same token and is deduplicated",
    ),
    (
        DEDUPLICATE_INSERT,
        "forced to `enable`, so the server deduplicates a retried batch by its token whatever \
         the server or profile default",
    ),
    (
        INSERT_DEDUPLICATE,
        "forced to `1`; `deduplicate_insert` decides deduplication and the sink holds it at \
         `enable`",
    ),
    (
        WAIT_END_OF_QUERY,
        "forced to `1`: the server answers once the insert and its materialized views are done, \
         and the checkpoint commits behind that answer",
    ),
    // The header settings default on. Setting them per insert keeps a server
    // or profile default from turning the header check off silently.
    (
        NAMES_USE_HEADER,
        "forced to `1`: with it off the server ignores the insert header and maps the rows by \
         position",
    ),
    (
        TYPES_USE_HEADER,
        "forced to `1`: it is what compares the header's types against the table's",
    ),
    (
        DECOMPRESS,
        "set to `1` on every compressed insert: the sink sends blocks it compressed itself, and \
         the server decodes them only with it on",
    ),
    (
        DATABASE,
        "owned by the typed `database` field: the startup checks read the table in that \
         database, and inserts go to the table they checked",
    ),
];

/// The request parameters the sink sets, refused in `settings` by exact
/// spelling. ClickHouse has no alias of any of these names and fails a
/// request that spells one otherwise as an unknown setting, so another
/// spelling carries nothing past the server.
pub(crate) const RESERVED: Denylist<'static> = Denylist::new(&OWNED);

/// The login parameters, refused in `settings` in any case. ClickHouse reads
/// a `user` or `password` URL parameter as a login whatever its case, so a
/// value under another spelling reaches the login check before the request
/// fails. The store's `username` and `password` are the sink's one login.
pub(crate) const LOGIN: Denylist<'static> = Denylist::new(&[
    ("user", "owned by the store's `username` field"),
    ("password", "owned by the store's `password` field"),
])
.normalized_by(ascii_lowercase, "login parameter");

fn ascii_lowercase(key: &str) -> Cow<'_, str> {
    Cow::Owned(key.to_ascii_lowercase())
}

/// The names [`RESERVED`] refuses, each from [`OWNED`].
#[cfg(any(test, feature = "testing"))]
pub(crate) fn reserved_names() -> impl Iterator<Item = &'static str> {
    OWNED.into_iter().map(|(name, _)| name)
}

/// The settings the sink sets on an insert, each from [`OWNED`].
/// `decompress` goes only on a compressed insert. The user's `settings` are
/// applied after these, so [`RESERVED`] alone keeps a user value from
/// replacing one.
pub(crate) fn owned_settings(
    token: &str,
    coded: bool,
) -> impl Iterator<Item = (&'static str, String)> {
    OWNED.into_iter().filter_map(move |(name, _)| match name {
        INSERT_DEDUPLICATION_TOKEN => Some((name, token.to_owned())),
        DEDUPLICATE_INSERT => Some((name, DEDUPLICATE_INSERT_ON.to_owned())),
        DECOMPRESS => coded.then(|| (name, "1".to_owned())),
        // The client sends the typed `database` ahead of these.
        DATABASE => None,
        _ => Some((name, "1".to_owned())),
    })
}

/// Writes sealed batches: one `INSERT ... FORMAT <fmt>` per batch (the
/// format, RowBinaryWithNamesAndTypes or Native, is baked into `insert_sql`),
/// carrying the batch's deduplication token so retries, including retries on
/// other replicas, are idempotent within the server's dedup window. The
/// transport is format-agnostic: frames concatenate to the request body
/// (RowBinary rows behind their header, or a stream of Native blocks).
/// `write_batch` returning `Ok` is the durable-ack point (the server confirmed
/// the insert, materialized views included, thanks to `wait_end_of_query=1`).
///
/// Under `compression: lz4` or `zstd`, each frame must already be one
/// compressed block, made on the pipeline thread by the sink's frame codec
/// ([`ClickHouseSink::frame_codec`](crate::ClickHouseSink::frame_codec)). The
/// writer sends the blocks as they are, with `decompress=1`, and compresses
/// nothing itself. A frame that is not a block of the configured method fails
/// the write `Fatal` before any request is made. Under `none`, frames are sent
/// as the encoder wrote them.
#[derive(Clone)]
pub struct ClickHouseWriter {
    insert_sql: String,
    /// The RowBinary header, coded as one block when `coded` is set.
    header: Option<Bytes>,
    /// The block method every frame carries, or `None` under
    /// `compression: none`.
    coded: Option<BlockMethod>,
    settings: Vec<(String, String)>,
    send_timeout: Option<Duration>,
    end_timeout: Option<Duration>,
}

// Hand-written: a `settings` value can be a credential, such as a `password`
// parameter or a schema registry URL with userinfo. The destructure lists
// every field so a new one cannot reach `Debug` unredacted.
impl fmt::Debug for ClickHouseWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ClickHouseWriter {
            insert_sql,
            header,
            coded,
            settings,
            send_timeout,
            end_timeout,
        } = self;
        f.debug_struct("ClickHouseWriter")
            .field("insert_sql", insert_sql)
            .field("header", header)
            .field("coded", coded)
            .field("settings", &redact::map(settings.iter().map(|(k, _)| k)))
            .field("send_timeout", send_timeout)
            .field("end_timeout", end_timeout)
            .finish()
    }
}

impl ClickHouseWriter {
    pub(crate) fn new(
        insert_sql: String,
        header: Option<Bytes>,
        coded: Option<BlockMethod>,
        settings: Vec<(String, String)>,
        send_timeout: Option<Duration>,
        end_timeout: Option<Duration>,
    ) -> Self {
        ClickHouseWriter {
            insert_sql,
            header,
            coded,
            settings,
            send_timeout,
            end_timeout,
        }
    }

    /// The exact `INSERT` statement this writer issues.
    #[must_use]
    pub fn insert_sql(&self) -> &str {
        &self.insert_sql
    }

    /// Sends `SELECT 1` with `deduplicate_insert` and the `settings`
    /// passthrough, so `endpoint` refuses a setting it would refuse on every
    /// insert.
    ///
    /// The answer is not read, since a setting such as `offset` can leave
    /// `SELECT 1` with no row.
    pub(crate) async fn check_settings(
        &self,
        endpoint: &ClickHouseEndpoint,
    ) -> Result<(), clickhouse::error::Error> {
        let mut query = endpoint
            .client
            .query("SELECT 1")
            .with_setting(DEDUPLICATE_INSERT, DEDUPLICATE_INSERT_ON);
        for (name, value) in &self.settings {
            query = query.with_setting(name.clone(), value.clone());
        }
        query.execute().await
    }
}

impl ShardWriter for ClickHouseWriter {
    type Endpoint = ClickHouseEndpoint;

    async fn write_batch(
        &self,
        endpoint: &ClickHouseEndpoint,
        batch: &SealedBatch,
    ) -> Result<(), SinkError> {
        if let Some(method) = self.coded {
            check_frames(method, batch)?;
        }
        let coded = self.coded.is_some();
        let mut insert = endpoint
            .client
            .insert_formatted_with(self.insert_sql.clone())
            .with_timeouts(self.send_timeout, self.end_timeout);
        for (name, value) in owned_settings(&batch.dedup_token, coded) {
            insert = insert.with_setting(name, value);
        }
        for (name, value) in &self.settings {
            insert = insert.with_setting(name.clone(), value.clone());
        }
        let error = |err| insert_error(err, coded);
        // Once per request body, ahead of the rows, so a retry re-sends
        // identical bytes under an identical token.
        if let Some(header) = &self.header {
            insert.send(header.clone()).await.map_err(error)?;
        }
        for frame in &batch.frames {
            // `Bytes` clones are refcounted views, not copies.
            insert.send(frame.clone()).await.map_err(error)?;
        }
        insert.end().await.map_err(error)
    }

    async fn probe(&self, endpoint: &ClickHouseEndpoint) -> Result<(), SinkError> {
        endpoint
            .client
            .query("SELECT 1")
            .fetch_one::<u8>()
            .await
            .map(drop)
            .map_err(|err| client_error("probing the replica", err))
    }
}

/// Fails `Fatal` unless every frame of `batch` is one block of `method`.
///
/// The sink's frame codec makes these blocks at seal. A frame that skipped it
/// would reach the server as a body it cannot decode, and every retry would
/// send the same bytes again.
fn check_frames(method: BlockMethod, batch: &SealedBatch) -> Result<(), SinkError> {
    for (i, frame) in batch.frames.iter().enumerate() {
        method.check(frame).map_err(|why| {
            SinkError::fatal(format!(
                "frame {i} of the batch is not a compressed block ({why}); a compressing \
                 sink's frames must be coded by its frame codec: attach it with \
                 `ShardQueues::with_frame_codec`, or code frames with \
                 `ClickHouseSink::frame_codec` before calling `write_batch` directly"
            ))
        })?;
    }
    Ok(())
}

/// Classifies an insert's error as [`client_error`] does, except that 271 is
/// `Retryable` when the body is not `coded`.
///
/// An uncoded body carries no compressed block, so its 271 comes from data the
/// server reads itself, and another replica can take the insert.
fn insert_error(err: clickhouse::error::Error, coded: bool) -> SinkError {
    let stored_block = !coded
        && matches!(
            &err,
            clickhouse::error::Error::BadResponse(reason)
                if exception_code(reason) == Some(CANNOT_DECOMPRESS)
        );
    let classified = client_error("inserting a batch", err);
    if stored_block {
        classified.with_class(ErrorClass::Retryable)
    } else {
        classified
    }
}

/// Map an insert's client error onto the framework's retryable/fatal
/// taxonomy, by [`classify_client_error`] with `Retryable` for a variant it does not name.
/// The reason is `doing` and any trust hint. The source is `err` in a
/// [`ClientError`], which cuts the server's reply.
///
/// An insert retries an unanticipated error: the retry is idempotent under
/// dedup tokens and shows in the breaker metrics if it persists.
fn client_error(doing: &str, err: clickhouse::error::Error) -> SinkError {
    let reason = spate_core::error::with_hint(doing.to_owned(), crate::http::tls_hint(&err));
    SinkError::from_class(classify_client_error(&err, ErrorClass::Retryable), reason)
        .with_source(ClientError::new(err))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_tls::{TestCa, endpoint_trusting, failed_query, serve};
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::TcpListener;

    /// The client already sends the typed `database`, and a second one later
    /// in the URL would replace it.
    #[test]
    fn an_insert_leaves_the_database_to_the_client() {
        for coded in [false, true] {
            assert!(owned_settings("token", coded).all(|(name, _)| name != DATABASE));
        }
    }

    /// The refused names cover every setting an insert carries, and the
    /// `database` the client sends.
    #[test]
    fn reserved_names_cover_the_insert_settings_and_the_database() {
        let names: Vec<_> = reserved_names().collect();
        for (name, _) in owned_settings("t", true) {
            assert!(names.contains(&name), "{name}: {names:?}");
        }
        assert!(names.contains(&DATABASE), "{names:?}");
    }

    /// Every insert, coded or not, holds `deduplicate_insert` at `enable`.
    #[test]
    fn every_insert_enables_deduplicate_insert() {
        for coded in [false, true] {
            let settings: Vec<_> = owned_settings("t", coded).collect();
            assert!(
                settings.contains(&("deduplicate_insert", "enable".to_owned())),
                "coded {coded}: {settings:?}"
            );
        }
    }

    #[test]
    fn classification_matches_the_documented_taxonomy() {
        let fatal = client_error(
            "doing",
            clickhouse::error::Error::BadResponse(
                "Code: 60. DB::Exception: Table default.orders does not exist".into(),
            ),
        );
        assert_eq!(fatal.class(), ErrorClass::Fatal, "{fatal}");

        let retryable = client_error(
            "doing",
            clickhouse::error::Error::BadResponse(
                "Code: 252. DB::Exception: Too many parts".into(),
            ),
        );
        assert_eq!(retryable.class(), ErrorClass::Retryable, "{retryable}");

        let timeout = client_error("doing", clickhouse::error::Error::TimedOut);
        assert_eq!(timeout.class(), ErrorClass::Retryable, "{timeout}");

        let schema = client_error(
            "doing",
            clickhouse::error::Error::SchemaMismatch("boom".into()),
        );
        assert_eq!(schema.class(), ErrorClass::Fatal, "{schema}");
    }

    /// The client's error is the source, printed once after the reason, which
    /// says what the sink was doing.
    #[test]
    fn a_client_error_is_the_source_and_prints_once() {
        let err = insert_error(
            clickhouse::error::Error::BadResponse("Code: 60. DB::Exception: no table".into()),
            false,
        );
        assert_eq!(err.reason(), "inserting a batch");
        assert!(
            spate_core::error::find_source::<ClientError>(&err)
                .is_some_and(|client| client.inner().is::<clickhouse::error::Error>()),
            "{err}"
        );
        assert_eq!(
            spate_core::error::chain(&err),
            "sink error (Fatal): inserting a batch: bad response: Code: 60. DB::Exception: no table"
        );
    }

    /// An insert retries a client error `classify_client_error` does not name, such as the
    /// `Custom` error the client returns for a cancelled request task.
    #[test]
    fn an_insert_retries_an_unnamed_client_error() {
        let err = client_error(
            "doing",
            clickhouse::error::Error::Custom("task cancelled".into()),
        );
        assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    }

    /// A body over a server size limit answers 128 or 131, which classify
    /// `Fatal` whether or not the body is coded: a retry resends the same body.
    #[test]
    fn too_large_answers_are_fatal() {
        let reasons = [
            "Code: 128. DB::Exception: Suspiciously many columns in Native format: 2147483648: While executing WaitForAsyncInsert. (TOO_LARGE_ARRAY_SIZE) (version 26.8.36.3 (official build))",
            "Code: 131. DB::Exception: Too large string size: While executing WaitForAsyncInsert. (TOO_LARGE_STRING_SIZE) (version 26.8.36.3 (official build))",
        ];
        for reason in reasons {
            for coded in [false, true] {
                let err = insert_error(clickhouse::error::Error::BadResponse(reason.into()), coded);
                assert_eq!(err.class(), ErrorClass::Fatal, "coded {coded}: {err:?}");
            }
        }
    }

    /// A setting the server does not know classifies `Fatal`: every retry
    /// carries the same settings.
    #[test]
    fn an_unknown_setting_is_fatal() {
        let reason = "Code: 115. DB::Exception: Setting insert_qourum is neither a builtin setting nor started with the prefix 'SQL_' registered for user-defined settings: Maybe you meant ['insert_quorum']. (UNKNOWN_SETTING) (version 26.8.36.3 (official build))";
        let err = insert_error(clickhouse::error::Error::BadResponse(reason.into()), true);
        assert_eq!(err.class(), ErrorClass::Fatal, "{err:?}");
    }

    /// Both codec directions classify `Fatal`.
    ///
    /// Regression for #566.
    #[test]
    fn codec_errors_classify_fatal() {
        let compression = client_error(
            "doing",
            clickhouse::error::Error::Compression("zstd: out of memory".into()),
        );
        assert_eq!(compression.class(), ErrorClass::Fatal, "{compression}");

        let decompression = client_error(
            "doing",
            clickhouse::error::Error::Decompression("incorrect magic number".into()),
        );
        assert_eq!(decompression.class(), ErrorClass::Fatal, "{decompression}");
    }

    /// A server that cannot decode a coded insert's blocks answers 271, which
    /// classifies `Fatal`: a retry would resend the same blocks.
    #[test]
    fn server_decode_failures_are_fatal() {
        for reason in [
            "Code: 271. DB::Exception: Checksum doesn't match: corrupted data.",
            "Code: 271. DB::Exception: Cannot decompress: LZ4 decompression failed.",
        ] {
            let err = insert_error(clickhouse::error::Error::BadResponse(reason.into()), true);
            assert_eq!(err.class(), ErrorClass::Fatal, "{reason}: {err:?}");
        }
    }

    /// A type name in the body that does not parse answers 62, and one that
    /// names no type answers 50. Both classify `Fatal`: a retry resends the
    /// same name.
    #[test]
    fn a_type_name_the_server_cannot_use_is_fatal() {
        for reason in [
            "Code: 62. DB::Exception: Empty query: While executing WaitForAsyncInsert. (SYNTAX_ERROR) (version 26.8.36.3 (official build))",
            "Code: 50. DB::Exception: Unknown data type family: ZZ: While executing WaitForAsyncInsert. (UNKNOWN_TYPE) (version 26.8.36.3 (official build))",
        ] {
            for coded in [false, true] {
                let err = insert_error(clickhouse::error::Error::BadResponse(reason.into()), coded);
                assert_eq!(err.class(), ErrorClass::Fatal, "coded={coded}: {reason}");
            }
        }
    }

    /// A checksum failure in data the server reads itself, here a materialized
    /// view reading a corrupted part, answers 40 and classifies `Retryable`, so
    /// the next attempt can reach a healthy replica. A stored block that passes
    /// its checksum and fails to decode answers 271 instead.
    #[test]
    fn a_server_side_checksum_failure_is_retryable() {
        let reason = "Code: 40. DB::Exception: Checksum doesn't match: corrupted data. Reference: 2338a6e26c614fec6feb62deae67c37e. Actual: 71bfc9638d4ed97f67949d6eba179620. Size of compressed block: 32780: While reading or decompressing /var/lib/clickhouse/store/c50/c5066d20-e7a6-4ee3-83d5-a200e66893db/all_1_1_0/data.bin (position: 32796, typename: DB::AsynchronousReadBufferFromFileWithDescriptorsCache, compressed data header: <uninitialized>): (while reading column k): (while reading from part /var/lib/clickhouse/store/c50/c5066d20-e7a6-4ee3-83d5-a200e66893db/all_1_1_0/ in table default.dim (c5066d20-e7a6-4ee3-83d5-a200e66893db) located on disk default of type local, from mark 0 with max_rows_to_read = 65536): While reading part all_1_1_0: While executing MergeTreeSelect(pool: ReadPoolInOrder, algorithm: InOrder): while pushing to view default.mv: While executing WaitForAsyncInsert. (CHECKSUM_DOESNT_MATCH) (version 26.8.17.4 (official build))";
        let err = client_error(
            "doing",
            clickhouse::error::Error::BadResponse(reason.into()),
        );
        assert_eq!(err.class(), ErrorClass::Retryable, "{err:?}");
    }

    /// A stored block that passes its checksum and fails to decode, here read
    /// by a materialized view, answers an insert 271. It classifies
    /// `Retryable` for an uncoded insert and `Fatal` for a coded one.
    #[test]
    fn a_server_side_decode_failure_is_fatal_only_when_coded() {
        let reason = "Code: 271. DB::Exception: Cannot decompress LZ4-encoded data: While reading or decompressing /var/lib/clickhouse/store/a16/a1609cef-2585-4c66-be6e-1707b7b286c6/all_1_1_0/k.bin (position: 32796, typename: DB::AsynchronousReadBufferFromFileWithDescriptorsCache, compressed data header: <uninitialized>): (while reading column k): (while reading from part /var/lib/clickhouse/store/a16/a1609cef-2585-4c66-be6e-1707b7b286c6/all_1_1_0/ in table default.dim (a1609cef-2585-4c66-be6e-1707b7b286c6) located on disk default of type local, from mark 0 with max_rows_to_read = 49152): While reading part all_1_1_0: While executing MergeTreeSelect(pool: ReadPoolInOrder, algorithm: InOrder): while pushing to view default.mv: While executing WaitForAsyncInsert. (CANNOT_DECOMPRESS) (version 26.8.17.4 (official build))";
        for (coded, expected) in [(false, ErrorClass::Retryable), (true, ErrorClass::Fatal)] {
            let err = insert_error(clickhouse::error::Error::BadResponse(reason.into()), coded);
            assert_eq!(err.class(), expected, "coded: {coded}, {err:?}");
        }
    }

    /// A replica whose certificate does not verify fails both a header-led
    /// insert and a probe `Fatal`, with the rejection and its remedy in the
    /// reason.
    ///
    /// Regression for #627.
    #[tokio::test]
    async fn an_unverified_certificate_classifies_fatal_with_its_cause() {
        let (server, other) = (TestCa::new("server"), TestCa::new("other"));
        let url = serve(&server, None).await;
        let endpoint = endpoint_trusting(&other, &url);
        let writer = ClickHouseWriter::new(
            "INSERT INTO t FORMAT RowBinaryWithNamesAndTypes".into(),
            Some(Bytes::from_static(b"header")),
            None,
            Vec::new(),
            None,
            None,
        );
        let batch = SealedBatch {
            frames: vec![Bytes::from_static(b"rows")],
            rows: 1,
            bytes: 4,
            dedup_token: "t".into(),
        };
        let write = writer.write_batch(&endpoint, &batch).await.unwrap_err();
        let probe = writer.probe(&endpoint).await.unwrap_err();
        for (err, doing) in [(write, "inserting a batch"), (probe, "probing the replica")] {
            let reason = err.reason();
            assert_eq!(err.class(), ErrorClass::Fatal, "{reason}");
            assert_eq!(
                reason,
                format!("{doing}; add the issuing CA to the system trust store or `tls.root_ca`")
            );
            assert!(
                spate_core::error::find_source::<ClientError>(&err)
                    .is_some_and(|client| client.inner().is::<clickhouse::error::Error>()),
                "{err}"
            );
            let shown = spate_core::error::chain(&err);
            assert_eq!(shown.matches("UnknownIssuer").count(), 1, "{shown}");
        }
    }

    /// A server that answers the handshake in plaintext HTTP fails the client
    /// with rustls's `InvalidMessage`, which stays `Retryable` behind the same
    /// `io::Error` wrappers.
    #[tokio::test]
    #[expect(
        clippy::disallowed_methods,
        reason = "a test task ends when the test's runtime drops"
    )]
    async fn a_tls_protocol_failure_stays_retryable() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let _ = tcp.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
            }
        });
        let err = failed_query(&TestCa::new("any"), &url).await;
        assert!(format!("{err:?}").contains("InvalidMessage"), "{err:?}");
        let err = client_error("doing", err);
        let reason = err.reason();
        assert_eq!(err.class(), ErrorClass::Retryable, "{reason}");
    }

    /// A handshake alert that rejects the client classifies `Fatal` and names
    /// the alert; `decode_error`, which reports a malformed message, stays
    /// `Retryable`.
    #[tokio::test]
    async fn a_rejecting_tls_alert_classifies_fatal() {
        use rustls::AlertDescription as A;
        let ca = TestCa::new("any");
        for (alert, expected) in [
            (A::HandshakeFailure, ErrorClass::Fatal),
            (A::ProtocolVersion, ErrorClass::Fatal),
            (A::DecodeError, ErrorClass::Retryable),
        ] {
            let name = format!("{alert:?}");
            let addr = spate_test::tls_alert_server(b"", u8::from(alert));
            let err = failed_query(&ca, &format!("https://{addr}")).await;
            assert!(format!("{err:?}").contains(&name), "{err:?}");
            let err = client_error("doing", err);
            let shown = spate_core::error::chain(&err);
            assert_eq!(err.class(), expected, "{shown}");
            if expected == ErrorClass::Fatal {
                assert!(shown.contains(&name), "{shown}");
            }
        }
    }

    /// A TLS 1.3 server refuses a missing client certificate after the
    /// handshake, and the alert on the first read classifies `Fatal`.
    #[tokio::test]
    async fn a_refused_client_certificate_classifies_fatal() {
        let server = TestCa::new("server");
        let url = serve(&server, Some(&TestCa::new("clients"))).await;
        let err = failed_query(&server, &url).await;
        let err = client_error("doing", err);
        let shown = spate_core::error::chain(&err);
        assert_eq!(err.class(), ErrorClass::Fatal, "{shown}");
        assert!(shown.contains("CertificateRequired"), "{shown}");
    }

    /// A replica's error reply of any size reaches a probe's error cut to the
    /// shared bound. A probe is a query, so the reply is read whole before
    /// the cut.
    #[tokio::test]
    async fn a_large_error_reply_is_cut_in_a_probe_error() {
        use spate_core::error::{REPLY_TEXT_MAX_CHARS, chain, find_source};

        let url =
            spate_test_support::reply_server("500 Internal Server Error", "x".repeat(1 << 20));
        let client =
            crate::http::client(&crate::http::client_config(rustls::RootCertStore::empty()))
                .with_url(&url);
        let endpoint = ClickHouseEndpoint::new(client, url);
        let writer = ClickHouseWriter::new(
            "INSERT INTO t FORMAT RowBinaryWithNamesAndTypes".into(),
            None,
            None,
            Vec::new(),
            None,
            None,
        );
        let err = writer.probe(&endpoint).await.unwrap_err();
        assert_eq!(err.reason(), "probing the replica");
        let held = find_source::<ClientError>(&err)
            .expect("the client's error is held")
            .to_string();
        assert_eq!(held.chars().count(), REPLY_TEXT_MAX_CHARS + 1, "{held}");
        assert!(held.ends_with("x…"), "{held}");
        let uncut = "x".repeat(REPLY_TEXT_MAX_CHARS);
        for text in [chain(&err), format!("{err:?}")] {
            assert!(!text.contains(&uncut), "{} bytes", text.len());
        }
    }
}
