//! The HTTP connector every client this crate builds sends through. It trusts
//! the roots the build decided, attaches the caller's [`TrustHint`] to a
//! failed request, and hands the client at most 64 KiB of any failure
//! answer's body.
//!
//! On a `ListObjectsV2` listing it does two more things. `object_store` turns
//! each listed key into a [`Path`], and a key that does not parse fails the
//! whole page, losing its continuation token. A key that parses to a
//! different string (a leading or trailing `/`) would be read under that
//! other key. [`StoreConnector`] takes each such object out of a listing page
//! before `object_store` parses it and records it in [`UnaddressableKeys`],
//! so the listing returns every other key and a caller can still act on this
//! one. It also fails a listing request whose page names the request's own
//! continuation token with [`ListingStalled`].

use bytes::Bytes;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
    HttpResponseBody, HttpService, ReqwestConnector,
};
use object_store::path::Path;
use std::sync::{Arc, Mutex};

const CONTENTS_OPEN: &[u8] = b"<Contents>";
const CONTENTS_CLOSE: &[u8] = b"</Contents>";

/// Whether `object_store` reads `key` under `key` itself.
///
/// `false` for a key [`Path::parse`] rejects (an empty, `.` or `..` segment,
/// an ASCII control character) and for one it parses to a different string
/// (a leading or trailing `/`).
pub(crate) fn addressable(key: &str) -> bool {
    Path::parse(key).is_ok_and(|path| path.as_ref() == key)
}

/// One object a listing page named, as the page gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedObject {
    /// The object's key.
    pub key: String,
    /// Its size in bytes.
    pub size: u64,
    /// Its ETag, if the store reports one.
    pub etag: Option<String>,
    /// Its `LastModified` text, unparsed.
    pub last_modified: String,
}

/// The objects [`StoreConnector`] took out of listing pages, in page
/// order. Shared between the connector and the caller that drains it.
#[derive(Clone, Debug, Default)]
pub struct UnaddressableKeys(Arc<Mutex<Vec<ListedObject>>>);

impl UnaddressableKeys {
    /// Remove and return every recorded object.
    pub fn take(&self) -> Vec<ListedObject> {
        std::mem::take(&mut *self.lock())
    }

    fn record(&self, entries: Vec<ListedObject>) {
        self.lock().extend(entries);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<ListedObject>> {
        // A panic while holding the lock leaves a whole `Vec`; nothing is
        // half-written.
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// An [`HttpConnector`] that builds `object_store`'s own client and filters
/// the S3 listing responses it returns, fails a listing page that repeats its
/// request's continuation token, and cuts the body of a failure answer.
/// Every other request and response passes through unchanged. The client
/// verifies TLS against the `StoreRoots` the connector holds.
#[derive(Debug)]
pub(crate) struct StoreConnector {
    keys: UnaddressableKeys,
    roots: StoreRoots,
    hint: Option<TrustHint>,
}

impl StoreConnector {
    /// A connector that records what it takes out of listings in `keys`,
    /// trusts the system roots alone and attaches no hint.
    #[must_use]
    pub(crate) fn new(keys: UnaddressableKeys) -> Self {
        Self {
            keys,
            roots: StoreRoots::default(),
            hint: None,
        }
    }

    /// The connector, with its client verifying TLS against `roots`.
    pub(crate) fn trusting(self, roots: StoreRoots) -> Self {
        Self { roots, ..self }
    }

    /// The connector, with its client's failed requests carrying `hint` as a
    /// [`Hinted`] error.
    pub(crate) fn hinting(self, hint: TrustHint) -> Self {
        Self {
            hint: Some(hint),
            ..self
        }
    }
}

/// Where a client's trusted CAs come from, which the hint for a rejected
/// certificate names.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TrustHint {
    /// The key that adds a CA, when the source accepts one.
    pub root_ca_key: Option<&'static str>,
    /// Whether the client trusts the system trust store.
    pub system_roots: bool,
}

/// A failed request, with the [`TrustHint`] of the client that made it. Its
/// text and source are the failure's own.
#[derive(Debug)]
pub struct Hinted {
    /// Where the client that made the request trusts a CA from.
    pub hint: TrustHint,
    error: HttpError,
}

impl std::fmt::Display for Hinted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The text `HttpError` wraps, so the failure reads as it did untagged.
        match std::error::Error::source(&self.error) {
            Some(source) => std::fmt::Display::fmt(source, f),
            None => std::fmt::Display::fmt(&self.error, f),
        }
    }
}

impl std::error::Error for Hinted {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        std::error::Error::source(&self.error)
    }
}

/// The certificates an S3 client trusts. Every client the store builds takes
/// them, the credential providers' included.
#[derive(Clone, Debug, Default)]
pub(crate) struct StoreRoots {
    /// Trusted in addition to the system trust store, or in its place when
    /// `only` is set.
    pub(crate) certs: Vec<object_store::Certificate>,
    /// Whether `certs` replace the system trust store the platform verifier
    /// reads.
    pub(crate) only: bool,
}

impl StoreRoots {
    /// `options` trusting these roots. `options` keeps its own
    /// `disable_system_certificates` unless `only` is set.
    fn apply(&self, options: &ClientOptions) -> ClientOptions {
        let mut options = options.clone();
        if self.only {
            options = options.with_no_system_certificates(true);
        }
        for cert in &self.certs {
            options = options.with_root_certificate(cert.clone());
        }
        options
    }
}

impl HttpConnector for StoreConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let inner = ReqwestConnector::default().connect(&self.roots.apply(options))?;
        Ok(HttpClient::new(FilteringService {
            inner,
            keys: self.keys.clone(),
            hint: self.hint,
        }))
    }
}

#[derive(Debug)]
struct FilteringService {
    inner: HttpClient,
    keys: UnaddressableKeys,
    hint: Option<TrustHint>,
}

#[async_trait::async_trait]
impl HttpService for FilteringService {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let listing = req.method().as_str() == "GET"
            && req
                .uri()
                .query()
                .is_some_and(|q| q.split('&').any(|pair| pair == "list-type=2"));
        // The token this request continues from, when it is not a first page.
        let asked = listing
            .then(|| continuation_token(req.uri().query().unwrap_or_default()))
            .flatten();
        let response = self
            .inner
            .execute(req)
            .await
            .map_err(|error| match self.hint {
                Some(hint) => HttpError::new(error.kind(), Hinted { hint, error }),
                None => error,
            })?;
        if !response.status().is_success() {
            return Ok(bounded_failure(response).await);
        }
        if !listing {
            return Ok(response);
        }
        let (mut parts, body) = response.into_parts();
        let page = body.bytes().await?;
        if asked.is_some() && next_token(&page) == asked {
            return Err(HttpError::new(HttpErrorKind::Decode, ListingStalled));
        }
        let page = match filter_page(&page) {
            Some((filtered, removed)) => {
                self.keys.record(removed);
                // The body is shorter than the length the store sent.
                parts.headers.remove("content-length");
                Bytes::from(filtered)
            }
            None => page,
        };
        Ok(HttpResponse::from_parts(
            parts,
            HttpResponseBody::from(page),
        ))
    }
}

/// The most of a failure answer's body the client is handed. An S3 error
/// document is a few hundred bytes, and a source error keeps 512 characters
/// of it.
const FAILURE_BODY_MAX_BYTES: usize = 64 * 1024;

/// `response` with its body cut to [`FAILURE_BODY_MAX_BYTES`], on a character
/// boundary, and the rest left unread.
///
/// `object_store` reads a failure answer's body whole, into a buffer sized
/// from the length the store declared, so a declared length alone can abort
/// the process. A body that fails part-way keeps what arrived: the status is
/// already known.
async fn bounded_failure(response: HttpResponse) -> HttpResponse {
    use futures_util::StreamExt as _;
    let (mut parts, body) = response.into_parts();
    let mut frames = body.bytes_stream();
    let mut kept = Vec::new();
    while kept.len() < FAILURE_BODY_MAX_BYTES {
        let Some(Ok(frame)) = frames.next().await else {
            break;
        };
        let room = FAILURE_BODY_MAX_BYTES - kept.len();
        kept.extend_from_slice(&frame[..frame.len().min(room)]);
    }
    // A cut inside a character fails the client's decode of the body, and
    // the error then loses the store's status.
    if let Err(e) = std::str::from_utf8(&kept)
        && e.error_len().is_none()
    {
        kept.truncate(e.valid_up_to());
    }
    // The body is no longer the length the store declared.
    parts.headers.remove("content-length");
    HttpResponse::from_parts(parts, HttpResponseBody::from(kept))
}

/// A listing page named, as the token for the next page, the token of the
/// request that fetched it. `object_store` follows any token that is not
/// empty, so such a store would be asked for the same page without end.
#[derive(Debug)]
pub struct ListingStalled;

impl std::fmt::Display for ListingStalled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "the store answered a listing page with the continuation token it was asked with, \
             so the listing cannot advance",
        )
    }
}

impl std::error::Error for ListingStalled {}

/// The `continuation-token` of a listing request's query, decoded.
fn continuation_token(query: &str) -> Option<String> {
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(name, _)| name == "continuation-token")
        .map(|(_, token)| token.into_owned())
}

/// The part of a `ListBucketResult` page the token comparison reads.
#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct NextPage {
    next_continuation_token: Option<String>,
}

/// The `NextContinuationToken` of a listing page.
fn next_token(page: &[u8]) -> Option<String> {
    // The decoder `object_store` runs over the page, from bytes as it does,
    // so the token compared is the token it would follow.
    let page: NextPage = quick_xml::de::from_reader(page).ok()?;
    page.next_continuation_token
}

/// One `<Contents>` element, decoded the way `object_store` decodes it.
#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Contents {
    key: String,
    size: u64,
    last_modified: String,
    #[serde(rename = "ETag")]
    e_tag: Option<String>,
}

/// Remove each `<Contents>` element whose key is not [`addressable`] from a
/// `ListBucketResult` page.
///
/// Returns the page without them and the removed objects, or `None` when
/// nothing was removed. The rest of the page, continuation token included, is
/// copied byte for byte. An element that does not decode is kept, so
/// `object_store` reports it as it would without this filter.
fn filter_page(page: &[u8]) -> Option<(Vec<u8>, Vec<ListedObject>)> {
    let mut out = Vec::with_capacity(page.len());
    let mut removed = Vec::new();
    let mut rest = page;
    while let Some(start) = find(rest, CONTENTS_OPEN) {
        let Some(len) = find(&rest[start..], CONTENTS_CLOSE) else {
            break;
        };
        let end = start + len + CONTENTS_CLOSE.len();
        out.extend_from_slice(&rest[..start]);
        match unaddressable(&rest[start..end]) {
            Some(entry) => removed.push(entry),
            None => out.extend_from_slice(&rest[start..end]),
        }
        rest = &rest[end..];
    }
    if removed.is_empty() {
        return None;
    }
    out.extend_from_slice(rest);
    Some((out, removed))
}

/// The object an element names, when its key is not [`addressable`].
fn unaddressable(element: &[u8]) -> Option<ListedObject> {
    // The same decoder `object_store` runs over the page, so the key tested
    // is the key it would parse.
    let contents: Contents = quick_xml::de::from_str(std::str::from_utf8(element).ok()?).ok()?;
    if addressable(&contents.key) {
        return None;
    }
    Some(ListedObject {
        key: contents.key,
        size: contents.size,
        etag: contents.e_tag,
        last_modified: contents.last_modified,
    })
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The roots replace the system trust store only when they say so, and
    /// otherwise leave the options' own setting.
    #[test]
    fn the_roots_replace_the_system_store_only_when_they_say_so() {
        use object_store::ClientConfigKey;
        let set = |roots: &StoreRoots, options: &ClientOptions| {
            roots
                .apply(options)
                .get_config_value(&ClientConfigKey::NoSystemCertificates)
        };
        let only = StoreRoots {
            certs: Vec::new(),
            only: true,
        };
        assert_eq!(set(&only, &ClientOptions::new()).as_deref(), Some("true"));
        let merged = StoreRoots::default();
        assert_eq!(
            set(&merged, &ClientOptions::new()).as_deref(),
            Some("false")
        );
        let operator = ClientOptions::new().with_no_system_certificates(true);
        assert_eq!(set(&merged, &operator).as_deref(), Some("true"));
    }
    use proptest::prelude::*;

    /// A store behind the connector, with the client's own request timeout
    /// off so a read that waits on a held connection hangs.
    fn store_behind_the_connector(url: &str) -> object_store::aws::AmazonS3 {
        spate_test_support::stub_store_builder(url)
            .with_client_options(
                object_store::ClientOptions::new()
                    .with_allow_http(true)
                    .with_timeout_disabled(),
            )
            .with_access_key_id("AKIDTEST")
            .with_secret_access_key("secret")
            .with_http_connector(StoreConnector::new(UnaddressableKeys::default()))
            .build()
            .expect("build the S3 store")
    }

    /// A failure answer that declares a body past any allocation is read up
    /// to the cap, and the read fails with the store's status. Unbounded, the
    /// client sizes a buffer from the declared length and the process panics
    /// or aborts. Regression for #1775.
    #[test]
    fn a_failure_body_is_cut_to_the_cap() {
        use object_store::ObjectStoreExt as _;
        const SENT: usize = 4 * FAILURE_BODY_MAX_BYTES;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for declared in [1_u64 << 63, SENT as u64] {
            let url = spate_test_support::oversized_failure_server(declared, SENT);
            let store = store_behind_the_connector(&url);
            // The server holds the connection, so a read past the cap hangs.
            let err = rt
                .block_on(async {
                    tokio::time::timeout(spate_test::HANG, store.get(&Path::from("data/a"))).await
                })
                .expect("the read stops at the cap")
                .expect_err("the store answers 403");
            let text = err.to_string();
            assert!(text.contains("403 Forbidden"), "{declared}: {text:.300}");
            let body = text.matches('~').count();
            assert_eq!(body, 65_536, "{declared}: body bytes kept");
        }
    }

    /// A failure body cut inside a multibyte character keeps the store's
    /// status and class: the cut moves back to the character's start.
    #[test]
    fn a_cut_inside_a_character_keeps_the_status() {
        use object_store::ObjectStoreExt as _;
        // A 41-byte prefix, then a 3-byte character: byte 65,536 is inside one.
        let body = format!(
            "<Error><Code>AccessDenied</Code><Message>{}</Message></Error>",
            "\u{20ac}".repeat(30_000)
        );
        let url = spate_test_support::reply_server("403 Forbidden", body);
        let store = store_behind_the_connector(&url);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let err = rt
            .block_on(store.get(&Path::from("data/a")))
            .expect_err("the store answers 403");
        let text = err.to_string();
        assert!(
            matches!(err, object_store::Error::PermissionDenied { .. }),
            "{text}"
        );
        assert!(text.contains("403 Forbidden"), "{text:.300}");
        assert_eq!(text.matches('\u{20ac}').count(), 21_831);
    }

    /// A listing page that names the token of the request that fetched it
    /// fails the listing, where following the token would ask for the same
    /// page without end. Regression for #1778.
    #[test]
    fn a_listing_page_that_repeats_its_token_fails() {
        use futures_util::TryStreamExt as _;
        use object_store::ObjectStore as _;
        let url = spate_test_support::listing_server(vec![
            page(&["data/a"], Some("1")),
            page(&["data/b"], Some("1")),
        ]);
        let store = store_behind_the_connector(&url);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let err = rt
            .block_on(async {
                tokio::time::timeout(spate_test::HANG, store.list(None).try_collect::<Vec<_>>())
                    .await
            })
            .expect("the listing ends")
            .expect_err("the token does not advance");
        assert!(
            spate_core::error::find_source::<ListingStalled>(&err).is_some(),
            "{err}"
        );
    }

    fn contents(key: &str) -> String {
        format!(
            "<Contents><Key>{key}</Key><LastModified>2026-10-11T13:38:17.000Z</LastModified>\
             <ETag>&quot;e-{key}&quot;</ETag><Size>7</Size><StorageClass>STANDARD</StorageClass>\
             </Contents>"
        )
    }

    fn page(keys: &[&str], token: Option<&str>) -> String {
        let body: String = keys.iter().map(|k| contents(k)).collect();
        let token = token.map_or_else(String::new, |t| {
            format!("<NextContinuationToken>{t}</NextContinuationToken>")
        });
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult \
             xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>probe</Name>\
             <Prefix></Prefix><KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys>\
             <IsTruncated>{}</IsTruncated>{body}{token}</ListBucketResult>",
            keys.len(),
            !token.is_empty(),
        )
    }

    /// The keys `object_store` rejects or rewrites are unaddressable; keys it
    /// escapes on the wire are not.
    #[test]
    fn addressable_matches_object_store() {
        for key in [
            "d//dbl.ndjson",
            "c-dot/./dot.ndjson",
            "c-dotdot/../up.ndjson",
            "c-tab/tab\tx.ndjson",
            "c-soh/x\u{1}y.ndjson",
            "c-del/x\u{7f}y.ndjson",
            "/data/lead.ndjson",
            "dir/",
            "/",
        ] {
            assert!(!addressable(key), "{key:?}");
        }
        for key in ["a.ndjson", "p/q%25r.ndjson", "p/é #[x].ndjson", "a.b/..c"] {
            assert!(addressable(key), "{key:?}");
        }
    }

    /// Only the elements naming unaddressable keys leave the page; the
    /// continuation token and every other byte stay. Regression for #1082
    /// and #1116.
    #[test]
    fn filter_removes_only_unaddressable_elements() {
        let input = page(
            &["a.ndjson", "d//dbl.ndjson", "/lead.ndjson", "z.ndjson"],
            Some("tok&amp;1"),
        );
        let (filtered, removed) = filter_page(input.as_bytes()).expect("two keys removed");
        assert_eq!(
            String::from_utf8(filtered).unwrap(),
            input
                .replace(&contents("d//dbl.ndjson"), "")
                .replace(&contents("/lead.ndjson"), "")
        );
        assert_eq!(
            removed,
            [
                ListedObject {
                    key: "d//dbl.ndjson".into(),
                    size: 7,
                    etag: Some("\"e-d//dbl.ndjson\"".into()),
                    last_modified: "2026-10-11T13:38:17.000Z".into(),
                },
                ListedObject {
                    key: "/lead.ndjson".into(),
                    size: 7,
                    etag: Some("\"e-/lead.ndjson\"".into()),
                    last_modified: "2026-10-11T13:38:17.000Z".into(),
                },
            ]
        );
    }

    /// A key reaches the predicate unescaped, character references included.
    #[test]
    fn escaped_keys_are_tested_unescaped() {
        let input = page(&["c-soh/x&#x1;y.ndjson", "a&amp;b.ndjson"], None);
        let (_, removed) = filter_page(input.as_bytes()).expect("one key removed");
        let keys: Vec<_> = removed.iter().map(|e| e.key.as_str()).collect();
        assert_eq!(keys, ["c-soh/x\u{1}y.ndjson"]);
    }

    /// A response to a request that is not a `ListObjectsV2` listing passes
    /// through unchanged, even when its body reads as a listing page.
    #[test]
    fn an_object_read_passes_through_unfiltered() {
        let body = page(&["d//dbl.ndjson"], None);
        let url = spate_test_support::reply_server("200 OK", body.clone());
        let keys = UnaddressableKeys::default();
        let client = StoreConnector::new(keys.clone())
            .connect(&ClientOptions::new().with_allow_http(true))
            .unwrap();
        let mut request = HttpRequest::new(Vec::<u8>::new().into());
        *request.uri_mut() = format!("{url}/b/data/x.ndjson").parse().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let read = rt.block_on(async {
            let response = client.execute(request).await.unwrap();
            response.into_body().bytes().await.unwrap()
        });
        assert_eq!(std::str::from_utf8(&read).unwrap(), body);
        assert!(keys.take().is_empty());
    }

    /// The filtered page keeps the other keys and the continuation token, and
    /// every key it keeps parses as a `Path`.
    #[test]
    fn filtered_page_lists_in_object_store() {
        let input = page(&["a.ndjson", "d//dbl.ndjson", "z.ndjson"], Some("t"));
        let (filtered, _) = filter_page(input.as_bytes()).unwrap();
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Listed {
            #[serde(default)]
            contents: Vec<Key>,
            next_continuation_token: Option<String>,
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Key {
            key: String,
        }
        let listed: Listed =
            quick_xml::de::from_str(std::str::from_utf8(&filtered).unwrap()).unwrap();
        let keys: Vec<_> = listed.contents.iter().map(|c| c.key.as_str()).collect();
        assert_eq!(keys, ["a.ndjson", "z.ndjson"]);
        assert_eq!(listed.next_continuation_token.as_deref(), Some("t"));
        for key in keys {
            assert!(Path::parse(key).is_ok());
        }
    }

    proptest! {
        /// A page of addressable keys is left alone.
        #[test]
        fn addressable_pages_pass_through(
            keys in proptest::collection::vec("[a-z0-9]{1,8}(/[a-z0-9._-]{1,8}){0,3}", 0..20)
        ) {
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            prop_assume!(keys.iter().all(|k| addressable(k)));
            prop_assert!(filter_page(page(&keys, Some("t")).as_bytes()).is_none());
        }
    }

    /// The two sides of the token comparison decode to the same string: the
    /// query's form encoding and the page's XML escapes. A token from AWS is
    /// base64 and carries `/`, `+` and `=`.
    #[test]
    fn a_token_decodes_the_same_from_the_query_and_the_page() {
        assert_eq!(
            continuation_token("continuation-token=a%2Fb%2Bc%3D+d%26e&list-type=2").as_deref(),
            Some("a/b+c= d&e")
        );
        assert_eq!(continuation_token("list-type=2&prefix=data%2F"), None);
        let page = |token: &str| {
            format!(
                "<ListBucketResult><Name>b</Name>{token}<IsTruncated>true</IsTruncated>\
                 </ListBucketResult>"
            )
        };
        for element in [
            "<NextContinuationToken>a/b+c= d&amp;e</NextContinuationToken>",
            "<NextContinuationToken><![CDATA[a/b+c= d&e]]></NextContinuationToken>",
        ] {
            assert_eq!(
                next_token(page(element).as_bytes()).as_deref(),
                Some("a/b+c= d&e"),
                "{element}"
            );
        }
        assert_eq!(next_token(page("").as_bytes()), None);
        // `object_store` accepts a byte that is not UTF-8 in an element it
        // skips, and follows the page's token.
        let mut skipped = page("<NextContinuationToken>t</NextContinuationToken>").into_bytes();
        let name = skipped
            .iter()
            .position(|b| *b == b'b')
            .expect("the bucket name");
        skipped[name] = 0xff;
        assert_eq!(next_token(&skipped).as_deref(), Some("t"));
    }
}
