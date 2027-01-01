//! A record, its payload and its metadata.
//!
//! A [`Record`] is what moves through an operator chain: a payload (which
//! may borrow from the source's buffers), a [`Copy`] metadata struct, and a
//! clone of the source batch's acknowledgment handle
//! ([`AckRef`]). Records are born inside a chain's
//! `push_batch` call (deserialization) and die inside the same call
//! (serialized into shard frames, filtered out, or failed). They are never
//! stored across the chain boundary, so borrowed payloads are sound
//! (ADR-0013).

use std::fmt;
use std::ops::Range;
use std::panic::RefUnwindSafe;

use crate::checkpoint::AckRef;

/// Says whether the chain can take another record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    /// Keep pushing.
    Continue,
    /// Downstream is full: stop pushing and resume from the current cursor
    /// once capacity frees. Never block. See the backpressure invariant.
    ///
    /// The stop falls between payloads. A deserializer, a `flat_map` closure
    /// or a [`Stage`](crate::ops::Stage) still emits the rest of what it is
    /// producing, as [`EmitRecord::emit`](crate::deser::EmitRecord::emit),
    /// [`Emitter::emit`](crate::ops::Emitter::emit) and
    /// [`StageOutput::emit`](crate::ops::StageOutput::emit) say.
    Blocked,
}

/// The number of a source partition.
///
/// The source assigns the numbers, and they are dense.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartitionId(pub u32);

/// The event time a source writes for a record that has none.
///
/// A chunk's minimum event time starts at this value, so a record carrying
/// it never lowers the minimum. The event basis of end-to-end latency ages a
/// chunk from ingest when its minimum is this value.
pub const NO_EVENT_TIME_MS: i64 = i64::MAX;

/// The partition, offset, event time and key hash of a record.
///
/// The type is `Copy` and has no drop glue, so operators move it at no cost
/// and it never touches the heap.
#[derive(Clone, Copy, Debug)]
pub struct RecordMeta {
    /// Source partition this record was read from.
    pub partition: PartitionId,
    /// Source offset (e.g. Kafka offset) of the originating payload.
    pub offset: i64,
    /// Event time in milliseconds since the epoch, as reported by the
    /// source (e.g. the Kafka message timestamp). A source with no event
    /// time for the record writes [`NO_EVENT_TIME_MS`].
    pub event_time_ms: i64,
    /// Stable hash of the message key, when the source provides one; used
    /// by key-based shard routing.
    pub key_hash: Option<u64>,
}

/// One record as it moves through the chain.
#[derive(Debug)]
pub struct Record<T> {
    /// The payload; may borrow from the source's buffers.
    pub payload: T,
    /// Copyable metadata, preserved automatically by operators.
    pub meta: RecordMeta,
    /// Acknowledgment handle shared by every record derived from the same
    /// source poll batch. Dropping it (filter, error-skip, or successful
    /// write) resolves this record's share of the batch.
    pub ack: AckRef,
}

impl<T> Record<T> {
    /// Transform the payload, preserving metadata and the ack handle.
    #[inline(always)]
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Record<U> {
        Record {
            payload: f(self.payload),
            meta: self.meta,
            ack: self.ack,
        }
    }
}

/// The bytes and the position of one payload, borrowed from the source.
///
/// The payload is valid for `'buf`.
///
/// A source outside this crate builds one with [`RawPayload::new`] and the
/// `with_*` methods, because the struct is `#[non_exhaustive]`.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct RawPayload<'buf> {
    /// The message value.
    pub bytes: &'buf [u8],
    /// The message key, when the source provides one.
    pub key: Option<&'buf [u8]>,
    /// Source partition.
    pub partition: PartitionId,
    /// Source offset.
    pub offset: i64,
    /// Source-reported event time (ms since epoch). A source with no event
    /// time reports [`NO_EVENT_TIME_MS`]; any other value is read as an
    /// event time, so a source must not report a counter such as its offset.
    pub timestamp_ms: i64,
    /// What the source knows about the payload beyond its bytes and position:
    /// headers, the topic, the bucket and object it was read from.
    pub attributes: Attributes<'buf>,
}

impl<'buf> RawPayload<'buf> {
    /// A payload with no key and no attributes.
    ///
    /// `timestamp_ms` is the event time in milliseconds since the epoch, or
    /// [`NO_EVENT_TIME_MS`] when the source has none. A source outside this
    /// crate builds its payloads here, as the struct is `#[non_exhaustive]`.
    ///
    /// # Examples
    ///
    /// ```
    /// use spate_core::record::{PartitionId, RawPayload};
    ///
    /// let payload = RawPayload::new(b"order-19", PartitionId(3), 41, 1_700_000_000_000)
    ///     .with_key(Some(b"customer-7"));
    /// assert_eq!(payload.offset, 41);
    /// assert_eq!(payload.timestamp_ms, 1_700_000_000_000);
    /// assert_eq!(payload.key, Some(&b"customer-7"[..]));
    /// assert_eq!(payload.attributes.headers().count(), 0);
    /// ```
    #[inline]
    #[must_use]
    pub fn new(bytes: &'buf [u8], partition: PartitionId, offset: i64, timestamp_ms: i64) -> Self {
        RawPayload {
            bytes,
            key: None,
            partition,
            offset,
            timestamp_ms,
            attributes: Attributes::NONE,
        }
    }

    /// This payload with its key set to `key`.
    #[inline]
    #[must_use]
    pub fn with_key(self, key: Option<&'buf [u8]>) -> Self {
        RawPayload { key, ..self }
    }

    /// This payload with its attributes set to `attributes`.
    #[inline]
    #[must_use]
    pub fn with_attributes(self, attributes: Attributes<'buf>) -> Self {
        RawPayload { attributes, ..self }
    }

    /// Metadata for records derived from this payload. The key hash uses a
    /// stable 64-bit hash so shard routing survives restarts and versions.
    #[inline]
    pub fn meta(&self) -> RecordMeta {
        RecordMeta {
            partition: self.partition,
            offset: self.offset,
            event_time_ms: self.timestamp_ms,
            key_hash: self.key.map(stable_key_hash),
        }
    }
}

/// One header of a payload.
///
/// A header name is bytes, because a producer can write a name that is not
/// UTF-8. A value is absent when the producer sent a null, which is distinct
/// from an empty value.
///
/// `Debug` shows lengths only, never the name or value.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Header<'a> {
    /// The header's name.
    pub name: &'a [u8],
    /// The header's value, or `None` for a null.
    pub value: Option<&'a [u8]>,
}

impl fmt::Debug for Header<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Header")
            .field("name_len", &self.name.len())
            .field("value_len", &self.value.map(<[u8]>::len))
            .finish()
    }
}

/// Supplies what a source knows about a payload, such as its headers and its
/// topic.
///
/// A source implements the trait, and code reads the values through
/// [`Attributes`].
///
/// Every method defaults to none. Reads run on the pipeline thread for each
/// record that asks, so a read does no I/O and never blocks. A read may do
/// bounded one-time work for its payload, such as a client parsing the
/// message's headers on first access. Reads arrive through a shared
/// reference and may come from any thread holding the payload, so an
/// implementation that caches must be sound under shared access.
///
/// A header block the source's client refuses or cannot parse reads as no
/// headers.
///
/// `RefUnwindSafe` keeps a payload that carries attributes `UnwindSafe`.
pub trait AttributeSource: Sync + RefUnwindSafe {
    /// How many headers the payload carries.
    fn header_count(&self) -> usize {
        0
    }

    /// The header at `index`, in the order the producer wrote them. `None`
    /// for an index at or past [`header_count`](Self::header_count), and for
    /// an index the source cannot read.
    fn header(&self, _index: usize) -> Option<Header<'_>> {
        None
    }

    /// The topic, subject or stream the payload was read from.
    fn topic(&self) -> Option<&str> {
        None
    }

    /// The bucket or container holding the object the payload was read from.
    fn bucket(&self) -> Option<&str> {
        None
    }

    /// The object or file the payload was read from.
    fn object(&self) -> Option<&str> {
        None
    }
}

/// What a source knows about one payload, such as its headers and its topic.
///
/// The attributes are valid for `'buf`. The type is `Copy` and two words wide
/// (a trait object reference). It is empty unless the source set it.
///
/// `Debug` shows the header count and whether the topic, bucket and object
/// are set, never their content.
#[derive(Clone, Copy, Default)]
pub struct Attributes<'buf>(Option<&'buf dyn AttributeSource>);

impl<'buf> Attributes<'buf> {
    /// No headers, topic, bucket or object.
    pub const NONE: Self = Attributes(None);

    /// The attributes `source` reports.
    #[inline]
    #[must_use]
    pub fn new(source: &'buf dyn AttributeSource) -> Self {
        Attributes(Some(source))
    }

    /// Every header in the producer's order, repeated names and null values
    /// included.
    #[must_use]
    pub fn headers(&self) -> Headers<'buf> {
        Headers {
            source: self.0,
            next: 0,
            end: self.0.map_or(0, AttributeSource::header_count),
        }
    }

    /// The last header named `name`, compared byte for byte. A producer can
    /// repeat a name, and the last one written is the one this returns.
    #[must_use]
    pub fn last(&self, name: impl AsRef<[u8]>) -> Option<Header<'buf>> {
        let source = self.0?;
        let name = name.as_ref();
        (0..source.header_count())
            .rev()
            .filter_map(|i| source.header(i))
            .find(|h| h.name == name)
    }

    /// The topic, subject or stream the payload was read from.
    #[must_use]
    pub fn topic(&self) -> Option<&'buf str> {
        self.0?.topic()
    }

    /// The bucket or container holding the object the payload was read from.
    #[must_use]
    pub fn bucket(&self) -> Option<&'buf str> {
        self.0?.bucket()
    }

    /// The object or file the payload was read from.
    #[must_use]
    pub fn object(&self) -> Option<&'buf str> {
        self.0?.object()
    }
}

impl fmt::Debug for Attributes<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Attributes")
            .field("headers", &self.0.map_or(0, AttributeSource::header_count))
            .field("topic", &self.topic().is_some())
            .field("bucket", &self.bucket().is_some())
            .field("object", &self.object().is_some())
            .finish()
    }
}

/// An iterator over the headers of a payload, from [`Attributes::headers`].
///
/// `Debug` shows how many indexes are left, never header content.
#[derive(Clone)]
pub struct Headers<'buf> {
    source: Option<&'buf dyn AttributeSource>,
    next: usize,
    end: usize,
}

impl<'buf> Iterator for Headers<'buf> {
    type Item = Header<'buf>;

    fn next(&mut self) -> Option<Header<'buf>> {
        let source = self.source?;
        while self.next < self.end {
            let index = self.next;
            self.next += 1;
            if let Some(header) = source.header(index) {
                return Some(header);
            }
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.end - self.next))
    }
}

impl fmt::Debug for Headers<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Headers")
            .field("remaining", &(self.end - self.next))
            .finish()
    }
}

/// An owned copy of the attributes of a payload.
///
/// Use it for a payload kept past its batch, and in tests. Build one with the
/// `with_*` methods, or copy one with `OwnedAttributes::from(attributes)`.
///
/// `Debug` shows the header count and whether the topic, bucket and object
/// are set, never their content.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct OwnedAttributes {
    /// Every header name and value, back to back.
    arena: Vec<u8>,
    /// Each header's name range and, unless null, value range in `arena`.
    headers: Vec<(Range<usize>, Option<Range<usize>>)>,
    topic: Option<String>,
    bucket: Option<String>,
    object: Option<String>,
}

impl OwnedAttributes {
    /// No headers, topic, bucket or object. Allocates nothing.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// These attributes with one more header, after the others.
    #[must_use]
    pub fn with_header(mut self, name: &[u8], value: Option<&[u8]>) -> Self {
        self.push_header(name, value);
        self
    }

    /// These attributes with the topic set to `topic`.
    #[must_use]
    pub fn with_topic(mut self, topic: &str) -> Self {
        self.topic = Some(topic.to_owned());
        self
    }

    /// These attributes with the bucket set to `bucket`.
    #[must_use]
    pub fn with_bucket(mut self, bucket: &str) -> Self {
        self.bucket = Some(bucket.to_owned());
        self
    }

    /// These attributes with the object set to `object`.
    #[must_use]
    pub fn with_object(mut self, object: &str) -> Self {
        self.object = Some(object.to_owned());
        self
    }

    /// A borrowed view, to set on a [`RawPayload`].
    #[must_use]
    pub fn as_attributes(&self) -> Attributes<'_> {
        Attributes::new(self)
    }

    fn push_header(&mut self, name: &[u8], value: Option<&[u8]>) {
        let name_range = self.append(name);
        let value_range = value.map(|v| self.append(v));
        self.headers.push((name_range, value_range));
    }

    fn append(&mut self, bytes: &[u8]) -> Range<usize> {
        let start = self.arena.len();
        self.arena.extend_from_slice(bytes);
        start..self.arena.len()
    }
}

impl From<Attributes<'_>> for OwnedAttributes {
    /// Copies every header, the topic, the bucket and the object. Copying
    /// [`Attributes::NONE`] allocates nothing.
    fn from(attributes: Attributes<'_>) -> Self {
        let mut owned = OwnedAttributes::new();
        for header in attributes.headers() {
            owned.push_header(header.name, header.value);
        }
        owned.topic = attributes.topic().map(str::to_owned);
        owned.bucket = attributes.bucket().map(str::to_owned);
        owned.object = attributes.object().map(str::to_owned);
        owned
    }
}

impl AttributeSource for OwnedAttributes {
    fn header_count(&self) -> usize {
        self.headers.len()
    }

    fn header(&self, index: usize) -> Option<Header<'_>> {
        let (name, value) = self.headers.get(index)?;
        Some(Header {
            name: &self.arena[name.clone()],
            value: value.as_ref().map(|v| &self.arena[v.clone()]),
        })
    }

    fn topic(&self) -> Option<&str> {
        self.topic.as_deref()
    }

    fn bucket(&self) -> Option<&str> {
        self.bucket.as_deref()
    }

    fn object(&self) -> Option<&str> {
        self.object.as_deref()
    }
}

impl fmt::Debug for OwnedAttributes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedAttributes")
            .field("headers", &self.headers.len())
            .field("topic", &self.topic.is_some())
            .field("bucket", &self.bucket.is_some())
            .field("object", &self.object.is_some())
            .finish()
    }
}

/// Stable, seedless 64-bit hash for shard routing (FNV-1a). Not for
/// adversarial input; routing only. Stability across processes, versions,
/// and platforms is a contract: changing this function reshuffles shards.
#[inline]
#[must_use]
pub fn stable_key_hash(key: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h = OFFSET;
    for &b in key {
        h ^= u64::from(b);
        h = h.wrapping_mul(PRIME);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    // Constructs an AckRef, whose internals are loom types under the loom
    // cfg and may only be touched inside a loom model.
    #[cfg(not(loom))]
    #[test]
    fn record_map_preserves_meta_and_ack() {
        let (ack, _rx) = crate::checkpoint::AckRef::test_pair();
        let rec = Record {
            payload: 21u32,
            meta: RecordMeta {
                partition: PartitionId(3),
                offset: 42,
                event_time_ms: 1_000,
                key_hash: Some(7),
            },
            ack,
        };
        let mapped = rec.map(|v| u64::from(v) * 2);
        assert_eq!(mapped.payload, 42);
        assert_eq!(mapped.meta.partition, PartitionId(3));
        assert_eq!(mapped.meta.offset, 42);
        assert_eq!(mapped.meta.key_hash, Some(7));
    }

    #[test]
    fn key_hash_is_stable() {
        // Pinned expectations: changing the hash reshuffles shard routing,
        // so a change here must be a conscious, breaking decision.
        assert_eq!(stable_key_hash(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(stable_key_hash(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_ne!(stable_key_hash(b"user-1"), stable_key_hash(b"user-2"));
    }

    #[test]
    fn raw_payload_meta_hashes_key() {
        let payload = RawPayload::new(b"v", PartitionId(0), 9, 5).with_key(Some(b"k"));
        assert_eq!(payload.meta().key_hash, Some(stable_key_hash(b"k")));
        let keyless = payload.with_key(None);
        assert_eq!(keyless.meta().key_hash, None);
    }

    #[test]
    fn meta_is_copy_and_small() {
        // The hot path passes RecordMeta in registers; keep it lean.
        assert!(size_of::<RecordMeta>() <= 40);
        fn assert_copy<T: Copy>() {}
        assert_copy::<RecordMeta>();
        assert_copy::<Flow>();
        assert_copy::<PartitionId>();
    }

    /// A source with three header slots whose middle one cannot be read, and
    /// which answers for an index past its count.
    struct Gappy;

    impl AttributeSource for Gappy {
        fn header_count(&self) -> usize {
            3
        }

        fn header(&self, index: usize) -> Option<Header<'_>> {
            match index {
                0 => Some(Header {
                    name: b"a",
                    value: Some(b"1"),
                }),
                2 => Some(Header {
                    name: b"c",
                    value: None,
                }),
                3 => Some(Header {
                    name: b"past",
                    value: None,
                }),
                _ => None,
            }
        }

        fn topic(&self) -> Option<&str> {
            Some("orders")
        }

        fn bucket(&self) -> Option<&str> {
            Some("exports")
        }

        fn object(&self) -> Option<&str> {
            Some("2026/11/30/part-0.json")
        }
    }

    fn header<'a>(name: &'a [u8], value: Option<&'a [u8]>) -> Header<'a> {
        Header { name, value }
    }

    /// `a=1`, `b` null, `a=2`, `c` empty, and a name that is not UTF-8.
    fn five_headers() -> OwnedAttributes {
        OwnedAttributes::new()
            .with_header(b"a", Some(b"1"))
            .with_header(b"b", None)
            .with_header(b"a", Some(b"2"))
            .with_header(b"c", Some(b""))
            .with_header(&[0xff, 0xfe], Some(b"x"))
    }

    /// A source that keeps every default.
    struct Silent;

    impl AttributeSource for Silent {}

    #[test]
    fn a_source_reports_nothing_by_default() {
        assert_eq!(Silent.header_count(), 0);
        assert_eq!(Silent.header(0), None);
        assert_eq!(Silent.topic(), None);
        assert_eq!(Silent.bucket(), None);
        assert_eq!(Silent.object(), None);
        let attributes = Attributes::new(&Silent);
        assert_eq!(attributes.headers().next(), None);
        assert_eq!(attributes.topic(), None);
        assert_eq!(attributes.bucket(), None);
        assert_eq!(attributes.object(), None);
    }

    #[test]
    fn headers_count_down_as_they_are_read() {
        let owned = five_headers();
        let mut headers = owned.as_attributes().headers();
        assert_eq!(headers.size_hint(), (0, Some(5)));
        headers.next();
        assert_eq!(headers.size_hint(), (0, Some(4)));
        assert_eq!(format!("{headers:?}"), "Headers { remaining: 4 }");
        headers.by_ref().for_each(drop);
        assert_eq!(headers.size_hint(), (0, Some(0)));
        assert_eq!(headers.next(), None);
    }

    #[test]
    fn attributes_none_is_empty() {
        let none = Attributes::NONE;
        assert_eq!(none.headers().next(), None);
        assert_eq!(none.headers().size_hint(), (0, Some(0)));
        assert_eq!(none.last("a"), None);
        assert_eq!(none.topic(), None);
        assert_eq!(none.bucket(), None);
        assert_eq!(none.object(), None);
    }

    #[test]
    fn headers_keep_order_repeats_and_nulls() {
        let owned = five_headers();
        let headers: Vec<Header<'_>> = owned.as_attributes().headers().collect();
        assert_eq!(
            headers,
            vec![
                header(b"a", Some(b"1")),
                header(b"b", None),
                header(b"a", Some(b"2")),
                header(b"c", Some(b"")),
                header(&[0xff, 0xfe], Some(b"x")),
            ]
        );
    }

    #[test]
    fn last_returns_the_last_match() {
        let owned = five_headers();
        let attributes = owned.as_attributes();
        assert_eq!(attributes.last("a"), Some(header(b"a", Some(b"2"))));
        assert_eq!(attributes.last(b"b"), Some(header(b"b", None)));
        assert_eq!(
            attributes.last([0xff, 0xfe]),
            Some(header(&[0xff, 0xfe], Some(b"x")))
        );
        assert_eq!(attributes.last("z"), None);
    }

    #[test]
    fn header_past_count_is_none() {
        let owned = five_headers();
        assert_eq!(owned.header(5), None);
        assert_eq!(owned.header(usize::MAX), None);
    }

    #[test]
    fn headers_skip_none_below_count() {
        let attributes = Attributes::new(&Gappy);
        let headers: Vec<Header<'_>> = attributes.headers().collect();
        assert_eq!(
            headers,
            vec![header(b"a", Some(b"1")), header(b"c", None)],
            "no header past the count"
        );
        assert_eq!(attributes.last("c"), Some(header(b"c", None)));
        assert_eq!(attributes.last("past"), None);
    }

    #[test]
    fn owned_copy_round_trips() {
        let copied = OwnedAttributes::from(Attributes::new(&Gappy));
        let built = OwnedAttributes::new()
            .with_header(b"a", Some(b"1"))
            .with_header(b"c", None)
            .with_topic("orders")
            .with_bucket("exports")
            .with_object("2026/11/30/part-0.json");
        assert_eq!(copied, built);
        assert_eq!(copied.as_attributes().topic(), Some("orders"));
        assert_eq!(copied.as_attributes().bucket(), Some("exports"));
        assert_eq!(
            copied.as_attributes().object(),
            Some("2026/11/30/part-0.json")
        );
    }

    #[test]
    fn owned_copy_of_none_allocates_nothing() {
        let copied = OwnedAttributes::from(Attributes::NONE);
        assert_eq!(copied, OwnedAttributes::default());
        assert_eq!(copied.arena.capacity(), 0);
        assert_eq!(copied.headers.capacity(), 0);
    }

    #[test]
    fn debug_shows_no_attribute_content() {
        let owned = OwnedAttributes::new()
            .with_header(b"trace", Some(b"hunter2"))
            .with_topic("secret-topic");
        let attributes = owned.as_attributes();
        assert_eq!(
            format!("{attributes:?}"),
            "Attributes { headers: 1, topic: true, bucket: false, object: false }"
        );
        assert_eq!(
            format!("{owned:?}"),
            "OwnedAttributes { headers: 1, topic: true, bucket: false, object: false }"
        );
        let in_bucket = OwnedAttributes::new().with_bucket("secret-bucket");
        assert_eq!(
            format!("{:?}", in_bucket.as_attributes()),
            "Attributes { headers: 0, topic: false, bucket: true, object: false }"
        );
        assert_eq!(
            format!("{in_bucket:?}"),
            "OwnedAttributes { headers: 0, topic: false, bucket: true, object: false }"
        );
        assert_eq!(
            format!("{:?}", attributes.headers()),
            "Headers { remaining: 1 }"
        );
        assert_eq!(
            format!("{:?}", attributes.last("trace").unwrap()),
            "Header { name_len: 5, value_len: Some(7) }"
        );
        for attributes in [attributes, in_bucket.as_attributes()] {
            let payload = RawPayload::new(b"v", PartitionId(0), 0, 0).with_attributes(attributes);
            let rendered = format!("{payload:?}");
            assert!(
                !rendered.contains("hunter2") && !rendered.contains("secret"),
                "{rendered}"
            );
        }
    }

    #[test]
    fn new_sets_each_field() {
        let payload = RawPayload::new(b"v", PartitionId(3), 11, 22).with_key(Some(b"k"));
        assert_eq!(payload.bytes, b"v");
        assert_eq!(payload.partition, PartitionId(3));
        assert_eq!(payload.offset, 11);
        assert_eq!(payload.timestamp_ms, 22);
        assert_eq!(payload.key, Some(&b"k"[..]));
        assert_eq!(payload.attributes.headers().next(), None);
        assert_eq!(payload.attributes.topic(), None);
        let owned = OwnedAttributes::new().with_topic("t");
        let with = payload.with_attributes(owned.as_attributes());
        assert_eq!(with.attributes.topic(), Some("t"));
        assert_eq!(with.key, Some(&b"k"[..]), "with_attributes keeps the key");
    }

    #[test]
    fn raw_payload_is_72_bytes_or_less() {
        // Sources hand payloads out by value once per record.
        assert!(size_of::<RawPayload<'_>>() <= 72);
        assert_eq!(size_of::<Attributes<'_>>(), 16);
    }

    #[test]
    fn attributes_keep_the_payload_auto_traits() {
        fn assert_auto<T: Send + Sync + std::panic::UnwindSafe + RefUnwindSafe>() {}
        assert_auto::<Attributes<'_>>();
        assert_auto::<RawPayload<'_>>();
        assert_auto::<OwnedAttributes>();
    }
}
