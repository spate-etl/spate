//! The CPU half of the Kafka sink: turning records into framed messages on
//! pipeline threads.
//!
//! Two seams, one adapter: a [`MessageEncoder`] produces one Kafka message
//! (key, headers, payload) per record into a reusable [`KafkaMessage`]
//! accumulator, and [`KafkaEncoder`] adapts any `MessageEncoder` to the
//! framework's [`ChunkEncoder`] contract, enforcing the `max_message_bytes`
//! guard and writing the connector's internal frame format. Ship-with
//! implementation: [`KafkaFormatEncoder`], over any [`PayloadEncoder`], such as
//! [`BytesPassthrough`](spate_core::deser::BytesPassthrough) or the JSON
//! encoder `spate_json::JsonFormat::encoder` hands out.

use crate::sink::config::default_max_message_bytes;
use crate::sink::frame;
use bytes::BytesMut;
use spate_core::deser::RecFamily;
use spate_core::error::SinkError;
use spate_core::record::Record;
use spate_core::sink::{ChunkEncoder, PayloadEncoder};
use std::fmt;
use std::marker::PhantomData;

/// One Kafka message under assembly: the accumulator a [`MessageEncoder`]
/// fills per record. Reused across records: internal buffers are cleared,
/// not freed, so steady-state encoding does not allocate.
///
/// A message starts keyless with an empty payload. Setting no payload
/// leaves an empty (present) payload; only [`set_tombstone`](Self::set_tombstone)
/// produces a null payload.
#[derive(Default)]
pub struct KafkaMessage {
    key: Vec<u8>,
    has_key: bool,
    headers: Vec<(String, Vec<u8>)>,
    live_headers: usize,
    payload: BytesMut,
    tombstone: bool,
}

/// Sizes only: the key, header values and payload are record content.
impl fmt::Debug for KafkaMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaMessage")
            .field("key_len", &self.key().map(<[u8]>::len))
            .field("headers", &self.live_headers)
            .field("payload_len", &self.payload().map(<[u8]>::len))
            .finish()
    }
}

impl KafkaMessage {
    fn clear(&mut self) {
        self.key.clear();
        self.has_key = false;
        self.live_headers = 0;
        self.payload.clear();
        self.tombstone = false;
    }

    /// Set the message key (drives Kafka's default partitioner). Copies
    /// `key` into the reusable buffer. An empty key is a real key, distinct
    /// from no key.
    pub fn set_key(&mut self, key: &[u8]) {
        self.key.clear();
        self.key.extend_from_slice(key);
        self.has_key = true;
    }

    /// Append one message header. Headers are produced in insertion order.
    pub fn add_header(&mut self, name: &str, value: &[u8]) {
        if let Some(slot) = self.headers.get_mut(self.live_headers) {
            slot.0.clear();
            slot.0.push_str(name);
            slot.1.clear();
            slot.1.extend_from_slice(value);
        } else {
            self.headers.push((name.to_owned(), value.to_vec()));
        }
        self.live_headers += 1;
    }

    /// Set the payload by copying `payload` in.
    pub fn set_payload(&mut self, payload: &[u8]) {
        self.tombstone = false;
        self.payload.clear();
        self.payload.extend_from_slice(payload);
    }

    /// Write the payload in place, as a [`PayloadEncoder`] does. Code that
    /// needs `io::Write`, such as `serde_json::to_writer`, wraps it in a
    /// [`PayloadWriter`](spate_core::sink::PayloadWriter). Clears any tombstone mark; whatever is in the buffer
    /// when the encoder returns is the payload.
    pub fn payload_mut(&mut self) -> &mut BytesMut {
        self.tombstone = false;
        &mut self.payload
    }

    /// Mark the message as a Kafka tombstone (null payload, used by
    /// compacted topics as a delete marker). Discards any payload bytes.
    pub fn set_tombstone(&mut self) {
        self.tombstone = true;
        self.payload.clear();
    }

    /// The size the guard checks: key + payload + header bytes, a
    /// conservative upper bound on the record's contribution to the broker's
    /// `message.max.bytes` limit, which counts headers (unlike librdkafka's
    /// client-side key+payload check). Counting headers here keeps an
    /// oversized-with-headers record under the record-level Skip/Fail policy
    /// instead of letting it slip to the writer and fail the whole batch
    /// fatally at the broker.
    fn guarded_size(&self) -> usize {
        let key = if self.has_key { self.key.len() } else { 0 };
        let payload = if self.tombstone {
            0
        } else {
            self.payload.len()
        };
        let headers: usize = self.headers[..self.live_headers]
            .iter()
            .map(|(name, value)| name.len() + value.len())
            .sum();
        key + payload + headers
    }

    fn key(&self) -> Option<&[u8]> {
        self.has_key.then_some(self.key.as_slice())
    }

    fn payload(&self) -> Option<&[u8]> {
        (!self.tombstone).then_some(&self.payload[..])
    }

    fn headers_iter(&self) -> impl ExactSizeIterator<Item = (&str, &[u8])> {
        self.headers[..self.live_headers]
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_slice()))
    }
}

/// The record→message seam of the Kafka sink: produce exactly one message
/// into `msg` per record. Runs on pipeline threads inside
/// [`KafkaEncoder`]. No I/O, no blocking.
///
/// Errors are record-level unless the encoder itself is broken: return
/// [`ErrorClass::RecordLevel`] for a record that cannot be represented
/// (subject to the sink stage's Skip/Fail policy) and
/// [`ErrorClass::Fatal`] only when every subsequent record would fail
/// identically.
///
/// Implementations must be `Clone` (the terminal stage clones one encoder
/// per shard) and cheap to clone.
///
/// [`ErrorClass::RecordLevel`]: spate_core::error::ErrorClass::RecordLevel
/// [`ErrorClass::Fatal`]: spate_core::error::ErrorClass::Fatal
pub trait MessageEncoder<F: RecFamily>: Send + Clone + 'static {
    /// Fill `msg` (already cleared) from `rec`.
    ///
    /// # Errors
    ///
    /// The sink stage handles the error as for
    /// [`ChunkEncoder::encode`](spate_core::sink::ChunkEncoder::encode): under
    /// `Skip` a record-level error skips the record, and a
    /// [`Fatal`](spate_core::error::ErrorClass::Fatal) error, or any error
    /// under `Fail`, stops the pipeline.
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        msg: &mut KafkaMessage,
    ) -> Result<(), SinkError>;
}

/// Adapts a [`MessageEncoder`] to the framework's [`ChunkEncoder`] seam:
/// runs the message encoder, enforces the `max_message_bytes` guard, and
/// appends the message to the chunk frame in the connector's internal
/// format (parsed back by the writer).
///
/// Oversized records fail with [`ErrorClass::RecordLevel`], honoring the
/// sink stage's error policy (default Skip: drop, count, continue). Keep
/// the limit aligned with the topic/broker `message.max.bytes`; a record
/// passing this guard but exceeding the broker's limit fails the whole
/// batch fatally at the writer instead.
///
/// Construct via [`KafkaSink`](crate::KafkaSink)'s `encoder` and
/// `encoder_with` (which bake the configured limit in) or directly with
/// [`new`](Self::new), setting another limit with
/// [`with_max_message_bytes`](Self::with_max_message_bytes).
///
/// [`ErrorClass::RecordLevel`]: spate_core::error::ErrorClass::RecordLevel
#[derive(Debug)]
pub struct KafkaEncoder<F, M> {
    inner: M,
    max_message_bytes: usize,
    scratch: KafkaMessage,
    _family: PhantomData<fn(F)>,
}

impl<F: RecFamily, M: MessageEncoder<F>> KafkaEncoder<F, M> {
    /// An encoder enforcing librdkafka's default message limit
    /// (1,000,000 bytes).
    #[must_use]
    pub fn new(inner: M) -> Self {
        KafkaEncoder {
            inner,
            max_message_bytes: default_max_message_bytes().as_u64() as usize,
            scratch: KafkaMessage::default(),
            _family: PhantomData,
        }
    }

    /// Enforce `max_message_bytes` (key + payload + headers) in place of
    /// the default.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        self.max_message_bytes = max_message_bytes;
        self
    }
}

impl<F, M: Clone> Clone for KafkaEncoder<F, M> {
    fn clone(&self) -> Self {
        // Fresh scratch per clone: each shard's encoder accumulates
        // independently.
        KafkaEncoder {
            inner: self.inner.clone(),
            max_message_bytes: self.max_message_bytes,
            scratch: KafkaMessage::default(),
            _family: PhantomData,
        }
    }
}

impl<F: RecFamily, M: MessageEncoder<F>> ChunkEncoder<F> for KafkaEncoder<F, M> {
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        buf: &mut BytesMut,
    ) -> Result<(), SinkError> {
        self.scratch.clear();
        self.inner.encode(rec, &mut self.scratch)?;
        let size = self.scratch.guarded_size();
        if size > self.max_message_bytes {
            return Err(SinkError::record_level(format!(
                "message of {size} bytes (key + payload + headers) exceeds \
                     max_message_bytes ({}); raise the sink's limit together \
                     with the topic/broker `message.max.bytes`, or shrink the \
                     record",
                self.max_message_bytes
            )));
        }
        frame::write_message(
            buf,
            self.scratch.key(),
            self.scratch.headers_iter(),
            self.scratch.payload(),
        )
        .map_err(|e| SinkError::record_level(format!("message cannot be framed: {e}")))
    }
}

/// Key extractor over a record that is bytes, for
/// [`KafkaFormatEncoder::with_bytes_key_fn`]: derives an optional message key
/// from those bytes (e.g. a fixed-width prefix or an embedded field). A plain
/// `fn` item, so it is `Copy` and needs no allocation.
pub type BytesKeyFn = for<'r> fn(&'r [u8]) -> Option<&'r [u8]>;

/// Key extractor over a record, for [`KafkaFormatEncoder::with_key_fn`]:
/// derives an optional message key from the record payload. A plain `fn` item, because borrowing families hit the same
/// closure-inference limit as `map_rec` (ADR-0004) and `fn` items are naturally
/// higher-ranked.
pub type KeyFn<F> = for<'r, 'buf> fn(&'r <F as RecFamily>::Rec<'buf>) -> Option<&'r [u8]>;

/// A record's bytes, for a family whose records are bytes.
type BytesView<F> = for<'r, 'buf> fn(&'r <F as RecFamily>::Rec<'buf>) -> &'r [u8];

fn bytes_view<'r, 'buf, F: RecFamily>(payload: &'r F::Rec<'buf>) -> &'r [u8]
where
    for<'b> F::Rec<'b>: AsRef<[u8]>,
{
    payload.as_ref()
}

/// Where each message's key comes from.
enum Key<F: RecFamily> {
    None,
    Record(KeyFn<F>),
    /// `view` carries the `AsRef<[u8]>` bound from the setter, so the encoders
    /// need no bound of their own.
    Bytes {
        key_fn: BytesKeyFn,
        view: BytesView<F>,
    },
}

impl<F: RecFamily> Key<F> {
    /// Set `msg`'s key from `payload`, when there is one.
    fn set<'buf>(&self, payload: &F::Rec<'buf>, msg: &mut KafkaMessage) {
        let key = match self {
            Key::None => None,
            Key::Record(key_fn) => key_fn(payload),
            Key::Bytes { key_fn, view } => key_fn(view(payload)),
        };
        if let Some(key) = key {
            msg.set_key(key);
        }
    }
}

impl<F: RecFamily> Clone for Key<F> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<F: RecFamily> Copy for Key<F> {}

impl<F: RecFamily> fmt::Debug for Key<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Key::None => "None",
            Key::Record(_) => "Record",
            Key::Bytes { .. } => "Bytes",
        })
    }
}

/// Writes any format to Kafka: the [`PayloadEncoder`] writes each message's
/// payload, and a key function, when set, derives its key. Keyless by default.
///
/// [`KafkaSink::encoder`](crate::KafkaSink::encoder) builds a keyless one with
/// the sink's `max_message_bytes` guard; pass a keyed one to
/// [`KafkaSink::encoder_with`](crate::KafkaSink::encoder_with).
///
/// Source message keys do **not** survive deserialization (a record carries
/// only the key *hash* in its metadata), so a Kafka→Kafka pipeline that must
/// preserve keys derives them again here, or carries them in its record type
/// with a custom [`MessageEncoder`]. A custom `MessageEncoder` also sets
/// headers and tombstones, and can fill the payload with a `PayloadEncoder`
/// through [`KafkaMessage::payload_mut`].
///
/// ```
/// use spate_core::deser::BytesPassthrough;
/// use spate_kafka::KafkaFormatEncoder;
///
/// fn first_field(payload: &[u8]) -> Option<&[u8]> {
///     payload.split(|&b| b == b',').next()
/// }
///
/// let encoder = KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(first_field);
/// ```
pub struct KafkaFormatEncoder<F: RecFamily, P> {
    inner: P,
    key: Key<F>,
}

// The bound ties `F` to `P` here, so a key setter takes a plain `fn` item
// without naming the family.
impl<F: RecFamily, P: PayloadEncoder<F>> KafkaFormatEncoder<F, P> {
    /// Messages whose payload `inner` writes, with no key.
    #[must_use]
    pub fn new(inner: P) -> Self {
        KafkaFormatEncoder {
            inner,
            key: Key::None,
        }
    }

    /// Derive each message's key from the record with `key_fn`, in place of
    /// any key function set before.
    #[must_use]
    pub fn with_key_fn(mut self, key_fn: KeyFn<F>) -> Self {
        self.key = Key::Record(key_fn);
        self
    }

    /// Derive each message's key from the record's bytes with `key_fn`, in
    /// place of any key function set before. For a family whose records are
    /// bytes, such as `Owned<Vec<u8>>`.
    #[must_use]
    pub fn with_bytes_key_fn(mut self, key_fn: BytesKeyFn) -> Self
    where
        for<'b> F::Rec<'b>: AsRef<[u8]>,
    {
        self.key = Key::Bytes {
            key_fn,
            view: bytes_view::<F>,
        };
        self
    }
}

impl<F: RecFamily, P: Clone> Clone for KafkaFormatEncoder<F, P> {
    fn clone(&self) -> Self {
        KafkaFormatEncoder {
            inner: self.inner.clone(),
            key: self.key,
        }
    }
}

impl<F: RecFamily, P: fmt::Debug> fmt::Debug for KafkaFormatEncoder<F, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaFormatEncoder")
            .field("inner", &self.inner)
            .field("key", &self.key)
            .finish()
    }
}

impl<F, P> MessageEncoder<F> for KafkaFormatEncoder<F, P>
where
    F: RecFamily,
    P: PayloadEncoder<F> + Clone + 'static,
{
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        msg: &mut KafkaMessage,
    ) -> Result<(), SinkError> {
        self.key.set(&rec.payload, msg);
        self.inner.encode(rec, msg.payload_mut())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::frame::FrameParser;
    use spate_core::deser::{BytesPassthrough, Owned};
    use spate_core::error::ErrorClass;
    use spate_json::{JsonEncoder, JsonFormat};
    use spate_test::record;

    fn single_message(buf: &[u8]) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let messages: Vec<_> = FrameParser::new(buf).map(|m| m.unwrap()).collect();
        assert_eq!(messages.len(), 1);
        (
            messages[0].key.map(<[u8]>::to_vec),
            messages[0].payload.map(<[u8]>::to_vec),
        )
    }

    fn first_four(payload: &[u8]) -> Option<&[u8]> {
        payload.get(..4)
    }

    /// The (key, payload) of the one message `enc` frames for `rec`.
    fn framed<F: RecFamily, M: MessageEncoder<F>>(
        enc: M,
        rec: &Record<F::Rec<'_>>,
    ) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let mut buf = BytesMut::new();
        KafkaEncoder::new(enc).encode(rec, &mut buf).unwrap();
        single_message(&buf)
    }

    #[test]
    fn a_format_encoder_writes_the_payload_with_no_key() {
        let (key, payload) = framed(
            KafkaFormatEncoder::new(BytesPassthrough),
            &record(b"raw bytes".to_vec()),
        );
        assert_eq!(key, None);
        assert_eq!(payload, Some(b"raw bytes".to_vec()));
    }

    #[test]
    fn with_bytes_key_fn_keys_from_the_payload() {
        let (key, payload) = framed(
            KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(first_four),
            &record(b"user-1234:event".to_vec()),
        );
        assert_eq!(key, Some(b"user".to_vec()));
        assert_eq!(payload, Some(b"user-1234:event".to_vec()));
    }

    /// Records that borrow their bytes from the polled buffer.
    struct Slice;
    impl RecFamily for Slice {
        type Rec<'buf> = &'buf [u8];
    }

    #[derive(Clone)]
    struct SlicePassthrough;
    impl PayloadEncoder<Slice> for SlicePassthrough {
        fn encode(&mut self, rec: &Record<&[u8]>, out: &mut BytesMut) -> Result<(), SinkError> {
            out.extend_from_slice(rec.payload);
            Ok(())
        }
    }

    #[test]
    fn with_bytes_key_fn_keys_a_borrowed_record() {
        let polled = b"user-1234:event".to_vec();
        let (key, payload) = framed(
            KafkaFormatEncoder::new(SlicePassthrough).with_bytes_key_fn(first_four),
            &record(&polled[..]),
        );
        assert_eq!(key, Some(b"user".to_vec()));
        assert_eq!(payload, Some(polled));
    }

    /// Writes each record as JSON, for any family that serializes.
    fn json<F>() -> JsonEncoder<F>
    where
        F: RecFamily,
        for<'b> F::Rec<'b>: serde::Serialize,
    {
        JsonFormat::default().encoder().unwrap()
    }

    #[derive(serde::Serialize)]
    struct Order {
        id: String,
    }

    fn order_id(order: &Order) -> Option<&[u8]> {
        Some(order.id.as_bytes())
    }

    /// The key function takes a plain `fn` item, with no family named.
    #[test]
    fn with_key_fn_keys_from_the_record() {
        let (key, payload) = framed(
            KafkaFormatEncoder::new(json::<Owned<Order>>()).with_key_fn(order_id),
            &record(Order { id: "o-1".into() }),
        );
        assert_eq!(key, Some(b"o-1".to_vec()));
        assert_eq!(payload, Some(br#"{"id":"o-1"}"#.to_vec()));
    }

    #[test]
    fn a_key_fn_replaces_the_one_set_before() {
        #[expect(clippy::ptr_arg, reason = "a `KeyFn<Owned<Vec<u8>>>` takes `&Vec<u8>`")]
        fn last_two(payload: &Vec<u8>) -> Option<&[u8]> {
            payload.get(payload.len() - 2..)
        }
        let rec = record(b"abcdef".to_vec());
        let record_last = KafkaFormatEncoder::new(BytesPassthrough)
            .with_bytes_key_fn(first_four)
            .with_key_fn(last_two);
        assert_eq!(framed(record_last, &rec).0, Some(b"ef".to_vec()));
        let bytes_last = KafkaFormatEncoder::new(BytesPassthrough)
            .with_key_fn(last_two)
            .with_bytes_key_fn(first_four);
        assert_eq!(framed(bytes_last, &rec).0, Some(b"abcd".to_vec()));
    }

    /// Writes part of a payload, then fails with its class.
    #[derive(Clone)]
    struct FailsMidway(ErrorClass);
    impl PayloadEncoder<Owned<Vec<u8>>> for FailsMidway {
        fn encode(&mut self, _: &Record<Vec<u8>>, out: &mut BytesMut) -> Result<(), SinkError> {
            out.extend_from_slice(b"half");
            Err(match self.0 {
                ErrorClass::Fatal => SinkError::fatal("broken"),
                _ => SinkError::record_level("refused"),
            })
        }
    }

    /// The stage sees the payload encoder's error with its class, and nothing
    /// reaches the frame.
    #[test]
    fn a_payload_encoder_error_keeps_its_class_and_frames_nothing() {
        for class in [ErrorClass::RecordLevel, ErrorClass::Fatal] {
            let mut enc = KafkaEncoder::new(KafkaFormatEncoder::new(FailsMidway(class)));
            let mut buf = BytesMut::new();
            let err = enc.encode(&record(b"x".to_vec()), &mut buf).unwrap_err();
            assert_eq!(err.class(), class, "{err}");
            assert!(buf.is_empty(), "a failed record was framed");
        }
    }

    /// The payload buffer is reused, and a short payload after a long one
    /// carries none of the long one's bytes.
    #[test]
    fn a_short_payload_after_a_long_one_frames_alone() {
        let mut enc = KafkaEncoder::new(KafkaFormatEncoder::new(BytesPassthrough));
        let mut buf = BytesMut::new();
        enc.encode(&record(b"a much longer payload".to_vec()), &mut buf)
            .unwrap();
        enc.encode(&record(b"short".to_vec()), &mut buf).unwrap();
        let payloads: Vec<_> = FrameParser::new(&buf)
            .map(|m| m.unwrap().payload.map(<[u8]>::to_vec))
            .collect();
        assert_eq!(
            payloads,
            [
                Some(b"a much longer payload".to_vec()),
                Some(b"short".to_vec())
            ]
        );
    }

    /// `Debug` names the payload encoder and the kind of key.
    #[test]
    fn a_format_encoder_debug_names_its_parts() {
        let keyed = KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(first_four);
        assert_eq!(
            format!("{keyed:?}"),
            "KafkaFormatEncoder { inner: BytesPassthrough, key: Bytes }"
        );
        let keyed = KafkaFormatEncoder::new(json::<Owned<Order>>()).with_key_fn(order_id);
        assert!(format!("{keyed:?}").ends_with("key: Record }"), "{keyed:?}");
        let keyless = KafkaFormatEncoder::new(BytesPassthrough);
        assert!(
            format!("{keyless:?}").ends_with("key: None }"),
            "{keyless:?}"
        );
    }

    /// A clone, as the `split` terminal makes per branch, keeps the key
    /// function.
    #[test]
    fn a_cloned_format_encoder_keeps_its_key() {
        let original = KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(first_four);
        let (key, _) = framed(original.clone(), &record(b"user-1".to_vec()));
        assert_eq!(key, Some(b"user".to_vec()));
    }

    /// An encoder's `Debug` gives the last message's sizes and none of its
    /// bytes, which are record content.
    #[test]
    fn an_encoder_debug_shows_sizes_and_no_record_bytes() {
        #[derive(Clone, Debug)]
        struct Stamped;
        impl MessageEncoder<Owned<Vec<u8>>> for Stamped {
            fn encode<'buf>(
                &mut self,
                rec: &Record<Vec<u8>>,
                msg: &mut KafkaMessage,
            ) -> Result<(), SinkError> {
                msg.set_key(&rec.payload);
                msg.add_header("trace", &rec.payload);
                msg.set_payload(&rec.payload);
                Ok(())
            }
        }
        let mut enc = KafkaEncoder::new(Stamped);
        enc.encode(&record(b"secret".to_vec()), &mut BytesMut::new())
            .unwrap();
        let shown = format!("{enc:?}");
        // `b"secret"` as a derived `Debug` of its bytes would print it.
        assert!(!shown.contains("115, 101, 99, 114, 101, 116"), "{shown}");
        assert!(
            shown.contains(
                "scratch: KafkaMessage { key_len: Some(6), headers: 1, payload_len: Some(6) }"
            ),
            "{shown}"
        );
    }

    #[test]
    fn oversized_record_is_record_level() {
        let mut enc =
            KafkaEncoder::new(KafkaFormatEncoder::new(BytesPassthrough)).with_max_message_bytes(8);
        let err = enc
            .encode(&record(vec![0u8; 9]), &mut BytesMut::new())
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
        assert!(
            err.reason().contains("max_message_bytes"),
            "actionable: {err}"
        );
        assert!(
            err.reason().contains("message.max.bytes"),
            "actionable: {err}"
        );
    }

    #[test]
    fn an_encoder_with_no_limit_set_takes_messages_up_to_1_000_000_bytes() {
        let encode = |bytes: usize| {
            KafkaEncoder::new(KafkaFormatEncoder::new(BytesPassthrough))
                .encode(&record(vec![0u8; bytes]), &mut BytesMut::new())
        };
        encode(1_000_000).expect("the limit passes");
        assert_eq!(
            encode(1_000_001).unwrap_err().class(),
            ErrorClass::RecordLevel
        );
    }

    #[test]
    fn size_guard_counts_key_plus_payload() {
        fn whole(payload: &[u8]) -> Option<&[u8]> {
            Some(payload)
        }
        // 5-byte payload alone passes an 8-byte limit; key + payload (10)
        // does not; the guard sums key + payload (+ headers, none here).
        let mut keyless =
            KafkaEncoder::new(KafkaFormatEncoder::new(BytesPassthrough)).with_max_message_bytes(8);
        keyless
            .encode(&record(vec![0u8; 5]), &mut BytesMut::new())
            .unwrap();
        let mut keyed =
            KafkaEncoder::new(KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(whole))
                .with_max_message_bytes(8);
        let err = keyed
            .encode(&record(vec![0u8; 5]), &mut BytesMut::new())
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
    }

    #[test]
    fn size_guard_counts_header_bytes() {
        // A record whose key + payload fits but whose headers push it over the
        // limit must fail record-level here; otherwise the oversized message
        // escapes to the writer and fails the whole batch fatally at the
        // broker (which counts headers).
        #[derive(Clone)]
        struct BigHeader;
        impl MessageEncoder<Owned<Vec<u8>>> for BigHeader {
            fn encode<'buf>(
                &mut self,
                rec: &Record<Vec<u8>>,
                msg: &mut KafkaMessage,
            ) -> Result<(), SinkError> {
                msg.set_payload(&rec.payload);
                msg.add_header("big", &[0u8; 100]);
                Ok(())
            }
        }
        // 5-byte payload alone clears an 80-byte limit; payload + "big" (3) +
        // 100-byte value (108) does not.
        let mut enc = KafkaEncoder::new(BigHeader).with_max_message_bytes(80);
        let err = enc
            .encode(&record(vec![0u8; 5]), &mut BytesMut::new())
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
        assert!(err.reason().contains("headers"), "actionable: {err}");
    }

    #[test]
    fn scratch_reuse_does_not_leak_state_across_records() {
        // A keyed record followed by a keyless one: the second must not
        // inherit the first's key (regression against accumulator reuse).
        fn key_if_marked(payload: &[u8]) -> Option<&[u8]> {
            payload.starts_with(b"K:").then(|| &payload[..1])
        }
        let mut enc = KafkaEncoder::new(
            KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(key_if_marked),
        );
        let mut buf = BytesMut::new();
        enc.encode(&record(b"K:first".to_vec()), &mut buf).unwrap();
        enc.encode(&record(b"second".to_vec()), &mut buf).unwrap();
        let messages: Vec<_> = FrameParser::new(&buf).map(|m| m.unwrap()).collect();
        assert_eq!(messages[0].key, Some(&b"K"[..]));
        assert_eq!(messages[1].key, None, "stale key must not leak");
    }

    #[test]
    fn encoder_is_clone_and_boxable_for_split() {
        // The split terminal boxes branch encoders as
        // `dyn ChunkEncoder<F> + Clone + 'static`; assert the concrete
        // adapter satisfies both halves.
        let enc = KafkaEncoder::new(KafkaFormatEncoder::new(json::<Owned<Vec<u8>>>()));
        let cloned = enc.clone();
        let _boxed: Box<dyn ChunkEncoder<Owned<Vec<u8>>>> = Box::new(cloned);
        let enc = KafkaEncoder::new(KafkaFormatEncoder::new(BytesPassthrough));
        let _boxed: Box<dyn ChunkEncoder<Owned<Vec<u8>>>> = Box::new(enc.clone());
    }
}
