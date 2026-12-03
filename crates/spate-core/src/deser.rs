//! Deserialization contract: one borrowed payload in, 0..N records out,
//! push-style.
//!
//! The [`RecFamily`] lifetime→type family lets a lifetime-parameterized
//! record type cross generic and dyn boundaries (ADR-0013). Deserializers
//! for borrowing record types implement `Deserializer<F>` for a family `F`
//! whose `Rec<'buf>` borrows the payload buffer; owned record types use
//! the provided [`Owned`] family.

use crate::checkpoint::AckRef;
#[cfg(not(loom))]
use crate::config::ConfigError;
use crate::error::DeserError;
#[cfg(not(loom))]
use crate::framing::FramingContract;
use crate::metrics::Meter;
use crate::record::{Attributes, Flow, RawPayload, Record};

/// Maps a payload-buffer lifetime to the deserialized record type.
///
/// The family tag itself is `'static`, a type-level function that is never
/// instantiated. Chains stay nameable and `Send` while the records they
/// process borrow ephemeral buffers.
pub trait RecFamily: 'static {
    /// The record type produced for payloads borrowing `'buf`.
    type Rec<'buf>: Send;
}

/// Family for record types that do not borrow (owned payloads).
#[derive(Debug)]
pub struct Owned<T>(std::marker::PhantomData<fn() -> T>);

impl<T: Send + 'static> RecFamily for Owned<T> {
    type Rec<'buf> = T;
}

/// Push-style receiver for deserialized records (0..N per payload).
pub trait EmitRecord<'buf, T> {
    /// Hand one record to the chain. A [`Flow::Blocked`] return means
    /// downstream is full; the deserializer stops emitting and the driver
    /// retries the batch from the current payload cursor.
    fn emit(&mut self, rec: Record<T>) -> Flow;
}

/// One borrowed payload in, 0..N records out through `out`.
///
/// Dyn-compatible for a concrete family (the only generic on the method is a
/// lifetime). Zero emissions is valid (tombstones, empty envelopes). An error
/// is subject to the stage's `ErrorPolicy`, except
/// [`DeserErrorKind::NotReady`](crate::error::DeserErrorKind::NotReady), which
/// holds the batch for a replay, and
/// [`DeserErrorKind::Fatal`](crate::error::DeserErrorKind::Fatal), which stops
/// the pipeline.
pub trait Deserializer<F: RecFamily>: Send {
    /// Decode `raw`, emitting each resulting record with the payload's
    /// metadata and a clone of `ack`.
    ///
    /// # Errors
    ///
    /// The stage handles an error as the trait says. Under the `Skip` policy
    /// only the records not yet emitted are lost, because each emitted record
    /// has already gone downstream. Return `NotReady` and `Fatal` before
    /// emitting any record.
    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, F::Rec<'buf>>,
    ) -> Result<(), DeserError>;

    /// The key this deserializer registers under (`"json"`, `"avro"`). It is
    /// the `component_type` label on the chain's `spate_deser_*` series and
    /// the namespace of the `Meter` the deserializer receives, scoped
    /// `spate_<component_type>_deser_*`. A key whose first `_` segment is a
    /// reserved root or `custom` gets no `Meter`.
    ///
    /// A deserializer that wraps another returns the inner one's type.
    fn component_type(&self) -> &str;

    /// Receive the [`DeserMetricsCtx`] for this deserializer's own metric
    /// families. A chain's
    /// [`with_metrics`](crate::ops::ChainBuilder::with_metrics) calls it once
    /// per chain; resolve handles here, never on the per-record path. The
    /// default ignores it.
    ///
    /// A deserializer that wraps another passes it on.
    fn attach_metrics(&mut self, _cx: DeserMetricsCtx) {}

    /// Accept or refuse a source that frames its payloads as `source`. The
    /// runtime calls it once per chain at start with the source's
    /// [`framing_contract`](crate::source::Source::framing_contract), and a
    /// refusal stops the run before the source opens.
    ///
    /// A deserializer that splits one payload into several records should
    /// refuse [`FramingContract::PerRecord`], since that source has already
    /// split them. The default accepts every contract, which fits a deserializer
    /// that decodes one record per payload.
    ///
    /// A deserializer that wraps another passes it on.
    ///
    /// # Errors
    ///
    /// The [`ConfigError`] the run returns, naming what to change.
    // `config` is out of loom model builds, and no loom model starts a run.
    #[cfg(not(loom))]
    fn check_source_framing(&self, _source: FramingContract) -> Result<(), ConfigError> {
        Ok(())
    }
}

/// What a chain hands its deserializer for the deserializer's own metric
/// families, through [`Deserializer::attach_metrics`].
#[derive(Debug)]
#[non_exhaustive]
pub struct DeserMetricsCtx {
    /// Scoped `spate_<component_type>_deser_*` and pre-labeled with the
    /// pipeline, the chain's `<component>.deserializer` and the deserializer's
    /// [`component_type`](Deserializer::component_type). `None` when that type
    /// cannot scope a family: `"custom"` or a reserved root opts out
    /// silently, and a value whose first `_` segment is one of them
    /// (`"queue_reader"`) or that is malformed is logged and also yields
    /// `None`.
    pub meter: Option<Meter>,
}

impl DeserMetricsCtx {
    /// Context carrying `meter`. Deserializers outside this crate construct it
    /// here, as the struct is `#[non_exhaustive]`.
    ///
    /// # Examples
    ///
    /// ```
    /// use spate_core::deser::DeserMetricsCtx;
    /// use spate_core::metrics::{Meter, render_local};
    ///
    /// let meter = Meter::new("orders", "main.deserializer", "probe").with_namespace("probe");
    /// let cx = DeserMetricsCtx::new(Some(meter));
    /// let meter = cx.meter.expect("a scoped Meter");
    /// let text = render_local(|| meter.counter("drops_total", &[]).increment(1));
    /// assert!(text.lines().any(|l| {
    ///     l == r#"spate_probe_drops_total{pipeline="orders",component="main.deserializer",component_type="probe"} 1"#
    /// }));
    /// ```
    #[must_use]
    pub fn new(meter: Option<Meter>) -> Self {
        DeserMetricsCtx { meter }
    }
}

/// Passthrough deserializer: yields the raw bytes as owned `Vec<u8>`
/// records. Useful for byte-oriented pipelines and tests. Its
/// `component_type` is `passthrough`.
#[derive(Clone, Copy, Debug, Default)]
pub struct BytesPassthrough;

/// The key [`BytesPassthrough`] reports.
const COMPONENT_TYPE: &str = "passthrough";

impl Deserializer<Owned<Vec<u8>>> for BytesPassthrough {
    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, Vec<u8>>,
    ) -> Result<(), DeserError> {
        let _ = out.emit(Record {
            payload: raw.bytes.to_vec(),
            meta: raw.meta(),
            ack: ack.clone(),
        });
        Ok(())
    }
}

/// A record and the attributes of the payload it came from, emitted by
/// [`WithAttributes`].
#[derive(Debug)]
pub struct Attributed<'buf, T> {
    /// The payload's headers, topic and object.
    pub attributes: Attributes<'buf>,
    /// The record the wrapped deserializer emitted.
    pub value: T,
}

/// The family of [`WithAttributes`]' records: `F`'s record beside the
/// payload's attributes.
///
/// It borrows the payload, so a chain over it offers `map_rec` and
/// `try_map_rec` in place of `map` and `try_map`.
#[derive(Debug)]
pub struct AttributedFamily<F>(std::marker::PhantomData<fn() -> F>);

impl<F: RecFamily> RecFamily for AttributedFamily<F> {
    type Rec<'buf> = Attributed<'buf, F::Rec<'buf>>;
}

/// Wraps a deserializer so each record it emits carries the attributes of
/// the payload it came from, for the operators after it to read.
///
/// It reports the wrapped deserializer's `component_type`, and passes
/// metrics, the framing check and every error through unchanged.
///
/// # Examples
///
/// A chain keeps the records whose payload carried a `traceparent` header,
/// then maps each one back to its value with a `fn` item.
///
/// ```
/// use spate_core::deser::{Attributed, BytesPassthrough, Owned, WithAttributes};
///
/// fn traced(rec: &Attributed<'_, Vec<u8>>) -> bool {
///     rec.attributes.last("traceparent").is_some()
/// }
///
/// fn value_of(rec: Attributed<'_, Vec<u8>>) -> Vec<u8> {
///     rec.value
/// }
///
/// let _traced = spate_core::ops::chain(WithAttributes(BytesPassthrough))
///     .filter(traced)
///     .map_rec::<Owned<Vec<u8>>, _>(value_of);
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct WithAttributes<D>(pub D);

/// Hands each record the wrapped deserializer emits on, with the payload's
/// attributes beside it.
struct AttachAttributes<'a, 'buf, T> {
    attributes: Attributes<'buf>,
    out: &'a mut dyn EmitRecord<'buf, Attributed<'buf, T>>,
}

impl<'buf, T> EmitRecord<'buf, T> for AttachAttributes<'_, 'buf, T> {
    #[inline]
    fn emit(&mut self, rec: Record<T>) -> Flow {
        let attributes = self.attributes;
        self.out
            .emit(rec.map(|value| Attributed { attributes, value }))
    }
}

impl<F: RecFamily, D: Deserializer<F>> Deserializer<AttributedFamily<F>> for WithAttributes<D> {
    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, Attributed<'buf, F::Rec<'buf>>>,
    ) -> Result<(), DeserError> {
        let mut attach = AttachAttributes {
            attributes: raw.attributes,
            out,
        };
        self.0.deserialize(raw, ack, &mut attach)
    }

    fn component_type(&self) -> &str {
        self.0.component_type()
    }

    fn attach_metrics(&mut self, cx: DeserMetricsCtx) {
        self.0.attach_metrics(cx);
    }

    #[cfg(not(loom))]
    fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
        self.0.check_source_framing(source)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::record::{OwnedAttributes, PartitionId};

    struct Sink(Vec<Vec<u8>>);
    impl EmitRecord<'_, Vec<u8>> for Sink {
        fn emit(&mut self, rec: Record<Vec<u8>>) -> Flow {
            self.0.push(rec.payload);
            Flow::Continue
        }
    }

    #[test]
    fn passthrough_emits_one_owned_record() {
        let (ack, _rx) = AckRef::test_pair();
        let raw = RawPayload::new(b"abc", PartitionId(0), 1, 2);
        let mut sink = Sink(Vec::new());
        BytesPassthrough.deserialize(&raw, &ack, &mut sink).unwrap();
        assert_eq!(sink.0, vec![b"abc".to_vec()]);
    }
    /// Collects what [`WithAttributes`] emits, answering each with `flow`.
    struct AttributedSink {
        flow: Flow,
        seen: Vec<(Vec<u8>, Option<Vec<u8>>, i64)>,
        acks: Vec<AckRef>,
    }

    impl<'buf> EmitRecord<'buf, Attributed<'buf, Vec<u8>>> for AttributedSink {
        fn emit(&mut self, rec: Record<Attributed<'buf, Vec<u8>>>) -> Flow {
            let trace = rec
                .payload
                .attributes
                .last("trace")
                .and_then(|h| h.value)
                .map(<[u8]>::to_vec);
            self.seen.push((rec.payload.value, trace, rec.meta.offset));
            self.acks.push(rec.ack);
            self.flow
        }
    }

    #[test]
    fn with_attributes_emits_attributes_and_value() {
        let (ack, ack_rx) = AckRef::test_pair();
        let owned = OwnedAttributes::new().with_header(b"trace", Some(b"t-1"));
        let raw =
            RawPayload::new(b"abc", PartitionId(2), 7, 8).with_attributes(owned.as_attributes());
        let mut sink = AttributedSink {
            flow: Flow::Continue,
            seen: Vec::new(),
            acks: Vec::new(),
        };
        WithAttributes(BytesPassthrough)
            .deserialize(&raw, &ack, &mut sink)
            .unwrap();
        assert_eq!(sink.seen, vec![(b"abc".to_vec(), Some(b"t-1".to_vec()), 7)]);
        drop(ack);
        assert!(
            ack_rx.try_recv().is_err(),
            "the emitted record holds its share of the ack"
        );
        drop(sink);
        assert!(
            ack_rx.try_recv().is_ok(),
            "the batch resolves once the record drops"
        );
    }

    /// Emits one record, and records the flow the emitter answered with.
    struct ReportsFlow {
        answered: Option<Flow>,
    }

    impl Deserializer<Owned<Vec<u8>>> for ReportsFlow {
        fn component_type(&self) -> &str {
            "inner"
        }

        fn deserialize<'buf>(
            &mut self,
            raw: &RawPayload<'buf>,
            ack: &AckRef,
            out: &mut dyn EmitRecord<'buf, Vec<u8>>,
        ) -> Result<(), DeserError> {
            self.answered = Some(out.emit(Record {
                payload: raw.bytes.to_vec(),
                meta: raw.meta(),
                ack: ack.clone(),
            }));
            Ok(())
        }
    }

    #[test]
    fn with_attributes_passes_flow_through() {
        let (ack, _rx) = AckRef::test_pair();
        let raw = RawPayload::new(b"abc", PartitionId(0), 0, 0);
        let mut sink = AttributedSink {
            flow: Flow::Blocked,
            seen: Vec::new(),
            acks: Vec::new(),
        };
        let mut wrapped = WithAttributes(ReportsFlow { answered: None });
        assert_eq!(wrapped.component_type(), "inner");
        wrapped.deserialize(&raw, &ack, &mut sink).unwrap();
        assert_eq!(wrapped.0.answered, Some(Flow::Blocked));
    }

    /// Refuses a per-record source, reports `NotReady`, and records that it
    /// received its metrics context.
    #[derive(Default)]
    struct Particular {
        attached: bool,
    }

    impl Deserializer<Owned<Vec<u8>>> for Particular {
        fn component_type(&self) -> &str {
            "particular"
        }

        fn deserialize<'buf>(
            &mut self,
            _raw: &RawPayload<'buf>,
            _ack: &AckRef,
            _out: &mut dyn EmitRecord<'buf, Vec<u8>>,
        ) -> Result<(), DeserError> {
            Err(DeserError::not_ready("schema fetch in flight"))
        }

        fn attach_metrics(&mut self, _cx: DeserMetricsCtx) {
            self.attached = true;
        }

        fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
            match source {
                FramingContract::PerRecord => {
                    Err(crate::config::SectionPath::deserializer("particular")
                        .error("refuses a per-record source"))
                }
                FramingContract::WholePayload => Ok(()),
            }
        }
    }

    #[test]
    fn with_attributes_passes_methods_through() {
        let mut wrapped = WithAttributes(Particular::default());
        assert_eq!(wrapped.component_type(), "particular");
        assert!(
            wrapped
                .check_source_framing(FramingContract::PerRecord)
                .is_err()
        );
        assert!(
            wrapped
                .check_source_framing(FramingContract::WholePayload)
                .is_ok()
        );
        wrapped.attach_metrics(DeserMetricsCtx::new(None));
        assert!(wrapped.0.attached);
        let (ack, _rx) = AckRef::test_pair();
        let raw = RawPayload::new(b"abc", PartitionId(0), 0, 0);
        let mut sink = AttributedSink {
            flow: Flow::Continue,
            seen: Vec::new(),
            acks: Vec::new(),
        };
        let err = wrapped.deserialize(&raw, &ack, &mut sink).unwrap_err();
        assert_eq!(err.kind(), crate::error::DeserErrorKind::NotReady);
        assert!(sink.seen.is_empty());
    }

    #[test]
    fn attributed_rec_is_send() {
        fn assert_send<T: Send>() {}
        assert_send::<<AttributedFamily<Owned<Vec<u8>>> as RecFamily>::Rec<'_>>();
    }
}
