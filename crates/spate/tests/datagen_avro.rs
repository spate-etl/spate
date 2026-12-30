//! The Datagen source's Avro payloads through the Avro format.

use spate::avro::{AvroFormat, AvroFormatConfig, AvroSchemaSection};
use spate::checkpoint::Checkpointer;
use spate::datagen::{
    DatagenEncoding, DatagenSource, DatagenSourceConfig, EVENT_SCHEMA_JSON, StorefrontEvent,
};
use spate::deser::{Deserializer, Owned};
use spate::source::{PayloadBatch, Source, SourceCtx, SourceEvent, SourceLane};
use spate_test::{EmitCollector, ack_ref, raw_payload};
use std::time::Duration;

/// The payloads of one bounded run of the source, on one partition.
fn payloads(encoding: DatagenEncoding) -> Vec<Vec<u8>> {
    let mut cfg = DatagenSourceConfig::default();
    cfg.encoding = encoding;
    cfg.partitions = 1;
    cfg.tick_interval = Duration::ZERO;
    cfg.count = Some(512);
    let checkpointer = Checkpointer::new();
    let mut source = DatagenSource::new(cfg).expect("the config validates");
    source
        .open(SourceCtx::new(checkpointer.handle()))
        .expect("open datagen");
    let SourceEvent::LanesAssigned(mut lanes) = source
        .poll_events(Duration::from_millis(1))
        .expect("poll datagen")
    else {
        panic!("the first poll assigns every lane");
    };
    let mut out = Vec::new();
    for lane in &mut lanes {
        while let Some(mut batch) = lane
            .poll(4096, Duration::from_millis(1))
            .expect("poll lane")
        {
            while let Some(payload) = batch.next_payload() {
                out.push(payload.bytes.to_vec());
            }
        }
    }
    out
}

fn decode(
    mut deserializer: impl Deserializer<Owned<StorefrontEvent>>,
    payloads: &[Vec<u8>],
) -> Vec<StorefrontEvent> {
    let mut out = EmitCollector::<StorefrontEvent>::new();
    for bytes in payloads {
        deserializer
            .deserialize(&raw_payload(bytes), &ack_ref(), &mut out)
            .expect("the event decodes");
    }
    out.records.into_iter().map(|r| r.payload).collect()
}

/// `StorefrontEvent` reads the source's Avro payloads with both typed
/// deserializers, into the events that the JSON payloads hold. Regression for
/// #3090.
#[test]
fn a_storefront_event_reads_the_avro_payloads_with_both_deserializers() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let format = AvroFormat::new(
        AvroFormatConfig::raw(AvroSchemaSection::inline(EVENT_SCHEMA_JSON)),
        None,
        runtime.handle(),
    )
    .expect("the source's schema builds a format");
    let expected: Vec<StorefrontEvent> = payloads(DatagenEncoding::Json)
        .iter()
        .map(|bytes| serde_json::from_slice(bytes).expect("the JSON event decodes"))
        .collect();
    let kinds: [fn(&StorefrontEvent) -> bool; 3] = [
        |e| matches!(e, StorefrontEvent::OrderPlaced(_)),
        |e| matches!(e, StorefrontEvent::PaymentCaptured(_)),
        |e| matches!(e, StorefrontEvent::RefundIssued(_)),
    ];
    assert!(
        kinds.iter().all(|kind| expected.iter().any(kind)),
        "the run has every kind of event"
    );

    let avro = payloads(DatagenEncoding::Avro);
    assert_eq!(decode(format.serde_deserializer(), &avro), expected);
    assert_eq!(
        decode(format.serde_datum_deserializer().unwrap(), &avro),
        expected
    );
}
