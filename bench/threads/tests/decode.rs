//! Each message decodes through the datum deserializer the pipeline uses, and
//! flattens to the rows the expected count gives it.

use spate_avro::{AvroFormat, AvroFormatConfig, AvroSchemaSection};
use spate_core::checkpoint::AckRef;
use spate_core::deser::{Deserializer, EmitRecord};
use spate_core::record::{Flow, Record};
use spate_test::raw_payload;
use spate_test_support::sensor::SCHEMA;
use spate_threads_bench::{BatchFam, SensorBatch, expected_rows, flatten, message};

/// One row as the test reads it.
struct Read {
    seq: u16,
    name: String,
    scaled: i64,
    region: String,
    batch_ts_ms: i64,
    send_ts_us: i64,
}

/// What the flatten wrote for one message.
#[derive(Default)]
struct Rows(Vec<Read>);

impl<'buf> EmitRecord<'buf, SensorBatch<'buf>> for Rows {
    fn emit(&mut self, rec: Record<SensorBatch<'buf>>) -> Flow {
        flatten(rec.payload, |row| {
            self.0.push(Read {
                seq: row.event_seq,
                name: row.name_upper,
                scaled: row.value_scaled,
                region: row.region.to_owned(),
                batch_ts_ms: row.batch_ts.0,
                send_ts_us: row.send_ts.0,
            });
        });
        Flow::Continue
    }
}

#[test]
fn each_message_decodes_and_flattens_to_its_rows() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let config = AvroFormatConfig::raw(AvroSchemaSection::inline(SCHEMA));
    let mut deser = AvroFormat::new(config, None, rt.handle())
        .expect("the format builds")
        .datum_deserializer::<BatchFam>()
        .expect("the deserializer builds");
    let (ack, _resolved) = AckRef::test_pair();
    for batch_id in [0, 1, 7, 10, 1023, 1024] {
        let datum = message(batch_id);
        let mut rows = Rows::default();
        deser
            .deserialize(&raw_payload(&datum), &ack, &mut rows)
            .expect("the message decodes");
        assert_eq!(
            rows.0.len() as u64,
            expected_rows(batch_id + 1) - expected_rows(batch_id),
            "batch {batch_id}"
        );
        let row = &rows.0[0];
        let seq = u64::from(row.seq);
        assert_eq!(row.name, format!("METRIC_{}", (batch_id * 31 + seq) % 32));
        let value = (batch_id.wrapping_mul(1_000_003) + seq * 97) % 2_147_483_647;
        let value = i64::try_from(value).expect("below 2^31");
        assert_eq!(
            row.scaled,
            value * 1000 / i64::try_from(seq + 1).expect("small")
        );
        let want = if batch_id % 10 == 0 {
            String::new()
        } else {
            format!("region-{}", batch_id % 7)
        };
        assert_eq!(row.region, want, "batch {batch_id}");
        let id = i64::try_from(batch_id).expect("small");
        assert_eq!(row.batch_ts_ms, 1_772_000_000_000 + id);
        assert_eq!(row.send_ts_us, 1_772_000_000_000_000 + id);
    }
}
