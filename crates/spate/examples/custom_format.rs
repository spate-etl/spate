//! A format of your own that writes as well as reads: storefront payments as
//! one `order_id=… amount_cents=… currency=…` line per payload.
//!
//! It shows the parts a format that writes has to get right:
//!
//! - one config holds every key, and one hub reads it and hands out both the
//!   deserializer and the payload encoder;
//! - `encoder()` refuses a key only reading uses, here `on_error`, when it is
//!   set away from its default, at the key's path in the pipeline file;
//! - the encoder writes one self-contained payload per record, with no line
//!   feed, and fails a record it cannot write without its content in the
//!   error;
//! - a test reads every payload back through the format's own deserializer.
//!
//! A message sink, such as Kafka's, takes the encoder through
//! `KafkaSink::encoder`. This example calls it directly, so it needs nothing
//! running:
//!
//! ```sh
//! cargo run -p spate --example custom_format
//! ```

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  extending
// INDEX-GOAL:  write a format that a message sink writes and its own deserializer reads back
// INDEX-TECH:  no infrastructure
// INDEX-NEEDS: nothing

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use serde::Deserialize;
use spate::bytes::BytesMut;
use spate::checkpoint::AckRef;
use spate::config::{ComponentConfig, ConfigError, ErrorPolicyWire, SectionPath};
use spate::deser::{Deserializer, EmitRecord};
use spate::error::{DeserError, SinkError};
use spate::prelude::*;
use spate::record::{RawPayload, Record};
use spate::sink::PayloadEncoder;
use std::fmt::Write as _;

/// The key the format's section sits under, and its `component_type`.
const COMPONENT_TYPE: &str = "kv";

/// The pipeline file. The sink's `encoder:` block holds the format's
/// options, kept out of `format!` so the page that transcludes it shows the
/// text a pipeline file holds.
const SINK: &str = r#"
# ANCHOR: section
sink:
  capture: {}
  encoder:
    kv:
      separator: ";"
# ANCHOR_END: section
"#;

fn config_yaml() -> String {
    format!(
        r#"
pipeline: {{ name: kv-format-demo, threads: 1 }}
admin: {{ listen: none }}
metrics: {{ exporter: none }}
source: {{ scripted: {{}} }}
{SINK}"#
    )
}

/// One payment.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Payment {
    order_id: u64,
    amount_cents: u64,
    currency: String,
}

// ANCHOR: config
/// The body of a `kv` section, under `deserializer:` or a sink's `encoder:`.
/// Every key has a default, so `kv: {}` is a complete section, and an
/// unknown key is refused.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct KvFormatConfig {
    /// The byte between fields, read and written.
    separator: char,
    /// What a bad payload does when read. Only reading uses it.
    on_error: ErrorPolicyWire,
}

impl Default for KvFormatConfig {
    fn default() -> Self {
        KvFormatConfig {
            separator: ' ',
            on_error: ErrorPolicyWire::Skip,
        }
    }
}

/// The format: one config, read once, and the parts that use it.
#[derive(Debug)]
struct KvFormat {
    config: KvFormatConfig,
    separator: u8,
    /// Where the section sits, so an error names the key's full path.
    at: SectionPath,
}

impl KvFormat {
    /// Read a `kv` section, refusing one under another format's key. The
    /// format reads no remote system, so it refuses a section that names a
    /// store.
    fn from_component_config(section: &ComponentConfig) -> Result<KvFormat, ConfigError> {
        let config: KvFormatConfig = section.deserialize_kind(COMPONENT_TYPE)?;
        section.refuse_store()?;
        let at = section.path();
        let separator = u8::try_from(config.separator)
            .ok()
            .filter(|b| b.is_ascii() && !matches!(b, b'=' | b'\n' | b'\r'))
            .ok_or_else(|| {
                at.invalid(
                    "separator",
                    "must be one ASCII byte other than `=`, CR or LF",
                )
            })?;
        Ok(KvFormat {
            config,
            separator,
            at,
        })
    }
}
// ANCHOR_END: config

// ANCHOR: hub
impl KvFormat {
    /// The deserializer for this section.
    fn deserializer(&self) -> KvDeserializer {
        KvDeserializer {
            separator: self.separator,
        }
    }

    /// The payload encoder for this section. A key only reading uses, set
    /// away from its default, is refused: it would change nothing written.
    fn encoder(&self) -> Result<KvEncoder, ConfigError> {
        if self.config.on_error != KvFormatConfig::default().on_error {
            return Err(self.at.read_only("on_error"));
        }
        Ok(KvEncoder {
            separator: self.separator,
        })
    }
}
// ANCHOR_END: hub

// ANCHOR: encoder
/// Writes a [`Payment`] as one line with no line feed. A message sink clones
/// it once per pipeline thread.
#[derive(Clone, Debug)]
struct KvEncoder {
    separator: u8,
}

impl PayloadEncoder<Owned<Payment>> for KvEncoder {
    fn encode<'buf>(&mut self, rec: &Record<Payment>, out: &mut BytesMut) -> Result<(), SinkError> {
        let p = &rec.payload;
        // A currency holding the separator, `=` or a line break would read
        // back as something else. The error names the field and holds none
        // of its bytes, so a log line built from it carries no record content.
        let breaks = |b: u8| matches!(b, b'=' | b'\n' | b'\r') || b == self.separator;
        if p.currency.is_empty() || p.currency.bytes().any(breaks) {
            return Err(SinkError::record_level(
                "kv: `currency` is empty or holds the separator, `=` or a line break",
            ));
        }
        // Append after any bytes already in `out`; writing to a `BytesMut`
        // cannot fail.
        let sep = char::from(self.separator);
        let _ = write!(
            out,
            "order_id={}{sep}amount_cents={}{sep}currency={}",
            p.order_id, p.amount_cents, p.currency
        );
        Ok(())
    }
}
// ANCHOR_END: encoder

/// Reads one [`Payment`] per payload, as [`KvEncoder`] writes it.
#[derive(Clone, Debug)]
struct KvDeserializer {
    separator: u8,
}

impl KvDeserializer {
    fn decode(&self, bytes: &[u8]) -> Option<Payment> {
        let line = std::str::from_utf8(bytes).ok()?;
        let mut fields = line.split(char::from(self.separator));
        let mut value = |key: &str| fields.next()?.strip_prefix(key)?.strip_prefix('=');
        let payment = Payment {
            order_id: value("order_id")?.parse().ok()?,
            amount_cents: value("amount_cents")?.parse().ok()?,
            currency: value("currency")?.to_owned(),
        };
        fields.next().is_none().then_some(payment)
    }
}

impl Deserializer<Owned<Payment>> for KvDeserializer {
    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, Payment>,
    ) -> Result<(), DeserError> {
        let payload = self
            .decode(raw.bytes)
            .ok_or_else(|| DeserError::malformed("kv: the payload is not one payment line"))?;
        let _ = out.emit(Record {
            payload,
            meta: raw.meta(),
            ack: ack.clone(),
        });
        Ok(())
    }
}

fn payments() -> Vec<Payment> {
    [(1, 1299, "EUR"), (2, 500, "GBP"), (3, 750, "USD")]
        .into_iter()
        .map(|(order_id, amount_cents, currency)| Payment {
            order_id,
            amount_cents,
            currency: currency.to_owned(),
        })
        .collect()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pipeline = Pipeline::from_config(PipelineConfig::from_str(&config_yaml())?)?;

    // ANCHOR: claim
    // The sink's `encoder:` block, which this pipeline declares.
    let section = pipeline
        .claim_encoder("default")?
        .ok_or("this pipeline's sink declares an `encoder:` block")?;
    let kv = KvFormat::from_component_config(section)?;
    let mut encoder = kv.encoder()?;
    // ANCHOR_END: claim

    // The same section's deserializer reads each payload back.
    let reader = kv.deserializer();
    for payment in payments() {
        let mut out = BytesMut::new();
        encoder.encode(&spate_test::record(payment.clone()), &mut out)?;
        println!("{}", String::from_utf8_lossy(&out));
        if reader.decode(&out) != Some(payment) {
            return Err("a payment did not read back".into());
        }
    }

    // `on_error` changes nothing written, so the encoder refuses it at its
    // path in the pipeline file.
    let read_only = spate_test::component_config(COMPONENT_TYPE, "on_error: fail");
    let refused = KvFormat::from_component_config(&read_only)?
        .encoder()
        .expect_err("on_error is read only");
    println!("refused: {refused}");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate::error::SinkErrorKind;
    use spate_test::{EmitCollector, ack_ref, raw_payload, record};

    /// The example is a test too: `main` runs clean.
    #[test]
    fn runs_to_completion() {
        super::main().expect("the example must run clean");
    }

    /// A section that names a store is refused at its `store` key.
    #[test]
    fn a_section_naming_a_store_is_refused() {
        let stored = spate_test::component_config(COMPONENT_TYPE, "{}").with_store_name("files");
        let err = KvFormat::from_component_config(&stored).expect_err("a store is refused");
        assert_eq!(
            err.to_string(),
            "kv.store: this component reaches no remote system and takes no store; \
             remove `store:`"
        );
    }

    // ANCHOR: round_trip
    /// Every payload the encoder writes reads back, through the format's own
    /// deserializer, as the record it was written from.
    #[test]
    fn every_payment_reads_back() {
        let section = spate_test::component_config(COMPONENT_TYPE, "separator: ';'");
        let kv = KvFormat::from_component_config(&section).expect("the section is valid");
        let (mut encoder, mut deserializer) = (kv.encoder().expect("writable"), kv.deserializer());
        for payment in payments() {
            let mut out = BytesMut::from(&b"kept"[..]);
            encoder
                .encode(&record(payment.clone()), &mut out)
                .expect("a payment encodes");
            assert_eq!(
                &out[..4],
                b"kept",
                "the encoder appends after existing bytes"
            );
            assert!(!out.ends_with(b"\n"), "a payload holds no line feed");
            let mut got = EmitCollector::new();
            deserializer
                .deserialize(&raw_payload(&out[4..]), &ack_ref(), &mut got)
                .expect("the payload decodes");
            assert_eq!(got.records.len(), 1, "one record per payload");
            assert_eq!(got.records.remove(0).payload, payment);
        }
    }
    // ANCHOR_END: round_trip

    /// A record that cannot be written fails alone, and its error holds none
    /// of its content.
    #[test]
    fn an_unwritable_currency_fails_its_record() {
        let section = spate_test::component_config(COMPONENT_TYPE, "{}");
        let mut encoder = KvFormat::from_component_config(&section)
            .and_then(|kv| kv.encoder())
            .expect("the default config writes");
        let payment = Payment {
            order_id: 1,
            amount_cents: 1,
            currency: "EU R".to_owned(),
        };
        let err = encoder
            .encode(&record(payment), &mut BytesMut::new())
            .expect_err("a currency holding the separator");
        assert!(!err.to_string().contains("EU R"), "{err}");
        assert_eq!(
            err.kind(),
            SinkErrorKind::RecordLevel,
            "one bad record does not stop the pipeline"
        );
    }

    /// `on_error` away from its default is refused at its path, and at its
    /// default it is accepted.
    #[test]
    fn a_read_only_key_is_refused_away_from_its_default() {
        let set = spate_test::component_config(COMPONENT_TYPE, "on_error: fail");
        let err = KvFormat::from_component_config(&set)
            .and_then(|kv| kv.encoder())
            .expect_err("on_error is read only");
        assert!(err.to_string().contains("on_error"), "{err}");
        let default = spate_test::component_config(COMPONENT_TYPE, "on_error: skip");
        assert!(
            KvFormat::from_component_config(&default)
                .and_then(|kv| kv.encoder())
                .is_ok()
        );
    }
}
