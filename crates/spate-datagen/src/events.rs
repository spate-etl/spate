//! The storefront event model: what a generated record *is*.
//!
//! Three events over one entity. An order is placed, its payment is captured,
//! and some of those payments are refunded, so a pipeline built on this
//! stream has a join to make, a sum to check, and a late-arriving reference to
//! handle.
//!
//! # Why the string fields are `Cow<'static, str>`
//!
//! Generation borrows: a region or a SKU is an entry in [`crate::dims`], so
//! producing an event copies no bytes. Consumption owns: an example decodes
//! these types from JSON or Avro with `serde_deserializer::<StorefrontEvent>()`,
//! and `&'static str` has no `Deserialize` impl to decode *into*. `Cow` is the one
//! spelling that serves both, with `Cow::Borrowed` on the way out and
//! `Cow::Owned` on the way back in. `PartialEq` compares the strings either way, so a
//! round-trip test can assert equality against the value that was generated.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::borrow::Cow;

/// Joins the schemas of records into the JSON of an Avro union.
macro_rules! avro_union {
    ($first:literal $(, $rest:literal)*) => {
        concat!("[", $first, $(",\n", $rest,)* "]")
    };
}

/// Declares each kind of event as its record type and that record's Avro schema.
/// From this list come [`StorefrontEvent`], its two serde forms,
/// [`EVENT_SCHEMA_JSON`] and the branch numbers of the union.
macro_rules! storefront_events {
    ($($(#[$doc:meta])* $kind:ident = $schema:literal,)+) => {
        /// The Avro schema of a [`StorefrontEvent`], as JSON.
        ///
        /// A top-level union of the three record types, the idiomatic Avro
        /// spelling of a sum type, and what `encoding: avro` writes a bare
        /// datum against. The JSON encoding tags the same three shapes with a
        /// `type` field instead.
        pub const EVENT_SCHEMA_JSON: &str = avro_union!($($schema),+);

        /// One event in the storefront stream.
        ///
        /// It reads the payloads of both encodings. The serde format decides
        /// the form that the type reads and writes:
        ///
        /// - A human-readable format, such as JSON, has a `type` field with the
        ///   kind of the event: `order_placed`, `payment_captured` or
        ///   `refund_issued`.
        /// - A binary format, such as Avro, has a plain enum with no `type`
        ///   field. Its variants are in the order of [`EVENT_SCHEMA_JSON`].
        ///
        /// An Avro event is a bad record in these cases:
        ///
        /// - The type is inside a `#[serde(untagged)]` enum or a
        ///   `#[serde(flatten)]` field, which hides the format from it.
        /// - The application calls `apache_avro::util::set_serde_human_readable`
        ///   with `true`, and decodes with `serde_deserializer`.
        #[derive(Clone, Debug, PartialEq, Eq)]
        #[non_exhaustive]
        pub enum StorefrontEvent {
            $($(#[$doc])* $kind($kind),)+
        }

        /// The form of a [`StorefrontEvent`] in a human-readable format.
        #[derive(Deserialize, Serialize)]
        #[serde(remote = "StorefrontEvent", tag = "type", rename_all = "snake_case")]
        enum TaggedForm {
            $($kind($kind),)+
        }

        /// The form of a [`StorefrontEvent`] in a binary format.
        #[derive(Deserialize, Serialize)]
        #[serde(remote = "StorefrontEvent")]
        enum PlainForm {
            $($kind($kind),)+
        }

        /// The branch of each kind in the union of [`EVENT_SCHEMA_JSON`]. Cast
        /// it to an integer for the index.
        #[cfg(feature = "apache-avro")]
        #[derive(Clone, Copy, Debug)]
        pub(crate) enum UnionBranch {
            $($kind,)+
        }
    };
}

// The order is part of the Avro encoding, because a datum names its kind by the
// position in the union. Add a kind at the end.
storefront_events! {
    /// A customer placed an order.
    OrderPlaced = r#"{
  "type": "record",
  "name": "OrderPlaced",
  "namespace": "spate.datagen",
  "fields": [
    {"name": "order_id", "type": "long"},
    {"name": "customer_id", "type": "int"},
    {"name": "region", "type": "string"},
    {"name": "placed_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "lines", "type": {"type": "array", "items": {
      "type": "record",
      "name": "OrderLine",
      "fields": [
        {"name": "sku", "type": "string"},
        {"name": "qty", "type": "int"},
        {"name": "unit_cents", "type": "int"}
      ]
    }}}
  ]
}"#,
    /// The payment for an order that was already placed came through.
    PaymentCaptured = r#"{
  "type": "record",
  "name": "PaymentCaptured",
  "namespace": "spate.datagen",
  "fields": [
    {"name": "order_id", "type": "long"},
    {"name": "amount_cents", "type": "long"}
  ]
}"#,
    /// Part or all of a captured payment was refunded.
    RefundIssued = r#"{
  "type": "record",
  "name": "RefundIssued",
  "namespace": "spate.datagen",
  "fields": [
    {"name": "order_id", "type": "long"},
    {"name": "amount_cents", "type": "long"},
    {"name": "reason", "type": "string"}
  ]
}"#,
}

impl Serialize for StorefrontEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            TaggedForm::serialize(self, serializer)
        } else {
            PlainForm::serialize(self, serializer)
        }
    }
}

impl<'de> Deserialize<'de> for StorefrontEvent {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            TaggedForm::deserialize(deserializer)
        } else {
            PlainForm::deserialize(deserializer)
        }
    }
}

impl StorefrontEvent {
    /// The order this event is about. Every event in the stream carries one,
    /// which is what makes the whole stream partitionable by order.
    #[must_use]
    pub fn order_id(&self) -> u64 {
        match self {
            StorefrontEvent::OrderPlaced(e) => e.order_id,
            StorefrontEvent::PaymentCaptured(e) => e.order_id,
            StorefrontEvent::RefundIssued(e) => e.order_id,
        }
    }
}

/// A new order, with between one and five lines.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct OrderPlaced {
    /// Unique within the whole stream: lanes own disjoint id slices, so no
    /// two lanes can ever mint the same order.
    pub order_id: u64,
    /// Which customer placed it, in `0..`[`CUSTOMERS`](crate::CUSTOMERS).
    pub customer_id: u32,
    /// One of [`REGIONS`](crate::REGIONS).
    pub region: Cow<'static, str>,
    /// Event time, milliseconds since the Unix epoch.
    pub placed_at: i64,
    /// One to five lines; the order's total is their `qty × unit_cents`.
    pub lines: Vec<OrderLine>,
}

/// One line of an order.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct OrderLine {
    /// One of [`SKUS`](crate::SKUS).
    pub sku: Cow<'static, str>,
    /// Units ordered, at least one.
    pub qty: u32,
    /// List price of a single unit, in cents.
    pub unit_cents: u32,
}

/// The payment for an order, always preceded in the same partition by the
/// [`OrderPlaced`] it names.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct PaymentCaptured {
    /// The order being paid for.
    pub order_id: u64,
    /// The order's line total. A downstream sum over [`OrderPlaced::lines`]
    /// must reproduce it.
    pub amount_cents: u64,
}

/// A refund against a payment that was already captured.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct RefundIssued {
    /// The order being refunded.
    pub order_id: u64,
    /// Never more than the captured amount; often a partial refund.
    pub amount_cents: u64,
    /// A short, bounded-cardinality reason string.
    pub reason: Cow<'static, str>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn placed() -> StorefrontEvent {
        StorefrontEvent::OrderPlaced(OrderPlaced {
            order_id: 12,
            customer_id: 7,
            region: Cow::Borrowed("eu-west"),
            placed_at: 1_767_225_600_000,
            lines: vec![OrderLine {
                sku: Cow::Borrowed("KBD-01"),
                qty: 2,
                unit_cents: 7_900,
            }],
        })
    }

    fn one_of_each() -> [StorefrontEvent; 3] {
        [
            placed(),
            StorefrontEvent::PaymentCaptured(PaymentCaptured {
                order_id: 12,
                amount_cents: 15_800,
            }),
            StorefrontEvent::RefundIssued(RefundIssued {
                order_id: 12,
                amount_cents: 500,
                reason: Cow::Borrowed("damaged"),
            }),
        ]
    }

    /// The encoded shape is a contract: a demo pipeline's YAML, a ClickHouse
    /// column list and a docs page all name these keys.
    #[test]
    fn the_json_encoding_is_internally_tagged_snake_case() {
        let json = serde_json::to_string(&placed()).unwrap();
        assert!(
            json.starts_with(r#"{"type":"order_placed","order_id":12"#),
            "{json}"
        );

        let refund = StorefrontEvent::RefundIssued(RefundIssued {
            order_id: 12,
            amount_cents: 500,
            reason: Cow::Borrowed("damaged"),
        });
        assert_eq!(
            serde_json::to_string(&refund).unwrap(),
            r#"{"type":"refund_issued","order_id":12,"amount_cents":500,"reason":"damaged"}"#
        );
    }

    /// What an example does: decode the generated bytes back into these types.
    /// Borrowed-out, owned-back-in has to compare equal, or the `Cow` choice
    /// documented above would be buying nothing.
    #[test]
    fn every_variant_round_trips_through_json() {
        for event in one_of_each() {
            let bytes = serde_json::to_vec(&event).unwrap();
            let back: StorefrontEvent = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(back, event, "round trip changed the value");
            assert_eq!(back.order_id(), 12);
        }
    }

    /// A binary format writes a plain enum, which selects the kind by its
    /// position, and reads the same value back.
    #[cfg(feature = "apache-avro")]
    #[test]
    fn every_variant_round_trips_through_a_binary_format_with_no_tag() {
        use apache_avro::types::Value;

        for (event, branch, name) in one_of_each()
            .into_iter()
            .zip(0..)
            .zip(["OrderPlaced", "PaymentCaptured", "RefundIssued"])
            .map(|((event, branch), name)| (event, branch, name))
        {
            let value = apache_avro::to_value(&event).unwrap();
            let Value::Record(fields) = &value else {
                panic!("an enum with data is a record; got {value:?}");
            };
            assert_eq!(
                fields[0],
                ("type".to_owned(), Value::Enum(branch, name.to_owned()))
            );
            let back: StorefrontEvent = apache_avro::from_value(&value).unwrap();
            assert_eq!(back, event, "round trip changed the value");
        }
    }

    #[test]
    fn an_unknown_tag_is_a_decode_error_rather_than_a_silent_drop() {
        let err = serde_json::from_str::<StorefrontEvent>(r#"{"type":"order_shipped"}"#)
            .expect_err("an unmodelled event type must not decode");
        assert!(err.to_string().contains("order_shipped"), "{err}");
    }
}
