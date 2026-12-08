//! Avro datums for test and bench fixtures.

use apache_avro::Schema;
use apache_avro::types::Value;
use apache_avro::writer::datum::GenericDatumWriter;

/// `value` encoded under `schema` as a bare datum, with no container or wire
/// framing.
///
/// # Panics
///
/// Panics if `schema` cannot build a writer or `value` does not match it.
#[must_use]
#[track_caller]
pub fn avro_datum(schema: &Schema, value: impl Into<Value>) -> Vec<u8> {
    // A `match`, so the panic reports the caller: a closure does not inherit
    // `#[track_caller]`.
    match GenericDatumWriter::builder(schema)
        .build()
        .and_then(|writer| writer.write_value_to_vec(value))
    {
        Ok(datum) => datum,
        Err(e) => panic!("the fixture value does not encode under its schema: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::reader::datum::GenericDatumReader;

    /// A datum reads back under the same schema as the value that wrote it.
    #[test]
    fn a_datum_reads_back_as_its_value() {
        let schema = Schema::parse_str(
            r#"{"type":"record","name":"R","fields":[
                {"name":"id","type":"long"},{"name":"name","type":"string"}]}"#,
        )
        .unwrap();
        let value = Value::Record(vec![
            ("id".into(), Value::Long(-7)),
            ("name".into(), Value::String("héllo".into())),
        ]);

        let datum = avro_datum(&schema, value.clone());

        let read = GenericDatumReader::builder(&schema)
            .build()
            .unwrap()
            .read_value(&mut datum.as_slice())
            .unwrap();
        assert_eq!(read, value);
    }

    /// A value that does not match its schema panics at the fixture's call,
    /// so the report names the fixture that failed.
    #[test]
    fn a_failed_encode_reports_the_callers_line() {
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None));
        let hook_seen = std::sync::Arc::clone(&seen);
        std::panic::set_hook(Box::new(move |info| {
            *hook_seen.lock().unwrap() = info.location().map(|l| (l.file().to_owned(), l.line()));
        }));
        let schema = Schema::parse_str(r#""long""#).unwrap();

        let call_line = line!() + 1;
        let result = std::panic::catch_unwind(|| avro_datum(&schema, Value::String("x".into())));

        drop(std::panic::take_hook());
        assert!(result.is_err());
        assert_eq!(
            seen.lock().unwrap().clone(),
            Some((file!().to_owned(), call_line))
        );
    }
}
