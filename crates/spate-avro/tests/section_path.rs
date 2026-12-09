//! An `avro` section is read only under the `avro` key, and each refusal
//! names the keys under the path where the section sits.

use serde::Deserialize;
use spate_avro::{AvroFormat, AvroFormatConfig};
use spate_core::config::{
    ComponentConfig, ConfigError, MetricsExporter, PipelineConfig, PipelineSection, YamlValue,
};
use spate_core::pipeline::Pipeline;
use spate_test::component_config;

const SCHEMA: &str = r#"{"type":"record","name":"E","fields":[{"name":"id","type":"long"}]}"#;

/// A schema the value and serde paths accept and the datum path does not.
const DURATION: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":{"type":"fixed","name":"F","size":12,"logicalType":"duration"}}]}"#;

#[derive(Debug, Deserialize)]
struct E {
    #[expect(dead_code, reason = "decoded, never read")]
    id: i64,
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// A pipeline whose single sink declares `encoder: { avro: <yaml> }`, for
/// claiming the block as a placed section.
fn pipeline_with_encoder(yaml: &str) -> Pipeline {
    let empty = || YamlValue::Mapping(Default::default());
    let mut cfg = PipelineConfig::new(
        PipelineSection::new(spate_test::unique_name("avro-section-path")),
        ComponentConfig::new("memory", empty()),
        ComponentConfig::new("memory", empty()),
    )
    .with_encoder("default", component_config("avro", yaml));
    cfg.admin.listen = None;
    cfg.metrics.exporter = MetricsExporter::None;
    Pipeline::from_config(cfg).unwrap()
}

/// The `avro` block claimed from the pipeline's sink.
fn encoder(pipeline: &Pipeline) -> &ComponentConfig {
    pipeline
        .claim_encoder("default")
        .unwrap()
        .expect("declared")
}

fn refusal<T>(result: Result<T, ConfigError>) -> String {
    result.map(|_| ()).unwrap_err().to_string()
}

#[test]
fn from_component_config_refuses_a_section_keyed_for_another_format() {
    let rt = runtime();
    let section = component_config(
        "json",
        &format!("mode: raw\nschema: {{inline: '{SCHEMA}'}}"),
    );
    let expected = "json: names `json`, but the component reading it takes `avro`; name it `avro:`";
    assert_eq!(
        refusal(AvroFormatConfig::from_component_config(&section)),
        expected
    );
    assert_eq!(
        refusal(AvroFormat::from_component_config(&section, rt.handle())),
        expected
    );
}

/// Every refusal a section can reach, read from a sink's `encoder:` block,
/// starts at `sink.encoder.avro`.
#[test]
fn an_error_names_the_section_it_sits_in() {
    let missing = "/nonexistent-spate-2647";
    let duplicate = spate_avro::DUPLICATE_NAME_SCHEMA;
    let fixed = format!("mode: raw\nschema: {{inline: '{SCHEMA}'}}");
    let build_cases: [(String, String); 8] = [
        (
            "mode: raw".into(),
            "schema: is required in mode `raw`".into(),
        ),
        (
            "mode: raw\nschema: {}".into(),
            "schema: needs exactly one of `inline` or `path`".into(),
        ),
        (
            format!("mode: raw\nschema: {{path: {missing}/e.avsc}}"),
            format!("schema: {missing}/e.avsc: "),
        ),
        (
            format!("{fixed}\nreader_schema: {{inline: 'not json'}}"),
            "reader_schema: failed to parse".into(),
        ),
        (
            format!("{fixed}\nreader_schema: {{inline: '{duplicate}'}}"),
            "reader_schema: schema references cannot be resolved".into(),
        ),
        (
            "mode: raw\nschema: {inline: 'not json'}".into(),
            "schema: schema 0 is not usable".into(),
        ),
        (
            "registry: {url: 'ftp://registry'}".into(),
            "registry.url: ".into(),
        ),
        (
            format!(
                "registry: {{url: 'https://registry.invalid', tls: {{root_ca: {missing}/ca.pem}}}}"
            ),
            "registry.tls.root_ca: ".into(),
        ),
    ];
    for (yaml, want) in build_cases {
        let pipeline = pipeline_with_encoder(&yaml);
        let err = refusal(AvroFormat::from_component_config(
            encoder(&pipeline),
            &pipeline.io_handle(),
        ));
        assert!(
            err.starts_with(&format!("sink.encoder.avro.{want}")),
            "{yaml}: {err}"
        );
    }

    for (yaml, want) in [
        (
            format!("{fixed}\nreader_schema: {{inline: '{SCHEMA}'}}"),
            "reader_schema: is not applied by the datum deserializer",
        ),
        (
            format!("mode: raw\nschema: {{inline: '{DURATION}'}}"),
            "schema: schema 0 is not usable on the datum path",
        ),
    ] {
        let pipeline = pipeline_with_encoder(&yaml);
        let avro = AvroFormat::from_component_config(encoder(&pipeline), &pipeline.io_handle())
            .expect("the value and serde paths accept it");
        let err = refusal(avro.serde_datum_deserializer::<E>());
        assert!(
            err.starts_with(&format!("sink.encoder.avro.{want}")),
            "{yaml}: {err}"
        );
    }
}

/// A `deserializer:` section keeps the path its refusals had.
#[test]
fn a_deserializer_section_refuses_at_deserializer_avro() {
    let rt = runtime();
    let empty = || YamlValue::Mapping(Default::default());
    let cfg = PipelineConfig::new(
        PipelineSection::new("orders"),
        ComponentConfig::new("memory", empty()),
        ComponentConfig::new("memory", empty()),
    )
    .with_deserializer(component_config("avro", "mode: raw"));
    let section = cfg.deserializer.as_ref().expect("set");
    assert_eq!(
        refusal(AvroFormat::from_component_config(section, rt.handle())),
        "deserializer.avro.schema: is required in mode `raw` (`inline` or `path`)"
    );
}

/// The cleartext-password warning names the key under the section's path.
#[test]
fn the_cleartext_warning_names_the_section_it_sits_in() {
    let pipeline = pipeline_with_encoder(
        "registry: {url: 'http://127.0.0.1:1', username: u, password: hunter2}",
    );
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        AvroFormat::from_component_config(encoder(&pipeline), &pipeline.io_handle()).unwrap();
    });
    let warned: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("WARN") && line.contains("registry.password"))
        .collect();
    assert_eq!(warned.len(), 1, "{lines:?}");
    assert!(
        warned[0].contains(
            "sink.encoder.avro.registry.password: registry.url uses http://; \
             the credential is sent without TLS"
        ),
        "{lines:?}"
    );
}
