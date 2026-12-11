//! Avro configuration validation through the facade.

use spate::avro::AvroFormat;
use spate::config::PipelineConfig;

/// A registry store whose URL carries credentials is refused when the format
/// is built from a pipeline file, at the store's `url`, and the error prints
/// none of them. Regression for #876.
#[test]
fn avro_registry_credentials_rejected_at_configuration_load() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for login in ["", ", username: svc, password: configuredsecret"] {
        let yaml = format!(
            "pipeline: {{ name: demo }}\n\
             source: {{ memory: {{}} }}\n\
             sink: {{ memory: {{}} }}\n\
             stores:\n\
             \x20 sr:\n\
             \x20   schema_registry: {{ url: 'https://urluser:urlsecret@registry.invalid'{login} }}\n\
             deserializer:\n\
             \x20 store: sr\n\
             \x20 avro: {{ mode: confluent }}\n"
        );
        let config = PipelineConfig::from_str(&yaml).unwrap();
        let section = config.deserializer.as_ref().expect("declared");
        let error = AvroFormat::from_component_config(section, runtime.handle())
            .map(|_| ())
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "stores.sr.schema_registry.url: carries userinfo; set them in the store's \
             `username` and `password`"
        );
        for printed in [error.to_string(), format!("{error:?}")] {
            for secret in [
                "urluser",
                "urlsecret",
                "configuredsecret",
                "registry.invalid",
            ] {
                assert!(!printed.contains(secret), "{printed}");
            }
        }
    }
}
