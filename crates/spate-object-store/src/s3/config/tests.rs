use super::super::url_rule;
use super::*;
use crate::testutil::source_naming;
use spate_core::config::PipelineConfig;

/// The `s3` store `data` with block-YAML body `body`, as a loaded `source:`
/// section names it.
fn loaded(body: &str) -> Result<S3StoreConfig, ConfigError> {
    let section = source_naming("url: \"s3://bucket/data/\"\n", Some(body));
    S3StoreConfig::from_component_config(section.store_of(STORE_KIND).expect("names a store"))
}

/// The same body as a store built in code: deserialized, then validated.
fn built(body: &str) -> Result<S3StoreConfig, ConfigError> {
    let store: S3StoreConfig = spate_test::component_config(STORE_KIND, body)
        .deserialize_into()
        .expect("deserializes");
    store.validate().map(|()| store)
}

/// The text of a refusal, which must be a [`ConfigError::Component`].
fn refusal(result: Result<S3StoreConfig, ConfigError>) -> String {
    let err = result.expect_err("must be refused");
    assert!(matches!(err, ConfigError::Component { .. }), "{err:?}");
    err.to_string()
}

/// Each rule names the key it refuses: under the store's `stores:` entry
/// when loaded, and under `s3` when built in code.
#[test]
fn each_rule_names_the_key_it_refuses() {
    let cases = [
        (
            "object_store:\n  endpoint: \"http://u:p@127.0.0.1:9000\"\n",
            "object_store.\"endpoint\": carries userinfo; the store does not read it; set \
             credentials under the `s3` store's `object_store` or the environment",
        ),
        (
            "object_store:\n  endpoint: \"http://127.0.0.1:9000/?token=t\"\n",
            "object_store.\"endpoint\": carries a query; the store does not read it; set \
             credentials under the `s3` store's `object_store` or the environment",
        ),
        (
            "object_store:\n  aws_endpoint_url_s3: \"http://127.0.0.1:9000?\"\n",
            "object_store.\"aws_endpoint_url_s3\": carries a query; the store does not read it; \
             set credentials under the `s3` store's `object_store` or the environment",
        ),
        (
            "object_store:\n  endpoint: \"http://u:p@exa mple:9000\"\n",
            "object_store.\"endpoint\": is not a URL: invalid international domain name",
        ),
        (
            "object_store:\n  endpoint: \"u:p@127.0.0.1:9000\"\n",
            "object_store.\"endpoint\": has no `//` after its scheme",
        ),
        (
            "object_store:\n  aws_endpoint_url_s3: \"u:p@127.0.0.1:9000\"\n",
            "object_store.\"aws_endpoint_url_s3\": has no `//` after its scheme",
        ),
        (
            "object_store:\n  metadata_endpoint: \"http://u:p@169.254.169.254\"\n",
            "object_store.\"metadata_endpoint\": carries userinfo; the store does not read it; \
             set credentials under the `s3` store's `object_store` or the environment",
        ),
        (
            "object_store:\n  metadata_endpoint: \"http://169.254.169.254/?token=t\"\n",
            "object_store.\"metadata_endpoint\": carries a query; the store does not read it; \
             set credentials under the `s3` store's `object_store` or the environment",
        ),
        (
            "object_store:\n  aws_endpoint_url_sts: \"https://u:p@sts.amazonaws.com\"\n",
            "object_store.\"aws_endpoint_url_sts\": carries userinfo; the store does not read \
             it; set credentials under the `s3` store's `object_store` or the environment",
        ),
        (
            "object_store:\n  aws_endpoint_url_sts: \"https://sts.amazonaws.com/?token=t\"\n",
            "object_store.\"aws_endpoint_url_sts\": carries a query; the store does not read \
             it; set credentials under the `s3` store's `object_store` or the environment",
        ),
        (
            "object_store:\n  container_credentials_full_uri: \"http://u:p@127.0.0.1/creds\"\n",
            "object_store.\"container_credentials_full_uri\": carries userinfo; the store does \
             not read it; set credentials under the `s3` store's `object_store` or the environment",
        ),
        (
            "object_store:\n  container_credentials_full_uri: \"\"\n",
            "object_store.\"container_credentials_full_uri\": is not a URL: relative URL without \
             a base",
        ),
        (
            "object_store:\n  endpoint: \"http://127.0.0.1:9000/#x\"\n",
            "object_store.\"endpoint\": carries a fragment; write a `#` in the path as `%23`",
        ),
        (
            "object_store:\n  metadata_endpoint: \"http://169.254.169.254/#x\"\n",
            "object_store.\"metadata_endpoint\": carries a fragment; write a `#` in the path as `%23`",
        ),
        (
            "object_store:\n  container_credentials_full_uri: \"http://127.0.0.1/creds#x\"\n",
            "object_store.\"container_credentials_full_uri\": carries a fragment; write a `#` in the path as `%23`",
        ),
        (
            "object_store:\n  endpoint: \"ftp://127.0.0.1\"\n",
            "object_store.\"endpoint\": must be a URL with scheme http or https; found ftp",
        ),
        (
            "object_store:\n  aws_endpoint_url_s3: \"s3://bucket\"\n",
            "object_store.\"aws_endpoint_url_s3\": must be a URL with scheme http or https; found s3",
        ),
        (
            "object_store:\n  metadata_endpoint: \"ftp://169.254.169.254\"\n",
            "object_store.\"metadata_endpoint\": must be a URL with scheme http or https; found ftp",
        ),
        (
            "object_store:\n  endpoint_url_sts: \"ftp://sts.amazonaws.com\"\n",
            "object_store.\"endpoint_url_sts\": must be a URL with scheme http or https; found ftp",
        ),
        (
            "object_store:\n  container_credentials_full_uri: \"ftp://127.0.0.1/creds\"\n",
            "object_store.\"container_credentials_full_uri\": must be a URL with scheme http or \
             https; found ftp",
        ),
        (
            "object_store:\n  region: \"us-east-1\\n\"\n",
            "object_store.\"region\": holds whitespace or a control character",
        ),
        (
            "object_store:\n  default_region: \"us-east-1\\n\"\n",
            "object_store.\"default_region\": holds whitespace or a control character",
        ),
        (
            "object_store:\n  aws_region: \"us-east-1\\u0001\"\n",
            "object_store.\"aws_region\": holds whitespace or a control character",
        ),
        (
            "object_store:\n  endpoint: \"http://127.0.0.1:9000\\n\"\n",
            "object_store.\"endpoint\": holds whitespace or a control character",
        ),
        (
            "object_store:\n  endpoint: \"http://127.0.0.1:9000/a b\"\n",
            "object_store.\"endpoint\": holds whitespace or a control character",
        ),
        (
            "object_store:\n  endpont: http://127.0.0.1:9000\n",
            "object_store.\"endpont\": is not an object_store S3 option",
        ),
        (
            "object_store:\n  endpoint: http://127.0.0.1:9000\ntls: { root_ca: /etc/ca.pem }\n",
            "tls.root_ca: is set, but the endpoint `object_store` sets is not https://",
        ),
        (
            "object_store:\n  aws_endpoint_url_s3: http://127.0.0.1:9000\n  endpoint: \
             https://127.0.0.1:9000\ntls: { root_ca: /etc/ca.pem }\n",
            "tls.root_ca: is set, but the endpoint `object_store` sets is not https://",
        ),
    ];
    for (body, want) in cases {
        assert_eq!(
            refusal(loaded(body)),
            format!("stores.data.s3.{want}"),
            "{body}"
        );
        assert_eq!(refusal(built(body)), format!("s3.{want}"), "{body}");
    }
}

/// An endpoint's credentials, in its userinfo or its query, stay out of the
/// error that refuses them, under every endpoint key.
#[test]
fn an_endpoints_credentials_stay_out_of_its_refusal() {
    for key in [
        "endpoint",
        "aws_endpoint",
        "AWS_ENDPOINT_URL",
        "aws_endpoint_url_s3",
    ] {
        for url in [
            "http://u:urlsecret@127.0.0.1:9000",
            "http://127.0.0.1:9000/?token=urlsecret",
        ] {
            let body = format!("object_store:\n  {key}: \"{url}\"\n");
            let err = refusal(loaded(&body));
            assert!(
                err.starts_with(&format!("stores.data.s3.object_store.\"{key}\"")),
                "{key}: {err}"
            );
            assert!(!err.contains("urlsecret"), "{key}: {err}");
        }
    }
    loaded("object_store:\n  endpoint: \"http://127.0.0.1:9000\"\n").unwrap();
}

/// The credential URLs' credentials stay out of their refusals too, under
/// each spelling.
#[test]
fn a_credential_urls_credentials_stay_out_of_its_refusal() {
    let cases = [
        ("metadata_endpoint", "http://u:urlsecret@169.254.169.254"),
        (
            "AWS_METADATA_ENDPOINT",
            "http://169.254.169.254/?token=urlsecret",
        ),
        ("endpoint_url_sts", "https://u:urlsecret@sts.amazonaws.com"),
        (
            "aws_endpoint_url_sts",
            "https://sts.amazonaws.com/?token=urlsecret",
        ),
        (
            "container_credentials_full_uri",
            "http://u:urlsecret@127.0.0.1/creds",
        ),
    ];
    for (key, url) in cases {
        let body = format!("object_store:\n  {key}: \"{url}\"\n");
        let err = refusal(loaded(&body));
        assert!(
            err.starts_with(&format!("stores.data.s3.object_store.\"{key}\"")),
            "{key}: {err}"
        );
        assert!(!err.contains("urlsecret"), "{key}: {err}");
    }
}

/// The URL options the store leaves to the client load as written: a full
/// URI's query, which the client sends, a proxy's userinfo, which carries the
/// proxy's credentials, and a relative URI, which is a path.
#[test]
fn the_unchecked_url_parts_load() {
    for (key, value) in [
        (
            "container_credentials_full_uri",
            "http://127.0.0.1/creds?id=1",
        ),
        ("proxy_url", "http://user:pass@127.0.0.1:3128"),
        ("container_credentials_relative_uri", "/v2/credentials/x"),
    ] {
        loaded(&format!("object_store:\n  {key}: \"{value}\"\n"))
            .unwrap_or_else(|e| panic!("{key} loads: {e}"));
    }
}

/// `tls.root_ca` loads when the store is reached over `https://`: AWS's
/// endpoint, an `https://` one, or `aws_endpoint_url_s3` over an `http://`
/// `endpoint`.
#[test]
fn root_ca_loads_with_an_https_store() {
    for options in [
        "",
        "object_store:\n  ENDPOINT: https://127.0.0.1:9000\n",
        "object_store:\n  endpoint: HTTPS://127.0.0.1:9000\n",
        "object_store:\n  aws_endpoint_url_s3: https://127.0.0.1:9000\n  endpoint: \
         http://127.0.0.1:9000\n",
    ] {
        let body = format!("{options}tls: {{ root_ca: /etc/ca.pem }}\n");
        let store = loaded(&body).expect(&body);
        assert_eq!(
            store.tls.root_ca.as_deref(),
            Some(std::path::Path::new("/etc/ca.pem"))
        );
    }
}

/// A store of another kind is refused at its own entry, for a caller that
/// holds a store with no section to check its kind.
#[test]
fn a_store_of_another_kind_is_refused() {
    let cfg = PipelineConfig::from_str(
        "pipeline: { name: demo }\nstores: { data: { kafka: {} } }\nsource:\n  s3: { url: \
         \"s3://bucket/data/\" }\n  store: data\nsink: { memory: {} }\n",
    )
    .unwrap();
    let store = cfg.source.store().expect("attached");
    assert_eq!(
        refusal(S3StoreConfig::from_component_config(store)),
        "stores.data.kafka: names `kafka`, but the component reading it takes `s3`; name it `s3:`"
    );
}

/// `new` and an empty store body are two spellings of one store.
#[test]
fn new_matches_an_empty_store() {
    assert_eq!(loaded("").unwrap(), S3StoreConfig::new());
    assert_eq!(
        loaded("object_store: {}\ntls: {}\n").unwrap(),
        S3StoreConfig::new()
    );
    S3StoreConfig::new().validate().unwrap();
}

/// A key the store does not have is refused by name.
#[test]
fn an_unknown_store_key_is_refused() {
    let err = refusal(loaded("options: { region: eu-west-2 }\n"));
    assert!(err.contains("unknown field `options`"), "{err}");
}

#[test]
fn debug_never_prints_option_values() {
    let store = loaded("object_store:\n  aws_secret_access_key: hunter2\n").unwrap();
    let printed = format!("{store:?}");
    assert!(!printed.contains("hunter2"), "{printed}");
    assert!(
        printed.contains("aws_secret_access_key") && printed.contains("<redacted>"),
        "keys stay visible for debugging: {printed}"
    );
}

#[test]
fn bucket_aliases_are_refused() {
    // object_store lowercases option keys before parsing, so the denylist
    // must catch every case spelling too.
    for key in [
        "bucket",
        "bucket_name",
        "aws_bucket",
        "aws_bucket_name",
        "Bucket",
        "AWS_BUCKET_NAME",
    ] {
        let err = refusal(loaded(&format!("object_store:\n  {key}: other\n")));
        assert!(err.contains(key), "error names the key: {err}");
    }
}

/// A bucket key written another way names `bucket`, the option it sets.
#[test]
fn a_bucket_alias_names_the_option_it_sets() {
    for key in ["Bucket", "aws_bucket_name"] {
        assert_eq!(
            refusal(loaded(&format!("object_store:\n  {key}: other\n"))),
            format!(
                "stores.data.s3: object_store.\"{key}\" cannot be overridden: owned by the \
                 `url` of the component that reads the store (`{key}` sets the same \
                 object_store option as `bucket`)"
            )
        );
    }
}

/// A misspelled key would leave the client on its default, so a typo in
/// `endpoint` sends requests signed with the configured credentials to AWS.
/// The store refuses it whatever URL reads the store. Regression for #1118.
#[test]
fn unrecognized_option_keys_are_refused() {
    for key in ["endpont", "endpoint_unused", "Endpont"] {
        let err = refusal(loaded(&format!(
            "object_store:\n  {key}: http://127.0.0.1:9000\n"
        )));
        assert!(
            err.contains(&format!("object_store.\"{key}\"")),
            "error names the key as written: {err}"
        );
    }
}

/// Every key is checked, including one that sorts after recognized keys, as
/// in the #1118 configuration.
#[test]
fn an_unrecognized_key_after_recognized_ones_is_refused() {
    let err = refusal(built(
        "object_store:\n  access_key_id: k\n  allow_http: \"true\"\n  endpont: x\n",
    ));
    assert_eq!(
        err,
        "s3.object_store.\"endpont\": is not an object_store S3 option"
    );
}

#[test]
fn recognized_option_spellings_load() {
    for key in [
        "endpoint",
        "AWS_ENDPOINT_URL",
        "aws_region",
        "allow_http",
        "pool_idle_timeout",
        "aws_container_credentials_full_uri",
        "aws_container_authorization_token_file",
    ] {
        // A URL key is checked as a URL.
        let value = if url_rule(&option_key(key).unwrap()).is_some() {
            "http://127.0.0.1:9000"
        } else {
            "x"
        };
        loaded(&format!("object_store:\n  {key}: {value}\n"))
            .unwrap_or_else(|e| panic!("{key} is an object_store S3 option: {e}"));
    }
}
