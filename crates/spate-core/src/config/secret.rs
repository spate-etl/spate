//! A credential value from a configuration, which prints as `<redacted>` and
//! is read through one named method.

use super::redact::Redacted;
use serde::Deserialize;
use std::fmt;

/// A credential from a configuration: a password, a token, or a passthrough
/// value that may carry one.
///
/// `Debug` prints `<redacted>`. The type implements neither `Display` nor
/// `Serialize`, so the value reaches a formatter, a `Display`-bound client
/// API or a serializer only through [`expose`](Self::expose). A config field
/// that holds a credential is `Option<Secret>`, and a passthrough map whose
/// keys can name one is `BTreeMap<String, Secret>`. Both can then derive
/// `Debug`, which prints each key and `<redacted>` for each value.
///
/// It decodes from a YAML string, and refuses any other value as `String`
/// does. It does not clear its memory when dropped.
///
/// ```
/// use spate_core::config::Secret;
///
/// let password = Secret::from("hunter2");
/// assert_eq!(format!("{password:?}"), "<redacted>");
/// assert_eq!(password.expose(), "hunter2");
/// ```
///
/// A type holding a `Secret` cannot derive `Serialize`:
///
/// ```compile_fail,E0277
/// use spate_core::config::Secret;
///
/// fn serializable<T: serde::Serialize>() {}
/// serializable::<Secret>();
/// ```
///
/// Nor can a `Secret` reach an API that takes `Display`, such as an HTTP
/// client's basic-auth password, which would send `<redacted>`:
///
/// ```compile_fail,E0277
/// use spate_core::config::Secret;
///
/// fn displayable<T: std::fmt::Display>() {}
/// displayable::<Secret>();
/// ```
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    /// The plaintext, for the client that sends it.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Secret(value)
    }
}

impl From<&str> for Secret {
    fn from(value: &str) -> Self {
        Secret::from(value.to_owned())
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Redacted, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ComponentConfig, redact};
    use std::collections::BTreeMap;

    #[derive(Debug, Deserialize)]
    struct Held {
        password: Option<Secret>,
        #[serde(default)]
        map: BTreeMap<String, Secret>,
    }

    #[derive(Debug, Deserialize)]
    struct Plain {
        password: Option<String>,
        #[serde(default)]
        map: BTreeMap<String, String>,
    }

    fn section(body: &str) -> ComponentConfig {
        ComponentConfig::new(
            "example",
            serde_yaml::from_str(body).expect("the body parses"),
        )
    }

    #[test]
    fn debug_prints_redacted() {
        assert_eq!(format!("{:?}", Secret::from("hunter2")), "<redacted>");
    }

    #[test]
    fn expose_returns_the_plaintext_from_either_conversion() {
        assert_eq!(Secret::from("hunter2").expose(), "hunter2");
        assert_eq!(Secret::from(String::from("hunter2")).expose(), "hunter2");
    }

    /// Pins that a holder's derived `Debug` prints what the redact adapters
    /// print for a `String` holder.
    #[test]
    fn a_section_decodes_into_secrets_whose_debug_matches_the_adapters() {
        let body = "password: hunter2\nmap: {sasl.password: hunter2, acks: all}\n";
        let held: Held = section(body).deserialize_into().unwrap();
        let plain: Plain = section(body).deserialize_into().unwrap();

        assert_eq!(held.password.as_ref().map(Secret::expose), Some("hunter2"));
        let exposed: BTreeMap<&str, &str> = held
            .map
            .iter()
            .map(|(k, v)| (k.as_str(), v.expose()))
            .collect();
        assert_eq!(
            exposed,
            BTreeMap::from([("acks", "all"), ("sasl.password", "hunter2")])
        );

        assert_eq!(
            format!("{:?}", held.password),
            format!("{:?}", redact::option(&plain.password))
        );
        assert_eq!(
            format!("{:?}", held.map),
            format!("{:?}", redact::map(plain.map.keys()))
        );
        assert!(!format!("{held:?}").contains("hunter2"), "{held:?}");
    }

    #[test]
    fn a_section_refuses_a_non_string_secret_as_it_refuses_a_string() {
        for body in ["password: 1234\n", "password: true\n", "map: {k: 1234}\n"] {
            let held = section(body).deserialize_into::<Held>().unwrap_err();
            let plain = section(body).deserialize_into::<Plain>().unwrap_err();
            assert_eq!(held.to_string(), plain.to_string(), "{body}");
        }
    }
}
