//! The `skip | fail` form of [`ErrorPolicy`] in a pipeline config.
//!
//! [`ErrorPolicy`] is a runtime type and carries no serde surface. A section
//! that lets the user choose a policy deserializes this type and converts it.

use crate::error::ErrorPolicy;
use serde::Deserialize;

/// A `skip | fail` choice as a config key spells it.
///
/// The stage that reads the key says what each value does there. Under
/// `chunk.encode_policy` it is the chunk encoder's [`ErrorPolicy`]. Under a
/// deserializer's `on_error` it decides each bad record inside a payload:
/// `skip` drops and counts the record, and `fail` returns a decode error,
/// which the chain's own deserializer policy then handles (default `Skip`,
/// which drops the payload).
///
/// It has no `Default`: [`ErrorPolicy::default()`] is `Fail`, and a
/// deserializer defaults to `skip`, so each field states its own default.
///
/// # Examples
///
/// ```
/// use serde::Deserialize;
/// use spate_core::config::{ErrorPolicyWire, PipelineConfig};
///
/// #[derive(Deserialize)]
/// #[serde(deny_unknown_fields)]
/// struct MyDeserializerConfig {
///     #[serde(default = "skip")]
///     on_error: ErrorPolicyWire,
/// }
///
/// fn skip() -> ErrorPolicyWire {
///     ErrorPolicyWire::Skip
/// }
///
/// let cfg = PipelineConfig::from_str(r#"
/// pipeline: { name: demo }
/// source: { memory: {} }
/// deserializer: { mine: {} }
/// sink: { memory: {} }
/// "#).unwrap();
/// let section = cfg.deserializer.as_ref().unwrap();
/// let mine: MyDeserializerConfig = section.deserialize_kind("mine").unwrap();
/// assert_eq!(mine.on_error, ErrorPolicyWire::Skip);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorPolicyWire {
    /// `skip`, which converts to [`ErrorPolicy::Skip`].
    Skip,
    /// `fail`, which converts to [`ErrorPolicy::Fail`].
    Fail,
}

impl From<ErrorPolicyWire> for ErrorPolicy {
    fn from(w: ErrorPolicyWire) -> Self {
        match w {
            ErrorPolicyWire::Skip => ErrorPolicy::Skip,
            ErrorPolicyWire::Fail => ErrorPolicy::Fail,
        }
    }
}

impl From<ErrorPolicy> for ErrorPolicyWire {
    fn from(p: ErrorPolicy) -> Self {
        match p {
            ErrorPolicy::Skip => ErrorPolicyWire::Skip,
            ErrorPolicy::Fail => ErrorPolicyWire::Fail,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ComponentConfig, YamlValue};

    fn on_error(yaml: &str) -> Result<ErrorPolicy, crate::config::ConfigError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Body {
            on_error: ErrorPolicyWire,
        }
        let raw: YamlValue = serde_yaml::from_str(yaml).unwrap();
        let body: Body = ComponentConfig::new("mine", raw).deserialize_into()?;
        Ok(body.on_error.into())
    }

    /// Each spelling a connector config accepts maps to its runtime policy.
    #[test]
    fn skip_and_fail_parse_to_their_policies() {
        assert_eq!(on_error("on_error: skip").unwrap(), ErrorPolicy::Skip);
        assert_eq!(on_error("on_error: fail").unwrap(), ErrorPolicy::Fail);
    }

    /// Any other spelling is refused. The error names the two accepted and
    /// not the value given.
    #[test]
    fn an_unknown_policy_is_refused() {
        let err = on_error("on_error: ignore").unwrap_err();
        assert_eq!(
            err.to_string(),
            "mine.on_error: unknown variant, expected `skip` or `fail`"
        );
    }

    /// The conversion back to the wire form is the inverse of the one in.
    #[test]
    fn the_conversions_round_trip() {
        for p in [ErrorPolicy::Skip, ErrorPolicy::Fail] {
            assert_eq!(ErrorPolicy::from(ErrorPolicyWire::from(p)), p);
        }
    }
}
