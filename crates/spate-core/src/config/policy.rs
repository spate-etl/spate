//! The `skip | fail` form of [`ErrorPolicy`] in a pipeline config.
//!
//! [`ErrorPolicy`] is a runtime type and carries no serde surface. A section
//! that lets the user choose a policy deserializes this type and converts it.

use crate::error::ErrorPolicy;
use serde::Deserialize;

/// An [`ErrorPolicy`] as a config key spells it: `skip` or `fail`.
///
/// It has no `Default`: [`ErrorPolicy::default()`] is `Fail`, and a
/// deserializer defaults to `Skip`, so each field states its own.
///
/// # Examples
///
/// ```
/// use serde::Deserialize;
/// use spate_core::config::{ErrorPolicyWire, PipelineConfig};
/// use spate_core::error::ErrorPolicy;
///
/// #[derive(Deserialize)]
/// struct MyDeserializerConfig {
///     on_error: ErrorPolicyWire,
/// }
///
/// let cfg = PipelineConfig::from_str(r#"
/// pipeline: { name: demo }
/// source: { memory: {} }
/// deserializer: { mine: { on_error: fail } }
/// sink: { memory: {} }
/// "#).unwrap();
/// let section = cfg.deserializer.as_ref().unwrap();
/// let mine: MyDeserializerConfig = section.deserialize_into().unwrap();
/// assert_eq!(ErrorPolicy::from(mine.on_error), ErrorPolicy::Fail);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorPolicyWire {
    /// [`ErrorPolicy::Skip`].
    Skip,
    /// [`ErrorPolicy::Fail`].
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
