//! Configuration errors.

use std::path::PathBuf;

/// Why a pipeline configuration could not be loaded or is invalid.
///
/// Every variant carries enough context to act on without opening the
/// source code: file paths, YAML paths (`source.kafka.topic`), or
/// line/column positions.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The configuration file could not be read.
    #[error("failed to read config file `{path}`: {source}")]
    Io {
        /// File that could not be read.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },

    /// A `${VAR}` or `${file:/path}` form failed before parsing.
    #[error("interpolation failed at line {line}, column {column}: {reason}")]
    Interpolation {
        /// 1-based line of the offending `$`.
        line: usize,
        /// 1-based byte column of the offending `$`.
        column: usize,
        /// What went wrong (undefined variable, unreadable file, malformed
        /// syntax, ...). It never holds a substituted value.
        reason: String,
    },

    /// The YAML did not match the expected schema.
    #[error("invalid configuration at `{path}`: {source}")]
    Parse {
        /// Dotted YAML path to the offending value (best effort; `.` when
        /// the error is not attributable to a specific field).
        path: String,
        /// Underlying YAML/serde error, with any offending value removed. Its
        /// message carries the position, and `location()` may be `None`.
        ///
        /// INV-6 exemption: the type is the error of `yaml_serde`, a 0.x
        /// crate, for the reason [`YamlValue`](super::YamlValue) gives.
        #[source]
        source: serde_yaml::Error,
    },

    /// A component section (`source:`, `sink:`, a `sinks:` entry,
    /// `deserializer:`, a `feed:` backend, a `lookups:` or `stores:` entry)
    /// names a component other than the one reading it, its opaque body
    /// failed to deserialize into the component's typed config, the
    /// component refuses what it holds, or its `store:` names no declared
    /// store or one of the wrong kind. A `custom:` entry whose body does not
    /// decode into the program's own type is reported here too.
    /// [`SectionPath::invalid`](super::SectionPath::invalid) builds a refusal
    /// of one key, and [`SectionPath::error`](super::SectionPath::error) one
    /// about the whole section.
    #[error("{context}: {message}")]
    Component {
        /// Where in the config the problem is, e.g. `source.kafka.topic` or
        /// `sinks.eu.clickhouse.chunk.target_bytes`.
        context: String,
        /// What went wrong.
        message: String,
    },

    /// The YAML parsed but violates a cross-field rule, or a configuration
    /// built in code breaks a rule the runtime checks at start, such as a
    /// zero [`RuntimeOptions::max_records`](crate::pipeline::RuntimeOptions::max_records)
    /// or a feed passed in code that the `feed:` section does not name.
    #[error("invalid configuration: {0}")]
    Validation(String),
}
