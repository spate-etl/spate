//! The `chunk:` sink sub-section, the wire form of [`ChunkConfig`].
//!
//! [`ChunkConfig`] lives in [`crate::ops`] as a plain runtime tuning struct
//! read on the terminal stage's hot path. This module is its config-layer
//! mirror, keeping serde and the `bytesize` wire form off that runtime type's
//! semver surface. It also holds the defaults, which `ChunkConfig::default()`
//! reads. The hot-path `ChunkConfig` and
//! [`ErrorPolicy`](crate::error::ErrorPolicy) pair must not grow a serde
//! surface; the only convention it shares with
//! [`crate::sink::config`] is the `bytesize` field syntax.
//!
//! The block sits beside the backend key of a sink section (see
//! [`SinkSection`](super::SinkSection)) and resolves into a [`ChunkConfig`]
//! at assembly time, so connectors never see it and need no `chunk` field of
//! their own.

use super::{ConfigError, ErrorPolicyWire, SectionPath};
use crate::ops::ChunkConfig;
use bytesize::ByteSize;
use serde::Deserialize;

/// The `chunk:` block beside a sink's backend key:
/// `{ target_bytes: 512KiB, encode_policy: skip }`. Framework-owned and
/// identical across sinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub(crate) struct ChunkSection {
    /// How large a chunk becomes before it goes to the queue of its shard. A
    /// chunk is a group of encoded records. Increase it if the queue operations
    /// use too much CPU time. Larger chunks can make each record wait longer.
    /// This does not set the size of the writes, which `batch` sets. It must be
    /// more than 0. See [Chunk
    /// sizing](https://spate.kainth.dev/docs/user/deployment/tuning#chunk-sizing).
    pub(crate) target_bytes: ByteSize,
    /// What occurs when the sink cannot encode a record. `skip` drops the
    /// record and counts it. `fail` stops the pipeline. An error that is not
    /// about one record always stops the pipeline. See [Error
    /// handling](https://spate.kainth.dev/docs/user/concepts/error-handling).
    pub(crate) encode_policy: ErrorPolicyWire,
}

impl Default for ChunkSection {
    fn default() -> Self {
        // `ChunkConfig::default()` reads these. `ErrorPolicy::default()` is
        // `Fail`, so a derive would give the wrong policy.
        ChunkSection {
            target_bytes: ByteSize::kib(64),
            encode_policy: ErrorPolicyWire::Skip,
        }
    }
}

impl ChunkSection {
    /// Resolve into the runtime [`ChunkConfig`], validating bounds with
    /// field-named errors (the load-time counterpart to the cold-path
    /// `assert!` in `SinkHandoff::new`).
    /// `at` is the path of the sink section holding the block, such as `sinks.eu`.
    pub(crate) fn resolve(&self, at: &SectionPath) -> Result<ChunkConfig, ConfigError> {
        let target_bytes = self.target_bytes.as_u64();
        if target_bytes == 0 {
            return Err(at.invalid("chunk.target_bytes", "must be greater than zero"));
        }
        // `usize` on a 32-bit target is narrower than the `u64` wire value.
        let target_bytes = usize::try_from(target_bytes).map_err(|_| {
            at.invalid(
                "chunk.target_bytes",
                format!("({target_bytes}) exceeds the addressable range on this platform"),
            )
        })?;
        Ok(ChunkConfig {
            target_bytes,
            encode_policy: self.encode_policy.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorPolicy;

    fn parse(yaml: &str) -> Result<ChunkSection, serde_yaml::Error> {
        serde_yaml::from_str(yaml)
    }

    fn at() -> SectionPath {
        SectionPath::at("sink")
    }

    #[test]
    fn empty_block_is_the_runtime_default_including_skip() {
        // An omitted/empty `chunk:` must land on 64 KiB AND `Skip`, not
        // `ErrorPolicy::default()` which is `Fail`.
        let cfg = parse("{}").unwrap().resolve(&at()).unwrap();
        assert_eq!(cfg.target_bytes, 64 * 1024);
        assert_eq!(cfg.encode_policy, ErrorPolicy::Skip);
    }

    #[test]
    fn the_runtime_default_is_64_kib_and_skip() {
        let cfg = ChunkConfig::default();
        assert_eq!(cfg.target_bytes, 64 * 1024);
        assert_eq!(cfg.encode_policy, ErrorPolicy::Skip);
    }

    #[test]
    fn a_size_that_does_not_parse_names_the_key() {
        assert_eq!(
            parse("target_bytes: abc").unwrap_err().to_string(),
            "target_bytes: invalid value: string \"abc\", expected a byte size string such as \
             \"1 MiB\" at line 1 column 15"
        );
    }

    #[test]
    fn partial_block_keeps_the_skip_default() {
        let cfg = parse("target_bytes: 512KiB")
            .unwrap()
            .resolve(&at())
            .unwrap();
        assert_eq!(cfg.target_bytes, 512 * 1024);
        assert_eq!(cfg.encode_policy, ErrorPolicy::Skip);
    }

    #[test]
    fn parses_bytesize_and_encode_policy() {
        let cfg = parse("target_bytes: 128KiB\nencode_policy: fail")
            .unwrap()
            .resolve(&at())
            .unwrap();
        assert_eq!(cfg.target_bytes, 128 * 1024);
        assert_eq!(cfg.encode_policy, ErrorPolicy::Fail);
        // Plain integers are bytes.
        let cfg = parse("target_bytes: 4096").unwrap().resolve(&at()).unwrap();
        assert_eq!(cfg.target_bytes, 4096);
    }

    #[test]
    fn zero_target_is_a_field_named_error() {
        let err = parse("target_bytes: 0B")
            .unwrap()
            .resolve(&at())
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "sink.chunk.target_bytes: must be greater than zero"
        );
    }

    #[test]
    fn unknown_key_and_unknown_policy_are_rejected() {
        assert!(parse("bogus: 1").is_err());
        assert!(parse("encode_policy: retry").is_err());
    }
}
