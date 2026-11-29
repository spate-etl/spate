//! Shared test fixtures.

use spate_core::record::RawPayload;

/// A payload over `bytes` at offset 42, so a test can see the offset reach the
/// record.
pub(crate) fn raw_payload(bytes: &[u8]) -> RawPayload<'_> {
    RawPayload {
        offset: 42,
        ..spate_test::raw_payload(bytes)
    }
}
