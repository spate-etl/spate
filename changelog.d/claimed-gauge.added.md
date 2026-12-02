**A connector can claim a gauge series as its own** (`spate-core`)

`Meter::try_claim_gauge` and `Meter::claim_gauge_or_shadow` resolve a gauge and claim its series for as long as the returned `ClaimedGauge` lives, as the framework's own handle structs claim theirs. While another live claim holds the series, `try_claim_gauge` returns `MetricsError::DuplicateSeries`, and `claim_gauge_or_shadow` logs an error and returns a gauge whose writes are dropped. The claim is keyed by the gauge's full name, its labels and its extra labels in any order, so two `Meter` namespaces that spell one series share it. `Meter::gauge` is unchanged and holds no claim.

The `DuplicateSeries` message suggests renaming the gauge as well as the component or the pipeline, and the error logged by a shadowed handle set names a shared gauge name as a cause.
