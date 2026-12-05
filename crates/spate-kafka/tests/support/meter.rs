//! The `Meter` the runtime hands a Kafka component, shared by the unit tests
//! and the integration suites.

use spate_core::metrics::{Meter, MetricRole, SharedString};

/// The `Meter` the runtime hands the Kafka component playing `role`, labelled
/// with `pipeline` and `component`. Its families render under the names
/// production emits, `spate_kafka_<role>_*`.
pub(crate) fn runtime_meter(
    role: MetricRole,
    pipeline: impl Into<SharedString>,
    component: impl Into<SharedString>,
) -> Meter {
    Meter::runtime_scope("kafka", role, pipeline, component).expect("`kafka` scopes a family")
}
