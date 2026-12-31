//! Entry points into the feed's parts for the tests of this crate, where
//! [`KafkaFeed`](crate::KafkaFeed) cannot show what a test checks.
//!
//! The seams follow the rules of this crate's `bench_seams` module: behind the
//! off-by-default `testing` feature and `#[doc(hidden)]`, and functions only.
//! They take the public config types, and no private type crosses them.

use super::attempt::{self, PublishId};
use super::gate::{Gate, REQUEST_OUT_OF_REACH};
use super::inflight::Tp;
use super::{COMPONENT, FeedRole, Gating, Trusted, producer_parts, stop};
use crate::client::{COMPONENT_TYPE, list_offset};
use crate::{KafkaFeedConfig, KafkaStoreConfig};
use rdkafka::Offset;
use rdkafka::consumer::Consumer as _;
use spate_core::clock::SyncClock;
use spate_core::config::SectionPath;
use spate_core::error::ConnectError;
use spate_core::feed::Unit;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

/// Run one pass of the feed's gate, bounded by `bound`, over the unit at
/// offset 0 of the work topic's partition 0. Returns whether the gate admitted
/// the unit.
///
/// No follower runs, so the gate admits the unit only when it reads the unit's
/// attempt partition as empty. In a [`KafkaFeed`](crate::KafkaFeed) the
/// follower usually reads the partition's records first, which hides what the
/// gate read.
///
/// # Errors
///
/// When the config is refused, a client cannot be created, or the broker does
/// not answer for the attempt topic.
pub fn gate_admits_without_a_follower(
    config: KafkaFeedConfig,
    store: KafkaStoreConfig,
    attempt_partitions: NonZeroU32,
    bound: Duration,
) -> Result<bool, ConnectError> {
    let config = Trusted::new(
        config,
        store,
        SectionPath::unplaced(COMPONENT_TYPE),
        &FeedRole::ALL,
    )?;
    let (core, producer) = producer_parts(&config, attempt_partitions, SyncClock::system())?;
    let lister = attempt::lister(&config)?;
    // The lister connects here, so `bound` does not have to cover it.
    for partition in (0..).take(attempt_partitions.get() as usize) {
        list_offset(
            lister.client(),
            &core.topics.attempt,
            partition,
            Offset::Beginning,
            REQUEST_OUT_OF_REACH,
        )
        .map_err(|e| ConnectError::unavailable(COMPONENT, e.to_string()))?;
    }
    {
        let mut st = core.lock();
        let work = Tp::new(&core.topics.work, 0);
        st.tracker.assign_from([(work.clone(), None, -1)]);
        if let Some(receipt) = st.tracker.deliver_at(&work, 0, -1) {
            let identity = PublishId::of_message(&work.topic, 0, 0, None, &core.topics);
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new("u0", Vec::new()),
                identity,
            });
        }
    }
    Gate::new(Arc::clone(&core), producer, lister, bound)
        .with_request_bound(REQUEST_OUT_OF_REACH)
        .pass();
    let admitted = core.lock().gating.is_empty();
    stop(&core);
    Ok(admitted)
}
