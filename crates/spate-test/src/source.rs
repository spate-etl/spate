//! Scripted source double with a scripting handle.
//!
//! [`ScriptedSource`] implements [`Source`]; the paired [`SourceScript`]
//! scripts the control plane (assignments, revocations, pushed payloads)
//! and observes everything the source is asked to do (commits, pauses,
//! flushes). The mock is strict about misuse. Pausing an unassigned lane,
//! revoking an unknown lane, or a duplicate lane id panics with a clear
//! message.

use crate::run::{deadline, hung, left};
use spate_core::checkpoint::AckIssuer;
use spate_core::error::SourceError;
use spate_core::hash::FastMap;
use spate_core::metrics::Counter;
use spate_core::record::{PartitionId, RawPayload};
use spate_core::source::{
    DrainBarrier, LaneId, PayloadBatch, Source, SourceCtx, SourceEvent, SourceLane,
    SourceMetricsCtx,
};
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

/// One queued payload with its pre-assigned offset.
#[derive(Debug)]
struct PayloadData {
    key: Option<Vec<u8>>,
    bytes: Vec<u8>,
    offset: i64,
    timestamp_ms: i64,
}

#[derive(Debug, Default)]
struct PartitionQueue {
    queue: VecDeque<PayloadData>,
    next_offset: i64,
}

#[derive(Debug)]
enum ScriptEvent {
    Assign(Vec<(LaneId, PartitionId)>),
    Revoke {
        lanes: Vec<LaneId>,
        barrier: DrainBarrier,
    },
}

#[derive(Debug, Default)]
struct Shared {
    partitions: FastMap<PartitionId, PartitionQueue>,
    active: FastMap<LaneId, PartitionId>,
    paused: BTreeSet<LaneId>,
    committed: Vec<(PartitionId, i64)>,
    flush_commits_calls: usize,
    open: bool,
    events: VecDeque<ScriptEvent>,
    /// Lane polls parked on `data_cv`.
    #[cfg(test)]
    parked_polls: usize,
}

#[derive(Debug, Default)]
struct SharedSync {
    state: Mutex<Shared>,
    /// Notified on push and resume; wakes waiting lane polls.
    data_cv: Condvar,
    /// Notified on assign/revoke; wakes a waiting `poll_events`.
    event_cv: Condvar,
}

impl SharedSync {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.state.lock().expect("spate-test source state poisoned")
    }
}

/// Build a paired scripted source and its scripting handle.
#[must_use]
pub fn scripted_source() -> (ScriptedSource, SourceScript) {
    let shared = Arc::new(SharedSync::default());
    (
        ScriptedSource {
            shared: Arc::clone(&shared),
            issuer: None,
            opens: None,
        },
        SourceScript { shared },
    )
}

/// Scripts and observes a [`ScriptedSource`]. Cloneable; all clones address
/// the same source.
#[derive(Clone, Debug)]
pub struct SourceScript {
    shared: Arc<SharedSync>,
}

impl SourceScript {
    /// Queue an assignment event: the source's next
    /// [`poll_events`](Source::poll_events) returns
    /// [`SourceEvent::LanesAssigned`] with one [`ScriptedLane`] per pair.
    ///
    /// # Panics
    ///
    /// Panics on duplicate lane ids (within the call or against currently
    /// active lanes) or on a partition that is already served by an active
    /// lane.
    pub fn assign_lanes(&self, lanes: &[(LaneId, PartitionId)]) {
        let mut st = self.shared.lock();
        for &(lane, partition) in lanes {
            assert!(
                !st.active.contains_key(&lane),
                "assign_lanes: lane {lane:?} is already active"
            );
            assert!(
                !st.active.values().any(|&p| p == partition),
                "assign_lanes: partition {partition:?} is already served by an active lane"
            );
            st.active.insert(lane, partition);
            st.partitions.entry(partition).or_default();
        }
        let seen: BTreeSet<_> = lanes.iter().map(|&(l, _)| l).collect();
        assert_eq!(seen.len(), lanes.len(), "assign_lanes: duplicate lane ids");
        st.events.push_back(ScriptEvent::Assign(lanes.to_vec()));
        drop(st);
        self.shared.event_cv.notify_all();
    }

    /// Queue a revocation event for `lanes` and return a probe over its
    /// [`DrainBarrier`]. The barrier expects **one arrival per revoked
    /// lane** (a pipeline thread owning several of them arrives once per
    /// lane it stops).
    ///
    /// # Panics
    ///
    /// Panics if any lane is not currently active.
    pub fn revoke_lanes(&self, lanes: &[LaneId]) -> DrainBarrierProbe {
        let barrier = DrainBarrier::new(lanes.len());
        let mut st = self.shared.lock();
        for lane in lanes {
            assert!(
                st.active.remove(lane).is_some(),
                "revoke_lanes: lane {lane:?} is not active"
            );
            st.paused.remove(lane);
        }
        st.events.push_back(ScriptEvent::Revoke {
            lanes: lanes.to_vec(),
            barrier: barrier.clone(),
        });
        drop(st);
        self.shared.event_cv.notify_all();
        DrainBarrierProbe { barrier }
    }

    /// Queue one payload on `partition` with `timestamp_ms` equal to the
    /// assigned offset. Returns that offset. Pushing to a partition that
    /// has no active lane yet is allowed; the payloads wait.
    pub fn push(&self, partition: PartitionId, key: Option<&[u8]>, payload: &[u8]) -> i64 {
        self.push_at(partition, key, payload, None)
    }

    /// [`push`](Self::push) with an explicit event timestamp.
    pub fn push_at(
        &self,
        partition: PartitionId,
        key: Option<&[u8]>,
        payload: &[u8],
        timestamp_ms: Option<i64>,
    ) -> i64 {
        let mut st = self.shared.lock();
        let q = st.partitions.entry(partition).or_default();
        let offset = q.next_offset;
        q.next_offset += 1;
        q.queue.push_back(PayloadData {
            key: key.map(<[u8]>::to_vec),
            bytes: payload.to_vec(),
            offset,
            timestamp_ms: timestamp_ms.unwrap_or(offset),
        });
        drop(st);
        self.shared.data_cv.notify_all();
        offset
    }

    /// Queue several keyless payloads; returns their offsets.
    pub fn push_many<I, P>(&self, partition: PartitionId, payloads: I) -> Vec<i64>
    where
        I: IntoIterator<Item = P>,
        P: AsRef<[u8]>,
    {
        payloads
            .into_iter()
            .map(|p| self.push(partition, None, p.as_ref()))
            .collect()
    }

    /// Every watermark ever passed to [`Source::commit`], in call order
    /// (flattened).
    #[must_use]
    pub fn committed(&self) -> Vec<(PartitionId, i64)> {
        self.shared.lock().committed.clone()
    }

    /// The most recent committed position for `partition`, if any.
    #[must_use]
    pub fn last_committed(&self, partition: PartitionId) -> Option<i64> {
        self.shared
            .lock()
            .committed
            .iter()
            .rev()
            .find(|&&(p, _)| p == partition)
            .map(|&(_, o)| o)
    }

    /// Block until `partition`'s most recent committed offset reaches at least
    /// `offset`, waiting up to `timeout`.
    ///
    /// The blocking counterpart to [`last_committed`](Self::last_committed).
    /// Pass the one-past-last watermark (e.g. `last_offset + 1`) to wait for
    /// every pushed record to be committed. `timeout` catches a hang and never
    /// decides a result, as in [`wait_until`](crate::wait_until): pass
    /// [`HANG`](crate::HANG).
    ///
    /// # Panics
    ///
    /// When `timeout` passes first, naming the partition and the target and
    /// carrying the last offset committed for the partition.
    pub fn wait_committed(&self, timeout: Duration, partition: PartitionId, offset: i64) {
        crate::wait_for_value(
            timeout,
            &format!("{partition:?} to commit offset {offset}"),
            || self.last_committed(partition),
            |committed| committed.is_some_and(|o| o >= offset),
        );
    }

    /// Lanes currently paused via [`Source::pause`], ascending.
    #[must_use]
    pub fn paused_lanes(&self) -> Vec<LaneId> {
        self.shared.lock().paused.iter().copied().collect()
    }

    /// How many times [`Source::flush_commits`] was called.
    #[must_use]
    pub fn flush_commits_calls(&self) -> usize {
        self.shared.lock().flush_commits_calls
    }

    /// Whether [`Source::open`] has been called.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.shared.lock().open
    }
}

/// Observation side of a revocation's [`DrainBarrier`].
#[derive(Clone, Debug)]
pub struct DrainBarrierProbe {
    barrier: DrainBarrier,
}

impl DrainBarrierProbe {
    /// Whether every party has arrived.
    #[must_use]
    pub fn completed(&self) -> bool {
        self.barrier.remaining() == 0
    }

    /// Parties still outstanding.
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.barrier.remaining()
    }

    /// Block until every revoked lane has arrived, waiting up to `timeout`.
    ///
    /// `timeout` catches a hang and never decides a result, as in
    /// [`wait_until`](crate::wait_until): pass [`HANG`](crate::HANG).
    ///
    /// # Panics
    ///
    /// When `timeout` passes first, carrying the parties still outstanding.
    pub fn wait(&self, timeout: Duration) {
        if !self.barrier.wait(timeout) {
            panic!(
                "{}\n--- parties outstanding ---\n{}",
                hung(timeout, "the revoked lanes to drain"),
                self.barrier.remaining()
            );
        }
    }
}

/// A [`Source`] driven entirely by its [`SourceScript`].
#[derive(Debug)]
pub struct ScriptedSource {
    shared: Arc<SharedSync>,
    issuer: Option<AckIssuer>,
    /// `spate_scripted_source_opens_total`, resolved in `attach_metrics`.
    opens: Option<Counter>,
}

/// The key [`ScriptedSource`] reports, and the one a `source:` section names.
/// It scopes the source's own metric families under `spate_scripted_source_*`.
const COMPONENT_TYPE: &str = "scripted";

impl Source for ScriptedSource {
    type Lane = ScriptedLane;

    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    fn attach_metrics(&mut self, cx: SourceMetricsCtx) {
        // Exercise the connector-metrics seam with a family under the
        // source's `spate_scripted_source_*` namespace.
        self.opens = cx.meter.map(|meter| meter.counter("opens_total", &[]));
    }

    fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
        if let Some(opens) = &self.opens {
            opens.increment(1);
        }
        self.issuer = Some(ctx.issuer);
        self.shared.lock().open = true;
        Ok(())
    }

    fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<ScriptedLane>, SourceError> {
        let issuer = self
            .issuer
            .as_ref()
            .ok_or_else(|| SourceError::fatal("poll_events called before open()"))?;

        let deadline = deadline(timeout);
        let mut st = self.shared.lock();
        let event = loop {
            if let Some(event) = st.events.pop_front() {
                break event;
            }
            let Some(left) = left(deadline) else {
                return Ok(SourceEvent::Idle);
            };
            let (guard, _) = self
                .shared
                .event_cv
                .wait_timeout(st, left)
                .expect("spate-test source state poisoned");
            st = guard;
        };
        drop(st);

        Ok(match event {
            ScriptEvent::Assign(pairs) => SourceEvent::LanesAssigned(
                pairs
                    .into_iter()
                    .map(|(id, partition)| ScriptedLane {
                        id,
                        partition,
                        shared: Arc::clone(&self.shared),
                        issuer: issuer.clone(),
                        buf: Vec::new(),
                    })
                    .collect(),
            ),
            ScriptEvent::Revoke { lanes, barrier } => SourceEvent::LanesRevoked { lanes, barrier },
        })
    }

    fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
        self.shared.lock().committed.extend_from_slice(watermarks);
        Ok(())
    }

    fn flush_commits(&mut self) -> Result<(), SourceError> {
        self.shared.lock().flush_commits_calls += 1;
        Ok(())
    }

    fn pause(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let mut st = self.shared.lock();
        for lane in lanes {
            assert!(
                st.active.contains_key(lane),
                "pause: lane {lane:?} is not active — runtime bug"
            );
            st.paused.insert(*lane);
        }
        Ok(())
    }

    fn resume(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let mut st = self.shared.lock();
        for lane in lanes {
            assert!(
                st.active.contains_key(lane),
                "resume: lane {lane:?} is not active — runtime bug"
            );
            st.paused.remove(lane);
        }
        drop(st);
        self.shared.data_cv.notify_all();
        Ok(())
    }
}

/// Data-plane lane of a [`ScriptedSource`]: drains pushed payloads for one
/// partition. Polls block (up to the timeout) while the lane is paused or
/// its queue is empty, waking on push and resume.
#[derive(Debug)]
pub struct ScriptedLane {
    id: LaneId,
    partition: PartitionId,
    shared: Arc<SharedSync>,
    issuer: AckIssuer,
    buf: Vec<PayloadData>,
}

impl SourceLane for ScriptedLane {
    type Batch<'a> = ScriptedBatch<'a>;

    fn id(&self) -> LaneId {
        self.id
    }

    fn partition(&self) -> PartitionId {
        self.partition
    }

    fn poll(
        &mut self,
        max_records: usize,
        timeout: Duration,
    ) -> Result<Option<ScriptedBatch<'_>>, SourceError> {
        if max_records == 0 {
            return Ok(None);
        }
        let deadline = deadline(timeout);
        {
            let mut st = self.shared.lock();
            self.buf = loop {
                let available = !st.paused.contains(&self.id)
                    && st
                        .partitions
                        .get(&self.partition)
                        .is_some_and(|q| !q.queue.is_empty());
                if available {
                    let q = st
                        .partitions
                        .get_mut(&self.partition)
                        .expect("partition queue exists");
                    let n = q.queue.len().min(max_records);
                    break q.queue.drain(..n).collect();
                }
                let Some(left) = left(deadline) else {
                    return Ok(None);
                };
                #[cfg(test)]
                {
                    st.parked_polls += 1;
                }
                let (guard, _) = self
                    .shared
                    .data_cv
                    .wait_timeout(st, left)
                    .expect("spate-test source state poisoned");
                st = guard;
                #[cfg(test)]
                {
                    st.parked_polls -= 1;
                }
            };
        }
        let last_offset = self.buf.last().expect("non-empty batch").offset;
        let ack = self.issuer.issue(self.partition, last_offset);
        Ok(Some(ScriptedBatch {
            items: &self.buf,
            next: 0,
            partition: self.partition,
            ack,
        }))
    }
}

/// One poll's payloads, borrowing the lane's buffer.
#[derive(Debug)]
pub struct ScriptedBatch<'a> {
    items: &'a [PayloadData],
    next: usize,
    partition: PartitionId,
    ack: spate_core::checkpoint::AckRef,
}

impl<'a> PayloadBatch<'a> for ScriptedBatch<'a> {
    fn next_payload(&mut self) -> Option<RawPayload<'a>> {
        let item = self.items.get(self.next)?;
        self.next += 1;
        Some(RawPayload {
            bytes: &item.bytes,
            key: item.key.as_deref(),
            partition: self.partition,
            offset: item.offset,
            timestamp_ms: item.timestamp_ms,
        })
    }

    fn ack(&self) -> &spate_core::checkpoint::AckRef {
        &self.ack
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::checkpoint::Checkpointer;
    use std::time::Instant;

    /// Each blocking call of the source and its handle takes a timeout past
    /// what `Instant` can represent, and returns what is already there.
    /// Regression for #1844.
    #[test]
    fn a_timeout_past_the_clock_range_returns_what_is_there() {
        let mut cp = Checkpointer::new();
        let (mut source, handle) = scripted_source();
        source.open(SourceCtx::new(cp.handle())).unwrap();
        cp.begin_epoch(&[PartitionId(0)], 1);
        handle.assign_lanes(&[(LaneId(0), PartitionId(0))]);
        let SourceEvent::LanesAssigned(mut lanes) = source.poll_events(Duration::MAX).unwrap()
        else {
            panic!("expected an assignment");
        };
        handle.push(PartitionId(0), None, b"ready");
        assert!(lanes[0].poll(16, Duration::MAX).unwrap().is_some());
        source.commit(&[(PartitionId(0), 1)]).unwrap();
        handle.wait_committed(Duration::MAX, PartitionId(0), 1);
    }

    /// Each blocking call of the source and its handle returns at once on a
    /// zero timeout with nothing there.
    #[test]
    fn a_zero_timeout_returns_at_once_with_nothing_there() {
        let mut cp = Checkpointer::new();
        let (mut source, handle) = scripted_source();
        source.open(SourceCtx::new(cp.handle())).unwrap();
        cp.begin_epoch(&[PartitionId(0)], 1);
        assert!(matches!(
            source.poll_events(Duration::ZERO).unwrap(),
            SourceEvent::Idle
        ));
        handle.assign_lanes(&[(LaneId(0), PartitionId(0))]);
        let SourceEvent::LanesAssigned(mut lanes) = source.poll_events(Duration::ZERO).unwrap()
        else {
            panic!("expected an assignment");
        };
        assert!(lanes[0].poll(16, Duration::ZERO).unwrap().is_none());
    }

    /// Opens a source and returns it with its script, for the tests that
    /// commit directly.
    fn opened() -> (ScriptedSource, SourceScript) {
        let cp = Checkpointer::new();
        let (mut source, script) = scripted_source();
        source.open(SourceCtx::new(cp.handle())).unwrap();
        (source, script)
    }

    #[test]
    #[should_panic(expected = "PartitionId(0) to commit offset 1")]
    fn wait_committed_panics_at_its_bound_with_nothing_committed() {
        let (_source, script) = opened();
        script.wait_committed(Duration::ZERO, PartitionId(0), 1);
    }

    /// The panic carries the partition's latest commit, the value that
    /// explains a hang.
    #[test]
    fn wait_committed_panics_with_the_latest_commit() {
        let (mut source, script) = opened();
        source.commit(&[(PartitionId(0), 41)]).unwrap();
        source.commit(&[(PartitionId(0), 42)]).unwrap();
        let panic = std::panic::catch_unwind(|| {
            script.wait_committed(Duration::ZERO, PartitionId(0), 50);
        })
        .expect_err("the target is not committed");
        let message = panic.downcast_ref::<String>().expect("a formatted panic");
        assert!(message.contains("42"), "{message}");
        assert!(!message.contains("41"), "{message}");
    }

    /// A commit past the target meets it, on a zero bound.
    #[test]
    fn wait_committed_returns_once_a_commit_passes_the_target() {
        let (mut source, script) = opened();
        source.commit(&[(PartitionId(0), 5)]).unwrap();
        script.wait_committed(Duration::ZERO, PartitionId(0), 3);
    }

    #[test]
    fn wait_committed_returns_once_a_commit_reaches_the_target() {
        let (mut source, script) = opened();
        source.commit(&[(PartitionId(0), 3)]).unwrap();
        script.wait_committed(Duration::ZERO, PartitionId(0), 3);
    }

    #[test]
    #[should_panic(expected = "the revoked lanes to drain")]
    fn a_drain_probe_panics_at_its_bound_while_a_lane_is_out() {
        let (_source, script) = opened();
        script.assign_lanes(&[(LaneId(0), PartitionId(0))]);
        script.revoke_lanes(&[LaneId(0)]).wait(Duration::ZERO);
    }

    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test joins the thread")]
    fn poll_blocks_until_a_push_from_another_thread() {
        let mut cp = Checkpointer::new();
        let (mut source, handle) = scripted_source();
        source.open(SourceCtx::new(cp.handle())).unwrap();
        cp.begin_epoch(&[PartitionId(0)], 1);
        handle.assign_lanes(&[(LaneId(0), PartitionId(0))]);
        let SourceEvent::LanesAssigned(mut lanes) =
            source.poll_events(Duration::from_millis(100)).unwrap()
        else {
            panic!("expected an assignment");
        };
        let pusher = handle.clone();
        let t = std::thread::spawn(move || {
            // Pushed only once the poll is parked, so it must wake on the notify.
            crate::wait_until(crate::HANG, "the poll parks", || {
                pusher.shared.lock().parked_polls == 1
            });
            pusher.push(PartitionId(0), None, b"late");
        });
        let timeout = Duration::from_secs(30);
        let started = Instant::now();
        let batch = lanes[0].poll(16, timeout).unwrap();
        let woken = started.elapsed();
        assert!(batch.is_some(), "poll returns the pushed payload");
        assert!(
            woken < timeout / 2,
            "the push must wake the poll, but it waited {woken:?} of {timeout:?}"
        );
        drop(batch);
        t.join().unwrap();
    }
}
