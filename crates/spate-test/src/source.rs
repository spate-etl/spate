//! Scripted source double with a scripting handle.
//!
//! [`ScriptedSource`] implements [`Source`]; the paired [`SourceScript`]
//! scripts the control plane (assignments, revocations, pushed payloads),
//! refuses the next `open`, `poll_events`, `commit` or lane `poll` with a
//! chosen [`SourceErrorKind`], and observes everything the source is asked
//! to do (commits, pauses, flushes). The mock is strict about misuse.
//! Pausing an unassigned lane, revoking an unknown lane, or a duplicate lane
//! id panics with a clear message.

use crate::run::{deadline, hung, left};
use spate_core::checkpoint::AckIssuer;
use spate_core::error::{SourceError, SourceErrorKind};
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

/// Scripted refusals per call, each served first-in first-out.
#[derive(Debug, Default)]
struct Refusals {
    open: VecDeque<SourceErrorKind>,
    poll_events: VecDeque<SourceErrorKind>,
    commit: VecDeque<SourceErrorKind>,
    /// Lane polls, by the partition the lane serves.
    poll: FastMap<PartitionId, VecDeque<SourceErrorKind>>,
}

impl Refusals {
    fn serve_poll(&mut self, partition: PartitionId) -> Result<(), SourceError> {
        self.poll.get_mut(&partition).map_or(Ok(()), serve)
    }

    fn left(&self) -> usize {
        self.open.len()
            + self.poll_events.len()
            + self.commit.len()
            + self.poll.values().map(VecDeque::len).sum::<usize>()
    }
}

/// Serve the next scripted refusal in `queue`, if any. The caller returns it
/// before touching any other state.
fn serve(queue: &mut VecDeque<SourceErrorKind>) -> Result<(), SourceError> {
    match queue.pop_front() {
        Some(kind) => Err(SourceError::new(kind, "refused by the source script")),
        None => Ok(()),
    }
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
    refusals: Refusals,
    /// Lane polls parked on `data_cv`.
    #[cfg(test)]
    parked_polls: usize,
    /// `poll_events` calls parked on `event_cv`.
    #[cfg(test)]
    parked_event_polls: usize,
}

#[derive(Debug, Default)]
struct SharedSync {
    state: Mutex<Shared>,
    /// Notified on push, resume and a scripted poll refusal; wakes waiting
    /// lane polls.
    data_cv: Condvar,
    /// Notified on assign, revoke and a scripted `poll_events` refusal; wakes
    /// a waiting `poll_events`.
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

/// Scripts, refuses calls of, and observes a [`ScriptedSource`]. Cloneable;
/// all clones address the same source.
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

    /// Answer the next [`open`](Source::open) with an error of `kind`
    /// (repeat to script a sequence).
    ///
    /// The refused call changes nothing: the source keeps no issuer and
    /// [`is_open`](Self::is_open) stays as before it.
    pub fn refuse_next_open(&self, kind: SourceErrorKind) {
        self.shared.lock().refusals.open.push_back(kind);
    }

    /// Answer the next [`poll_events`](Source::poll_events) with an error of
    /// `kind` (repeat to script a sequence).
    ///
    /// The refused call takes no event, so a queued assignment or revocation
    /// goes to the call after it. The refusal is served ahead of the check
    /// that the source is open, and wakes a call already waiting.
    pub fn refuse_next_poll_events(&self, kind: SourceErrorKind) {
        self.shared.lock().refusals.poll_events.push_back(kind);
        self.shared.event_cv.notify_all();
    }

    /// Answer the next [`commit`](Source::commit) with an error of `kind`
    /// (repeat to script a sequence).
    ///
    /// The refused call records nothing, so [`committed`](Self::committed)
    /// is as before it.
    ///
    /// # Examples
    ///
    /// ```
    /// use spate_core::checkpoint::Checkpointer;
    /// use spate_core::error::SourceErrorKind;
    /// use spate_core::record::PartitionId;
    /// use spate_core::source::{Source, SourceCtx};
    ///
    /// let cp = Checkpointer::new();
    /// let (mut source, script) = spate_test::scripted_source();
    /// source.open(SourceCtx::new(cp.handle())).unwrap();
    /// script.refuse_next_commit(SourceErrorKind::Retryable);
    ///
    /// let refused = source.commit(&[(PartitionId(0), 5)]).unwrap_err();
    /// assert_eq!(refused.kind(), SourceErrorKind::Retryable);
    /// assert!(script.committed().is_empty());
    /// assert_eq!(script.refusals_left(), 0);
    ///
    /// source.commit(&[(PartitionId(0), 5)]).unwrap();
    /// assert_eq!(script.committed(), vec![(PartitionId(0), 5)]);
    /// ```
    pub fn refuse_next_commit(&self, kind: SourceErrorKind) {
        self.shared.lock().refusals.commit.push_back(kind);
    }

    /// Answer the next [`poll`](SourceLane::poll) of the lane serving
    /// `partition` with an error of `kind` (repeat to script a sequence).
    ///
    /// The refused call takes no payload, so pushed payloads go to the poll
    /// after it. The refusal is served whether the lane is paused or not,
    /// and wakes a poll already waiting. A refusal for a partition no lane
    /// serves yet waits for one, as a pushed payload does, and a revoked
    /// partition's refusal goes to the lane it is assigned to next.
    pub fn refuse_next_poll(&self, partition: PartitionId, kind: SourceErrorKind) {
        self.shared
            .lock()
            .refusals
            .poll
            .entry(partition)
            .or_default()
            .push_back(kind);
        self.shared.data_cv.notify_all();
    }

    /// How many scripted refusals of `open`, `poll_events`, `commit` and
    /// lane `poll` are not yet served.
    #[must_use]
    pub fn refusals_left(&self) -> usize {
        self.shared.lock().refusals.left()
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
    #[track_caller]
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
    #[track_caller]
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

spate_core::metric! {
    /// How often the source opened.
    OPENS_TOTAL: CounterFamily<()> = "opens_total";
}

impl Source for ScriptedSource {
    type Lane = ScriptedLane;

    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    fn attach_metrics(&mut self, cx: SourceMetricsCtx) {
        // Exercise the connector-metrics seam with a family under the
        // source's `spate_scripted_source_*` namespace.
        self.opens = cx.meter.map(|meter| meter.counter(&OPENS_TOTAL, ()));
    }

    fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
        serve(&mut self.shared.lock().refusals.open)?;
        if let Some(opens) = &self.opens {
            opens.increment(1);
        }
        self.issuer = Some(ctx.issuer);
        self.shared.lock().open = true;
        Ok(())
    }

    fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<ScriptedLane>, SourceError> {
        let deadline = deadline(timeout);
        let mut st = self.shared.lock();
        serve(&mut st.refusals.poll_events)?;
        let issuer = self
            .issuer
            .as_ref()
            .ok_or_else(|| SourceError::fatal("poll_events called before open()"))?;

        let event = loop {
            if let Some(event) = st.events.pop_front() {
                break event;
            }
            let Some(left) = left(deadline) else {
                return Ok(SourceEvent::Idle);
            };
            #[cfg(test)]
            {
                st.parked_event_polls += 1;
            }
            let (guard, _) = self
                .shared
                .event_cv
                .wait_timeout(st, left)
                .expect("spate-test source state poisoned");
            st = guard;
            #[cfg(test)]
            {
                st.parked_event_polls -= 1;
            }
            serve(&mut st.refusals.poll_events)?;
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
        let mut st = self.shared.lock();
        serve(&mut st.refusals.commit)?;
        st.committed.extend_from_slice(watermarks);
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
/// its queue is empty, waking on push, resume and a scripted refusal.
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
        let deadline = deadline(timeout);
        {
            let mut st = self.shared.lock();
            st.refusals.serve_poll(self.partition)?;
            if max_records == 0 {
                return Ok(None);
            }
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
                st.refusals.serve_poll(self.partition)?;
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
        Some(
            RawPayload::new(&item.bytes, self.partition, item.offset, item.timestamp_ms)
                .with_key(item.key.as_deref()),
        )
    }

    fn ack(&self) -> &spate_core::checkpoint::AckRef {
        &self.ack
    }
}

/// Every payload of `batch`, from a poll that asked for at most
/// `max_records`.
///
/// # Panics
///
/// When the batch yields more than `max_records` payloads. A lane returns no
/// more than its poll asked for, so a batch that does is a defect, and the
/// panic stops a batch that never ends before it fills memory.
pub fn drain_batch<'a, B>(batch: &mut B, max_records: usize) -> Vec<RawPayload<'a>>
where
    B: PayloadBatch<'a> + ?Sized,
{
    let mut payloads = Vec::new();
    while let Some(payload) = batch.next_payload() {
        assert!(
            payloads.len() < max_records,
            "the batch yields more than the {max_records} payloads its poll asked for"
        );
        payloads.push(payload);
    }
    payloads
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::checkpoint::Checkpointer;

    /// A batch that yields `left` payloads.
    struct Yields {
        left: usize,
        ack: spate_core::checkpoint::AckRef,
    }

    impl<'a> PayloadBatch<'a> for Yields {
        fn next_payload(&mut self) -> Option<RawPayload<'a>> {
            self.left = self.left.checked_sub(1)?;
            Some(crate::raw_payload(b"x"))
        }

        fn ack(&self) -> &spate_core::checkpoint::AckRef {
            &self.ack
        }
    }

    #[test]
    fn drain_batch_returns_a_batch_at_its_poll_size() {
        let mut batch = Yields {
            left: 3,
            ack: crate::ack_ref(),
        };
        assert_eq!(drain_batch(&mut batch, 3).len(), 3);
    }

    #[test]
    #[should_panic(expected = "the batch yields more than the 3 payloads its poll asked for")]
    fn drain_batch_stops_a_batch_past_its_poll_size() {
        let mut batch = Yields {
            left: 4,
            ack: crate::ack_ref(),
        };
        let _ = drain_batch(&mut batch, 3);
    }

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
        let SourceEvent::LanesAssigned(lanes) =
            source.poll_events(Duration::from_millis(100)).unwrap()
        else {
            panic!("expected an assignment");
        };
        let mut lane = lanes.into_iter().next().expect("one lane");
        let result = Arc::new(Mutex::new(None));
        // The poll has no bound, so only the push's notify can return it.
        let t = {
            let result = Arc::clone(&result);
            std::thread::spawn(move || {
                let polled = lane.poll(16, Duration::MAX).unwrap();
                *result.lock().unwrap() = Some(polled.is_some());
            })
        };
        // Pushed only once the poll is parked, so it must wake on the notify.
        crate::wait_until(crate::HANG, "the poll parks", || {
            handle.shared.lock().parked_polls == 1
        });
        handle.push(PartitionId(0), None, b"late");
        crate::wait_until(crate::HANG, "the push wakes the poll", || {
            result.lock().unwrap().is_some()
        });
        assert_eq!(
            result.lock().unwrap().take(),
            Some(true),
            "poll returns the pushed payload"
        );
        t.join().unwrap();
    }

    const KINDS: [SourceErrorKind; 3] = [
        SourceErrorKind::Retryable,
        SourceErrorKind::RecordLevel,
        SourceErrorKind::Fatal,
    ];

    /// A source call [`SourceScript`] can refuse.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Call {
        Open,
        PollEvents,
        Poll,
        Commit,
    }

    const CALLS: [Call; 4] = [Call::Open, Call::PollEvents, Call::Poll, Call::Commit];

    /// An opened source with one assigned lane per partition, lane `i` on
    /// `partitions[i]`. The checkpointer is returned to keep it alive.
    fn with_lanes(
        partitions: &[u32],
    ) -> (
        Checkpointer,
        ScriptedSource,
        SourceScript,
        Vec<ScriptedLane>,
    ) {
        let mut cp = Checkpointer::new();
        let (mut source, script) = scripted_source();
        source.open(SourceCtx::new(cp.handle())).unwrap();
        let ids: Vec<PartitionId> = partitions.iter().map(|&p| PartitionId(p)).collect();
        cp.begin_epoch(&ids, 1);
        let pairs: Vec<(LaneId, PartitionId)> = (0u32..)
            .zip(&ids)
            .map(|(lane, &partition)| (LaneId(lane), partition))
            .collect();
        script.assign_lanes(&pairs);
        let SourceEvent::LanesAssigned(lanes) = source.poll_events(Duration::ZERO).unwrap() else {
            panic!("expected an assignment");
        };
        (cp, source, script, lanes)
    }

    fn refuse(script: &SourceScript, call: Call, kind: SourceErrorKind) {
        match call {
            Call::Open => script.refuse_next_open(kind),
            Call::PollEvents => script.refuse_next_poll_events(kind),
            Call::Poll => script.refuse_next_poll(PartitionId(0), kind),
            Call::Commit => script.refuse_next_commit(kind),
        }
    }

    /// Make `call` on `source`, or on `lane` for a lane poll, which serves
    /// partition 0.
    fn call(
        cp: &Checkpointer,
        source: &mut ScriptedSource,
        lane: &mut ScriptedLane,
        call: Call,
    ) -> Result<(), SourceError> {
        match call {
            Call::Open => source.open(SourceCtx::new(cp.handle())),
            Call::PollEvents => source.poll_events(Duration::ZERO).map(drop),
            Call::Poll => lane.poll(16, Duration::ZERO).map(drop),
            Call::Commit => source.commit(&[(PartitionId(0), 1)]),
        }
    }

    fn refused<T: std::fmt::Debug>(result: Result<T, SourceError>) -> SourceErrorKind {
        result.expect_err("a scripted refusal").kind()
    }

    #[test]
    fn scripted_refusals_are_served_in_order_then_spent() {
        let (cp, mut source, script, mut lanes) = with_lanes(&[0]);
        for c in CALLS {
            for kind in KINDS {
                refuse(&script, c, kind);
            }
            for kind in KINDS {
                let served = refused(call(&cp, &mut source, &mut lanes[0], c));
                assert_eq!(served, kind, "{c:?}");
            }
            call(&cp, &mut source, &mut lanes[0], c).unwrap();
        }
    }

    #[test]
    fn a_refusal_carries_its_kind_and_the_script_reason() {
        let (mut source, script) = opened();
        script.refuse_next_commit(SourceErrorKind::Fatal);
        let error = source
            .commit(&[(PartitionId(0), 1)])
            .expect_err("a scripted refusal");
        assert_eq!(error.kind(), SourceErrorKind::Fatal);
        assert_eq!(error.reason(), "refused by the source script");
    }

    #[test]
    fn a_refused_call_changes_nothing() {
        let (cp, mut source, script, mut lanes) = with_lanes(&[0]);

        script.refuse_next_commit(SourceErrorKind::Retryable);
        source.commit(&[(PartitionId(0), 1)]).unwrap_err();
        assert!(script.committed().is_empty());

        script.push(PartitionId(0), None, b"kept");
        script.refuse_next_poll(PartitionId(0), SourceErrorKind::Retryable);
        lanes[0].poll(16, Duration::ZERO).unwrap_err();
        let mut batch = lanes[0]
            .poll(16, Duration::ZERO)
            .unwrap()
            .expect("the payload is still queued");
        assert_eq!(batch.next_payload().unwrap().bytes, b"kept");
        drop(batch);

        script.assign_lanes(&[(LaneId(1), PartitionId(1))]);
        script.refuse_next_poll_events(SourceErrorKind::Retryable);
        source.poll_events(Duration::ZERO).unwrap_err();
        assert!(matches!(
            source.poll_events(Duration::ZERO).unwrap(),
            SourceEvent::LanesAssigned(_)
        ));

        // A refused open keeps no issuer, so the source still reads as
        // unopened.
        let (mut unopened, unopened_script) = scripted_source();
        unopened_script.refuse_next_open(SourceErrorKind::Retryable);
        unopened.open(SourceCtx::new(cp.handle())).unwrap_err();
        assert!(!unopened_script.is_open());
        let error = unopened.poll_events(Duration::ZERO).unwrap_err();
        assert_eq!(error.kind(), SourceErrorKind::Fatal);
        assert_eq!(error.reason(), "poll_events called before open()");
    }

    #[test]
    fn a_refusal_is_served_ahead_of_the_calls_own_checks() {
        let (mut unopened, unopened_script) = scripted_source();
        unopened_script.refuse_next_poll_events(SourceErrorKind::Retryable);
        assert_eq!(
            refused(unopened.poll_events(Duration::ZERO)),
            SourceErrorKind::Retryable
        );

        let (_cp, mut source, script, mut lanes) = with_lanes(&[0]);
        script.refuse_next_poll(PartitionId(0), SourceErrorKind::Retryable);
        assert_eq!(
            refused(lanes[0].poll(0, Duration::ZERO)),
            SourceErrorKind::Retryable
        );

        source.pause(&[LaneId(0)]).unwrap();
        script.push(PartitionId(0), None, b"held");
        script.refuse_next_poll(PartitionId(0), SourceErrorKind::Fatal);
        assert_eq!(
            refused(lanes[0].poll(16, Duration::ZERO)),
            SourceErrorKind::Fatal
        );
    }

    #[test]
    fn a_refusal_waits_for_its_own_call() {
        for scripted in CALLS {
            let (cp, mut source, script, mut lanes) = with_lanes(&[0]);
            refuse(&script, scripted, SourceErrorKind::Fatal);
            for other in CALLS.into_iter().filter(|&c| c != scripted) {
                call(&cp, &mut source, &mut lanes[0], other)
                    .unwrap_or_else(|e| panic!("{other:?} served {scripted:?}'s refusal: {e}"));
            }
            assert_eq!(
                refused(call(&cp, &mut source, &mut lanes[0], scripted)),
                SourceErrorKind::Fatal
            );
        }
    }

    #[test]
    fn a_poll_refusal_waits_for_its_own_partition() {
        let (_cp, _source, script, mut lanes) = with_lanes(&[0, 1]);
        script.refuse_next_poll(PartitionId(1), SourceErrorKind::Fatal);
        assert!(lanes[0].poll(16, Duration::ZERO).unwrap().is_none());
        assert_eq!(
            refused(lanes[1].poll(16, Duration::ZERO)),
            SourceErrorKind::Fatal
        );
    }

    #[test]
    fn a_poll_refusal_waits_for_a_lane_on_its_partition() {
        let cp = Checkpointer::new();
        let (mut source, script) = scripted_source();
        source.open(SourceCtx::new(cp.handle())).unwrap();
        script.refuse_next_poll(PartitionId(0), SourceErrorKind::Retryable);
        script.assign_lanes(&[(LaneId(0), PartitionId(0))]);
        let SourceEvent::LanesAssigned(mut lanes) = source.poll_events(Duration::ZERO).unwrap()
        else {
            panic!("expected an assignment");
        };
        assert_eq!(
            refused(lanes[0].poll(16, Duration::ZERO)),
            SourceErrorKind::Retryable
        );
    }

    #[test]
    fn a_poll_refusal_outlives_a_revoke_of_its_partition() {
        let (_cp, mut source, script, lanes) = with_lanes(&[0]);
        script.refuse_next_poll(PartitionId(0), SourceErrorKind::Fatal);
        script.revoke_lanes(&[LaneId(0)]);
        assert!(matches!(
            source.poll_events(Duration::ZERO).unwrap(),
            SourceEvent::LanesRevoked { .. }
        ));
        drop(lanes);
        script.assign_lanes(&[(LaneId(1), PartitionId(0))]);
        let SourceEvent::LanesAssigned(mut lanes) = source.poll_events(Duration::ZERO).unwrap()
        else {
            panic!("expected an assignment");
        };
        assert_eq!(
            refused(lanes[0].poll(16, Duration::ZERO)),
            SourceErrorKind::Fatal
        );
    }

    #[test]
    fn refusals_left_counts_every_unserved_refusal() {
        let (cp, mut source, script, mut lanes) = with_lanes(&[0]);
        for c in CALLS {
            refuse(&script, c, SourceErrorKind::Retryable);
        }
        script.refuse_next_poll(PartitionId(1), SourceErrorKind::Retryable);
        assert_eq!(script.refusals_left(), 5);
        for (served, c) in (1..).zip(CALLS) {
            call(&cp, &mut source, &mut lanes[0], c).unwrap_err();
            assert_eq!(script.refusals_left(), 5 - served, "after {c:?}");
        }
    }

    /// A poll waiting with no bound returns only when something wakes it,
    /// so the refusal must notify it.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test joins the thread")]
    fn refusing_the_next_poll_wakes_a_waiting_poll() {
        let (_cp, _source, script, lanes) = with_lanes(&[0]);
        let mut lane = lanes.into_iter().next().expect("one lane");
        let result = Arc::new(Mutex::new(None));
        let t = {
            let result = Arc::clone(&result);
            std::thread::spawn(move || {
                let polled = lane.poll(16, Duration::MAX).map(|b| b.is_some());
                *result.lock().unwrap() = Some(polled.map_err(|e| e.kind()));
            })
        };
        crate::wait_until(crate::HANG, "the poll parks", || {
            script.shared.lock().parked_polls == 1
        });
        script.refuse_next_poll(PartitionId(0), SourceErrorKind::Fatal);
        crate::wait_until(crate::HANG, "the waiting poll returns the refusal", || {
            result.lock().unwrap().is_some()
        });
        assert_eq!(
            result.lock().unwrap().take(),
            Some(Err(SourceErrorKind::Fatal))
        );
        assert_eq!(script.shared.lock().parked_polls, 0);
        t.join().unwrap();
    }

    /// As for a lane poll: `poll_events` waiting with no bound returns only
    /// when something wakes it.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test joins the thread")]
    fn refusing_the_next_poll_events_wakes_a_waiting_call() {
        let (mut source, script) = opened();
        let result = Arc::new(Mutex::new(None));
        let t = {
            let result = Arc::clone(&result);
            std::thread::spawn(move || {
                let polled = source.poll_events(Duration::MAX).map(drop);
                *result.lock().unwrap() = Some(polled.map_err(|e| e.kind()));
            })
        };
        crate::wait_until(crate::HANG, "poll_events parks", || {
            script.shared.lock().parked_event_polls == 1
        });
        script.refuse_next_poll_events(SourceErrorKind::Fatal);
        crate::wait_until(
            crate::HANG,
            "the waiting poll_events returns the refusal",
            || result.lock().unwrap().is_some(),
        );
        assert_eq!(
            result.lock().unwrap().take(),
            Some(Err(SourceErrorKind::Fatal))
        );
        assert_eq!(script.shared.lock().parked_event_polls, 0);
        t.join().unwrap();
    }
}
