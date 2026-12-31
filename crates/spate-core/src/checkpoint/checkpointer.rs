//! The checkpointer: turns asynchronous batch resolutions into per-partition
//! committable watermarks.
//!
//! Ownership model: the pipeline runtime owns the [`Checkpointer`]
//! (`&mut self`, single-threaded); each pipeline thread owns an
//! [`AckIssuer`] and creates one [`AckRef`] per source poll batch. Both
//! directions are wait-free for producers. Issuing sends a registration on
//! an unbounded channel, and batch resolution happens in `AckRef`'s drop
//! path. Acks therefore never block behind data. The backpressure design
//! relies on that to stay deadlock-free.

use super::ack::AckTx;
use super::gate::AdvanceCounter;
use super::tracker::{PartitionTracker, ResolveOutcome};
use super::{AckMsg, AckRef, BatchId};
use crate::clock::{SharedClock, SystemClock};
use crate::error::FatalError;
use crate::hash::FastMap;
use crate::record::PartitionId;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

/// Registration of a newly issued batch, sent issuer → checkpointer.
#[derive(Clone, Copy, Debug)]
struct Registration {
    id: BatchId,
    last_offset: i64,
}

/// Counters from one [`Checkpointer::drain`] call, for metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DrainStats {
    /// Resolutions applied to a tracker.
    pub applied: usize,
    /// Registrations or resolutions discarded because their epoch is not
    /// current or their partition is not assigned (normal after rebalance).
    pub stale_epoch: usize,
    /// Duplicate resolutions (already resolved or already advanced).
    pub duplicates: usize,
    /// Resolutions that never found a registration, indicating a driver bug.
    pub unknown: usize,
}

/// Creates acknowledgment handles on pipeline threads.
///
/// One issuer per pipeline thread. Within an epoch, a partition must be
/// issued from exactly one issuer; the runtime guarantees this, since a
/// partition is owned by exactly one thread. Sequence numbering is
/// issuer-local. Cloning yields an issuer with fresh sequence state for use
/// by another thread and another set of partitions.
#[derive(Debug)]
pub struct AckIssuer {
    ack_tx: crossbeam_channel::Sender<AckMsg>,
    reg_tx: crossbeam_channel::Sender<Registration>,
    shared_epoch: Arc<AtomicU32>,
    local_epoch: u32,
    seqs: FastMap<PartitionId, u64>,
}

impl Clone for AckIssuer {
    fn clone(&self) -> Self {
        AckIssuer {
            ack_tx: self.ack_tx.clone(),
            reg_tx: self.reg_tx.clone(),
            shared_epoch: Arc::clone(&self.shared_epoch),
            local_epoch: self.local_epoch,
            seqs: FastMap::default(),
        }
    }
}

impl AckIssuer {
    /// Issue the acknowledgment handle for a new source poll batch whose
    /// highest covered offset is `last_offset`.
    ///
    /// Issue it once the batch is ready to return. A handle that drops before
    /// a chain takes the batch fails it, so the partition commits nothing from
    /// that batch on until it is assigned again.
    ///
    /// Wait-free: one atomic load, one unbounded send, one allocation for
    /// the batch's shared state.
    pub fn issue(&mut self, partition: PartitionId, last_offset: i64) -> AckRef {
        let epoch = self.shared_epoch.load(Ordering::Acquire);
        if epoch != self.local_epoch {
            // New assignment epoch: sequences restart at zero.
            self.local_epoch = epoch;
            self.seqs.clear();
        }
        let seq_slot = self.seqs.entry(partition).or_insert(0);
        let seq = *seq_slot;
        *seq_slot += 1;

        let id = BatchId {
            partition,
            epoch,
            seq,
        };
        // Registration is sent before any AckRef exists, so a resolution
        // observed by the checkpointer always has its registration already
        // in the registration channel (drain exploits this causality).
        let _ = self.reg_tx.send(Registration { id, last_offset });
        AckRef::new(id, last_offset, AckTx::Channel(self.ack_tx.clone()))
    }
}

/// Aggregates batch resolutions into per-partition committable watermarks.
///
/// A partition's watermark passes a batch once the batch resolves delivered,
/// and stops at the first one that resolves failed. [`AckRef`] says when each
/// happens. Here an acknowledgment drops before a chain takes its batch, so the
/// partition stalls:
///
/// ```
/// use spate_core::checkpoint::Checkpointer;
/// use spate_core::record::PartitionId;
///
/// let mut cp = Checkpointer::new();
/// let p = PartitionId(0);
/// cp.begin_epoch(&[p], 1);
/// let mut issuer = cp.handle();
///
/// let ack = issuer.issue(p, 99); // batch covering offsets ..=99
/// drop(ack); // no chain took the batch, so nothing read it
///
/// cp.drain();
/// assert_eq!(cp.take_watermarks(), vec![]);
/// assert_eq!(cp.stalled_partitions()[0].0, p);
/// ```
pub struct Checkpointer {
    ack_tx: crossbeam_channel::Sender<AckMsg>,
    ack_rx: crossbeam_channel::Receiver<AckMsg>,
    reg_tx: crossbeam_channel::Sender<Registration>,
    reg_rx: crossbeam_channel::Receiver<Registration>,
    shared_epoch: Arc<AtomicU32>,
    epoch: u32,
    trackers: FastMap<PartitionId, PartitionTracker>,
    /// One advance counter per tracked partition: the controller-side half
    /// of the pending-ceiling gate the owning driver reads at the poll
    /// boundary. Created and dropped in lockstep with `trackers`.
    gates: FastMap<PartitionId, AdvanceCounter>,
    /// The highest partition admitted to the current epoch. `extend_epoch`
    /// admits only partitions above it, so a revoked partition cannot return
    /// in the epoch while the ledger stays one value. `trackers` alone cannot
    /// enforce this: a revocation removes the tracker, so a re-add would look
    /// fresh.
    admitted_through: Option<PartitionId>,
    /// Head stamps of trackers that a new epoch or a revocation dropped while
    /// batches on them were unresolved, keyed by the epoch and partition their
    /// late acknowledgments carry. Each stays until the last of those batches
    /// resolves, so a sink outage that spans a rebalance keeps aging the
    /// watermark gauge.
    carried: FastMap<(u32, PartitionId), Carried>,
    /// Stamps the start of a stall and of each new head batch, so the checks
    /// and the gauge that age them read the same timeline.
    clock: SharedClock,
}

impl std::fmt::Debug for Checkpointer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Checkpointer")
            .field("epoch", &self.epoch)
            .field("trackers", &self.trackers)
            .field("admitted_through", &self.admitted_through)
            .finish_non_exhaustive()
    }
}

impl Default for Checkpointer {
    fn default() -> Self {
        Self::new()
    }
}

impl Checkpointer {
    /// A checkpointer with no assignment. Call [`begin_epoch`] when the
    /// source reports its first assignment.
    ///
    /// [`begin_epoch`]: Checkpointer::begin_epoch
    #[must_use]
    pub fn new() -> Self {
        let (ack_tx, ack_rx) = crossbeam_channel::unbounded();
        let (reg_tx, reg_rx) = crossbeam_channel::unbounded();
        Checkpointer {
            ack_tx,
            ack_rx,
            reg_tx,
            reg_rx,
            shared_epoch: Arc::new(AtomicU32::new(0)),
            epoch: 0,
            trackers: FastMap::default(),
            gates: FastMap::default(),
            admitted_through: None,
            carried: FastMap::default(),
            clock: Arc::new(SystemClock),
        }
    }

    /// Stamps stall and head starts on `clock`, the clock that ages them.
    pub(crate) fn set_clock(&mut self, clock: SharedClock) {
        self.clock = clock;
    }

    /// The current instant on the clock that stamps stall and head starts,
    /// for ageing them.
    pub(crate) fn now(&self) -> Instant {
        self.clock.now()
    }

    /// An issuer handle for a pipeline thread.
    #[must_use]
    pub fn handle(&self) -> AckIssuer {
        AckIssuer {
            ack_tx: self.ack_tx.clone(),
            reg_tx: self.reg_tx.clone(),
            shared_epoch: Arc::clone(&self.shared_epoch),
            local_epoch: self.shared_epoch.load(Ordering::Acquire),
            seqs: FastMap::default(),
        }
    }

    /// Start a new assignment epoch covering exactly `partitions`. Every
    /// rebalance bumps the epoch; in-flight batches from earlier epochs
    /// resolve as stale and their offsets are re-delivered by the source
    /// (at-least-once). Epochs must be strictly increasing.
    ///
    /// Ordering contract: the runtime calls this *before* distributing the
    /// new assignment's lanes to pipeline threads, so issuers observe the
    /// new epoch before issuing for it.
    pub fn begin_epoch(&mut self, partitions: &[PartitionId], epoch: u32) {
        assert!(
            epoch > self.epoch || (self.epoch == 0 && self.trackers.is_empty()),
            "assignment epochs must be strictly increasing: {} -> {epoch}",
            self.epoch
        );
        for (p, tracker) in std::mem::take(&mut self.trackers) {
            self.carry(p, &tracker);
        }
        self.epoch = epoch;
        self.trackers = partitions
            .iter()
            .map(|&p| (p, PartitionTracker::new()))
            .collect();
        self.gates = partitions
            .iter()
            .map(|&p| (p, AdvanceCounter::new()))
            .collect();
        // A new epoch resets the admission mark: every issuer restarts its
        // sequences on the epoch change, so a partition may legitimately
        // reappear here.
        self.admitted_through = partitions.iter().copied().max();
        // Publish after trackers exist, so an issuer that observes the new
        // epoch has its registrations accepted.
        self.shared_epoch.store(epoch, Ordering::Release);
    }

    /// Add partitions to the *current* epoch without disturbing existing
    /// trackers (additive lane gains, [`SourceEvent::LanesAdded`]). The
    /// epoch does not change, so in-flight batches for existing partitions
    /// keep resolving. Only partitions above every partition already admitted
    /// to the epoch may be added. A partition revoked mid-epoch can only
    /// return in a new epoch, and re-adding a live partition would discard
    /// its ack state.
    ///
    /// Ordering contract: as with [`Checkpointer::begin_epoch`], call this
    /// *before* distributing the new lanes to pipeline threads.
    ///
    /// # Errors
    ///
    /// Returns a [`FatalError`] if a partition is still live, or is at or
    /// below the highest partition admitted to this epoch, which covers every
    /// partition revoked earlier in it. Both are source bugs. The revoked
    /// case is the dangerous one. Its tracker is
    /// gone, so it *looks* fresh, while issuers keep their sequence counters
    /// until the epoch changes. Admitting it would pair a mid-sequence
    /// registration with a tracker expecting zero, and
    /// [`PartitionTracker::register`] would panic on the controller thread,
    /// taking down the pipeline with a message naming neither this method
    /// nor the contract that was broken.
    ///
    /// [`SourceEvent::LanesAdded`]: crate::source::SourceEvent::LanesAdded
    /// [`PartitionTracker::register`]: crate::checkpoint::PartitionTracker::register
    pub fn extend_epoch(&mut self, partitions: &[PartitionId]) -> Result<(), FatalError> {
        // Check before mutating. A rejected extension must leave the epoch
        // exactly as it was.
        for &p in partitions {
            let why = if self.trackers.contains_key(&p) {
                "is already tracked".to_owned()
            } else if let Some(mark) = self.admitted_through.filter(|&mark| p <= mark) {
                format!(
                    "is not above partition {}, the highest admitted in this epoch",
                    mark.0
                )
            } else {
                continue;
            };
            return Err(FatalError {
                component: "checkpoint".into(),
                reason: format!(
                    "additive assignment added partition {} which {why}; every added \
                     lane must carry a partition above any already admitted in this \
                     epoch (a returning partition needs a new epoch)",
                    p.0
                ),
            });
        }
        for &p in partitions {
            self.trackers.insert(p, PartitionTracker::new());
            self.gates.insert(p, AdvanceCounter::new());
        }
        self.admitted_through = self.admitted_through.max(partitions.iter().copied().max());
        Ok(())
    }

    /// Drop tracking for revoked partitions mid-epoch (partial revocation
    /// or shutdown). Later resolutions for them are discarded as stale.
    /// A partition revoked this way can only return in a *new* epoch.
    pub fn revoke(&mut self, partitions: &[PartitionId]) {
        for p in partitions {
            if let Some(tracker) = self.trackers.remove(p) {
                self.carry(*p, &tracker);
            }
            self.gates.remove(p);
        }
    }

    /// Keep `tracker`'s head stamp while batches on it are unresolved.
    fn carry(&mut self, partition: PartitionId, tracker: &PartitionTracker) {
        let Some(since) = tracker.head_since() else {
            return;
        };
        let unresolved: BTreeSet<u64> = tracker.unresolved_seqs().collect();
        if !unresolved.is_empty() {
            self.carried
                .insert((self.epoch, partition), Carried { since, unresolved });
        }
    }

    /// Count a late resolution against the carried stamp it belongs to, and
    /// drop the stamp once its last batch has resolved.
    fn resolve_carried(&mut self, id: BatchId) {
        let key = (id.epoch, id.partition);
        let Some(carried) = self.carried.get_mut(&key) else {
            return;
        };
        if carried.unresolved.remove(&id.seq) && carried.unresolved.is_empty() {
            self.carried.remove(&key);
        }
    }

    /// The advance counter for a tracked partition, cloned for the gate
    /// handed to the partition's owning driver. `None` for a partition not
    /// in the current epoch.
    #[must_use]
    pub(crate) fn advance_handle(&self, partition: PartitionId) -> Option<AdvanceCounter> {
        self.gates.get(&partition).cloned()
    }

    /// Whether `partition` is tracked in the current epoch: assigned or
    /// added, and not revoked since.
    #[must_use]
    pub(crate) fn tracks(&self, partition: PartitionId) -> bool {
        self.trackers.contains_key(&partition)
    }

    /// Apply all pending registrations and resolutions.
    ///
    /// Two passes exploit the causal order guaranteed by [`AckIssuer`]
    /// (registration is sent before the batch's `AckRef` exists). A
    /// resolution whose registration has not been drained yet is retried
    /// once after re-draining registrations; if it is still unknown, the
    /// driver is buggy and the resolution is counted and dropped.
    pub fn drain(&mut self) -> DrainStats {
        let mut stats = DrainStats::default();
        self.drain_registrations(&mut stats);

        let mut deferred = Vec::new();
        while let Ok(msg) = self.ack_rx.try_recv() {
            self.apply(msg, &mut stats, Some(&mut deferred));
        }

        if !deferred.is_empty() {
            self.drain_registrations(&mut stats);
            for msg in deferred {
                self.apply(msg, &mut stats, None);
            }
        }
        stats
    }

    fn drain_registrations(&mut self, stats: &mut DrainStats) {
        while let Ok(reg) = self.reg_rx.try_recv() {
            if reg.id.epoch != self.epoch {
                stats.stale_epoch += 1;
                continue;
            }
            match self.trackers.get_mut(&reg.id.partition) {
                Some(tracker) => tracker.register(reg.id.seq, reg.last_offset),
                // Revoked mid-epoch while the issuer still held the lane.
                None => stats.stale_epoch += 1,
            }
        }
    }

    fn apply(&mut self, msg: AckMsg, stats: &mut DrainStats, defer: Option<&mut Vec<AckMsg>>) {
        if msg.id.epoch != self.epoch {
            stats.stale_epoch += 1;
            self.resolve_carried(msg.id);
            return;
        }
        let Some(tracker) = self.trackers.get_mut(&msg.id.partition) else {
            stats.stale_epoch += 1;
            self.resolve_carried(msg.id);
            return;
        };
        match tracker.resolve(msg.id.seq, msg.status) {
            ResolveOutcome::Applied => stats.applied += 1,
            ResolveOutcome::Duplicate | ResolveOutcome::AlreadyAdvanced => stats.duplicates += 1,
            ResolveOutcome::Unregistered => match defer {
                Some(deferred) => deferred.push(msg),
                None => {
                    debug_assert!(false, "resolution without registration: {:?}", msg.id);
                    stats.unknown += 1;
                }
            },
        }
    }

    /// Watermarks that advanced since the last call: `(partition,
    /// committable offset)` pairs ready for `Source::commit`. Empty when
    /// nothing moved, so callers skip the commit entirely.
    #[must_use]
    pub fn take_watermarks(&mut self) -> Vec<(PartitionId, i64)> {
        let mut out = Vec::new();
        for (&p, t) in &mut self.trackers {
            let before = t.pending();
            let watermark = t.advance_on(&*self.clock);
            // Retired batches reopen the partition's pending gate; the
            // owning driver reads the counter at its poll boundary.
            let retired = before - t.pending();
            if retired > 0
                && let Some(gate) = self.gates.get(&p)
            {
                gate.add(retired as u64);
            }
            if let Some(w) = watermark {
                out.push((p, w));
            }
        }
        out.sort_unstable_by_key(|&(p, _)| p);
        out
    }

    /// Unadvanced batches for one partition (backpressure trigger).
    #[must_use]
    pub fn pending(&self, partition: PartitionId) -> usize {
        self.trackers
            .get(&partition)
            .map_or(0, PartitionTracker::pending)
    }

    /// The largest per-partition pending count.
    #[must_use]
    pub fn max_pending(&self) -> usize {
        self.trackers
            .values()
            .map(PartitionTracker::pending)
            .max()
            .unwrap_or(0)
    }

    /// Unadvanced batches for every tracked partition, sorted by partition.
    ///
    /// Every partition in the current epoch appears, including one with
    /// nothing unacknowledged, so the result doubles as the live set. A
    /// partition leaves it by being revoked or by a new epoch replacing it,
    /// never by falling quiet.
    #[must_use]
    pub fn pending_by_partition(&self) -> Vec<(PartitionId, usize)> {
        let mut out: Vec<_> = self
            .trackers
            .iter()
            .map(|(&p, t)| (p, t.pending()))
            .collect();
        out.sort_unstable_by_key(|&(p, _)| p);
        out
    }

    /// Partitions whose watermark is permanently stalled behind a failed
    /// batch, with the stall start on the checkpointer's clock (health-probe
    /// input).
    #[must_use]
    pub fn stalled_partitions(&self) -> Vec<(PartitionId, Instant)> {
        let mut out: Vec<_> = self
            .trackers
            .iter()
            .filter_map(|(&p, t)| t.stalled_since().map(|since| (p, since)))
            .collect();
        out.sort_unstable_by_key(|&(p, _)| p);
        out
    }

    /// The earliest instant at which a partition's current head batch became
    /// its head, pending or failed: the start of the longest wait any
    /// watermark is in. A tracker dropped by a rebalance counts until its
    /// unresolved batches resolve. `None` when nothing is pending.
    #[must_use]
    pub(crate) fn oldest_head_since(&self) -> Option<Instant> {
        self.trackers
            .values()
            .filter_map(PartitionTracker::head_since)
            .chain(self.carried.values().map(|c| c.since))
            .min()
    }
}

/// A dropped tracker's head stamp, and the sequences still to resolve on it.
#[derive(Debug)]
struct Carried {
    since: Instant,
    unresolved: BTreeSet<u64>,
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
    use super::*;

    const P0: PartitionId = PartitionId(0);
    const P1: PartitionId = PartitionId(1);

    /// The clock it holds leaves `Checkpointer` `UnwindSafe` and
    /// `RefUnwindSafe`.
    #[test]
    fn checkpointer_stays_unwind_safe() {
        fn unwind_safe<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
        unwind_safe::<Checkpointer>();
    }

    /// The hand-written `Debug` names the type and its epoch.
    #[test]
    fn debug_names_the_checkpointer_and_its_epoch() {
        let (cp, _issuer) = checkpointer(&[P0]);
        let text = format!("{cp:?}");
        assert!(text.starts_with("Checkpointer {"), "{text}");
        assert!(text.contains("epoch: 1"), "{text}");
    }

    fn checkpointer(partitions: &[PartitionId]) -> (Checkpointer, AckIssuer) {
        let mut cp = Checkpointer::new();
        cp.begin_epoch(partitions, 1);
        let issuer = cp.handle();
        (cp, issuer)
    }

    /// Issue the handle of a batch that a chain took.
    fn accepted(issuer: &mut AckIssuer, partition: PartitionId, last_offset: i64) -> AckRef {
        let ack = issuer.issue(partition, last_offset);
        ack.accept();
        ack
    }

    /// The advance counters behind the drivers' pending gates: bumped by
    /// exactly the batches an advance retires, frozen by a stalled head,
    /// dropped on revoke, fresh per epoch.
    #[test]
    fn advance_counters_track_retired_batches() {
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        let gate = cp.advance_handle(P0).expect("gate for a tracked partition");
        drop(accepted(&mut issuer, P0, 9));
        drop(accepted(&mut issuer, P0, 19));
        cp.drain();
        assert_eq!(cp.take_watermarks(), vec![(P0, 20)]);
        assert_eq!(gate.get(), 2, "both retired batches counted");

        // A failed batch stalls advancement: nothing further retires.
        accepted(&mut issuer, P0, 29).fail();
        drop(accepted(&mut issuer, P0, 39));
        cp.drain();
        assert!(cp.take_watermarks().is_empty());
        assert_eq!(gate.get(), 2, "a stalled head retires nothing");

        // Revocation drops the gate; a new epoch starts a fresh counter.
        cp.revoke(&[P0]);
        assert!(cp.advance_handle(P0).is_none());
        cp.begin_epoch(&[P0], 2);
        let fresh = cp.advance_handle(P0).expect("fresh gate");
        assert_eq!(fresh.get(), 0);
    }

    /// The oldest head is the earliest stamp over the tracked partitions, a
    /// partition's stamp leaves with its delivery, and a partition with
    /// nothing pending leaves it on its revocation or a new epoch.
    #[test]
    fn the_oldest_head_is_the_earliest_over_tracked_partitions() {
        use crate::clock::Clock;
        let clock = crate::clock::TestClock::frozen();
        let (mut cp, mut issuer) = checkpointer(&[P0, P1]);
        cp.set_clock(Arc::clone(&clock) as _);
        let p0_held = accepted(&mut issuer, P0, 9);
        cp.drain();
        let _ = cp.take_watermarks();
        let p0_head = clock.now();
        clock.advance(std::time::Duration::from_secs(60));
        let p1_held = accepted(&mut issuer, P1, 9);
        cp.drain();
        let _ = cp.take_watermarks();
        let p1_head = clock.now();
        assert_eq!(cp.oldest_head_since(), Some(p0_head));

        drop(p0_held);
        cp.drain();
        assert_eq!(cp.take_watermarks(), vec![(P0, 10)]);
        assert_eq!(cp.oldest_head_since(), Some(p1_head));

        drop(p1_held);
        cp.drain();
        assert_eq!(cp.take_watermarks(), vec![(P1, 10)]);
        cp.revoke(&[P1]);
        assert_eq!(cp.oldest_head_since(), None);

        cp.begin_epoch(&[P0, P1], 2);
        let mut issuer = cp.handle();
        drop(accepted(&mut issuer, P0, 19));
        cp.drain();
        let _ = cp.take_watermarks();
        assert_eq!(cp.oldest_head_since(), None);
        cp.begin_epoch(&[P0], 3);
        assert_eq!(cp.oldest_head_since(), None);
    }

    /// A tracker that a new epoch or a revocation drops while a batch on it is
    /// pending keeps its head stamp until that batch's late resolution
    /// arrives, so a sink outage that spans a rebalance keeps counting.
    #[test]
    fn a_dropped_tracker_keeps_its_head_until_its_batches_resolve() {
        use crate::clock::Clock;
        let clock = crate::clock::TestClock::frozen();
        let (mut cp, mut issuer) = checkpointer(&[P0, P1]);
        cp.set_clock(Arc::clone(&clock) as _);
        let p0_held = accepted(&mut issuer, P0, 9);
        let p0_second = accepted(&mut issuer, P0, 19);
        cp.drain();
        let _ = cp.take_watermarks();
        let p0_head = clock.now();
        clock.advance(std::time::Duration::from_secs(60));
        let p1_held = accepted(&mut issuer, P1, 9);
        cp.drain();
        let _ = cp.take_watermarks();
        let p1_head = clock.now();

        // A revocation keeps P1's stamp; a new epoch keeps P0's.
        cp.revoke(&[P1]);
        cp.begin_epoch(&[P0], 2);
        let _ = cp.take_watermarks();
        assert_eq!(cp.oldest_head_since(), Some(p0_head));

        // P0 holds its stamp until the last of its two batches resolves.
        drop(p0_held);
        cp.drain();
        assert_eq!(cp.oldest_head_since(), Some(p0_head));
        drop(p0_second);
        cp.drain();
        assert_eq!(cp.oldest_head_since(), Some(p1_head));
        drop(p1_held);
        cp.drain();
        assert_eq!(cp.oldest_head_since(), None);
    }

    /// A late resolution for a batch the dropped tracker never registered
    /// leaves the carried stamp in place.
    #[test]
    fn a_late_resolution_of_another_batch_leaves_the_carried_head() {
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        let held = accepted(&mut issuer, P0, 9);
        cp.drain();
        let _ = cp.take_watermarks();
        let head = cp.oldest_head_since();
        assert!(head.is_some());
        // Issued but never drained into the tracker before it is dropped.
        let unregistered = accepted(&mut issuer, P0, 19);
        cp.revoke(&[P0]);
        drop(unregistered);
        cp.drain();
        assert_eq!(cp.oldest_head_since(), head);
        drop(held);
        cp.drain();
        assert_eq!(cp.oldest_head_since(), None);
    }

    /// A dropped tracker with nothing unresolved, such as one stalled behind a
    /// failed batch, carries nothing.
    #[test]
    fn a_dropped_tracker_with_nothing_unresolved_carries_nothing() {
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        accepted(&mut issuer, P0, 9).fail();
        cp.drain();
        let _ = cp.take_watermarks();
        assert!(cp.oldest_head_since().is_some());
        cp.revoke(&[P0]);
        assert_eq!(cp.oldest_head_since(), None);
    }

    #[test]
    fn issue_drain_take_happy_path() {
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        drop(accepted(&mut issuer, P0, 99));
        drop(accepted(&mut issuer, P0, 199));
        let stats = cp.drain();
        assert_eq!(stats.applied, 2);
        assert_eq!(
            stats,
            DrainStats {
                applied: 2,
                ..Default::default()
            }
        );
        assert_eq!(cp.take_watermarks(), vec![(P0, 200)]);
    }

    #[test]
    fn extend_epoch_adds_partitions_without_disturbing_inflight_acks() {
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        // In flight on P0 before the extension...
        let ack = accepted(&mut issuer, P0, 99);
        cp.extend_epoch(&[P1]).unwrap();
        // ...still resolves after it, because the epoch did not change.
        drop(ack);
        drop(accepted(&mut issuer, P1, 9));
        let stats = cp.drain();
        assert_eq!(stats.applied, 2);
        assert_eq!(stats.stale_epoch, 0);
        assert_eq!(cp.take_watermarks(), vec![(P0, 100), (P1, 10)]);
    }

    #[test]
    fn extend_epoch_rejects_a_live_partition() {
        let (mut cp, _issuer) = checkpointer(&[P0]);
        let err = cp.extend_epoch(&[P0]).unwrap_err();
        assert!(err.reason.contains("already tracked"), "{err}");
    }

    #[test]
    fn extend_epoch_rejects_a_partition_revoked_earlier_in_the_epoch() {
        // The dangerous half of the contract. `revoke` drops the tracker, so
        // a re-add looks fresh, while issuers keep their sequence counters
        // until the epoch changes, so the next batch registers mid-sequence
        // against a tracker expecting zero. Without this rejection that panics
        // inside `PartitionTracker::register`, on the controller thread,
        // naming neither this method nor the contract it broke.
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        drop(accepted(&mut issuer, P0, 9));
        cp.drain();
        cp.revoke(&[P0]);

        let err = cp.extend_epoch(&[P0]).unwrap_err();
        assert_eq!(err.component, "checkpoint");
        assert!(err.reason.contains("is not above partition 0"), "{err}");

        // Rejected means unchanged. The partition is still revoked, so the
        // issuer's next batch is discarded as stale rather than registered,
        // both its registration and its resolution.
        drop(accepted(&mut issuer, P0, 19));
        let stats = cp.drain();
        assert_eq!(stats.applied, 0);
        assert_eq!(stats.stale_epoch, 2);

        // A new epoch is how it returns.
        cp.begin_epoch(&[P0], 2);
        cp.extend_epoch(&[P1]).unwrap();
    }

    /// An extension with no partitions leaves the mark where it was, so a
    /// partition revoked earlier in the epoch stays refused.
    #[test]
    fn an_empty_extension_keeps_the_admission_mark() {
        let (mut cp, _issuer) = checkpointer(&[P0]);
        cp.revoke(&[P0]);
        cp.extend_epoch(&[]).unwrap();
        let err = cp.extend_epoch(&[P0]).unwrap_err();
        assert!(err.reason.contains("is not above partition 0"), "{err}");
    }

    /// A partition below the highest admitted is refused even though it was
    /// never in the epoch, and the refusal leaves the epoch unchanged.
    #[test]
    fn extend_epoch_rejects_a_partition_below_the_highest_admitted() {
        let mut cp = Checkpointer::new();
        cp.begin_epoch(&[], 1);
        let mut issuer = cp.handle();
        cp.extend_epoch(&[PartitionId(2)]).unwrap();

        let err = cp.extend_epoch(&[P1]).unwrap_err();
        assert_eq!(err.component, "checkpoint");
        assert!(err.reason.contains("is not above partition 2"), "{err}");

        drop(accepted(&mut issuer, P1, 9));
        let stats = cp.drain();
        assert_eq!(stats.applied, 0);
        assert_eq!(stats.stale_epoch, 2);
    }

    /// Extending and revoking one partition at a time keeps succeeding for
    /// the whole epoch, and the checkpointer holds state for the live
    /// partitions and one admission mark.
    #[test]
    fn admission_holds_only_live_partitions_over_extend_and_revoke() {
        let mut cp = Checkpointer::new();
        cp.begin_epoch(&[], 1);
        for n in 1..=1000 {
            cp.extend_epoch(&[PartitionId(n)]).unwrap();
            cp.revoke(&[PartitionId(n - 1)]);
            assert!(cp.trackers.len() <= 2, "{} trackers", cp.trackers.len());
            assert!(cp.gates.len() <= 2, "{} gates", cp.gates.len());
        }
        assert_eq!(cp.admitted_through, Some(PartitionId(1000)));
    }

    #[test]
    fn take_watermarks_is_empty_until_new_progress() {
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        drop(accepted(&mut issuer, P0, 9));
        cp.drain();
        assert_eq!(cp.take_watermarks(), vec![(P0, 10)]);
        assert_eq!(cp.take_watermarks(), vec![]);
        drop(accepted(&mut issuer, P0, 19));
        cp.drain();
        assert_eq!(cp.take_watermarks(), vec![(P0, 20)]);
    }

    #[test]
    fn out_of_order_acks_across_partitions() {
        let (mut cp, mut issuer) = checkpointer(&[P0, P1]);
        let a0 = accepted(&mut issuer, P0, 9);
        let a1 = accepted(&mut issuer, P0, 19);
        let b0 = accepted(&mut issuer, P1, 99);
        // P0's second batch and P1's batch resolve before P0's first.
        drop(a1);
        drop(b0);
        cp.drain();
        assert_eq!(cp.take_watermarks(), vec![(P1, 100)]);
        assert_eq!(cp.pending(P0), 2);
        drop(a0);
        cp.drain();
        assert_eq!(cp.take_watermarks(), vec![(P0, 20)]);
    }

    #[test]
    fn failed_batch_stalls_partition_and_reports() {
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        let bad = accepted(&mut issuer, P0, 9);
        bad.fail();
        drop(bad);
        drop(accepted(&mut issuer, P0, 19));
        cp.drain();
        assert_eq!(cp.take_watermarks(), vec![]);
        let stalled = cp.stalled_partitions();
        assert_eq!(stalled.len(), 1);
        assert_eq!(stalled[0].0, P0);
    }

    #[test]
    fn stale_epoch_acks_are_discarded() {
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        let old = accepted(&mut issuer, P0, 9);
        cp.begin_epoch(&[P0], 2);
        drop(old); // resolves with epoch 1
        let stats = cp.drain();
        assert_eq!(stats.applied, 0);
        // Both the registration and the resolution are stale.
        assert_eq!(stats.stale_epoch, 2);
        assert_eq!(cp.take_watermarks(), vec![]);

        // The issuer picks up the new epoch and sequences restart.
        drop(accepted(&mut issuer, P0, 49));
        let stats = cp.drain();
        assert_eq!(stats.applied, 1);
        assert_eq!(cp.take_watermarks(), vec![(P0, 50)]);
    }

    #[test]
    fn revoke_mid_flight_discards_later_acks() {
        let (mut cp, mut issuer) = checkpointer(&[P0, P1]);
        let in_flight = accepted(&mut issuer, P1, 9);
        cp.drain(); // registration lands first
        cp.revoke(&[P1]);
        drop(in_flight);
        let stats = cp.drain();
        assert_eq!(stats.stale_epoch, 1);
        assert_eq!(cp.take_watermarks(), vec![]);
        assert_eq!(cp.pending(P1), 0);
    }

    #[test]
    fn registration_and_ack_in_same_drain() {
        // Issue and resolve between two drains. The resolution's
        // registration is found via the causality retry.
        let (mut cp, mut issuer) = checkpointer(&[P0]);
        drop(accepted(&mut issuer, P0, 9));
        let stats = cp.drain();
        assert_eq!(stats.applied, 1);
        assert_eq!(stats.unknown, 0);
        assert_eq!(cp.take_watermarks(), vec![(P0, 10)]);
    }

    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test joins both threads")]
    fn cross_thread_issue_and_resolve() {
        let (mut cp, issuer) = checkpointer(&[P0, P1]);
        let handles: Vec<_> = [P0, P1]
            .into_iter()
            .map(|p| {
                let mut issuer = issuer.clone();
                std::thread::spawn(move || {
                    for i in 0..100i64 {
                        drop(accepted(&mut issuer, p, (i + 1) * 10 - 1));
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let stats = cp.drain();
        assert_eq!(stats.applied, 200);
        assert_eq!(stats.unknown, 0);
        assert_eq!(cp.take_watermarks(), vec![(P0, 1000), (P1, 1000)]);
    }

    #[test]
    fn pending_counts_feed_backpressure() {
        let (mut cp, mut issuer) = checkpointer(&[P0, P1]);
        let held: Vec<_> = (0..5).map(|i| accepted(&mut issuer, P0, i)).collect();
        drop(accepted(&mut issuer, P1, 9));
        cp.drain();
        assert_eq!(cp.pending(P0), 5);
        assert_eq!(cp.max_pending(), 5);
        drop(held);
        cp.drain();
        let _ = cp.take_watermarks();
        assert_eq!(cp.max_pending(), 0);
    }

    /// Every partition in the epoch is listed, sorted, including an idle one
    /// at zero. A caller publishing a per-partition series retains against
    /// this list, so omitting an idle partition would drop and re-register
    /// its series on every quiet cycle.
    #[test]
    fn pending_by_partition_lists_every_tracked_partition() {
        let (mut cp, mut issuer) = checkpointer(&[P0, P1]);
        let held: Vec<_> = (0..3).map(|i| accepted(&mut issuer, P0, i)).collect();
        cp.drain();
        assert_eq!(cp.pending_by_partition(), vec![(P0, 3), (P1, 0)]);
        assert_eq!(
            cp.max_pending(),
            cp.pending_by_partition()
                .iter()
                .map(|&(_, n)| n)
                .max()
                .unwrap_or(0),
            "the aggregate is the max of the per-partition counts"
        );

        // Revocation drops the partition from the list, which is what
        // releases its series.
        drop(held);
        cp.drain();
        let _ = cp.take_watermarks();
        cp.revoke(&[P0]);
        assert_eq!(cp.pending_by_partition(), vec![(P1, 0)]);
    }

    #[test]
    #[should_panic(expected = "strictly increasing")]
    fn epoch_regression_panics() {
        let mut cp = Checkpointer::new();
        cp.begin_epoch(&[P0], 5);
        cp.begin_epoch(&[P0], 5);
    }
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        Issue { partition: u8, fail: bool },
        ResolveOldest,
        Rebalance { partitions: Vec<u8> },
        Extend { partition: u8 },
        Revoke { partition: u8 },
        DrainAndTake,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                (0..16u8, any::<bool>())
                    .prop_map(|(partition, fail)| Op::Issue { partition, fail }),
                Just(Op::ResolveOldest),
                prop::collection::vec(0..3u8, 1..3)
                    .prop_map(|partitions| Op::Rebalance { partitions }),
                (0..16u8).prop_map(|partition| Op::Extend { partition }),
                (0..16u8).prop_map(|partition| Op::Revoke { partition }),
                Just(Op::DrainAndTake),
            ],
            0..120,
        )
    }

    proptest! {
        /// Watermarks are per-partition monotonic, never move for
        /// unassigned or revoked partitions, and acknowledgments issued under
        /// an old epoch never affect a newer epoch's watermarks. An extension
        /// succeeds exactly when its partition is not live and is above every
        /// partition admitted to the epoch.
        #[test]
        fn epoch_churn_never_leaks_stale_acks(ops in ops()) {
            let mut cp = Checkpointer::new();
            let mut epoch = 1u32;
            let mut assigned: Vec<PartitionId> = vec![PartitionId(0), PartitionId(1), PartitionId(2)];
            cp.begin_epoch(&assigned, epoch);
            let mut mark: Option<PartitionId> = assigned.iter().copied().max();
            // One issuer for every partition: a partition re-admitted while it
            // holds a sequence counter registers mid-sequence and panics, so
            // the shared issuer also checks that no such re-admission occurs.
            let mut issuer = cp.handle();
            let mut offsets: FastMap<PartitionId, i64> =
                FastMap::default();
            // Held (unresolved) acks with the epoch they were issued under.
            let mut held: std::collections::VecDeque<(AckRef, u32, bool)> =
                std::collections::VecDeque::new();
            let mut last_watermark: FastMap<PartitionId, i64> =
                FastMap::default();

            for op in ops {
                match op {
                    Op::Issue { partition, fail } => {
                        let p = PartitionId(u32::from(partition));
                        if !assigned.contains(&p) {
                            continue;
                        }
                        let next = offsets.entry(p).or_insert(0);
                        *next += 10;
                        let ack = issuer.issue(p, *next - 1);
                        ack.accept();
                        if fail {
                            ack.fail();
                        }
                        held.push_back((ack, epoch, fail));
                    }
                    Op::ResolveOldest => {
                        held.pop_front(); // drop resolves it
                    }
                    Op::Rebalance { partitions } => {
                        epoch += 1;
                        assigned = partitions
                            .into_iter()
                            .map(|p| PartitionId(u32::from(p)))
                            .collect::<std::collections::BTreeSet<_>>()
                            .into_iter()
                            .collect();
                        cp.begin_epoch(&assigned, epoch);
                        mark = assigned.iter().copied().max();
                        // Sequences and offsets restart with the epoch;
                        // watermark monotonicity is per-epoch.
                        offsets.clear();
                        last_watermark.clear();
                    }
                    Op::Extend { partition } => {
                        let p = PartitionId(u32::from(partition));
                        // The model's own rule: never live, and above every
                        // partition admitted to the epoch.
                        let legal = !assigned.contains(&p) && mark.is_none_or(|m| p > m);
                        let trackers_before = cp.trackers.len();
                        let result = cp.extend_epoch(&[p]);
                        prop_assert_eq!(result.is_ok(), legal, "extend {:?} under mark {:?}", p, mark);
                        if legal {
                            assigned.push(p);
                            mark = Some(p);
                        } else {
                            prop_assert_eq!(cp.trackers.len(), trackers_before);
                            prop_assert_eq!(cp.admitted_through, mark);
                        }
                    }
                    Op::Revoke { partition } => {
                        let p = PartitionId(u32::from(partition));
                        cp.revoke(&[p]);
                        assigned.retain(|&q| q != p);
                    }
                    Op::DrainAndTake => {
                        cp.drain();
                        for (p, w) in cp.take_watermarks() {
                            prop_assert!(
                                assigned.contains(&p),
                                "watermark for unassigned partition {p:?}"
                            );
                            if let Some(&prev) = last_watermark.get(&p) {
                                prop_assert!(w > prev, "watermark not monotonic for {p:?}");
                            }
                            last_watermark.insert(p, w);
                        }
                    }
                }
            }

            // Resolve everything still held (stale epochs included), then
            // verify stale resolutions changed nothing they shouldn't.
            let stale_epochs: Vec<u32> =
                held.iter().map(|&(_, e, _)| e).filter(|&e| e != epoch).collect();
            held.clear();
            let stats = cp.drain();
            prop_assert!(stats.unknown == 0, "driver-bug resolutions: {stats:?}");
            for (p, w) in cp.take_watermarks() {
                prop_assert!(assigned.contains(&p));
                if let Some(&prev) = last_watermark.get(&p) {
                    prop_assert!(w > prev);
                }
            }
            // Sanity: if there were stale-epoch acks, they were counted.
            if !stale_epochs.is_empty() {
                prop_assert!(stats.stale_epoch > 0);
            }
        }
    }
}
