//! The feed read path: [`UnitReader`] reads work units from a [`Feed`] and
//! acknowledges each under the feed's ack rule.
//!
//! A unit's body is a [`SplitDescriptor`](crate::source::split::SplitDescriptor)
//! naming one object, whole or one byte range of it, or several objects read
//! whole in turn on one lane, or a storage
//! notification, which [`decode`](crate::source::unit::decode) reads into one part per
//! created object. A notification with no object to read is acknowledged, and
//! one the source cannot read is failed back. A whole-object part over an
//! object the lister would cut is read in the ranges
//! [`parts_of`](crate::source::unit::parts_of) yields, each opened when there is room
//! for it. Every part opens its own lane and partition and resumes from no
//! committed position, so a redelivery and a duplicate are each read in
//! full. The reader keys deliveries by a sequence number and lanes by
//! partition, and never keys anything by unit id.
//!
//! Each lane in progress takes one of `units_held`, and a delivery whose
//! lanes have all retired, or that has no part, takes one until its
//! acknowledge settles. The pending parts of held deliveries open, oldest
//! delivery first, before the reader receives again, so the deliveries held
//! never exceed `units_held`.
//!
//! A lane retires once it has decided end-of-input at the terminal watermark
//! `T` and the acknowledged watermark `W` that [`commit`](UnitReader::commit)
//! receives equals `T`, or at once when the lane emitted nothing. A unit is
//! acknowledged once every part has opened and retired, so a notification
//! naming several objects is acknowledged once after all of them. An
//! object-level failure on any lane fails the unit back to the feed, which
//! delivers it again until it dead-letters it.
//!
//! A notification unit whose key was overwritten while it was read is the
//! exception. The key's remaining parts are dropped, and the reader publishes
//! a notification unit for the key at its current ETag, with a re-enqueue
//! count one higher, under the old unit's id. The old unit is acknowledged
//! once the feed confirms that publish and every part has retired. At the
//! re-enqueue cap the reader publishes nothing and counts the key. A publish
//! the feed refuses, or cannot confirm, fails the unit back.
//!
//! On a feed that [hands back](Feed::hands_back), a stop reads on. The reader
//! calls [`Feed::stop_receiving`] once when the stop begins and receives
//! nothing more. It keeps reading and renewing what it holds, and opens
//! pending ranges into the room left. At [`stop_reading`](UnitReader::stop_reading)
//! it keeps each unit read to its end (every part opened, every lane at
//! end-of-input, no failure, no unconfirmed re-enqueue) for the final commit,
//! and hands back the rest. On any other feed the stop does none of this.
//! [`spate_core::feed`]'s "Stopping" section gives the order.
//!
//! A bounded job's reader holds a [`JobEnd`]. Each poll that finds the reader
//! holding no delivery, lane or unsent request advances its end check, and
//! each poll that finds it holding any sends the check back to its start, so
//! the job ends only on reads taken while this worker had nothing in hand.

use crate::source::fetch::Overwrite;
use crate::source::fetch::{FetcherParams, run_fetcher};
use crate::source::framer::FramerFactory;
use crate::source::job_end::JobEnd;
use crate::source::lane::ObjectLane;
use crate::source::lane_ctx::{LANE_HANDOFF_CHUNKS, LaneLabel, PoisonReport, SplitTracker};
use crate::source::metrics::S3SourceMetrics;
use crate::source::split::Packing;
use crate::source::unit::{Cursor, Decoded, Origin, Part, Scope, decode, re_enqueue_body};
use spate_core::checkpoint::AckIssuer;
use spate_core::clock::tokio::SharedClock;
use spate_core::error::SourceError;
use spate_core::feed::{
    Confirmation, Delivery, Feed, FeedError, FeedErrorKind, FeedPark, FeedWaker, Receipt, Unit,
    wake_channel,
};
use spate_core::metrics::MetricLabel as _;
use spate_core::record::PartitionId;
use spate_core::source::{DrainBarrier, LaneId, SourceEvent};
use spate_core::task;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc as std_mpsc;
use std::time::Duration;
use tokio::sync::mpsc;

/// Units held at once when neither the `feed:` section's `units_held` nor a
/// pipeline thread count gives one. The reader receives only while it holds
/// fewer.
pub(crate) const UNITS_HELD: NonZeroUsize = NonZeroUsize::new(96).expect("non-zero");

/// The reason a seeded run gives the feed for a unit whose batch the sink
/// failed.
const SINK_FAILED: &str = "the sink failed a batch read from this unit";

/// What the reader needs to open a lane, fixed at `open`.
pub(crate) struct LaneParts {
    pub(crate) store: Arc<dyn object_store::ObjectStore>,
    pub(crate) handle: tokio::runtime::Handle,
    /// Times each lane's receive deadline.
    pub(crate) clock: SharedClock,
    pub(crate) issuer: AckIssuer,
    pub(crate) make_framer: FramerFactory,
    /// Which whole objects are read in ranges, and which ranged units the
    /// framer and the codec can read.
    pub(crate) packing: Packing,
    pub(crate) chunk_bytes: usize,
    pub(crate) range_bytes: usize,
    pub(crate) retry_base: Duration,
    pub(crate) metrics: Option<S3SourceMetrics>,
    /// The re-enqueue count at which an overwritten notification unit is
    /// acknowledged without a re-enqueue.
    pub(crate) re_enqueue_cap: u32,
}

/// One delivery the reader holds.
struct HeldUnit {
    receipt: Receipt,
    /// The unit's id, for logs.
    unit: String,
    /// Parts not yet opened. A cursor leaves once it is exhausted.
    pending: VecDeque<Cursor>,
    /// The partitions of the delivery's lanes that have not left.
    lanes: BTreeSet<PartitionId>,
    /// Why the unit fails back to the feed: a lane hit poison, an
    /// overwrite's re-enqueue failed, or the sink failed a batch. The reason
    /// waits for a `fail` the feed accepts.
    failing: Option<String>,
    /// The keys an overwrite cut short, each with its re-enqueue.
    overwritten: BTreeMap<String, ReEnqueue>,
}

/// The re-enqueue of one overwritten key.
enum ReEnqueue {
    /// Published, and the feed has not confirmed it.
    Publishing(Confirmation),
    /// Confirmed, or not published: the object was emptied, or the unit was
    /// at the re-enqueue cap.
    Done,
}

impl HeldUnit {
    /// Every part has opened and retired, and every re-enqueue is
    /// confirmed, so the unit can be acknowledged.
    fn finished(&self) -> bool {
        self.failing.is_none()
            && self.pending.is_empty()
            && self.lanes.is_empty()
            && !self
                .overwritten
                .values()
                .any(|r| matches!(r, ReEnqueue::Publishing(_)))
    }

    /// The delivery holds no lane and has no part to open. It still takes
    /// one of `units_held`.
    fn idle(&self) -> bool {
        self.lanes.is_empty() && self.pending.is_empty()
    }

    /// Every part has opened and every lane still held is `ended`, with no
    /// failure and no unconfirmed re-enqueue. A stop keeps such a unit for
    /// the final commit.
    fn read_to_its_end(&self, ended: impl Fn(PartitionId) -> bool) -> bool {
        self.failing.is_none()
            && self.pending.is_empty()
            && !self
                .overwritten
                .values()
                .any(|r| matches!(r, ReEnqueue::Publishing(_)))
            && self.lanes.iter().all(|&partition| ended(partition))
    }
}

/// One lane the reader holds, reading one part of a delivery.
struct LaneState {
    /// The sequence number of the delivery the part belongs to.
    delivery: u32,
    lane: LaneId,
    pause: Arc<AtomicBool>,
    tracker: Arc<SplitTracker>,
    /// The latest acknowledged watermark `commit` received for the lane.
    last_committed: Option<i64>,
    /// The lane's end-of-input has been reported through `CommitReady`.
    hinted: bool,
    /// The re-enqueue count of the lane's notification unit, 0 for a
    /// lister's.
    re_enqueues: u32,
    /// The objects the lane reads, its count in `remaining_objects`.
    members: u64,
}

/// Reads work units from a feed, one lane per part in progress.
pub(crate) struct UnitReader {
    feed: Arc<dyn Feed>,
    park: FeedPark,
    /// The waker the feed signals, cloned into every lane so a lane that
    /// ends or fails ends the park too.
    waker: FeedWaker,
    parts: LaneParts,
    /// The bucket and prefix a notification's objects must be under.
    scope: Scope,
    /// Lanes in progress plus idle deliveries: the reader receives only
    /// while it holds fewer.
    units_held: usize,
    started: bool,
    /// Sequence number of the next delivery held. Lower is older.
    next_delivery: u32,
    /// Sequence number of the next lane, which names its partition, lane
    /// and poison reports.
    next_lane: u32,
    deliveries: BTreeMap<u32, HeldUnit>,
    lanes: BTreeMap<PartitionId, LaneState>,
    /// Lanes to stop through a drain barrier: records they emitted may be
    /// in flight.
    revoked: Vec<LaneId>,
    /// A fatal answer to a renewal from [`renew_held`](Self::renew_held),
    /// returned by the next `poll_events` or `stop_reading`.
    renew_error: Option<SourceError>,
    /// Lanes whose records are all committed, leaving with nothing in
    /// flight.
    retired: Vec<LaneId>,
    /// `fail`s for undecodable units that the feed answered `Retryable`.
    unsent_fails: Vec<(Receipt, String)>,
    poison_tx: std_mpsc::Sender<PoisonReport>,
    poison_rx: std_mpsc::Receiver<PoisonReport>,
    /// The end check of a bounded job; `None` on a job that runs until a
    /// shutdown.
    end: Option<JobEnd>,
    /// The feed's [`Feed::hands_back`], read once as the runtime reads it.
    hands_back: bool,
    /// A stop has begun: the reader receives nothing more.
    stopping: bool,
}

impl std::fmt::Debug for UnitReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitReader")
            .field("deliveries", &self.deliveries.len())
            .field("lanes", &self.lanes.len())
            .finish_non_exhaustive()
    }
}

impl UnitReader {
    /// A reader over `feed` that holds at most `units_held` units, or
    /// [`UNITS_HELD`] when that is `None`, and reads the notifications whose
    /// records fall within `scope`. With `end`, the reader reports `Drained`
    /// once that check passes.
    pub(crate) fn new(
        feed: Arc<dyn Feed>,
        parts: LaneParts,
        scope: Scope,
        units_held: Option<NonZeroUsize>,
        mut end: Option<JobEnd>,
    ) -> UnitReader {
        let (waker, park) = wake_channel();
        feed.set_waker(waker.clone());
        if let Some(end) = &mut end {
            end.set_waker(waker.clone());
        }
        let (poison_tx, poison_rx) = std_mpsc::channel();
        let hands_back = feed.hands_back();
        UnitReader {
            feed,
            park,
            waker,
            parts,
            scope,
            units_held: units_held.unwrap_or(UNITS_HELD).get(),
            started: false,
            next_delivery: 0,
            next_lane: 0,
            deliveries: BTreeMap::new(),
            lanes: BTreeMap::new(),
            revoked: Vec::new(),
            renew_error: None,
            retired: Vec::new(),
            unsent_fails: Vec::new(),
            poison_tx,
            poison_rx,
            end,
            hands_back,
            stopping: false,
        }
    }

    /// Record that the solo run's lister has published the whole prefix.
    pub(crate) fn lister_finished(&mut self) {
        if let Some(end) = &mut self.end {
            end.lister_finished();
        }
    }

    /// Surface at most one controller event, waiting on the feed for at
    /// most `timeout` when there is nothing to report.
    ///
    /// Reports `Drained` once a bounded job's end check passes, holding no
    /// lane; a job with no end check ends at a shutdown.
    pub(crate) fn poll_events(
        &mut self,
        timeout: Duration,
    ) -> Result<SourceEvent<ObjectLane>, SourceError> {
        if !self.started {
            self.started = true;
            return Ok(SourceEvent::LanesAssigned(Vec::new()));
        }
        self.settle()?;
        if self.holds_work()
            && let Some(end) = &mut self.end
        {
            end.busy();
        }
        if !self.revoked.is_empty() {
            let lanes = std::mem::take(&mut self.revoked);
            let barrier = DrainBarrier::new(lanes.len());
            return Ok(SourceEvent::LanesRevoked { lanes, barrier });
        }
        if !self.retired.is_empty() {
            let lanes = std::mem::take(&mut self.retired);
            return Ok(SourceEvent::LanesRetired { lanes });
        }
        // Held parts open before a receive, so a delivery received now
        // waits behind the ranges of an older one. Receive before parking:
        // a park consumes the feed's signal, and a receive that takes
        // nothing sends none.
        let mut opened = self.open_pending();
        let room = self.room();
        if room > 0 && !self.stopping {
            // A unit taken and failed straight back leaves nothing held, and
            // the feed still holds it.
            let took = self.receive(room)?;
            if let Some(end) = &mut self.end {
                match took {
                    Some(0) => {}
                    Some(_) => end.busy(),
                    None => end.receive_failed(),
                }
            }
            opened.extend(self.open_pending());
        }
        if !opened.is_empty() {
            return Ok(SourceEvent::LanesAdded(opened));
        }
        let partitions: Vec<PartitionId> = self
            .lanes
            .iter_mut()
            .filter(|(_, lane)| !lane.hinted && lane.tracker.terminal().is_some())
            .map(|(&partition, lane)| {
                lane.hinted = true;
                partition
            })
            .collect();
        if !partitions.is_empty() {
            return Ok(SourceEvent::CommitReady { partitions });
        }
        // A stopping reader runs no end check, whose closing receive would
        // otherwise read the skipped receive as one that took nothing.
        if !self.stopping
            && !self.holds_work()
            && let Some(mut end) = self.end.take()
        {
            let feed = Arc::clone(&self.feed);
            let ended = end.idle(feed.as_ref(), || {
                let room = self.room();
                self.receive(room)
            });
            self.end = Some(end);
            if ended? {
                return Ok(SourceEvent::Drained);
            }
        }
        let timeout = self
            .end
            .as_ref()
            .map_or(timeout, |end| end.park_within(timeout));
        self.park.park(timeout);
        Ok(SourceEvent::Idle)
    }

    /// Whether a stopping reader reads on: a held unit is not read to its
    /// end, or a fail waits for the feed. The first call begins the stop. A
    /// feed that does not hand back reads nothing on.
    ///
    /// The controller calls this only while the stop is set. It reads the
    /// lanes' reports, so an overwrite publishes its re-enqueue here, and
    /// makes only non-waiting feed calls.
    pub(crate) fn reading_on_stop(&mut self) -> bool {
        if !self.hands_back {
            return false;
        }
        self.begin_stop();
        let ended = self.ended_then_reports();
        !self.unsent_fails.is_empty()
            || self
                .deliveries
                .values()
                .any(|held| !held.read_to_its_end(|p| ended.contains(&p)))
    }

    /// End a stop's reading: hand back every held unit not read to its end,
    /// settle the rest, and let go of every failing unit. A unit kept stays
    /// held for the final commit. A feed that does not hand back is left as
    /// it is.
    ///
    /// Makes only non-waiting feed calls.
    ///
    /// # Errors
    ///
    /// A fatal answer from the feed. A fatal hand-back leaves the units not
    /// yet handed back held, for the feed's close.
    pub(crate) fn stop_reading(&mut self) -> Result<(), SourceError> {
        // A stop exits `Completed` with units unread, and a run the job's end
        // drained does not come here, so this line tells the two apart.
        if let Some(end) = self.end.as_ref().filter(|end| !end.stalled()) {
            tracing::info!(
                "the source stopped before this worker saw {} end",
                end.subject()
            );
        }
        if !self.hands_back {
            return self.renew_error.take().map_or(Ok(()), Err);
        }
        self.begin_stop();
        let ended = self.ended_then_reports();
        let mut first = self.check_re_enqueues().err();
        let unread: Vec<u32> = self
            .deliveries
            .iter()
            .filter(|(_, held)| {
                held.failing.is_none() && !held.read_to_its_end(|p| ended.contains(&p))
            })
            .map(|(&delivery, _)| delivery)
            .collect();
        let handed_back = unread.len();
        for delivery in unread {
            let receipt = self.deliveries[&delivery].receipt;
            match self.feed.hand_back(receipt) {
                Ok(()) => {}
                Err(e) if e.kind() == FeedErrorKind::Gone => {}
                Err(e) if e.kind() == FeedErrorKind::Retryable => {
                    tracing::warn!(
                        %receipt,
                        error = %spate_core::error::chain(&e),
                        "handing back a held unit failed; the feed's close gives it up"
                    );
                }
                Err(e) => return Err(feed_error("handing back a held unit", &e)),
            }
            self.release(delivery);
        }
        // After the hand-back, so a fatal answer here leaves nothing unread
        // held.
        if let Err(e) = self.settle() {
            first.get_or_insert(e);
        }
        // Counted after the settle, whose renewal can let a kept unit go.
        let kept = self
            .deliveries
            .values()
            .filter(|held| held.failing.is_none())
            .count();
        tracing::info!(
            kept,
            handed_back,
            "the stop handed back the units not read to their end"
        );
        let failing: Vec<u32> = self
            .deliveries
            .iter()
            .filter(|(_, held)| held.failing.is_some())
            .map(|(&delivery, _)| delivery)
            .collect();
        for delivery in failing {
            self.release(delivery);
        }
        first.map_or(Ok(()), Err)
    }

    /// The lanes that have decided end-of-input, then every report the lanes
    /// sent. A lane sends its overwrite report before it decides, so each
    /// lane in the set has its report read.
    fn ended_then_reports(&mut self) -> BTreeSet<PartitionId> {
        let ended = self
            .lanes
            .iter()
            .filter(|(_, lane)| lane.tracker.terminal().is_some())
            .map(|(&partition, _)| partition)
            .collect();
        self.read_reports();
        ended
    }

    /// Begin the stop once: the feed receives nothing more for this reader.
    fn begin_stop(&mut self) {
        if !self.stopping {
            self.stopping = true;
            self.feed.stop_receiving();
        }
    }

    /// Whether the reader holds a delivery, a lane, a lane on its way out or
    /// a fail the feed has not taken.
    fn holds_work(&self) -> bool {
        !(self.deliveries.is_empty()
            && self.lanes.is_empty()
            && self.revoked.is_empty()
            && self.retired.is_empty()
            && self.unsent_fails.is_empty())
    }

    /// Record acknowledged watermarks, retire each lane that ended at the
    /// watermark given, and acknowledge each unit whose last lane retires.
    /// A watermark for a partition no longer held belongs to a lane that
    /// already left and is skipped.
    pub(crate) fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
        for &(partition, watermark) in watermarks {
            let Some(lane) = self.lanes.get_mut(&partition) else {
                continue;
            };
            lane.last_committed = Some(watermark);
            let delivery = lane.delivery;
            if lane.tracker.terminal() != Some(watermark) {
                continue;
            }
            // A lane sends its overwrite report before it decides
            // end-of-input, so once its terminal is seen the report is in the
            // channel; reading it here keeps the unit from being finished
            // before its re-enqueue is published.
            self.read_reports();
            if self.deliveries[&delivery].failing.is_none() {
                self.retire(partition);
                if self.deliveries[&delivery].finished() {
                    self.acknowledge(delivery)?;
                }
            }
        }
        Ok(())
    }

    /// On a seeded run, fail back each held unit with a lane on one of
    /// `partitions`, whose watermark is stalled behind a batch the sink
    /// failed. The run has no restart to replay the unit, so the feed
    /// delivers it again or dead-letters it. On any other run the unit stays
    /// held until `checkpoint.stalled_fail_after` fails the run. The next
    /// poll sends the fail and revokes the unit's lanes.
    pub(crate) fn stalled(&mut self, partitions: &[PartitionId]) {
        if !self.end.as_ref().is_some_and(JobEnd::seeded) {
            return;
        }
        for &partition in partitions {
            let Some(held) = self.held_on(partition) else {
                continue;
            };
            if held.failing.is_some() {
                continue;
            }
            tracing::warn!(
                unit = %held.unit,
                reason = SINK_FAILED,
                "failing the unit back to the feed"
            );
            held.failing = Some(SINK_FAILED.to_owned());
        }
    }

    /// The held unit with a lane on `partition`, if the reader holds one.
    fn held_on(&mut self, partition: PartitionId) -> Option<&mut HeldUnit> {
        let lane = self.lanes.get(&partition)?;
        self.deliveries.get_mut(&lane.delivery)
    }

    /// Flip the pause flag of every held lane named.
    pub(crate) fn set_paused(&self, lanes: &[LaneId], paused: bool) {
        for lane in self.lanes.values() {
            if lanes.contains(&lane.lane) {
                lane.pause.store(paused, Ordering::Relaxed);
            }
        }
    }

    /// Whether the held lane `lane` is paused, or `None` when no held lane has
    /// that id.
    #[cfg(test)]
    pub(crate) fn is_paused(&self, lane: LaneId) -> Option<bool> {
        self.lanes
            .values()
            .find(|l| l.lane == lane)
            .map(|l| l.pause.load(Ordering::Relaxed))
    }

    /// Settle what the lanes and the feed left since the last poll (poison
    /// reports, refused fails, finished lanes and units), then renew every
    /// unit still held. A fatal renewal kept by
    /// [`renew_held`](Self::renew_held) is returned first, before anything
    /// is settled.
    fn settle(&mut self) -> Result<(), SourceError> {
        if let Some(e) = self.renew_error.take() {
            return Err(e);
        }
        self.read_reports();
        self.check_re_enqueues()?;
        let failing: Vec<u32> = self
            .deliveries
            .iter()
            .filter(|(_, held)| held.failing.is_some())
            .map(|(&delivery, _)| delivery)
            .collect();
        for delivery in failing {
            let held = &self.deliveries[&delivery];
            let reason = held.failing.clone().unwrap_or_default();
            match settled(self.feed.fail(held.receipt, &reason))? {
                Settled::Yes => self.release(delivery),
                Settled::Later => {}
            }
        }
        for (receipt, reason) in std::mem::take(&mut self.unsent_fails) {
            self.fail_unread(receipt, reason)?;
        }

        // Two shapes only this sweep retires: the last watermark arrived
        // before the lane decided end-of-input, or the lane emitted
        // nothing, so no watermark will arrive.
        let ended: Vec<PartitionId> = self
            .lanes
            .iter()
            .filter(|(_, lane)| {
                self.deliveries[&lane.delivery].failing.is_none()
                    && lane
                        .tracker
                        .terminal()
                        .is_some_and(|t| t == 0 || lane.last_committed == Some(t))
            })
            .map(|(&partition, _)| partition)
            .collect();
        // As in `commit`: a lane that decided end-of-input since the first
        // read has its report in the channel now.
        self.read_reports();
        for partition in ended {
            let failing = self
                .lanes
                .get(&partition)
                .is_none_or(|lane| self.deliveries[&lane.delivery].failing.is_some());
            if !failing {
                self.retire(partition);
            }
        }
        // A unit is acknowledged here when its last lane retired in this
        // sweep, or when an earlier acknowledge was answered `Retryable`.
        let finished: Vec<u32> = self
            .deliveries
            .iter()
            .filter(|(_, held)| held.finished())
            .map(|(&delivery, _)| delivery)
            .collect();
        for delivery in finished {
            self.acknowledge(delivery)?;
        }
        self.renew_each()
    }

    /// Renew every unit held, from a revocation's wait for its drain.
    ///
    /// Settles and acknowledges nothing, so no position moves before the
    /// revocation's commit. A unit answered `Gone` is let go, and its lanes
    /// leave on the next `poll_events`. A fatal answer is kept, and the next
    /// `poll_events` or `stop_reading` returns it before it acknowledges
    /// anything.
    pub(crate) fn renew_held(&mut self) {
        if self.renew_error.is_none() {
            self.renew_error = self.renew_each().err();
        }
    }

    /// Renew every unit held, letting go of each one answered `Gone`.
    fn renew_each(&mut self) -> Result<(), SourceError> {
        let receipts: Vec<(u32, Receipt)> = self
            .deliveries
            .iter()
            .map(|(&delivery, held)| (delivery, held.receipt))
            .collect();
        for (delivery, receipt) in receipts {
            match self.feed.renew(receipt) {
                Ok(()) => {}
                // The feed delivered the unit again or settled it, so this
                // reading is no longer the unit's.
                Err(e) if e.kind() == FeedErrorKind::Gone => {
                    tracing::warn!(
                        %receipt,
                        "a held unit's lease lapsed or the feed delivered it again; letting it go"
                    );
                    self.release(delivery);
                }
                Err(e) if e.kind() == FeedErrorKind::Retryable => {
                    tracing::warn!(%receipt, error = %spate_core::error::chain(&e), "renewing a held unit failed; retrying");
                }
                Err(e) => return Err(feed_error("renewing a held unit", &e)),
            }
        }
        Ok(())
    }

    /// Read every report the lanes sent: an overwrite goes to
    /// [`on_overwrite`](Self::on_overwrite), and any other report marks its
    /// unit failing.
    fn read_reports(&mut self) {
        while let Ok(report) = self.poison_rx.try_recv() {
            if let Some(overwrite) = report.overwrite {
                self.on_overwrite(report.partition, *overwrite);
                continue;
            }
            if let Some(m) = &self.parts.metrics {
                m.object_failed(report.kind);
            }
            let Some(held) = self.held_on(report.partition) else {
                continue;
            };
            tracing::warn!(
                unit = %held.unit,
                reason = &*report.kind.value(),
                detail = %report.reason,
                "object-level failure; failing the unit back to the feed"
            );
            held.failing = Some(report.reason);
        }
    }

    /// Handle a lane's report that `overwrite.key` was overwritten while
    /// the lane on `partition` read it: drop the key's unopened parts, and
    /// re-enqueue the key once per delivery unless the unit is at the cap.
    fn on_overwrite(&mut self, partition: PartitionId, overwrite: Overwrite) {
        let Some(lane) = self.lanes.get(&partition) else {
            return;
        };
        let re_enqueues = lane.re_enqueues;
        let Some(held) = self.deliveries.get_mut(&lane.delivery) else {
            return;
        };
        // A key another of its ranges reported is counted and re-enqueued
        // once.
        if held.overwritten.contains_key(&overwrite.key) {
            return;
        }
        held.pending.retain(|cursor| cursor.key() != overwrite.key);
        if let Some(m) = &self.parts.metrics {
            m.object_overwritten();
        }
        let re_enqueue = if held.failing.is_some() {
            // The unit goes back to the feed and is read again from its
            // start, which reads the key's current content.
            ReEnqueue::Done
        } else if overwrite.size == 0 {
            tracing::info!(
                unit = %held.unit,
                key = %overwrite.key,
                "an object was overwritten while it was read and is now empty; nothing to \
                 re-enqueue"
            );
            ReEnqueue::Done
        } else if re_enqueues >= self.parts.re_enqueue_cap {
            // INV-1 exemption: the unit is acknowledged and the object's new
            // content is not read. Without a cap, an object overwritten faster
            // than it is read is published again without end.
            // Counted in `spate_s3_source_overwrites_dropped_total`.
            if let Some(m) = &self.parts.metrics {
                m.overwrite_dropped();
            }
            tracing::warn!(
                unit = %held.unit,
                key = %overwrite.key,
                re_enqueues,
                "an object was overwritten while it was read, and its unit is at the \
                 re-enqueue cap; acknowledging it without a re-enqueue"
            );
            ReEnqueue::Done
        } else {
            let bucket = self
                .scope
                .bucket
                .as_deref()
                .expect("a notification unit names the source's bucket");
            let body = re_enqueue_body(bucket, &overwrite, re_enqueues + 1);
            tracing::info!(
                unit = %held.unit,
                key = %overwrite.key,
                etag = overwrite.etag.as_deref().unwrap_or(""),
                re_enqueues = re_enqueues + 1,
                "an object was overwritten while it was read; re-enqueueing it at its \
                 current ETag"
            );
            ReEnqueue::Publishing(self.feed.publish(Unit::new(held.unit.clone(), body)))
        };
        held.overwritten.insert(overwrite.key, re_enqueue);
    }

    /// Settle every re-enqueue the feed has answered. A refused or
    /// unconfirmed publish fails its unit back, so the unit is read again;
    /// a fatal answer fails the pipeline.
    fn check_re_enqueues(&mut self) -> Result<(), SourceError> {
        for held in self.deliveries.values_mut() {
            for re_enqueue in held.overwritten.values_mut() {
                let ReEnqueue::Publishing(confirmation) = re_enqueue else {
                    continue;
                };
                match confirmation.try_outcome() {
                    None => {}
                    Some(Ok(())) => *re_enqueue = ReEnqueue::Done,
                    Some(Err(e)) if e.kind() == FeedErrorKind::Fatal => {
                        return Err(feed_error("re-enqueueing an overwritten object", &e));
                    }
                    Some(Err(e)) if held.failing.is_none() => {
                        tracing::warn!(
                            unit = %held.unit,
                            error = %spate_core::error::chain(&e),
                            "the feed did not store the re-enqueue of an overwritten object; \
                             failing the unit back to the feed"
                        );
                        held.failing = Some(format!(
                            "re-enqueueing an overwritten object failed: {}",
                            spate_core::error::chain(&e)
                        ));
                    }
                    Some(Err(_)) => {}
                }
            }
        }
        Ok(())
    }

    /// Acknowledge the finished unit `delivery` names. `Retryable` leaves
    /// it held for the next sweep.
    fn acknowledge(&mut self, delivery: u32) -> Result<(), SourceError> {
        let receipt = self.deliveries[&delivery].receipt;
        if settled(self.feed.acknowledge(receipt))? == Settled::Yes {
            self.deliveries.remove(&delivery);
        }
        Ok(())
    }

    /// Let a lane whose records are all committed leave without a drain
    /// barrier.
    fn retire(&mut self, partition: PartitionId) {
        let Some(lane) = self.lanes.remove(&partition) else {
            return;
        };
        if let Some(held) = self.deliveries.get_mut(&lane.delivery) {
            held.lanes.remove(&partition);
        }
        self.retired.push(lane.lane);
        self.settle_remaining(&lane);
    }

    /// Let go of a delivery that failed, was answered `Gone`, or was handed
    /// back: its lanes leave through a drain barrier, since records they
    /// emitted may be in flight, and its unopened parts are dropped.
    fn release(&mut self, delivery: u32) {
        let Some(held) = self.deliveries.remove(&delivery) else {
            return;
        };
        for partition in held.lanes {
            if let Some(lane) = self.lanes.remove(&partition) {
                self.revoked.push(lane.lane);
                self.settle_remaining(&lane);
            }
        }
    }

    /// Take back the lane's count in `remaining_objects`, less the objects
    /// it finished.
    fn settle_remaining(&self, lane: &LaneState) {
        if let Some(m) = &self.parts.metrics {
            let done = u64::from(lane.tracker.close());
            m.remaining_objects_settled(lane.members.saturating_sub(done));
        }
    }

    /// Lanes the reader may still open: `units_held` less the lanes in
    /// progress and the idle deliveries.
    fn room(&self) -> usize {
        let idle = self.deliveries.values().filter(|held| held.idle()).count();
        self.units_held
            .saturating_sub(self.lanes.len().saturating_add(idle))
    }

    /// Open pending parts into the room left, every part of an older
    /// delivery before any part of a newer one. A failing delivery opens
    /// nothing.
    fn open_pending(&mut self) -> Vec<ObjectLane> {
        let mut opened = Vec::new();
        while self.room() > 0 {
            let Some((&delivery, held)) = self
                .deliveries
                .iter_mut()
                .find(|(_, held)| held.failing.is_none() && !held.pending.is_empty())
            else {
                break;
            };
            let cursor = held.pending.front_mut().expect("pending is not empty");
            let part = cursor.next().expect("an exhausted cursor leaves pending");
            if cursor.is_exhausted() {
                held.pending.pop_front();
            }
            opened.push(self.open(delivery, part));
        }
        opened
    }

    /// Receive up to `room` units and hold or fail each. Returns how many
    /// the feed handed over, or `None` when the receive failed retryably.
    fn receive(&mut self, room: usize) -> Result<Option<usize>, SourceError> {
        let deliveries = match self.feed.receive(room) {
            Ok(deliveries) => deliveries,
            Err(e) if e.kind() == FeedErrorKind::Retryable => {
                tracing::warn!(error = %spate_core::error::chain(&e), "receiving from the feed failed; retrying");
                return Ok(None);
            }
            Err(e) => return Err(feed_error("receiving from the feed", &e)),
        };
        let taken = deliveries.len();
        for delivery in deliveries {
            match decode(&delivery.unit.body, &self.scope, self.parts.packing) {
                Decoded::Read(cursors) => self.hold(delivery, cursors),
                // Held with no part, the delivery is acknowledged by the next
                // sweep, which retries a `Retryable` answer.
                Decoded::Acknowledge(reason) => {
                    tracing::debug!(unit = %delivery.unit.id, reason, "acknowledging a unit with nothing to read");
                    self.hold(delivery, Vec::new());
                }
                Decoded::Fail(reason) => {
                    tracing::warn!(unit = %delivery.unit.id, %reason, "failing an unreadable unit");
                    self.fail_unread(delivery.receipt, reason)?;
                }
            }
        }
        Ok(Some(taken))
    }

    /// Hold `delivery` with `cursors` as its pending parts.
    fn hold(&mut self, delivery: Delivery, cursors: Vec<Cursor>) {
        let n = self.next_delivery;
        self.next_delivery = n.checked_add(1).expect("delivery sequence exhausted (u32)");
        self.deliveries.insert(
            n,
            HeldUnit {
                receipt: delivery.receipt,
                unit: delivery.unit.id,
                pending: VecDeque::from(cursors),
                lanes: BTreeSet::new(),
                failing: None,
                overwritten: BTreeMap::new(),
            },
        );
    }

    /// Fail a unit no lane read. `Retryable` keeps the fail for the next
    /// poll.
    fn fail_unread(&mut self, receipt: Receipt, reason: String) -> Result<(), SourceError> {
        if settled(self.feed.fail(receipt, &reason))? == Settled::Later {
            self.unsent_fails.push((receipt, reason));
        }
        Ok(())
    }

    /// Open a lane that reads `part` of the held `delivery` in full.
    fn open(&mut self, delivery: u32, part: Part) -> ObjectLane {
        let n = self.next_lane;
        self.next_lane = n.checked_add(1).expect("lane sequence exhausted (u32)");
        let partition = PartitionId(n);
        let lane = LaneId(n);
        let label: LaneLabel = format!("delivery-{delivery}-lane-{n}").into();
        let parts = &self.parts;
        let tracker = Arc::new(SplitTracker::new());
        let pause = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel(LANE_HANDOFF_CHUNKS);
        let re_enqueues = match &part.origin {
            Origin::Notification { re_enqueues, .. } => *re_enqueues,
            Origin::Lister => 0,
        };
        // A range reads one object; a whole part reads every member.
        let members = if part.range.is_some() {
            1
        } else {
            part.object.len() as u64
        };
        let fetcher = task::spawn_on(
            "s3-fetcher",
            run_fetcher(FetcherParams {
                split: label.clone(),
                store: Arc::clone(&parts.store),
                slice: part.object,
                start_ordinal: 0,
                resume_etag: None,
                chunk_bytes: parts.chunk_bytes,
                range_bytes: parts.range_bytes,
                tx,
                pause: Arc::clone(&pause),
                retry_base: parts.retry_base,
                counters: parts.metrics.as_ref().map(S3SourceMetrics::fetch_counters),
                range: part.range,
                origin: part.origin,
            }),
            &parts.handle,
        );
        if let Some(m) = &parts.metrics {
            m.remaining_objects_added(members);
        }
        let s3_lane = ObjectLane::new(
            lane,
            partition,
            rx,
            fetcher,
            parts.handle.clone(),
            Arc::clone(&parts.clock),
            parts.issuer.clone(),
            parts.packing.compression,
            Arc::clone(&parts.make_framer),
            None,
            Arc::clone(&tracker),
            self.poison_tx.clone(),
            self.waker.clone(),
            parts.metrics.clone(),
            self.scope.bucket.clone(),
        );
        self.lanes.insert(
            partition,
            LaneState {
                delivery,
                lane,
                pause,
                tracker,
                last_committed: None,
                hinted: false,
                re_enqueues,
                members,
            },
        );
        self.deliveries
            .get_mut(&delivery)
            .expect("a part opens only while its delivery is held")
            .lanes
            .insert(partition);
        s3_lane
    }
}

/// Whether a `fail` or `acknowledge` has settled the delivery.
#[derive(Debug, PartialEq, Eq)]
enum Settled {
    /// The feed took the request, or the receipt had already lapsed.
    Yes,
    /// The feed asked for the request again later.
    Later,
}

fn settled(outcome: Result<(), FeedError>) -> Result<Settled, SourceError> {
    match outcome {
        Ok(()) => Ok(Settled::Yes),
        Err(e) if e.kind() == FeedErrorKind::Gone => Ok(Settled::Yes),
        Err(e) if e.kind() == FeedErrorKind::Retryable => {
            tracing::warn!(error = %spate_core::error::chain(&e), "the feed refused a request for now; retrying");
            Ok(Settled::Later)
        }
        Err(e) => Err(feed_error("settling a unit", &e)),
    }
}

fn feed_error(doing: &str, e: &FeedError) -> SourceError {
    SourceError::from_class(e.class(), doing).with_source(e.clone())
}

#[cfg(test)]
mod tests;
