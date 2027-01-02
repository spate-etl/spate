//! The in-flight tracker: the delivered offsets each owned partition has not
//! finished, and how far each partition may commit.
//!
//! A partition's commit point is one past the offset delivered last, or past
//! the offsets with no record the consumer's position has moved over or the
//! partition's log start has passed, or its first unfinished offset where
//! that is lower. An offset is finished when
//! the write that settles it is confirmed: the tombstone of an acknowledged
//! unit's attempt record, or the write that moves it to another topic. An
//! offset delivered more than once under one assignment finishes when every
//! copy has. The tracker is pure and synchronous; the caller holds it under
//! a lock and never keeps that lock across a broker call.
//!
//! Each assignment of a partition carries a generation. A receipt names the
//! generation its delivery was made under, and once the partition is revoked
//! or reassigned the receipt is gone: acknowledging it or confirming its
//! write completes nothing. A held receipt is dropped when the reader next
//! uses it.

use crate::client::offset_to_retire;
use crate::epoch::EpochCache;
use rdkafka::Offset;
use spate_core::feed::Receipt;
use spate_core::hash::FastMap;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A partition of one of the topics the feed reads.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Tp {
    pub(crate) topic: Arc<str>,
    pub(crate) partition: i32,
}

impl Tp {
    pub(crate) fn new(topic: &Arc<str>, partition: i32) -> Tp {
        Tp {
            topic: Arc::clone(topic),
            partition,
        }
    }
}

/// One delivered message: its partition, its offset, and the generation of
/// the assignment it was delivered under.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Position {
    pub(crate) tp: Tp,
    pub(crate) offset: i64,
    pub(crate) generation: u64,
}

/// A commit point: the offset to commit, and the leader epoch of the record
/// before it, or -1 when that is unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Point {
    pub(crate) offset: i64,
    pub(crate) epoch: i32,
}

/// What the tracker keeps for one owned partition.
#[derive(Debug)]
struct Partition {
    generation: u64,
    /// Offsets delivered under this assignment and not yet finished, with
    /// the number of copies of each still unfinished.
    unfinished: BTreeMap<i64, u32>,
    /// One past the offset delivered last under this assignment, or past
    /// the offsets with no record, or below the log start, retired after it.
    next: Option<i64>,
    /// The commit point [`Tracker::take_commits`] last returned.
    taken: Option<i64>,
    /// The committed offset this assignment started reading at, where the
    /// group had one.
    started_at: Option<i64>,
    /// Whether the group's commit could not be read, so where this
    /// assignment starts is not known.
    start_unread: bool,
    /// The first offset delivered under this assignment.
    first: Option<i64>,
    /// Whether [`Tracker::skipped_below`] has answered for this assignment.
    skip_checked: bool,
    /// Whether [`Tracker::first_read_below_start`] has answered for this
    /// assignment.
    first_checked: bool,
    /// The leader epoch of each offset delivered or retired to.
    epochs: EpochCache,
}

impl Partition {
    fn commit_point(&self) -> Option<i64> {
        match self.unfinished.first_key_value() {
            // An unfinished offset above `next` was delivered before the
            // fetch position moved back, and the offsets from `next` up to
            // it are not read again yet.
            Some((first, _)) => Some(self.next.map_or(*first, |n| n.min(*first))),
            None => self.next,
        }
    }

    fn point(&self) -> Option<Point> {
        let offset = self.commit_point()?;
        Some(Point {
            offset,
            epoch: self.epochs.at(offset - 1),
        })
    }
}

/// The delivered and unfinished offsets of every partition the feed owns.
#[derive(Debug, Default)]
pub(crate) struct Tracker {
    /// Raised on every assignment change.
    generation: u64,
    next_receipt: u64,
    partitions: FastMap<Tp, Partition>,
    /// Deliveries the reader holds, by receipt.
    held: FastMap<u64, Position>,
}

impl Tracker {
    /// The count of assignment changes, empty assignments included.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    #[cfg(test)]
    pub(crate) fn new() -> Tracker {
        Tracker::default()
    }

    /// Take ownership of `tps` under a new generation, with nothing delivered
    /// and no committed offset known.
    #[cfg(test)]
    pub(crate) fn assign(&mut self, tps: impl IntoIterator<Item = Tp>) {
        self.assign_from(tps.into_iter().map(|tp| (tp, None, -1)));
    }

    /// Take ownership of each partition under a new generation, with nothing
    /// delivered, each paired with the committed offset its reads start at
    /// and that commit's leader epoch.
    pub(crate) fn assign_from(&mut self, tps: impl IntoIterator<Item = (Tp, Option<i64>, i32)>) {
        self.generation += 1;
        for (tp, started_at, epoch) in tps {
            let mut epochs = EpochCache::default();
            if let Some(start) = started_at {
                epochs.observe(start - 1, epoch);
            }
            self.partitions.insert(
                tp,
                Partition {
                    generation: self.generation,
                    unfinished: BTreeMap::new(),
                    next: None,
                    taken: None,
                    started_at,
                    start_unread: false,
                    first: None,
                    skip_checked: false,
                    first_checked: false,
                    epochs,
                },
            );
        }
    }

    /// Note that the commit `tp`'s assignment starts at could not be read.
    pub(crate) fn start_unread(&mut self, tp: &Tp) {
        if let Some(partition) = self.partitions.get_mut(tp) {
            partition.start_unread = true;
        }
    }

    /// Whether the next read of any owned partition of `topics` can start
    /// past the first record of its log: the group had a commit, or may have
    /// had one, or an offset was read.
    pub(crate) fn past_the_start(&self, topics: &[&Arc<str>]) -> bool {
        self.partitions.iter().any(|(tp, p)| {
            topics.contains(&&tp.topic)
                && (p.started_at.is_some() || p.start_unread || p.next.is_some())
        })
    }

    /// Give up `tps`, and return the commit point of each that has one, for
    /// the commit that must precede the release.
    pub(crate) fn revoke(&mut self, tps: &[Tp]) -> Vec<(Tp, Point)> {
        self.generation += 1;
        tps.iter()
            .filter_map(|tp| {
                let point = self.partitions.remove(tp)?.point()?;
                Some((tp.clone(), point))
            })
            .collect()
    }

    /// Give up every partition with nothing to commit, as after a rebalance
    /// error, which has already released them.
    pub(crate) fn unassign_all(&mut self) {
        self.generation += 1;
        self.partitions.clear();
    }

    /// Whether `tp` is owned.
    #[cfg(test)]
    pub(crate) fn owns(&self, tp: &Tp) -> bool {
        self.partitions.contains_key(tp)
    }

    /// Record `offset` of `tp` as delivered and unfinished, and mint the
    /// receipt the reader holds it by. `None` when `tp` is not owned.
    #[cfg(test)]
    pub(crate) fn deliver(&mut self, tp: &Tp, offset: i64) -> Option<Receipt> {
        self.deliver_at(tp, offset, -1)
    }

    /// [`deliver`](Tracker::deliver) for a record the broker sent with leader
    /// epoch `epoch`, or -1 for none.
    pub(crate) fn deliver_at(&mut self, tp: &Tp, offset: i64, epoch: i32) -> Option<Receipt> {
        let partition = self.partitions.get_mut(tp)?;
        partition.epochs.observe(offset, epoch);
        // A delivery below `next` means the consumer reads forward from that
        // offset again, so `next` follows the last delivery down, and each
        // copy of an offset must finish before the offset does.
        *partition.unfinished.entry(offset).or_insert(0) += 1;
        partition.next = Some(offset + 1);
        partition.first.get_or_insert(offset);
        self.next_receipt += 1;
        let receipt = self.next_receipt;
        self.held.insert(
            receipt,
            Position {
                tp: tp.clone(),
                offset,
                generation: partition.generation,
            },
        );
        Some(Receipt(receipt))
    }

    /// The last receipt minted. Every delivery that holds a receipt at or
    /// below it was delivered before this call.
    pub(crate) fn last_receipt(&self) -> Receipt {
        Receipt(self.next_receipt)
    }

    /// Whether `position` was delivered under its partition's current
    /// assignment.
    pub(crate) fn current(&self, position: &Position) -> bool {
        self.partitions
            .get(&position.tp)
            .is_some_and(|p| p.generation == position.generation)
    }

    /// The position a held receipt names. `None`, dropping the receipt, when
    /// its partition was revoked or reassigned since.
    pub(crate) fn held(&mut self, receipt: Receipt) -> Option<Position> {
        let position = self.held.get(&receipt.0)?;
        if self.current(position) {
            return Some(position.clone());
        }
        self.held.remove(&receipt.0);
        None
    }

    /// Finish the offset a held receipt names. `false`, completing nothing,
    /// when the receipt is not held under its partition's current
    /// assignment.
    pub(crate) fn acknowledge(&mut self, receipt: Receipt) -> bool {
        match self.release(receipt) {
            Some(position) => self.complete(&position),
            None => false,
        }
    }

    /// Take a held delivery from the reader for a write that finishes its
    /// offset once confirmed. The offset stays unfinished until
    /// [`complete`](Tracker::complete). `None` when the receipt is not held
    /// under its partition's current assignment.
    pub(crate) fn release(&mut self, receipt: Receipt) -> Option<Position> {
        let position = self.held.remove(&receipt.0)?;
        self.current(&position).then_some(position)
    }

    /// Finish `position` once the write that moved it is confirmed. `false`,
    /// completing nothing, when its partition was revoked or reassigned since
    /// it was delivered.
    pub(crate) fn complete(&mut self, position: &Position) -> bool {
        match self.partitions.get_mut(&position.tp) {
            Some(p) if p.generation == position.generation => {
                if let Some(copies) = p.unfinished.get_mut(&position.offset) {
                    *copies -= 1;
                    if *copies == 0 {
                        p.unfinished.remove(&position.offset);
                    }
                }
                true
            }
            _ => false,
        }
    }

    /// The offset `tp` may commit: one past the offset delivered or retired
    /// last, or its first unfinished offset where that is lower. `None` before
    /// its first delivery or retired offset.
    #[cfg(test)]
    pub(crate) fn commit_point(&self, tp: &Tp) -> Option<i64> {
        self.partitions.get(tp)?.commit_point()
    }

    /// Raise `tp`'s next offset to the consumer's position `read_to`, past
    /// offsets no delivery names. `epoch` is the leader epoch the position
    /// carries, that of the record or marker before it. Returns the next
    /// offset it replaced and the one it set, or `None` when `tp` is not
    /// owned or nothing lies between them.
    ///
    /// The commit point stays capped at the first unfinished offset, and a
    /// later delivery below the raised offset still takes it back down.
    pub(crate) fn retire_to(
        &mut self,
        tp: &Tp,
        read_to: Offset,
        epoch: i32,
    ) -> Option<(Option<i64>, i64)> {
        let partition = self.partitions.get_mut(tp)?;
        let last = offset_to_retire(read_to, partition.next)?;
        partition.epochs.observe(last, epoch);
        let from = partition.next.replace(last + 1);
        Some((from, last + 1))
    }

    /// The offsets `tp`'s assignment could not read because they are below
    /// its log start `log_start`: from the committed offset its reads started
    /// at up to the first offset it delivered, or up to the log start where
    /// that is lower. Answers once per assignment, at the first call with
    /// the committed offset below the log start. `None` when `tp` is not
    /// owned, the assignment started with no committed offset, or nothing
    /// lies between.
    pub(crate) fn skipped_below(&mut self, tp: &Tp, log_start: i64) -> Option<(i64, i64)> {
        let partition = self.partitions.get_mut(tp)?;
        let started_at = partition.started_at?;
        if partition.skip_checked || started_at >= log_start {
            return None;
        }
        partition.skip_checked = true;
        let end = partition
            .first
            .map_or(log_start, |first| first.min(log_start));
        (end > started_at).then_some((started_at, end))
    }

    /// The committed offset `tp`'s assignment started at and the first offset
    /// it delivered, when that is below the commit: the leader answered the
    /// commit's epoch with a lower offset, or the commit was above the log's
    /// end. Answers once per assignment, at the first call after the first
    /// delivery.
    pub(crate) fn first_read_below_start(&mut self, tp: &Tp) -> Option<(i64, i64)> {
        let partition = self.partitions.get_mut(tp)?;
        if partition.first_checked {
            return None;
        }
        let first = partition.first?;
        partition.first_checked = true;
        let started_at = partition.started_at?;
        (first < started_at).then_some((started_at, first))
    }

    /// Raise `tp`'s next offset to its log start `log_start`, past offsets no
    /// record holds any more. The floor is the next offset, or the committed
    /// offset the assignment started at before anything is delivered, and
    /// the next offset is raised only from a known floor below the log
    /// start. Returns the floor and the offset it set, or `None` when `tp` is
    /// not owned, the floor is unknown or nothing lies between.
    ///
    /// The commit point stays capped at the first unfinished offset. The
    /// epoch of the record before the log start is unknown, so the raised
    /// point commits with none until a delivery or a retire records one.
    pub(crate) fn retire_below(&mut self, tp: &Tp, log_start: i64) -> Option<(i64, i64)> {
        let partition = self.partitions.get_mut(tp)?;
        let floor = partition.next.or(partition.started_at)?;
        let last = offset_to_retire(Offset::Offset(log_start), Some(floor))?;
        partition.epochs.clear();
        partition.next = Some(last + 1);
        Some((floor, last + 1))
    }

    /// The commit point of every owned partition whose point moved since the
    /// last call, for the periodic commit.
    pub(crate) fn take_commits(&mut self) -> Vec<(Tp, Point)> {
        let mut moved = Vec::new();
        for (tp, p) in &mut self.partitions {
            if let Some(point) = p.point()
                && p.taken != Some(point.offset)
            {
                p.taken = Some(point.offset);
                // Nothing reads an offset below the point again under this
                // assignment, except a delivery that also observes its epoch.
                p.epochs.prune_below(point.offset - 1);
                moved.push((tp.clone(), point));
            }
        }
        moved
    }

    /// Mark `points` as not taken, so the next
    /// [`take_commits`](Tracker::take_commits) returns them again. For a
    /// commit that failed. A partition whose point moved since is left as
    /// it is.
    pub(crate) fn untake(&mut self, points: &[(Tp, Point)]) {
        for (tp, point) in points {
            if let Some(p) = self.partitions.get_mut(tp)
                && p.taken == Some(point.offset)
            {
                p.taken = None;
            }
        }
    }

    /// The partitions owned now.
    pub(crate) fn owned(&self) -> impl Iterator<Item = &Tp> {
        self.partitions.keys()
    }

    /// Replace every held copy of `offset` of `tp` with the delivery about
    /// to be made: each held receipt naming it under the current assignment
    /// is removed, and its copy finished. Returns those receipts, so the
    /// caller can drop what it keeps for them.
    ///
    /// A receipt is valid until a redelivery replaces it, and the copy it
    /// held must still finish, or the offset would stay unfinished for the
    /// rest of the assignment. A copy released for a write is not held, and
    /// finishes when its write is confirmed.
    pub(crate) fn replace_copies(&mut self, tp: &Tp, offset: i64) -> Vec<Receipt> {
        let Some(partition) = self.partitions.get_mut(tp) else {
            return Vec::new();
        };
        // Only an offset delivered again has a copy to replace, which is
        // rare, so the scan of `held` stays off the common path.
        if !partition.unfinished.contains_key(&offset) {
            return Vec::new();
        }
        let generation = partition.generation;
        let replaced: Vec<u64> = self
            .held
            .iter()
            .filter(|(_, p)| p.tp == *tp && p.offset == offset && p.generation == generation)
            .map(|(&receipt, _)| receipt)
            .collect();
        for receipt in &replaced {
            if let Some(position) = self.held.remove(receipt) {
                self.complete(&position);
            }
        }
        replaced.into_iter().map(Receipt).collect()
    }
}

/// Each point's offset, for a test that compares offsets alone.
#[cfg(test)]
pub(crate) fn offsets(points: Vec<(Tp, Point)>) -> Vec<(Tp, i64)> {
    points.into_iter().map(|(tp, p)| (tp, p.offset)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tp(partition: i32) -> Tp {
        Tp::new(&Arc::from("work"), partition)
    }

    /// Pins the commit point of deliveries in offset order: the first
    /// unfinished offset while one is unfinished, one past the last delivered
    /// once none is, and nothing before the first delivery.
    #[test]
    fn a_partition_commits_up_to_its_first_unfinished_offset() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        assert_eq!(t.commit_point(&tp(0)), None);
        let r5 = t.deliver(&tp(0), 5).unwrap();
        let r6 = t.deliver(&tp(0), 6).unwrap();
        let r9 = t.deliver(&tp(0), 9).unwrap();
        assert_eq!(t.commit_point(&tp(0)), Some(5));
        assert!(t.acknowledge(r6));
        assert_eq!(t.commit_point(&tp(0)), Some(5), "6 done, 5 is not");
        assert!(t.acknowledge(r5));
        assert_eq!(t.commit_point(&tp(0)), Some(9));
        let moving = t.release(r9).unwrap();
        assert_eq!(t.commit_point(&tp(0)), Some(9), "9 waits for its write");
        assert!(t.complete(&moving));
        assert_eq!(t.commit_point(&tp(0)), Some(10));
        assert_eq!(offsets(t.take_commits()), vec![(tp(0), 10)]);
        assert_eq!(
            offsets(t.take_commits()),
            vec![],
            "unchanged since the last take"
        );
    }

    /// Pins that a position past the last delivery moves the commit point,
    /// and that the moved point is taken once.
    #[test]
    fn a_position_past_the_last_delivery_moves_the_commit_point() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let unit = t.deliver(&tp(0), 5).unwrap();
        assert!(t.acknowledge(unit));
        assert_eq!(
            t.retire_to(&tp(0), Offset::Offset(8), -1),
            Some((Some(6), 8))
        );
        assert_eq!(offsets(t.take_commits()), vec![(tp(0), 8)]);
        assert_eq!(
            offsets(t.take_commits()),
            vec![],
            "unchanged since the last take"
        );
    }

    /// Pins that a position does not pass an unfinished offset: the point
    /// waits at it and moves to the position once it finishes.
    #[test]
    fn a_position_stops_at_the_first_unfinished_offset() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let unit = t.deliver(&tp(0), 5).unwrap();
        t.retire_to(&tp(0), Offset::Offset(9), -1);
        assert_eq!(t.commit_point(&tp(0)), Some(5));
        assert!(t.acknowledge(unit));
        assert_eq!(t.commit_point(&tp(0)), Some(9));
    }

    /// Pins that a partition with no delivery commits its position, and that
    /// a failed commit of it is taken again.
    #[test]
    fn a_partition_with_no_delivery_commits_its_position() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        t.retire_to(&tp(0), Offset::Offset(3), -1);
        assert_eq!(t.commit_point(&tp(0)), Some(3));
        let taken = t.take_commits();
        assert_eq!(offsets(taken.clone()), vec![(tp(0), 3)]);
        t.untake(&taken);
        assert_eq!(t.take_commits(), taken);
    }

    /// Pins what a position must be to move anything: above the next offset,
    /// or above zero with none, and that the largest offset does not wrap.
    #[test]
    fn a_retired_position_rejects_what_is_not_above_next() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        assert_eq!(t.retire_to(&tp(0), Offset::Offset(0), -1), None);
        assert_eq!(t.commit_point(&tp(0)), None);
        assert_eq!(t.retire_to(&tp(0), Offset::Offset(1), -1), Some((None, 1)));
        assert_eq!(t.commit_point(&tp(0)), Some(1));
        let unit = t.deliver(&tp(0), 9).unwrap();
        assert!(t.acknowledge(unit));
        for position in [9, 10, -5] {
            assert_eq!(t.retire_to(&tp(0), Offset::Offset(position), -1), None);
        }
        assert_eq!(t.commit_point(&tp(0)), Some(10));
        assert!(t.retire_to(&tp(0), Offset::Offset(11), -1).is_some());
        assert_eq!(t.commit_point(&tp(0)), Some(11));
        assert!(t.retire_to(&tp(0), Offset::Offset(i64::MAX), -1).is_some());
        assert_eq!(t.commit_point(&tp(0)), Some(i64::MAX));
    }

    /// `tp(0)` assigned from the committed offset `at`.
    fn assigned_at(at: Option<i64>) -> Tracker {
        let mut t = Tracker::new();
        t.assign_from([(tp(0), at, -1)]);
        t
    }

    /// Pins the range an assignment that started below the log start could
    /// not read: up to the log start with nothing delivered, up to the first
    /// delivery when a record above the log start was delivered first, and
    /// nothing when the first delivery is the committed offset itself.
    #[test]
    fn an_assignment_below_the_log_start_skips_up_to_its_first_read() {
        assert_eq!(assigned_at(Some(0)).skipped_below(&tp(0), 5), Some((0, 5)));

        let mut t = assigned_at(Some(0));
        t.deliver(&tp(0), 5).unwrap();
        assert_eq!(t.skipped_below(&tp(0), 5), Some((0, 5)));

        let mut t = assigned_at(Some(0));
        t.deliver(&tp(0), 0).unwrap();
        assert_eq!(t.skipped_below(&tp(0), 3), None);
        t.deliver(&tp(0), 1).unwrap();
        assert_eq!(
            t.skipped_below(&tp(0), 3),
            None,
            "answered once for the assignment"
        );
    }

    /// Pins when an assignment reports nothing: at or above the log start,
    /// with no committed offset, a second time, and for a partition it does
    /// not own. A new assignment answers again.
    #[test]
    fn a_skipped_range_is_reported_once_per_assignment() {
        assert_eq!(assigned_at(Some(4)).skipped_below(&tp(0), 4), None);
        assert_eq!(assigned_at(Some(9)).skipped_below(&tp(0), 5), None);
        assert_eq!(assigned_at(None).skipped_below(&tp(0), 5), None);

        let mut t = assigned_at(Some(0));
        assert_eq!(t.skipped_below(&tp(0), 5), Some((0, 5)));
        assert_eq!(t.skipped_below(&tp(0), 7), None);
        t.revoke(&[tp(0)]);
        assert_eq!(t.skipped_below(&tp(0), 7), None, "no longer owned");
        t.assign_from([(tp(0), Some(0), -1)]);
        assert_eq!(t.skipped_below(&tp(0), 7), Some((0, 7)));
    }

    /// Pins the raise to the log start: from the committed offset before any
    /// delivery, never from one above the log start, from an unknown one only
    /// after a delivery, never past a held offset's cap, and not for a
    /// partition it does not own.
    #[test]
    fn the_log_start_raises_next_only_from_a_known_floor_below_it() {
        let mut t = assigned_at(Some(0));
        assert_eq!(t.retire_below(&tp(0), 5), Some((0, 5)));
        assert_eq!(t.commit_point(&tp(0)), Some(5));
        assert_eq!(t.retire_below(&tp(0), 5), None, "already at the log start");

        let mut t = assigned_at(Some(9));
        assert_eq!(
            t.retire_below(&tp(0), 5),
            None,
            "a commit above the log start"
        );
        assert_eq!(t.commit_point(&tp(0)), None);

        let mut t = assigned_at(None);
        assert_eq!(t.retire_below(&tp(0), 5), None, "no committed offset");
        assert_eq!(t.commit_point(&tp(0)), None);
        t.deliver(&tp(0), 0).unwrap();
        assert_eq!(
            t.retire_below(&tp(0), 5),
            Some((1, 5)),
            "a read gives the floor"
        );

        let mut t = assigned_at(Some(0));
        t.deliver(&tp(0), 0).unwrap();
        assert_eq!(t.retire_below(&tp(0), 3), Some((1, 3)));
        assert_eq!(t.commit_point(&tp(0)), Some(0), "the held offset caps it");

        let mut t = assigned_at(Some(0));
        t.revoke(&[tp(0)]);
        assert_eq!(t.retire_below(&tp(0), 5), None);
    }

    /// Pins that a position no served op has set moves nothing, and that a
    /// partition the feed does not own stays unowned.
    #[test]
    fn a_logical_position_changes_nothing() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        for logical in [
            Offset::Invalid,
            Offset::Stored,
            Offset::End,
            Offset::Beginning,
            Offset::OffsetTail(1),
        ] {
            assert_eq!(t.retire_to(&tp(0), logical, -1), None, "{logical:?}");
        }
        assert_eq!(t.commit_point(&tp(0)), None);
        assert_eq!(t.retire_to(&tp(1), Offset::Offset(4), -1), None);
        assert!(!t.owns(&tp(1)));
    }

    /// Pins that a delivery below a retired position takes the commit point
    /// back, as a delivery below finished offsets does.
    #[test]
    fn a_delivery_below_a_retired_position_takes_the_point_back() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        t.retire_to(&tp(0), Offset::Offset(8), -1);
        let unit = t.deliver(&tp(0), 5).unwrap();
        assert_eq!(t.commit_point(&tp(0)), Some(5));
        assert!(t.acknowledge(unit));
        assert_eq!(t.commit_point(&tp(0)), Some(6));
    }

    /// Pins that a revocation's commit point covers what the partition
    /// retired.
    #[test]
    fn a_revocation_commits_past_what_it_retired() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        t.retire_to(&tp(0), Offset::Offset(4), -1);
        assert_eq!(offsets(t.revoke(&[tp(0)])), vec![(tp(0), 4)]);
    }

    /// Pins that a retired position does not outlive its assignment.
    #[test]
    fn a_reassignment_forgets_a_retired_position() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        t.retire_to(&tp(0), Offset::Offset(4), -1);
        t.assign([tp(0)]);
        assert_eq!(t.commit_point(&tp(0)), None);
    }

    /// Pins that an offset released for a write holds a position above it
    /// until the write is confirmed.
    #[test]
    fn a_released_offset_holds_a_retired_position() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let unit = t.deliver(&tp(0), 5).unwrap();
        let moving = t.release(unit).unwrap();
        t.retire_to(&tp(0), Offset::Offset(8), -1);
        assert_eq!(t.commit_point(&tp(0)), Some(5));
        assert!(t.complete(&moving));
        assert_eq!(t.commit_point(&tp(0)), Some(8));
    }

    /// Pins that a receipt from before a reassignment is gone, and that
    /// acknowledging it or confirming its write leaves the redelivered
    /// offset unfinished.
    #[test]
    fn a_receipt_from_an_earlier_assignment_completes_nothing() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let old = t.deliver(&tp(0), 5).unwrap();
        let old_write = t.deliver(&tp(0), 6).unwrap();
        let moving = t.release(old_write).unwrap();
        assert_eq!(offsets(t.revoke(&[tp(0)])), vec![(tp(0), 5)]);
        assert!(!t.owns(&tp(0)));

        t.assign([tp(0)]);
        let again = t.deliver(&tp(0), 5).unwrap();
        let _ = t.deliver(&tp(0), 6).unwrap();
        assert_ne!(again, old);
        assert!(!t.acknowledge(old));
        assert!(!t.complete(&moving));
        assert_eq!(t.commit_point(&tp(0)), Some(5));
        assert!(t.held(old).is_none());
        assert!(t.held(again).is_some());
    }

    /// Pins that a rebalance error gives up every partition with nothing to
    /// commit, and that a partition not owned takes no delivery.
    #[test]
    fn a_rebalance_error_gives_up_every_partition() {
        let mut t = Tracker::new();
        t.assign([tp(0), tp(1)]);
        let r = t.deliver(&tp(1), 3).unwrap();
        t.unassign_all();
        assert!(!t.owns(&tp(0)) && !t.owns(&tp(1)));
        assert!(t.deliver(&tp(0), 0).is_none());
        assert!(!t.acknowledge(r));
        assert_eq!(offsets(t.take_commits()), vec![]);
    }

    /// Pins that a delivery below offsets already finished moves the commit
    /// point back to one past it. The offsets read again may carry messages
    /// not yet read, so the point must not stay at the old high mark.
    #[test]
    fn a_delivery_below_finished_offsets_moves_the_commit_point_back() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        for offset in 0..10 {
            let r = t.deliver(&tp(0), offset).unwrap();
            assert!(t.acknowledge(r));
        }
        assert_eq!(offsets(t.take_commits()), vec![(tp(0), 10)]);
        let again = t.deliver(&tp(0), 5).unwrap();
        assert_eq!(t.commit_point(&tp(0)), Some(5));
        assert!(t.acknowledge(again));
        assert_eq!(t.commit_point(&tp(0)), Some(6));
        assert_eq!(offsets(t.take_commits()), vec![(tp(0), 6)]);
    }

    /// Pins that an offset delivered twice under one assignment finishes
    /// only once both copies have finished, whether the earlier copy is
    /// still held or already released for a write.
    #[test]
    fn an_offset_delivered_twice_finishes_with_its_last_copy() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let first = t.deliver(&tp(0), 5).unwrap();
        let second = t.deliver(&tp(0), 5).unwrap();
        assert_ne!(first, second);
        assert!(t.acknowledge(first));
        assert_eq!(t.commit_point(&tp(0)), Some(5), "the second copy is held");
        assert!(t.acknowledge(second));
        assert_eq!(t.commit_point(&tp(0)), Some(6));

        let earlier = t.deliver(&tp(0), 6).unwrap();
        let moving = t.release(earlier).unwrap();
        let later = t.deliver(&tp(0), 6).unwrap();
        assert!(t.complete(&moving));
        assert_eq!(t.commit_point(&tp(0)), Some(6), "the later copy is held");
        assert!(t.acknowledge(later));
        assert_eq!(t.commit_point(&tp(0)), Some(7));
    }

    /// Pins that revoking one partition leaves another partition's receipts
    /// valid.
    #[test]
    fn revoking_one_partition_keeps_the_others_receipts() {
        let mut t = Tracker::new();
        t.assign([tp(0), tp(1)]);
        let _r0 = t.deliver(&tp(0), 3).unwrap();
        let r1 = t.deliver(&tp(1), 7).unwrap();
        assert_eq!(offsets(t.revoke(&[tp(0)])), vec![(tp(0), 3)]);
        assert!(t.held(r1).is_some());
        assert!(t.acknowledge(r1));
        assert_eq!(t.commit_point(&tp(1)), Some(8));
    }

    /// Pins that an offset held above a delivery that moved back does not
    /// lift the commit point past the offsets read again.
    #[test]
    fn an_offset_held_above_a_reset_keeps_the_point_at_the_reset() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let _held = t.deliver(&tp(0), 10).unwrap();
        let again = t.deliver(&tp(0), 5).unwrap();
        assert!(t.acknowledge(again));
        assert_eq!(t.commit_point(&tp(0)), Some(6));
    }

    /// Pins that a redelivery replaces a held copy of the same offset: the
    /// old receipt is gone, its copy finished, and the offset finishes with
    /// the new copy. A copy released for a write is left to its write.
    #[test]
    fn a_redelivery_replaces_the_held_copy_and_finishes_it() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let old = t.deliver(&tp(0), 5).unwrap();
        assert_eq!(t.replace_copies(&tp(0), 5), vec![old]);
        let new = t.deliver(&tp(0), 5).unwrap();
        assert!(t.held(old).is_none(), "the replaced receipt is gone");
        assert_eq!(t.commit_point(&tp(0)), Some(5));
        assert!(t.acknowledge(new));
        assert_eq!(t.commit_point(&tp(0)), Some(6), "no copy of 5 is left");

        let writing = t.deliver(&tp(0), 6).unwrap();
        let moving = t.release(writing).unwrap();
        assert_eq!(t.replace_copies(&tp(0), 6), vec![]);
        let again = t.deliver(&tp(0), 6).unwrap();
        assert!(t.acknowledge(again));
        assert_eq!(t.commit_point(&tp(0)), Some(6), "the write's copy is open");
        assert!(t.complete(&moving));
        assert_eq!(t.commit_point(&tp(0)), Some(7));

        assert_eq!(t.replace_copies(&tp(1), 0), vec![], "not owned");
    }

    /// Pins that a point marked untaken is returned by the next take, and
    /// that a point which moved since is returned at its new value.
    #[test]
    fn an_untaken_point_is_taken_again() {
        let mut t = Tracker::new();
        t.assign([tp(0), tp(1)]);
        let r0 = t.deliver(&tp(0), 3).unwrap();
        let r1 = t.deliver(&tp(1), 8).unwrap();
        assert!(t.acknowledge(r0));
        assert!(t.acknowledge(r1));
        let mut taken = t.take_commits();
        taken.sort();
        assert_eq!(offsets(taken.clone()), vec![(tp(0), 4), (tp(1), 9)]);
        t.untake(&taken);
        let r1 = t.deliver(&tp(1), 9).unwrap();
        assert!(t.acknowledge(r1));
        let mut again = t.take_commits();
        again.sort();
        assert_eq!(offsets(again), vec![(tp(0), 4), (tp(1), 10)]);
        t.untake(&[(
            tp(1),
            Point {
                offset: 9,
                epoch: -1,
            },
        )]);
        assert_eq!(
            offsets(t.take_commits()),
            vec![],
            "10 was taken after 9 failed"
        );
    }

    fn points(t: &mut Tracker) -> Vec<(i64, i32)> {
        t.take_commits()
            .into_iter()
            .map(|(_, p)| (p.offset, p.epoch))
            .collect()
    }

    /// A point carries the epoch of the record before it, and a point capped
    /// at the first unfinished offset the epoch of the record before that.
    #[test]
    fn a_point_carries_the_epoch_of_the_record_before_it() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let r5 = t.deliver_at(&tp(0), 5, 1).unwrap();
        let r6 = t.deliver_at(&tp(0), 6, 2).unwrap();
        let r7 = t.deliver_at(&tp(0), 7, 2).unwrap();
        assert!(t.acknowledge(r5));
        assert_eq!(
            points(&mut t),
            [(6, 1)],
            "capped at 6, after the record at epoch 1"
        );
        assert!(t.acknowledge(r6));
        assert!(t.acknowledge(r7));
        assert_eq!(points(&mut t), [(8, 2)]);
    }

    /// Records the broker sent with no epoch leave the commit's epoch in
    /// force, so a member that reads them commits the epoch it started with.
    #[test]
    fn a_seeded_epoch_holds_until_a_record_carries_one() {
        let mut t = Tracker::new();
        t.assign_from([(tp(0), Some(10), 4)]);
        let r = t.deliver_at(&tp(0), 10, -1).unwrap();
        assert!(t.acknowledge(r));
        assert_eq!(points(&mut t), [(11, 4)]);
        let revoked: Vec<i32> = t
            .revoke(&[tp(0)])
            .into_iter()
            .map(|(_, p)| p.epoch)
            .collect();
        assert_eq!(revoked, [4]);
    }

    /// A point held at an unfinished delivery takes the epoch before it, at
    /// the start the assignment seeded and after a take, so the revocation
    /// commits it again with that epoch.
    #[test]
    fn a_point_held_at_an_unfinished_delivery_keeps_its_epoch() {
        let mut t = Tracker::new();
        t.assign_from([(tp(0), Some(10), 4)]);
        let _held = t.deliver_at(&tp(0), 10, 5).unwrap();
        assert_eq!(points(&mut t), [(10, 4)]);

        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let r = t.deliver_at(&tp(0), 5, 1).unwrap();
        assert!(t.acknowledge(r));
        let _held = t.deliver_at(&tp(0), 6, 2).unwrap();
        assert_eq!(points(&mut t), [(6, 1)]);
        let revoked: Vec<(i64, i32)> = t
            .revoke(&[tp(0)])
            .into_iter()
            .map(|(_, p)| (p.offset, p.epoch))
            .collect();
        assert_eq!(revoked, [(6, 1)]);
    }

    /// A retire takes the epoch the position carries, that of the record or
    /// marker before it.
    #[test]
    fn a_retire_takes_the_positions_epoch() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let r = t.deliver_at(&tp(0), 5, 1).unwrap();
        assert!(t.acknowledge(r));
        t.retire_to(&tp(0), Offset::Offset(9), 3);
        assert_eq!(points(&mut t), [(9, 3)]);
    }

    /// A point raised to the log start carries no epoch: the record before
    /// the log start is gone, and the epoch the assignment started with
    /// belongs to a lower offset.
    #[test]
    fn a_point_raised_to_the_log_start_carries_no_epoch() {
        let mut t = Tracker::new();
        t.assign_from([(tp(0), Some(10), 4)]);
        assert_eq!(t.retire_below(&tp(0), 30), Some((10, 30)));
        assert_eq!(points(&mut t), [(30, -1)]);
    }

    /// A take forgets the epochs below its point, and a delivery below the
    /// point still records its own.
    #[test]
    fn a_take_keeps_the_epochs_a_later_point_reads() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        for (offset, epoch) in [(5, 1), (6, 2), (7, 3)] {
            let r = t.deliver_at(&tp(0), offset, epoch).unwrap();
            assert!(t.acknowledge(r));
        }
        assert_eq!(points(&mut t), [(8, 3)]);
        let r = t.deliver_at(&tp(0), 6, 5).unwrap();
        assert!(t.acknowledge(r));
        assert_eq!(points(&mut t), [(7, 5)]);
    }

    /// The first delivery below the committed start is reported once per
    /// assignment, and a first delivery at or above it is not.
    #[test]
    fn a_first_delivery_below_the_commit_is_reported_once() {
        let mut t = Tracker::new();
        t.assign_from([(tp(0), Some(10), 4)]);
        assert_eq!(
            t.first_read_below_start(&tp(0)),
            None,
            "nothing delivered yet"
        );
        t.deliver_at(&tp(0), 3, 4).unwrap();
        assert_eq!(t.first_read_below_start(&tp(0)), Some((10, 3)));
        assert_eq!(t.first_read_below_start(&tp(0)), None);

        t.assign_from([(tp(0), Some(10), 4)]);
        t.deliver_at(&tp(0), 10, 4).unwrap();
        assert_eq!(t.first_read_below_start(&tp(0)), None);

        t.assign([tp(0)]);
        t.deliver_at(&tp(0), 3, 4).unwrap();
        assert_eq!(
            t.first_read_below_start(&tp(0)),
            None,
            "no commit to compare with"
        );
    }

    /// Pins that a held receipt from an earlier assignment leaves the
    /// tracker when the reader next uses it.
    #[test]
    fn a_stale_receipt_is_dropped_when_next_used() {
        let mut t = Tracker::new();
        t.assign([tp(0)]);
        let old = t.deliver(&tp(0), 5).unwrap();
        t.revoke(&[tp(0)]);
        t.assign([tp(0)]);
        assert!(t.held.contains_key(&old.0));
        assert!(t.held(old).is_none());
        assert!(!t.held.contains_key(&old.0));
    }

    /// Pins when a topic counts as read: with a commit to start at, with one
    /// that could not be read, after a delivery and after a retired marker. A
    /// fresh partition, and one of another topic, do not count.
    #[test]
    fn a_topic_is_past_its_start_once_it_has_a_commit_or_a_read() {
        let topic = Arc::clone(&tp(0).topic);
        let other: Arc<str> = Arc::from("other");
        type Change = fn(&mut Tracker);
        let cases: [(Option<i64>, Change, bool); 5] = [
            (None, |_| {}, false),
            (Some(0), |_| {}, true),
            (None, |t| t.start_unread(&tp(0)), true),
            (None, |t| assert!(t.deliver(&tp(0), 0).is_some()), true),
            (
                None,
                |t| assert!(t.retire_to(&tp(0), Offset::Offset(1), -1).is_some()),
                true,
            ),
        ];
        for (i, (start, change, past)) in cases.into_iter().enumerate() {
            let mut t = Tracker::new();
            t.assign_from([(tp(0), start, -1)]);
            change(&mut t);
            assert_eq!(t.past_the_start(&[&topic]), past, "case {i}");
            assert!(!t.past_the_start(&[&other]), "case {i}");
            assert!(!t.past_the_start(&[]), "case {i}");
        }
    }
}

#[cfg(test)]
mod proptests {
    //! The tracker against an oracle that keeps, per partition, the copies
    //! of each delivered offset not yet finished and the offset the reader
    //! reads next, and never calls the tracker to decide anything.

    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    /// Partitions over two topics, by index.
    const PARTITIONS: usize = 3;

    fn tp_of(index: usize) -> Tp {
        let (topic, partition) = [("work", 0), ("work", 1), ("retry", 0)][index];
        Tp::new(&Arc::from(topic), partition)
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// Deliver offset `last + gap` of partition `p`, floored at 0. A gap
        /// below 1 delivers an offset again, as after a truncation.
        Deliver { p: usize, gap: i64 },
        /// Deliver offset `last + 1 - back` of partition `p`, floored at 0:
        /// the fetch position moving back past offsets that may still be
        /// held.
        Rewind { p: usize, back: i64 },
        /// Acknowledge the `pick`-th receipt ever minted.
        Ack { pick: usize },
        /// Acknowledge the receipt minted last, which after a rewind
        /// finishes an offset below others still held.
        AckLast,
        /// Renew the `pick`-th receipt ever minted.
        Renew { pick: usize },
        /// Release the `pick`-th receipt ever minted for a write.
        Fail { pick: usize },
        /// Confirm the `pick`-th write started.
        Confirm { pick: usize },
        /// Revoke every owned partition.
        Revoke,
        /// A rebalance error: give up every partition, committing nothing.
        Unassign,
        /// Assign the partitions in `mask` that are not owned.
        Assign { mask: u8 },
        /// Take the periodic commits.
        Take,
        /// The position moves `gap` offsets past partition `p`'s next offset,
        /// over offsets with no record.
        Marker { p: usize, gap: i64 },
        /// A position read `back` offsets below partition `p`'s next offset.
        Stale { p: usize, back: i64 },
        /// Partition `p`'s log start read `ahead` offsets past where its
        /// reader reads next, reported and retired.
        LogStart { p: usize, ahead: i64 },
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                4 => (0..PARTITIONS, -1..3i64).prop_map(|(p, gap)| Op::Deliver { p, gap }),
                2 => (0..PARTITIONS, 2..8i64).prop_map(|(p, back)| Op::Rewind { p, back }),
                3 => any::<usize>().prop_map(|pick| Op::Ack { pick }),
                2 => Just(Op::AckLast),
                1 => any::<usize>().prop_map(|pick| Op::Renew { pick }),
                2 => any::<usize>().prop_map(|pick| Op::Fail { pick }),
                2 => any::<usize>().prop_map(|pick| Op::Confirm { pick }),
                1 => Just(Op::Revoke),
                1 => Just(Op::Unassign),
                2 => (1..8u8).prop_map(|mask| Op::Assign { mask }),
                2 => Just(Op::Take),
                2 => (0..PARTITIONS, 1..4i64).prop_map(|(p, gap)| Op::Marker { p, gap }),
                1 => (0..PARTITIONS, 0..4i64).prop_map(|(p, back)| Op::Stale { p, back }),
                2 => (0..PARTITIONS, 0..4i64).prop_map(|(p, ahead)| Op::LogStart { p, ahead }),
            ],
            0..300,
        )
    }

    /// The oracle's view of one owned partition.
    #[derive(Default)]
    struct Owned {
        generation: u64,
        /// Unfinished copies, by offset.
        unfinished: BTreeMap<i64, u32>,
        /// The offset delivered last, if any.
        last: Option<i64>,
        /// Whether a position has moved past the last delivery.
        moved: bool,
        taken: Option<i64>,
        /// The committed offset the assignment started at, if any.
        started_at: Option<i64>,
        /// The first offset delivered under the assignment.
        first: Option<i64>,
        /// Whether a log start has been checked for a skipped range.
        skip_checked: bool,
    }

    impl Owned {
        /// The highest offset at or below `cursor`, where the reader reads
        /// next, with no unfinished copy below it. `None` before the first
        /// delivery or moved position under this assignment.
        fn point(&self, cursor: i64) -> Option<i64> {
            if self.last.is_none() && !self.moved {
                return None;
            }
            (0..=cursor)
                .rev()
                .find(|c| self.unfinished.range(..*c).next().is_none())
        }

        fn finish(&mut self, offset: i64) {
            let copies = self
                .unfinished
                .get_mut(&offset)
                .expect("an unfinished copy");
            *copies -= 1;
            if *copies == 0 {
                self.unfinished.remove(&offset);
            }
        }
    }

    #[derive(Default)]
    struct Oracle {
        generation: u64,
        owned: BTreeMap<usize, Owned>,
        /// The group's committed offset per partition, where the next
        /// assignment starts reading.
        committed: BTreeMap<usize, i64>,
        /// Where the next delivery of each owned partition may start.
        cursor: BTreeMap<usize, i64>,
        /// Every receipt minted: its partition, offset and generation, and
        /// whether the reader still holds it.
        receipts: Vec<(Receipt, usize, i64, u64, bool)>,
        /// Writes started and not yet confirmed.
        writes: Vec<(Position, usize)>,
    }

    impl Oracle {
        /// The commit point of partition `p`, if it is owned.
        fn point(&self, p: usize) -> Option<i64> {
            self.owned.get(&p)?.point(self.cursor[&p])
        }

        /// Whether receipt `i` names a delivery the reader holds under its
        /// partition's current assignment.
        fn valid(&self, i: usize) -> bool {
            let (_, p, _, generation, held) = self.receipts[i];
            held && self
                .owned
                .get(&p)
                .is_some_and(|o| o.generation == generation)
        }
    }

    proptest! {
        // A commit point that ignores a delivery below a held offset fails
        // here within 40 cases on average, so 512 cases pass it with odds of
        // about 2 in a million.
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn the_commit_point_never_passes_an_unfinished_offset(ops in ops()) {
            let mut t = Tracker::new();
            let mut o = Oracle::default();

            for op in ops {
                match op {
                    Op::Deliver { .. } | Op::Rewind { .. } => {
                        let (p, step) = match op {
                            Op::Deliver { p, gap } => (p, gap - 1),
                            Op::Rewind { p, back } => (p, -back),
                            _ => unreachable!(),
                        };
                        let offset = (o.cursor.get(&p).copied().unwrap_or(0) + step).max(0);
                        let got = t.deliver(&tp_of(p), offset);
                        match o.owned.get_mut(&p) {
                            Some(owned) => {
                                o.cursor.insert(p, offset + 1);
                                *owned.unfinished.entry(offset).or_insert(0) += 1;
                                owned.last = Some(offset);
                                owned.first.get_or_insert(offset);
                                let receipt = got.expect("an owned partition takes a delivery");
                                prop_assert!(
                                    o.receipts.iter().all(|r| r.0 != receipt),
                                    "receipt {receipt} minted twice"
                                );
                                o.receipts.push((receipt, p, offset, owned.generation, true));
                            }
                            None => prop_assert!(got.is_none(), "delivered to an unowned partition"),
                        }
                    }
                    Op::Ack { .. } | Op::AckLast | Op::Renew { .. } | Op::Fail { .. } if o.receipts.is_empty() => {}
                    Op::Ack { .. } | Op::AckLast => {
                        let i = match op {
                            Op::Ack { pick } => pick % o.receipts.len(),
                            _ => o.receipts.len() - 1,
                        };
                        let expected = o.valid(i);
                        prop_assert_eq!(t.acknowledge(o.receipts[i].0), expected);
                        if expected {
                            let (_, p, offset, _, _) = o.receipts[i];
                            o.owned.get_mut(&p).unwrap().finish(offset);
                        }
                        o.receipts[i].4 = false;
                    }
                    Op::Renew { pick } => {
                        let i = pick % o.receipts.len();
                        let expected = o.valid(i);
                        prop_assert_eq!(t.held(o.receipts[i].0).is_some(), expected);
                        if !expected {
                            o.receipts[i].4 = false;
                        }
                    }
                    Op::Fail { pick } => {
                        let i = pick % o.receipts.len();
                        let expected = o.valid(i);
                        let got = t.release(o.receipts[i].0);
                        prop_assert_eq!(got.is_some(), expected);
                        if let Some(position) = got {
                            let (_, p, offset, generation, _) = o.receipts[i];
                            prop_assert_eq!(&position.tp, &tp_of(p));
                            prop_assert_eq!(position.offset, offset);
                            prop_assert_eq!(position.generation, generation);
                            o.writes.push((position, p));
                        }
                        o.receipts[i].4 = false;
                    }
                    Op::Confirm { pick } => {
                        if o.writes.is_empty() {
                            continue;
                        }
                        let (position, p) = o.writes.swap_remove(pick % o.writes.len());
                        let expected = o
                            .owned
                            .get(&p)
                            .is_some_and(|owned| owned.generation == position.generation);
                        prop_assert_eq!(t.complete(&position), expected);
                        if expected {
                            o.owned.get_mut(&p).unwrap().finish(position.offset);
                        }
                    }
                    Op::Marker { p, gap } => {
                        let Some(owned) = o.owned.get_mut(&p) else {
                            prop_assert!(t.retire_to(&tp_of(p), Offset::Offset(gap), -1).is_none());
                            continue;
                        };
                        let read_to = o.cursor[&p] + gap;
                        prop_assert!(t.retire_to(&tp_of(p), Offset::Offset(read_to), -1).is_some());
                        owned.moved = true;
                        o.cursor.insert(p, read_to);
                    }
                    Op::Stale { p, back } => {
                        let Some(owned) = o.owned.get(&p) else {
                            continue;
                        };
                        // Only what the tracker has seen sets its next offset.
                        if owned.last.is_none() && !owned.moved {
                            continue;
                        }
                        let read_to = o.cursor[&p] - back;
                        prop_assert_eq!(t.retire_to(&tp_of(p), Offset::Offset(read_to), -1), None);
                    }
                    Op::LogStart { p, ahead } => {
                        let Some(owned) = o.owned.get_mut(&p) else {
                            prop_assert_eq!(t.skipped_below(&tp_of(p), ahead), None);
                            prop_assert_eq!(t.retire_below(&tp_of(p), ahead), None);
                            continue;
                        };
                        let log_start = o.cursor[&p] + ahead;
                        let skipped = match owned.started_at {
                            Some(at) if !owned.skip_checked && at < log_start => {
                                owned.skip_checked = true;
                                let end = owned.first.map_or(log_start, |f| f.min(log_start));
                                (end > at).then_some((at, end))
                            }
                            _ => None,
                        };
                        prop_assert_eq!(t.skipped_below(&tp_of(p), log_start), skipped);
                        // The tracker's floor is where the reader reads next,
                        // once anything has set it or a commit started it.
                        let known = owned.last.is_some() || owned.moved || owned.started_at.is_some();
                        let floor = o.cursor[&p];
                        let raised = (known && log_start > floor).then_some((floor, log_start));
                        prop_assert_eq!(t.retire_below(&tp_of(p), log_start), raised);
                        if raised.is_some() {
                            owned.moved = true;
                            o.cursor.insert(p, log_start);
                        }
                    }
                    Op::Revoke => {
                        let tps: Vec<Tp> = o.owned.keys().map(|p| tp_of(*p)).collect();
                        let mut got = offsets(t.revoke(&tps));
                        got.sort();
                        let mut expected = Vec::new();
                        for p in o.owned.keys().copied().collect::<Vec<_>>() {
                            if let Some(point) = o.point(p) {
                                expected.push((tp_of(p), point));
                                o.committed.insert(p, point);
                            }
                        }
                        o.owned.clear();
                        expected.sort();
                        prop_assert_eq!(got, expected);
                        o.generation += 1;
                    }
                    Op::Unassign => {
                        t.unassign_all();
                        o.owned.clear();
                        o.generation += 1;
                    }
                    Op::Assign { mask } => {
                        let new: Vec<usize> = (0..PARTITIONS)
                            .filter(|p| mask & (1 << p) != 0 && !o.owned.contains_key(p))
                            .collect();
                        t.assign_from(
                            new.iter().map(|p| (tp_of(*p), o.committed.get(p).copied(), -1)),
                        );
                        o.generation += 1;
                        for p in new {
                            let started_at = o.committed.get(&p).copied();
                            o.owned.insert(
                                p,
                                Owned { generation: o.generation, started_at, ..Owned::default() },
                            );
                            o.cursor.insert(p, started_at.unwrap_or(0));
                        }
                    }
                    Op::Take => {
                        let mut got = offsets(t.take_commits());
                        got.sort();
                        let mut expected = Vec::new();
                        for p in o.owned.keys().copied().collect::<Vec<_>>() {
                            let point = o.point(p);
                            let owned = o.owned.get_mut(&p).unwrap();
                            if let Some(point) = point
                                && owned.taken != Some(point)
                            {
                                owned.taken = Some(point);
                                expected.push((tp_of(p), point));
                            }
                        }
                        expected.sort();
                        prop_assert_eq!(got, expected);
                    }
                }
                for p in 0..PARTITIONS {
                    let expected = o.point(p);
                    prop_assert_eq!(t.commit_point(&tp_of(p)), expected, "partition {}", p);
                    prop_assert_eq!(t.owns(&tp_of(p)), o.owned.contains_key(&p));
                }
            }
        }
    }
}
