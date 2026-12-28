//! The units the gate parked: units held for an attempt partition the gate
//! could not read, kept by position and receipt once the reader's buffer
//! filled, without their bodies.
//!
//! A parked unit's receipt stays held, so its offset stays unfinished and
//! no commit passes it. Once a gate pass reads its attempt partition again,
//! its units are due, and the refetch thread reads them back from the work
//! or retry topic and returns each to the gate under its parked receipt.

use super::inflight::Tp;
use spate_core::feed::Receipt;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

/// How many units the gate parks before the units of an attempt partition
/// it cannot read count against the reader's buffer again.
pub(crate) const PARKED_CAPACITY: usize = 65_536;

/// One parked unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Unit {
    receipt: Receipt,
    attempt_partition: i32,
    /// Whether a gate pass has read its attempt partition since it parked.
    due: bool,
}

/// A refetch of one partition's due units: the offsets to read back, each
/// with the receipt it parked under, lowest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Job {
    pub(crate) tp: Tp,
    pub(crate) due: BTreeMap<i64, Receipt>,
}

/// The parked units, by partition and offset.
#[derive(Debug, Default)]
pub(crate) struct Parked {
    units: BTreeMap<Tp, BTreeMap<i64, Unit>>,
    len: usize,
    /// Partitions whose last refetch did not return every unit, with the
    /// instant the next one may start.
    not_before: BTreeMap<Tp, Instant>,
}

impl Parked {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Park the unit at `offset` of `tp` under `receipt`.
    pub(crate) fn park(&mut self, tp: Tp, offset: i64, receipt: Receipt, attempt_partition: i32) {
        let unit = Unit {
            receipt,
            attempt_partition,
            due: false,
        };
        if self
            .units
            .entry(tp)
            .or_default()
            .insert(offset, unit)
            .is_none()
        {
            self.len += 1;
        }
    }

    /// The attempt partitions with a unit that is not due yet.
    pub(crate) fn waiting(&self) -> BTreeSet<i32> {
        self.all()
            .filter(|u| !u.due)
            .map(|u| u.attempt_partition)
            .collect()
    }

    /// Mark due every unit whose attempt partition is one of `read`, in one
    /// pass over the parked units. Returns how many were not due before.
    pub(crate) fn mark_due(&mut self, read: &BTreeSet<i32>) -> usize {
        let mut marked = 0;
        for unit in self.units.values_mut().flat_map(BTreeMap::values_mut) {
            if !unit.due && read.contains(&unit.attempt_partition) {
                unit.due = true;
                marked += 1;
            }
        }
        marked
    }

    /// The refetch to run next at `now`: the first partition with due units
    /// whose last refetch's pause has passed, and its lowest `max` due
    /// units. The units stay parked.
    pub(crate) fn job(&self, now: Instant, max: usize) -> Option<Job> {
        self.units.iter().find_map(|(tp, units)| {
            if self.not_before.get(tp).is_some_and(|&at| now < at) {
                return None;
            }
            let due: BTreeMap<i64, Receipt> = units
                .iter()
                .filter(|(_, u)| u.due)
                .take(max)
                .map(|(&offset, u)| (offset, u.receipt))
                .collect();
            (!due.is_empty()).then(|| Job {
                tp: tp.clone(),
                due,
            })
        })
    }

    /// Hold back the next refetch of `tp` until `at`.
    pub(crate) fn pause(&mut self, tp: &Tp, at: Instant) {
        self.not_before.insert(tp.clone(), at);
    }

    /// Take the unit at `offset` of `tp` out, if it is still parked under
    /// `receipt` and due. Returns whether it was.
    pub(crate) fn take(&mut self, tp: &Tp, offset: i64, receipt: Receipt) -> bool {
        let Some(units) = self.units.get_mut(tp) else {
            return false;
        };
        let matches = units
            .get(&offset)
            .is_some_and(|u| u.receipt == receipt && u.due);
        if matches {
            units.remove(&offset);
            self.len -= 1;
            if units.is_empty() {
                self.units.remove(tp);
                self.not_before.remove(tp);
            }
        }
        matches
    }

    /// Whether any of `due` is still parked at `tp` under its receipt.
    pub(crate) fn holds_any(&self, tp: &Tp, due: &BTreeMap<i64, Receipt>) -> bool {
        self.units.get(tp).is_some_and(|units| {
            due.iter()
                .any(|(offset, receipt)| units.get(offset).is_some_and(|u| u.receipt == *receipt))
        })
    }

    /// Whether a due unit of `tp` waits to be read back.
    pub(crate) fn has_due(&self, tp: &Tp) -> bool {
        self.units
            .get(tp)
            .is_some_and(|units| units.values().any(|u| u.due))
    }

    /// Keep only the units `keep` answers true for, by partition and
    /// receipt.
    pub(crate) fn retain(&mut self, mut keep: impl FnMut(&Tp, Receipt) -> bool) {
        let mut len = 0;
        self.units.retain(|tp, units| {
            units.retain(|_, u| keep(tp, u.receipt));
            len += units.len();
            !units.is_empty()
        });
        self.len = len;
        let units = &self.units;
        self.not_before.retain(|tp, _| units.contains_key(tp));
    }

    fn all(&self) -> impl Iterator<Item = &Unit> {
        self.units.values().flat_map(BTreeMap::values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::clock::{Clock as _, SystemClock};
    use std::sync::Arc;
    use std::time::Duration;

    fn tp(partition: i32) -> Tp {
        Tp::new(&Arc::from("units"), partition)
    }

    /// Pins that a job takes only due units, lowest first and at most `max`,
    /// and that a paused partition is passed over until its pause ends.
    #[test]
    fn a_job_takes_the_lowest_due_units_of_an_unpaused_partition() {
        let mut parked = Parked::default();
        for offset in 0..5 {
            parked.park(tp(0), offset, Receipt(offset as u64), (offset % 2) as i32);
        }
        parked.park(tp(1), 0, Receipt(10), 1);
        let now = SystemClock.now();
        assert_eq!(parked.job(now, 8), None, "nothing is due");
        assert_eq!(parked.mark_due(&BTreeSet::from([1])), 3);
        assert_eq!(parked.waiting(), BTreeSet::from([0]));
        let job = parked.job(now, 1).expect("a job");
        assert_eq!(job.tp, tp(0));
        assert_eq!(job.due, BTreeMap::from([(1, Receipt(1))]));
        parked.pause(&tp(0), now + Duration::from_secs(1));
        let job = parked.job(now, 8).expect("a job");
        assert_eq!(job.tp, tp(1), "the paused partition was taken");
        assert_eq!(
            parked.job(now + Duration::from_secs(1), 8).map(|j| j.tp),
            Some(tp(0))
        );
    }

    /// Pins that a unit is taken only under its own receipt once due, and
    /// that taking the last one of a partition forgets its pause.
    #[test]
    fn a_unit_is_taken_only_under_its_receipt_once_due() {
        let mut parked = Parked::default();
        parked.park(tp(0), 7, Receipt(1), 0);
        assert!(!parked.take(&tp(0), 7, Receipt(1)), "taken before due");
        parked.mark_due(&BTreeSet::from([0]));
        assert!(
            !parked.take(&tp(0), 7, Receipt(2)),
            "taken under another receipt"
        );
        parked.pause(&tp(0), SystemClock.now() + Duration::from_secs(60));
        assert!(parked.take(&tp(0), 7, Receipt(1)));
        assert!(parked.is_empty());
        assert!(parked.not_before.is_empty());
    }

    /// Pins that `retain` keeps the count in step with the units left.
    #[test]
    fn retain_counts_what_it_keeps() {
        let mut parked = Parked::default();
        parked.park(tp(0), 0, Receipt(1), 0);
        parked.park(tp(1), 0, Receipt(2), 0);
        parked.park(tp(1), 1, Receipt(3), 0);
        parked.retain(|tp, r| tp.partition == 1 && r != Receipt(3));
        assert_eq!(parked.len(), 1);
        let due = BTreeMap::from([(0, Receipt(2))]);
        assert!(parked.holds_any(&tp(1), &due));
        assert!(!parked.holds_any(&tp(0), &BTreeMap::from([(0, Receipt(1))])));
    }
}
