//! A feed job run through a broker fault, and the check that the group never
//! commits past a unit with rows still to write.

use super::feed::{
    BoundedJob, DEAD, ON_BROKER, RETRY, WORK, Worker, committed_once, feed_yaml, high_watermark,
    high_watermark_once, launch_bounded, launch_with, produce_raw, publisher_on, read_topic,
    run_to_exit,
};
use super::{from_start, log_end_once};
use rdkafka::message::Message as _;
use spate_core::clock::tokio::TestClock as IoTestClock;
use spate_core::pipeline::ExitState;
use spate_test::{HANG, WriteOutcome, wait_for_value, wait_until};
use spate_test_kafka_read::{Take, read_kept};
use spate_test_s3_feed::{data_dir, recs, sorted, stage, written};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

/// The rows of each unit. The sink takes one row per write.
const ROWS: usize = 3;

/// How a job ends.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Mode {
    /// The job runs until it is stopped.
    Continuous,
    /// The job ends once its feed is empty.
    Bounded,
}

/// One worker reading units from a work topic of one partition.
pub(crate) struct FeedJob {
    brokers: String,
    group: String,
    data: PathBuf,
    mode: Mode,
    worker: Worker,
    /// The clock a bounded job's end check runs on.
    clock: Arc<IoTestClock>,
    /// Each published unit's id and rows, by its offset on the work topic.
    ledger: BTreeMap<i64, (String, Vec<String>)>,
    _dir: tempfile::TempDir,
}

impl FeedJob {
    /// Start a job on `brokers`, where the feed's topics exist and are empty.
    pub(crate) fn start(brokers: &str, mode: Mode) -> FeedJob {
        // Bounds each request a silent broker holds, so the client asks again.
        const SOCKET_TIMEOUT: &str = "      socket.timeout.ms: \"5000\"\n";
        // On, so the feed checks each client's partitions against their leader.
        let with_statistics = |section: &str| {
            assert!(section.contains("statistics_interval: 0s"));
            section.replace("statistics_interval: 0s", "statistics_interval: 1s")
        };
        let clock = IoTestClock::frozen();
        let (group, data, dir, worker);
        match mode {
            Mode::Continuous => {
                group = spate_test::unique_name("continuous");
                dir = tempfile::tempdir().unwrap();
                data = data_dir(&dir);
                let section = with_statistics(&feed_yaml(brokers, &group, "", SOCKET_TIMEOUT));
                worker = launch_with(ON_BROKER, &data, &section, |_| {});
            }
            Mode::Bounded => {
                // The lister finds no object, so the test publishes every unit.
                let mut job = BoundedJob::listed(brokers, "bounded", "", publisher_on);
                job.section.push_str(SOCKET_TIMEOUT);
                job.section = with_statistics(&job.section);
                worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
                (group, data, dir) = (job.group, job.data, job.dir);
            }
        }
        FeedJob {
            brokers: brokers.to_owned(),
            group,
            data,
            mode,
            worker,
            clock,
            ledger: BTreeMap::new(),
            _dir: dir,
        }
    }

    /// Publish `units` units with a write halfway through their rows held, and
    /// wait until the group's commit stands at the first unit with a row still
    /// to write.
    pub(crate) fn publish_holding(&mut self, units: usize) {
        for _ in 0..units * ROWS / 2 {
            self.worker.script.enqueue_global(WriteOutcome::ok());
        }
        self.worker.script.enqueue_global(WriteOutcome::ok().held());
        self.produce(units);
        wait_until(HANG, "a held write", || {
            self.worker.script.held_writes() == 1
        });
        // The sink has one write permit, so no other row is written until the
        // held write is released.
        let written = written(&self.worker.script);
        let unfinished = self
            .ledger
            .iter()
            .find(|(_, (_, rows))| !all_written(rows, &written))
            .map(|(offset, _)| *offset);
        assert!(
            unfinished.is_some(),
            "the held write leaves a unit unfinished"
        );
        wait_for_value(
            HANG,
            "the group commits up to the first unfinished unit",
            || self.check(),
            |at| *at == unfinished,
        );
    }

    /// Release the held write.
    pub(crate) fn release(&self) {
        self.worker.script.release_writes();
    }

    /// Produce `units` units and add them to the ledger.
    fn produce(&mut self, units: usize) {
        let from = self.ledger.len();
        let mut rows = BTreeMap::new();
        for n in from..from + units {
            let unit_rows = recs(&format!("u{n:03}"), ROWS);
            let unit = stage(&self.data, &format!("u{n:03}.ndjson"), &unit_rows);
            produce_raw(
                &self.brokers,
                WORK,
                &[(Some(unit.id.as_bytes()), &unit.body)],
            );
            rows.insert(unit.id, unit_rows);
        }
        let log = read_kept(
            &from_start(&self.brokers, WORK, 1, &[]),
            Take::Exactly(from + units),
            "every unit on the work topic",
            |message| {
                let id = String::from_utf8(message.key().expect("keyed").to_vec()).unwrap();
                Some((message.offset(), id))
            },
        );
        for (offset, id) in log.into_iter().skip(from) {
            let rows = rows.remove(&id).expect("a unit of this wave");
            self.ledger.insert(offset, (id, rows));
        }
    }

    /// Read the group's committed work offset, and check that each unit below
    /// it has every row written or is on the retry topic. `None` when a read
    /// failed or nothing is committed.
    ///
    /// # Panics
    ///
    /// Panics when the commit passed a unit that is in neither place.
    #[track_caller]
    pub(crate) fn check(&self) -> Option<i64> {
        // The commit is read first. Rows and retries only grow, so a unit
        // finished between two reads is never reported.
        let at = committed_once(&self.brokers, &self.group, WORK).ok()??;
        let retries = high_watermark_once(&self.brokers, RETRY, 0).ok()?;
        let retried: Vec<_> = if retries > 0 {
            read_topic(&self.brokers, RETRY, usize::try_from(retries).unwrap())
                .into_iter()
                .map(|message| message.key.expect("keyed"))
                .collect()
        } else {
            Vec::new()
        };
        let written = written(&self.worker.script);
        for (offset, (id, rows)) in self.ledger.range(..at) {
            assert!(
                all_written(rows, &written) || retried.iter().any(|key| *key == id.as_bytes()),
                "the group committed {at}, past {id} at offset {offset}, before its rows were \
                 written"
            );
        }
        Some(at)
    }

    /// Wait until the broker answers with the group's commit, and
    /// [`check`](Self::check) it.
    #[track_caller]
    pub(crate) fn wait_checked(&self) {
        wait_until(HANG, "a committed offset", || self.check().is_some());
    }

    /// Wait until every row is written and the group's commit is at the end
    /// of the work topic. A row can be written more than once.
    #[track_caller]
    pub(crate) fn wait_drained(&self) {
        let rows = self.rows();
        wait_for_value(
            HANG,
            "every row and the commit at the log's end",
            || {
                let at = self.check();
                let end = log_end_once(&self.brokers, WORK, 0).ok();
                let mut written = written(&self.worker.script);
                written.dedup();
                (written.len(), written == rows, at, end)
            },
            |(_, all, at, end)| *all && at.is_some() && at == end,
        );
    }

    /// End the job, and check that it completed with nothing dead-lettered
    /// and no row but the published units'.
    #[track_caller]
    pub(crate) fn finish(self) {
        self.wait_drained();
        let state = match self.mode {
            Mode::Continuous => self.worker.stop(),
            Mode::Bounded => run_to_exit(&self.worker, &self.clock).state,
        };
        assert_eq!(state, ExitState::Completed, "{:?}", self.mode);
        assert_eq!(high_watermark(&self.brokers, DEAD), 0, "{:?}", self.mode);
        let mut written = written(&self.worker.script);
        written.dedup();
        assert_eq!(written, self.rows(), "{:?}", self.mode);
    }

    /// The rows of every published unit, sorted.
    fn rows(&self) -> Vec<String> {
        sorted(
            self.ledger
                .values()
                .flat_map(|(_, rows)| rows.clone())
                .collect(),
        )
    }
}

/// Whether `written`, sorted, holds each of `rows`.
fn all_written(rows: &[String], written: &[String]) -> bool {
    rows.iter().all(|row| written.binary_search(row).is_ok())
}
