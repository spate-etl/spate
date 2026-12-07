//! A feed backend written from scratch: a directory of unit files.
//!
//! `DirFeed` keeps each unit as one file, and moves it between `ready/`,
//! `held/` and `dead/` with a single rename per step. A process that stops
//! between two steps leaves every unit on one side of a rename, so a unit is
//! delivered again and never lost. It shows the rules every backend follows:
//!
//! - no method waits: file I/O runs on a thread the backend owns, and each
//!   method hands that thread a request over a bounded queue;
//! - every delivery gets a new receipt, and a receipt no longer held answers
//!   `Gone`;
//! - the reader is woken when a unit becomes ready, and after a `receive`
//!   that leaves units behind;
//! - a unit failed on its `attempt_cap`-th delivery moves to the dead-letter
//!   directory;
//! - `close` applies what is queued, gives back held units, and returns a
//!   confirmation without waiting.
//!
//! `main` drives the backend through `Arc<dyn Feed>` as a source would. It
//! runs anywhere, in a temporary directory:
//!
//! ```sh
//! cargo run -p spate --example custom_feed
//! ```

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  extending
// INDEX-GOAL:  write a work-feed backend that keeps its units in a directory
// INDEX-TECH:  no infrastructure
// INDEX-NEEDS: nothing

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use serde::Deserialize;
use spate::config::{ConfigError, FeedSection, PipelineConfig};
use spate::feed::{
    Confirmation, Confirmer, Delivery, Depth, DepthOf, DepthReading, DepthReporter, Feed,
    FeedError, FeedErrorKind, FeedWaker, ReaderSignal, Receipt, Unit, confirmation, depth_reading,
    wake_channel,
};
use spate_test::{HANG, wait_for_value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// The key that names this backend in a `feed:` section.
const COMPONENT_TYPE: &str = "dir";

/// Units the backend thread reads ahead of the reader, at most.
const PREFETCH: usize = 4;

/// Requests waiting for the backend thread, at most. A method that finds the
/// queue full answers `Retryable`.
const QUEUE: usize = 64;

// ANCHOR: config
/// The body of `feed: { dir: { path } }`, with the section's `attempt_cap`.
///
/// `DirFeed` reads `units_held`, `location` and `settling_window` nowhere,
/// so it leaves them to the source and refuses none of them.
#[derive(Clone, Debug)]
struct DirFeedConfig {
    path: PathBuf,
    attempt_cap: NonZeroU32,
}

impl DirFeedConfig {
    /// Read a `feed:` section, refusing one that names another backend or
    /// holds an unknown key in the `dir` body.
    fn from_section(section: &FeedSection) -> Result<Self, ConfigError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Body {
            path: PathBuf,
        }
        let body: Body = section.backend_body(COMPONENT_TYPE, "directory")?;
        Ok(DirFeedConfig {
            path: body.path,
            attempt_cap: section.attempt_cap_or_default(),
        })
    }
}
// ANCHOR_END: config

/// The three directories a unit moves between, and `new/`, where a publish
/// writes a unit before renaming it into `ready/`.
#[derive(Clone, Debug)]
struct Dirs {
    new: PathBuf,
    ready: PathBuf,
    held: PathBuf,
    dead: PathBuf,
}

impl Dirs {
    fn create(root: &Path) -> io::Result<Self> {
        let dirs = Dirs {
            new: root.join("new"),
            ready: root.join("ready"),
            held: root.join("held"),
            dead: root.join("dead"),
        };
        for dir in [&dirs.new, &dirs.ready, &dirs.held, &dirs.dead] {
            fs::create_dir_all(dir)?;
        }
        Ok(dirs)
    }
}

/// A unit file's name: `<seq>.<deliveries>`. Both are numbers this backend
/// chose, so no path is ever built from a unit's id.
fn file_name(seq: u64, deliveries: u32) -> String {
    format!("{seq}.{deliveries}")
}

/// The `(seq, deliveries)` of each unit file in `dir`, oldest first. A name
/// this backend did not write is ignored.
fn unit_files(dir: &Path) -> io::Result<Vec<(u64, u32)>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let parsed = name.to_str().and_then(|name| {
            let (seq, deliveries) = name.split_once('.')?;
            Some((seq.parse().ok()?, deliveries.parse().ok()?))
        });
        files.extend(parsed);
    }
    files.sort_unstable();
    Ok(files)
}

/// A unit's file contents: the id's length as four little-endian bytes, the
/// id, then the body.
fn encode(unit: &Unit) -> io::Result<Vec<u8>> {
    let len = u32::try_from(unit.id.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "the unit id is too long"))?;
    let mut bytes = Vec::with_capacity(4 + unit.id.len() + unit.body.len());
    bytes.extend_from_slice(&len.to_le_bytes());
    bytes.extend_from_slice(unit.id.as_bytes());
    bytes.extend_from_slice(&unit.body);
    Ok(bytes)
}

fn decode(bytes: &[u8]) -> Option<Unit> {
    let (len, rest) = bytes.split_first_chunk::<4>()?;
    let len = usize::try_from(u32::from_le_bytes(*len)).ok()?;
    let (id, body) = rest.split_at_checked(len)?;
    Some(Unit::new(std::str::from_utf8(id).ok()?, body))
}

/// What a method hands the backend thread.
enum Request {
    Publish(Unit, Confirmer),
    Acknowledge(Slot),
    Fail(Slot),
    Depth(DepthOf, DepthReporter),
    /// Top up the read-ahead after a `receive`, or look for a close.
    Nudge,
}

/// Where a delivery's file sits: `held/<seq>.<deliveries>`.
#[derive(Clone, Copy, Debug)]
struct Slot {
    seq: u64,
    deliveries: u32,
}

/// State the methods and the backend thread share, behind one lock.
#[derive(Debug, Default)]
struct Shared {
    /// Deliveries read ahead, already renamed into `held/`.
    read_ahead: VecDeque<(Delivery, Slot)>,
    /// Deliveries a reader holds, by receipt.
    held: BTreeMap<Receipt, Slot>,
    signal: ReaderSignal,
    /// Set by `close` for the thread to settle once its queue is empty.
    closing: Option<Confirmer>,
    closed: bool,
}

/// A work feed kept as files in a directory, for one process at a time.
///
/// It holds no lease: a delivered unit stays held until it is acknowledged
/// or failed, or until the feed closes or a new `DirFeed` opens the same
/// directory, which give it back to `ready/`.
struct DirFeed {
    shared: Arc<Mutex<Shared>>,
    requests: SyncSender<Request>,
}

fn lock(shared: &Mutex<Shared>) -> MutexGuard<'_, Shared> {
    // Nothing panics while holding the lock, so a poisoned lock still guards
    // consistent state.
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

fn retryable(what: &str) -> FeedError {
    FeedError::new(
        FeedErrorKind::Retryable,
        format!("the directory feed's request queue is full; {what} again"),
    )
}

fn closed() -> FeedError {
    FeedError::new(FeedErrorKind::Fatal, "the directory feed is closed")
}

impl DirFeed {
    /// Open the feed over `config.path`, giving units held when the last
    /// process stopped back to `ready/`, and start its thread.
    #[expect(
        clippy::disallowed_methods,
        reason = "the thread ends once `close` settles or the feed drops, and dropping the feed \
                  must not wait for it"
    )]
    fn open(config: &DirFeedConfig) -> io::Result<Self> {
        let dirs = Dirs::create(&config.path)?;
        // ANCHOR: recover
        for (seq, deliveries) in unit_files(&dirs.held)? {
            let name = file_name(seq, deliveries);
            fs::rename(dirs.held.join(&name), dirs.ready.join(&name))?;
        }
        // ANCHOR_END: recover
        let mut highest = None;
        for dir in [&dirs.ready, &dirs.dead] {
            highest = highest.max(unit_files(dir)?.last().map(|(seq, _)| *seq));
        }
        let shared = Arc::new(Mutex::new(Shared::default()));
        let (requests, queue) = sync_channel(QUEUE);
        let worker = Worker {
            dirs,
            queue,
            shared: Arc::clone(&shared),
            attempt_cap: config.attempt_cap.get(),
            next_seq: highest.map_or(0, |seq| seq + 1),
            next_receipt: 0,
        };
        std::thread::Builder::new()
            .name("dir-feed".into())
            .spawn(move || worker.run())?;
        Ok(DirFeed { shared, requests })
    }

    /// Queue `request` for the thread, or settle the confirmation or depth
    /// reading it carries with why it was not queued.
    fn send(&self, request: Request) {
        let (request, error) = match self.requests.try_send(request) {
            Ok(()) => return,
            Err(TrySendError::Full(request)) => (request, retryable("send it")),
            Err(TrySendError::Disconnected(request)) => (request, closed()),
        };
        match request {
            Request::Publish(_, confirmer) => confirmer.reject(error),
            Request::Depth(_, reporter) => reporter.report(Err(error)),
            Request::Acknowledge(_) | Request::Fail(_) | Request::Nudge => {}
        }
    }

    /// Take `receipt` out of the held set and send `request` for it, or
    /// change nothing.
    fn settle(&self, receipt: Receipt, request: fn(Slot) -> Request) -> Result<(), FeedError> {
        let mut shared = lock(&self.shared);
        let slot = *shared
            .held
            .get(&receipt)
            .ok_or_else(|| FeedError::gone(receipt, "directory feed"))?;
        match self.requests.try_send(request(slot)) {
            Ok(()) => {
                shared.held.remove(&receipt);
                Ok(())
            }
            Err(TrySendError::Full(_)) => Err(retryable("send it")),
            Err(TrySendError::Disconnected(_)) => Err(closed()),
        }
    }
}

// ANCHOR: feed
impl Feed for DirFeed {
    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    /// `DirFeed` reads a local directory and connects to nothing, so it
    /// refuses a `store:`.
    fn check_section(&self, section: &FeedSection) -> Result<(), ConfigError> {
        section.backend().refuse_store()
    }

    fn set_waker(&self, waker: FeedWaker) {
        let mut shared = lock(&self.shared);
        let ready = !shared.read_ahead.is_empty();
        shared.signal.set_waker(waker, ready);
    }

    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        let mut shared = lock(&self.shared);
        shared.signal.check()?;
        let take = max.min(shared.read_ahead.len());
        let mut out = Vec::with_capacity(take);
        for (delivery, slot) in shared.read_ahead.drain(..take).collect::<Vec<_>>() {
            shared.held.insert(delivery.receipt, slot);
            out.push(delivery);
        }
        if !out.is_empty() {
            if !shared.read_ahead.is_empty() {
                shared.signal.wake();
            }
            // A full queue already holds a request that tops up the
            // read-ahead.
            let _ = self.requests.try_send(Request::Nudge);
        }
        Ok(out)
    }

    /// One process holds no lease, so a renewal only checks the receipt.
    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        if lock(&self.shared).held.contains_key(&receipt) {
            Ok(())
        } else {
            Err(FeedError::gone(receipt, "directory feed"))
        }
    }

    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.settle(receipt, Request::Acknowledge)
    }

    fn fail(&self, receipt: Receipt, _reason: &str) -> Result<(), FeedError> {
        self.settle(receipt, Request::Fail)
    }

    fn publish(&self, unit: Unit) -> Confirmation {
        let (confirmer, confirmation) = confirmation();
        self.send(Request::Publish(unit, confirmer));
        confirmation
    }

    fn read_depth(&self, of: DepthOf) -> Option<DepthReading> {
        let (reporter, reading) = depth_reading();
        self.send(Request::Depth(of, reporter));
        Some(reading)
    }

    /// Never waits: the thread applies every request queued before this
    /// one, gives held units back to `ready/` and then settles the returned
    /// confirmation. The caller bounds its wait by `within`.
    fn close(&self, _within: Duration) -> Option<Confirmation> {
        let (confirmer, confirmation) = confirmation();
        let mut shared = lock(&self.shared);
        if shared.closed {
            return None;
        }
        shared.closed = true;
        shared.closing = Some(confirmer);
        // A full queue wakes the thread anyway, and it looks for the close
        // once the queue is empty.
        let _ = self.requests.try_send(Request::Nudge);
        Some(confirmation)
    }
}
// ANCHOR_END: feed

/// The backend thread: the only code that touches the directory.
struct Worker {
    dirs: Dirs,
    queue: Receiver<Request>,
    shared: Arc<Mutex<Shared>>,
    attempt_cap: u32,
    next_seq: u64,
    next_receipt: u64,
}

impl Worker {
    fn run(mut self) {
        loop {
            self.read_ahead();
            let request = match self.queue.try_recv() {
                Ok(request) => request,
                Err(TryRecvError::Empty) => {
                    let closing = lock(&self.shared).closing.take();
                    if let Some(confirmer) = closing {
                        self.give_back();
                        confirmer.confirm();
                        return;
                    }
                    match self.queue.recv() {
                        Ok(request) => request,
                        // The feed dropped without a close.
                        Err(_) => return self.give_back(),
                    }
                }
                Err(TryRecvError::Disconnected) => return self.give_back(),
            };
            self.apply(request);
        }
    }

    // ANCHOR: apply
    fn apply(&mut self, request: Request) {
        match request {
            Request::Publish(unit, confirmer) => match self.store(&unit) {
                Ok(()) => confirmer.confirm(),
                Err(e) => confirmer.reject(
                    FeedError::new(FeedErrorKind::Retryable, "could not store the unit")
                        .with_source(e),
                ),
            },
            Request::Acknowledge(slot) => {
                let held = self.dirs.held.join(file_name(slot.seq, slot.deliveries));
                // A unit whose file stays is delivered again, which the ack
                // rule allows.
                if let Err(e) = fs::remove_file(held) {
                    tracing::warn!(seq = slot.seq, error = %e, "could not acknowledge a unit");
                }
            }
            Request::Fail(slot) => {
                let name = file_name(slot.seq, slot.deliveries);
                let to = if slot.deliveries >= self.attempt_cap {
                    &self.dirs.dead
                } else {
                    &self.dirs.ready
                };
                if let Err(e) = fs::rename(self.dirs.held.join(&name), to.join(&name)) {
                    tracing::warn!(seq = slot.seq, error = %e, "could not fail a unit");
                }
            }
            Request::Depth(of, reporter) => reporter.report(self.depth(of).map_err(|e| {
                FeedError::new(FeedErrorKind::Retryable, "could not count the units").with_source(e)
            })),
            Request::Nudge => {}
        }
    }
    // ANCHOR_END: apply

    /// Write and sync the unit under `new/`, rename it into `ready/`, then
    /// sync `ready/`. A reader never sees half a unit, and a confirmed unit
    /// survives a host crash.
    fn store(&mut self, unit: &Unit) -> io::Result<()> {
        let seq = self.next_seq;
        let name = file_name(seq, 0);
        let staged = self.dirs.new.join(&name);
        let mut file = File::create(&staged)?;
        file.write_all(&encode(unit)?)?;
        file.sync_all()?;
        fs::rename(&staged, self.dirs.ready.join(&name))?;
        File::open(&self.dirs.ready)?.sync_all()?;
        self.next_seq += 1;
        Ok(())
    }

    /// Move units from `ready/` into `held/` until `PREFETCH` are read
    /// ahead, minting a receipt for each, and wake the reader if any moved.
    fn read_ahead(&mut self) {
        let room = PREFETCH.saturating_sub(lock(&self.shared).read_ahead.len());
        if room == 0 || lock(&self.shared).closed {
            return;
        }
        let ready = match unit_files(&self.dirs.ready) {
            Ok(ready) => ready,
            Err(e) => {
                tracing::warn!(error = %e, "could not list the ready units");
                return;
            }
        };
        let mut moved = Vec::new();
        for (seq, deliveries) in ready.into_iter().take(room) {
            let name = file_name(seq, deliveries);
            let Some(unit) = fs::read(self.dirs.ready.join(&name))
                .ok()
                .and_then(|b| decode(&b))
            else {
                tracing::warn!(seq, "could not read a ready unit; it stays in ready/");
                continue;
            };
            let slot = Slot {
                seq,
                deliveries: deliveries.saturating_add(1),
            };
            let to = self.dirs.held.join(file_name(seq, slot.deliveries));
            if let Err(e) = fs::rename(self.dirs.ready.join(&name), to) {
                tracing::warn!(seq, error = %e, "could not move a unit into held/");
                continue;
            }
            let receipt = Receipt(self.next_receipt);
            self.next_receipt += 1;
            moved.push((Delivery::new(unit, receipt, slot.deliveries), slot));
        }
        if !moved.is_empty() {
            let mut shared = lock(&self.shared);
            shared.read_ahead.extend(moved);
            shared.signal.wake();
        }
    }

    fn depth(&self, of: DepthOf) -> io::Result<Depth> {
        let mut depth = Depth::new(self.dirs.ready.display().to_string(), false);
        let count = |dir: &Path| unit_files(dir).map(|files| files.len() as u64);
        match of {
            DepthOf::DeadLetters => depth.visible = count(&self.dirs.dead)?,
            _ => {
                let read_ahead = lock(&self.shared).read_ahead.len() as u64;
                depth.visible = count(&self.dirs.ready)? + read_ahead;
                depth.in_flight = count(&self.dirs.held)?.saturating_sub(read_ahead);
            }
        }
        Ok(depth)
    }

    // ANCHOR: give_back
    /// Return every held unit to `ready/`. A unit read ahead and never
    /// received gets back its delivery count, and one a reader held keeps
    /// the delivery it had.
    fn give_back(&mut self) {
        let read_ahead: Vec<Slot> = lock(&self.shared)
            .read_ahead
            .drain(..)
            .map(|(_, slot)| slot)
            .collect();
        for slot in read_ahead {
            let from = self.dirs.held.join(file_name(slot.seq, slot.deliveries));
            let to = self
                .dirs
                .ready
                .join(file_name(slot.seq, slot.deliveries.saturating_sub(1)));
            if let Err(e) = fs::rename(from, to) {
                tracing::warn!(seq = slot.seq, error = %e, "could not give back a unit");
            }
        }
        match unit_files(&self.dirs.held) {
            Ok(held) => {
                for (seq, deliveries) in held {
                    let name = file_name(seq, deliveries);
                    if let Err(e) =
                        fs::rename(self.dirs.held.join(&name), self.dirs.ready.join(&name))
                    {
                        tracing::warn!(seq, error = %e, "could not give back a unit");
                    }
                }
            }
            Err(e) => tracing::warn!(error = %e, "could not list the held units"),
        }
        lock(&self.shared).held.clear();
    }
    // ANCHOR_END: give_back
}

/// A pipeline config holding a `feed: { dir: … }` section. The runtime
/// builds only `memory` itself, so a pipeline running this backend parses
/// the section and passes the feed to `Pipeline::with_feed`.
fn pipeline_yaml(units: &Path) -> String {
    format!(
        r#"
pipeline: {{ name: dir-feed-demo, threads: 1 }}
admin: {{ listen: none }}
metrics: {{ exporter: none }}
source: {{ scripted: {{}} }}
sink: {{ capture: {{}} }}
feed:
  dir:
    path: "{path}"
  attempt_cap: 2
"#,
        path = units.display(),
    )
}

/// Wait for a publish, a close or a depth read to settle. `HANG` only
/// catches a hang.
fn settled(mut confirmation: Confirmation, what: &str) -> Result<(), FeedError> {
    wait_for_value(HANG, what, || confirmation.try_outcome(), Option::is_some)
        .unwrap_or_else(|| unreachable!("the wait returns a settled outcome"))
}

fn depth(feed: &dyn Feed, of: DepthOf) -> Result<Depth, Box<dyn std::error::Error>> {
    let mut reading = feed
        .read_depth(of)
        .ok_or("the directory feed counts its units")?;
    let outcome = wait_for_value(
        HANG,
        "a depth reading",
        || reading.try_outcome(),
        Option::is_some,
    );
    Ok(outcome.unwrap_or_else(|| unreachable!("the wait returns a settled outcome"))?)
}

/// The sequence numbers of every unit file under `units`.
fn seqs(units: &Path) -> io::Result<BTreeSet<u64>> {
    let mut seqs = BTreeSet::new();
    for dir in ["ready", "held", "dead"] {
        seqs.extend(
            unit_files(&units.join(dir))?
                .into_iter()
                .map(|(seq, _)| seq),
        );
    }
    Ok(seqs)
}

fn count(units: &Path, dir: &str) -> io::Result<usize> {
    Ok(unit_files(&units.join(dir))?.len())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    spate::telemetry::init(spate::telemetry::LogFormat::Pretty, "info");
    let root = tempfile::tempdir()?;
    let units = root.path().join("units");
    let section = PipelineConfig::from_str(&pipeline_yaml(&units))?
        .feed
        .ok_or("the config holds a `feed:` section")?;
    let config = DirFeedConfig::from_section(&section)?;
    assert_eq!(
        config.attempt_cap.get(),
        2,
        "attempt_cap comes from the section"
    );

    let feed: Arc<dyn Feed> = Arc::new(DirFeed::open(&config)?);
    assert_eq!(feed.component_type(), "dir");
    let (waker, park) = wake_channel();
    feed.set_waker(waker);

    // A publish settles only once the unit is on disk. An id is data, never
    // part of a path.
    let ids = ["../outside", "day-1", "day-2", "day-3", "day-4", "day-5"];
    for (n, id) in ids.into_iter().enumerate() {
        settled(feed.publish(Unit::new(id, id.as_bytes())), "a publish")?;
        assert!(
            seqs(&units)?.len() > n,
            "{id} is stored before it is confirmed"
        );
    }
    let entries: Vec<_> = fs::read_dir(root.path())?.collect::<Result<_, _>>()?;
    assert_eq!(
        entries.len(),
        1,
        "nothing is written beside the feed's directory"
    );

    // The thread answers a depth read after the publishes queued before it,
    // so the read-ahead is full: one receive takes exactly `PREFETCH`.
    let before = depth(&*feed, DepthOf::Feed)?;
    assert_eq!((before.visible, before.in_flight), (6, 0));
    let mut deliveries = feed.receive(100)?;
    assert_eq!(deliveries.len(), PREFETCH);

    // A receive that leaves units behind wakes the reader. The depth read
    // waits out the top-up from `ready/`, which empties it.
    let topped_up = depth(&*feed, DepthOf::Feed)?;
    assert_eq!((topped_up.visible, topped_up.in_flight), (2, 4));
    while park.park(Duration::ZERO) {}
    deliveries.extend(feed.receive(1)?);
    assert!(
        park.park(HANG),
        "a receive that leaves a unit wakes the reader"
    );
    deliveries.extend(feed.receive(10)?);
    let received: Vec<&str> = deliveries.iter().map(|d| d.unit.id.as_str()).collect();
    assert_eq!(received, ids, "ids round-trip in publish order");
    assert!(deliveries.iter().all(|d| d.deliveries == 1));

    // A receipt names one delivery. Once it is used, every call on it is
    // `Gone`.
    let mut deliveries = deliveries.into_iter();
    let first = deliveries.next().ok_or("six deliveries")?;
    feed.renew(first.receipt)?;
    feed.acknowledge(first.receipt)?;
    for call in [
        feed.renew(first.receipt),
        feed.acknowledge(first.receipt),
        feed.fail(first.receipt, "already acknowledged"),
    ] {
        assert_eq!(call.map_err(|e| e.kind()), Err(FeedErrorKind::Gone));
    }

    // `attempt_cap: 2`: the first failure redelivers the unit under a new
    // receipt, and the second moves it to `dead/`.
    let failing = deliveries.next().ok_or("six deliveries")?;
    feed.fail(failing.receipt, "the input is not there yet")?;
    let again = wait_for_value(
        HANG,
        "a redelivery",
        || feed.receive(1),
        |r| r.as_ref().is_ok_and(|d| !d.is_empty()),
    )?
    .remove(0);
    assert_eq!(again.unit, failing.unit);
    assert_eq!(again.deliveries, 2);
    assert_ne!(again.receipt, failing.receipt);
    feed.fail(again.receipt, "the input is still not there")?;
    assert_eq!(depth(&*feed, DepthOf::DeadLetters)?.visible, 1);
    let after = depth(&*feed, DepthOf::Feed)?;
    assert_eq!((after.visible, after.in_flight), (0, 4));

    // `close` returns at once. The thread applies the acknowledge queued
    // before it, then gives the three units still held back to `ready/`.
    let acked = deliveries.next().ok_or("six deliveries")?;
    let still_held: Vec<Delivery> = deliveries.collect();
    feed.acknowledge(acked.receipt)?;
    let close = feed
        .close(Duration::from_secs(5))
        .ok_or("the feed closes")?;
    settled(close, "the close")?;
    assert_eq!(count(&units, "held")?, 0);
    assert_eq!(count(&units, "ready")?, still_held.len());
    assert_eq!(count(&units, "dead")?, 1);
    drop(feed);

    // A new feed over the same directory delivers each unit given back,
    // with one more delivery to its count. A new publish takes a sequence
    // number above every file present.
    let feed: Arc<dyn Feed> = Arc::new(DirFeed::open(&config)?);
    let (waker, _park) = wake_channel();
    feed.set_waker(waker);
    let redelivered = wait_for_value(
        HANG,
        "the given-back units",
        || feed.receive(10),
        |r| r.as_ref().is_ok_and(|d| d.len() == still_held.len()),
    )?;
    for (before, after) in still_held.iter().zip(&redelivered) {
        assert_eq!(after.unit, before.unit);
        assert_eq!(after.deliveries, before.deliveries + 1);
    }
    let present = seqs(&units)?;
    settled(
        feed.publish(Unit::new("day-6", b"day-6".to_vec())),
        "a publish",
    )?;
    let added: Vec<u64> = seqs(&units)?.difference(&present).copied().collect();
    assert!(
        matches!(added.as_slice(), [seq] if present.iter().all(|old| old < seq)),
        "new: {added:?}, present: {present:?}"
    );
    settled(
        feed.close(Duration::from_secs(5))
            .ok_or("the feed closes")?,
        "the close",
    )?;

    // A section naming another backend is refused.
    let memory = FeedSection::new(spate_test::component_config("memory", "{}"));
    assert!(DirFeedConfig::from_section(&memory).is_err());

    // A section naming a store is refused, since the backend connects to nothing.
    assert!(feed.check_section(&section).is_ok());
    let stored = FeedSection::new(
        spate_test::component_config("dir", "path: units").with_store_name("disk"),
    );
    assert!(feed.check_section(&stored).is_err());

    println!(
        "directory feed: {} units left in {}",
        count(&units, "ready")?,
        units.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    /// The example is the test. `cargo run --example` still runs `main`;
    /// under `--test` the harness makes `main` an ordinary function and this
    /// its only caller.
    #[test]
    fn runs_to_completion() {
        super::main().expect("the example must run clean");
    }
}
