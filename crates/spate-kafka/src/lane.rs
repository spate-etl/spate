//! The data plane: one lane per assigned partition, polling its split
//! partition queue on a pipeline thread.
//!
//! # Zero-copy lifetime strategy
//!
//! `RawPayload`s must borrow librdkafka's message memory without copying,
//! and stay valid for exactly as long as the seam contract promises: until
//! the batch is dropped, which happens before the next `poll` on the same
//! lane. A `BorrowedMessage<'a>`'s payload is freed when the message is
//! dropped (`rd_kafka_message_destroy`), so the messages themselves must
//! outlive every payload reference handed out.
//!
//! The lane therefore **owns** the polled messages across the batch's
//! lifetime: `held` stores them with an erased lifetime, and is cleared
//! only in `release_batch(&mut self)` and at the start of the next
//! `poll(&mut self)`. At either point the borrow checker has already
//! proven no batch (and no payload borrowed from it) is still alive,
//! because the batch borrows `&mut self`. The
//! erased lifetime is never observable: everything handed out is re-tied
//! to the lane borrow.
//!
//! # Attributes
//!
//! With headers off, every payload's attributes are the lane's [`Report`],
//! which holds the configured topic. With headers on, they are the payload's
//! [`Held`] entry, which reads the message's headers and topic through
//! librdkafka. Both borrow from the lane for as long as the payload does.
//!
//! # Offsets with no record
//!
//! A transaction marker takes an offset and is never delivered, and under
//! `read_committed` an aborted transaction's records are skipped the same way.
//! librdkafka moves the position past them while this lane's queue is polled.
//! When a poll comes back empty the lane reads the position, and when it is
//! past the last offset the lane issued, it returns a batch with no payloads
//! whose ack covers those offsets.
//!
//! The read sits on this thread because a record moves the position when it is
//! popped, before its batch is issued. At an empty return this thread has issued
//! everything it popped, so the offsets below the position hold nothing
//! unissued. The watermark passes the ack's offsets only once every earlier batch
//! on the partition is delivered, so the committed offset passes a marker only
//! once every record below it is acknowledged.
//!
//! The lane returns such a batch only once every batch it issued has reached a
//! watermark. Until then it keeps polling and serving markers, and one batch then
//! covers them all, so markers behind a batch the sink has not acknowledged take
//! no room under the pending ceiling and leave the lane polling.

use crate::client::{message_epoch, offset_to_retire, read_position};
use crate::context::SourceContext;
use crate::epoch::{EpochCache, log_first_below};
use rdkafka::bindings::{self as rdsys, rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR};
use rdkafka::consumer::base_consumer::PartitionQueue;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::error::KafkaError;
use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, TopicPartitionList};
use spate_core::checkpoint::{AckIssuer, AckRef};
use spate_core::error::SourceError;
use spate_core::record::{
    AttributeSource, Attributes, Header, NO_EVENT_TIME_MS, OwnedAttributes, PartitionId, RawPayload,
};
use spate_core::source::{LaneId, PayloadBatch, SourceLane};
use std::ffi::CStr;
#[cfg(test)]
use std::sync::atomic::AtomicU32;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// How many zero-timeout empty returns pass between position reads. A thread
/// with a busy sibling lane never polls this one with a timeout, so without this
/// an idle partition would hold its marker. It bounds how many sibling batches
/// that wait lasts, and has no measured basis.
const ZERO_TIMEOUT_READ_EVERY: u32 = 256;

/// What a lane shares with the source for its partition.
#[derive(Debug)]
pub(crate) struct Shared {
    /// The latest watermark the source was asked to store.
    pub(crate) watermark: AtomicI64,
    /// The leader epoch at each batch end the lane issued, for the epoch a
    /// commit carries.
    pub(crate) epochs: Mutex<EpochCache>,
    /// The committed offset the assignment started at, where the group had
    /// one.
    pub(crate) committed: Option<i64>,
    /// A batch of the lane started below `committed`: the partition was read
    /// from an earlier offset, such as the log start, a reset or a
    /// truncation.
    pub(crate) read_below: AtomicBool,
    /// Polls of the partition's queue. A poll frees the fetch responses held
    /// for the transaction markers ahead of its first record, so the source
    /// counts a pause only across a stretch with no poll.
    pub(crate) polls: AtomicU64,
}

impl Shared {
    /// A partition with no watermark yet, starting at `committed` with leader
    /// epoch `epoch`.
    pub(crate) fn new(committed: Option<i64>, epoch: i32) -> Shared {
        let mut epochs = EpochCache::default();
        if let Some(start) = committed {
            epochs.observe(start - 1, epoch);
        }
        Shared {
            watermark: AtomicI64::new(i64::MIN),
            epochs: Mutex::new(epochs),
            committed,
            read_below: AtomicBool::new(false),
            polls: AtomicU64::new(0),
        }
    }

    /// Record that `offset` carries `epoch`. `noted` is the caller's copy of
    /// the last epoch it recorded and where, so the lock is taken only when the
    /// epoch changes or the offset moves below it.
    fn note(&self, noted: &mut Option<(i64, i32)>, offset: i64, epoch: i32) {
        if epoch < 0 {
            return;
        }
        if let Some((last_offset, last_epoch)) = *noted
            && last_epoch == epoch
            && offset >= last_offset
        {
            return;
        }
        self.epochs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .observe(offset, epoch);
        *noted = Some((offset, epoch));
    }

    /// The leader epoch of the record before `watermark`, and forgets the
    /// epochs below it.
    pub(crate) fn epoch_before(&self, watermark: i64) -> i32 {
        let mut epochs = self
            .epochs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let epoch = epochs.at(watermark - 1);
        epochs.prune_below(watermark - 1);
        epoch
    }
}

/// One assigned partition's pollable queue.
pub struct KafkaLane {
    id: LaneId,
    partition: PartitionId,
    // Declared before `queue`: the messages are destroyed while the consumer
    // behind the queue is still alive.
    held: Vec<Held>,
    /// What each payload reports as its attributes.
    report: Report,
    queue: PartitionQueue<SourceContext>,
    consumer: Arc<BaseConsumer<SourceContext>>,
    issuer: AckIssuer,
    /// An error the queue returned after the batch's first message. librdkafka
    /// may queue it once and fetch past it, so the next poll returns it.
    pending: Option<SourceError>,
    /// This lane's partition, the one element [`read_position`] fills.
    position: TopicPartitionList,
    /// One past the last offset this lane issued.
    covered_to: Option<i64>,
    /// The watermark and epochs this lane shares with the source.
    shared: Arc<Shared>,
    /// The last offset and epoch noted in `shared`'s epochs, so the lock is
    /// taken only when the epoch changes or the offset moves back.
    noted: Option<(i64, i32)>,
    /// Whether the first batch was checked against the committed offset.
    first_checked: bool,
    /// A poll failed since the last record. An error does not move the
    /// position, so a later marker moves it past the offsets that failed.
    saw_error: bool,
    /// Zero-timeout empty returns since the last read.
    empty_returns: u32,
}

impl std::fmt::Debug for KafkaLane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaLane")
            .field("id", &self.id)
            .field("partition", &self.partition)
            .field("held", &self.held.len())
            .finish_non_exhaustive()
    }
}

impl KafkaLane {
    #[expect(
        clippy::too_many_arguments,
        reason = "assembled in one place by the source's accept"
    )]
    pub(crate) fn new(
        id: LaneId,
        partition: PartitionId,
        queue: PartitionQueue<SourceContext>,
        consumer: Arc<BaseConsumer<SourceContext>>,
        issuer: AckIssuer,
        position: TopicPartitionList,
        shared: Arc<Shared>,
        report: Report,
    ) -> Self {
        KafkaLane {
            id,
            partition,
            held: Vec::new(),
            report,
            queue,
            consumer,
            issuer,
            pending: None,
            position,
            covered_to: None,
            shared,
            noted: None,
            first_checked: false,
            saw_error: false,
            empty_returns: 0,
        }
    }

    /// The batch issuing an ack through `last_offset`, over whatever `held`
    /// carries.
    fn issue_batch(&mut self, last_offset: i64) -> KafkaBatch<'_> {
        let ack = self.issuer.issue(self.partition, last_offset);
        KafkaBatch {
            msgs: &self.held,
            report: &self.report,
            idx: 0,
            ack,
            partition: self.partition,
        }
    }

    /// The batch with no payloads retiring offsets past what this lane issued,
    /// when an empty return finds any. `held` is empty here.
    fn retire_offsets(&mut self, timeout: Duration) -> Option<KafkaBatch<'_>> {
        if self.saw_error
            || self.consumer.context().rewound()
            || !issued_batches_settled(
                self.covered_to,
                self.shared.watermark.load(Ordering::Acquire),
            )
            || !read_is_due(timeout, &mut self.empty_returns)
        {
            return None;
        }
        let (position, epoch) = read_position(&self.consumer, &mut self.position);
        let last_offset = offset_to_retire(position, self.covered_to)?;
        self.note_epoch(last_offset, epoch);
        self.covered_to = Some(last_offset + 1);
        tracing::debug!(
            partition = self.partition.0,
            last_offset,
            "retiring offsets that hold no record"
        );
        Some(self.issue_batch(last_offset))
    }

    /// Record that the offset an issued batch ends at carries `epoch`. A
    /// watermark is always one past a batch end, so the commit reads the
    /// epoch of the record before it from these.
    fn note_epoch(&mut self, offset: i64, epoch: i32) {
        self.shared.note(&mut self.noted, offset, epoch);
    }

    /// Record a batch that starts below the committed offset the assignment
    /// started at, and log it when it is the assignment's first batch.
    fn check_below(&mut self, first: i64) {
        let first_batch = !std::mem::replace(&mut self.first_checked, true);
        if let Some(committed) = self.shared.committed
            && first < committed
        {
            self.shared.read_below.store(true, Ordering::Relaxed);
            if first_batch && let Some(elem) = self.position.elements().first() {
                log_first_below(elem.topic(), elem.partition(), committed, first);
            }
        }
    }

    /// The fatal error for a record at `i64::MAX`. The position that commits
    /// past a record is one above its offset, and none exists above this one,
    /// so the record is refused and the partition replays from its last
    /// commit.
    fn top_of_range(&self) -> SourceError {
        SourceError::fatal(format!(
            "partition {}: the broker returned a record at offset {}, the top of the offset \
             range, which leaves no position to commit past it",
            self.partition.0,
            i64::MAX
        ))
    }

    /// The source error for a queue error, read on the thread that polled
    /// the queue, where librdkafka's error callback left its text.
    fn poll_error(&self, e: &KafkaError) -> SourceError {
        let text = e
            .rdkafka_error_code()
            .and_then(|code| self.consumer.context().take_error(code));
        crate::error::poll_error(
            &format!("partition {} poll", self.partition.0),
            e,
            // Post-startup: a lane exists only once its partition is assigned.
            true,
            text.as_deref(),
        )
    }
}

/// Whether every batch a lane issued, through `covered_to`, has reached
/// `watermark`. A lane that has issued nothing has nothing to wait for, and a
/// watermark past `covered_to` predates a rewind and says nothing of what the lane
/// issued since.
fn issued_batches_settled(covered_to: Option<i64>, watermark: i64) -> bool {
    covered_to.is_none_or(|covered| watermark == covered)
}

/// Whether an empty return from a poll of `timeout` reads the position. Every
/// return that may have blocked reads, and a zero-timeout one reads once per
/// [`ZERO_TIMEOUT_READ_EVERY`], counted in `empty_returns`.
fn read_is_due(timeout: Duration, empty_returns: &mut u32) -> bool {
    if !timeout.is_zero() {
        return true;
    }
    *empty_returns += 1;
    if *empty_returns < ZERO_TIMEOUT_READ_EVERY {
        return false;
    }
    *empty_returns = 0;
    true
}

#[cfg(test)]
impl KafkaLane {
    /// Treat the offsets this lane issued as not issued, so the next empty return
    /// finds them past what it covers, as it finds a marker.
    pub(crate) fn forget_issued(&mut self) {
        self.covered_to = None;
    }
}

/// Erase a borrowed message's phantom lifetime so the lane can own it.
///
/// # Safety
///
/// `BorrowedMessage<'a>` is
/// `{ ptr: NativePtr<RDKafkaMessage>, _event: Arc<NativeEvent>,
/// _owner: PhantomData<&'a u8> }`. The `'a` parameter affects no layout and
/// no drop behavior, so transmuting the lifetime is sound. Validity of
/// the message memory is self-contained: its `Arc` keeps the native event
/// alive through the message's drop. The lane keeps the consumer alive
/// through `queue` (which holds a consumer `Arc`), with `held` declared
/// to drop first.
unsafe fn erase_lifetime(msg: BorrowedMessage<'_>) -> BorrowedMessage<'static> {
    // SAFETY: lifetime-only transmute; see function docs.
    unsafe { std::mem::transmute::<BorrowedMessage<'_>, BorrowedMessage<'static>>(msg) }
}

impl SourceLane for KafkaLane {
    type Batch<'a> = KafkaBatch<'a>;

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
    ) -> Result<Option<Self::Batch<'_>>, SourceError> {
        self.held.clear();
        if let Some(e) = self.pending.take() {
            self.saw_error = true;
            return Err(e);
        }

        self.shared.polls.fetch_add(1, Ordering::Relaxed);
        // First message: block up to `timeout` (idle lanes must not spin).
        match self.queue.poll(timeout) {
            None => return Ok(self.retire_offsets(timeout)),
            Some(Err(e)) => {
                self.saw_error = true;
                return Err(self.poll_error(&e));
            }
            Some(Ok(msg)) if msg.offset() == i64::MAX => {
                self.saw_error = true;
                return Err(self.top_of_range());
            }
            Some(Ok(msg)) => {
                // SAFETY: see `erase_lifetime`; the queue (and through it
                // the consumer) outlives `held` within this lane.
                self.held.push(Held::new(unsafe { erase_lifetime(msg) }));
            }
        }
        while self.held.len() < max_records {
            match self.queue.poll(Duration::ZERO) {
                Some(Ok(msg)) if msg.offset() == i64::MAX => {
                    self.pending = Some(self.top_of_range());
                    break;
                }
                Some(Ok(msg)) => {
                    // SAFETY: as above.
                    self.held.push(Held::new(unsafe { erase_lifetime(msg) }));
                }
                Some(Err(e)) => {
                    self.pending = Some(self.poll_error(&e));
                    break;
                }
                None => break,
            }
        }

        let last = &self
            .held
            .last()
            .expect("batch has at least the first message")
            .msg;
        let (last_offset, epoch) = (last.offset(), message_epoch(last));
        let first = self.held[0].msg.offset();
        self.note_epoch(last_offset, epoch);
        self.check_below(first);
        self.covered_to = Some(last_offset.saturating_add(1));
        self.saw_error = false;
        Ok(Some(self.issue_batch(last_offset)))
    }

    fn release_batch(&mut self) {
        // Each message keeps its whole fetch response alive.
        self.held.clear();
    }
}

/// One poll's worth of messages, borrowed from the lane. A batch retiring
/// offsets that hold no record has no messages.
#[derive(Debug)]
pub struct KafkaBatch<'a> {
    msgs: &'a [Held],
    report: &'a Report,
    idx: usize,
    ack: AckRef,
    partition: PartitionId,
}

impl<'a> PayloadBatch<'a> for KafkaBatch<'a> {
    fn next_payload(&mut self) -> Option<RawPayload<'a>> {
        let held = self.msgs.get(self.idx)?;
        self.idx += 1;
        let msg = &held.msg;
        let attributes = match self.report {
            Report::Topic(topic) => Attributes::new(topic),
            Report::Headers => Attributes::new(held),
        };
        Some(
            RawPayload::new(
                msg.payload().unwrap_or(&[]),
                self.partition,
                msg.offset(),
                msg.timestamp().to_millis().unwrap_or(NO_EVENT_TIME_MS),
            )
            .with_key(msg.key())
            .with_attributes(attributes),
        )
    }

    fn ack(&self) -> &AckRef {
        &self.ack
    }
}

#[cfg(test)]
impl KafkaBatch<'_> {
    /// How many messages the batch holds.
    pub(crate) fn messages(&self) -> usize {
        self.msgs.len()
    }

    /// The held entry of the batch's `index`th message, read directly.
    pub(crate) fn held(&self, index: usize) -> &dyn AttributeSource {
        &self.msgs[index]
    }

    /// How many times the batch's messages asked librdkafka for their header
    /// lists.
    pub(crate) fn header_reads(&self) -> u32 {
        self.msgs
            .iter()
            .map(|held| held.header_reads.load(Ordering::Relaxed))
            .sum()
    }
}

/// What a lane's payloads report as their attributes, chosen by the source's
/// `headers` setting.
#[derive(Debug)]
pub(crate) enum Report {
    /// The configured topic alone. No message's header block is read.
    Topic(OwnedAttributes),
    /// Each message's headers and topic, read from the message.
    Headers,
}

impl Report {
    pub(crate) fn new(headers: bool, topic: &str) -> Report {
        if headers {
            Report::Headers
        } else {
            Report::Topic(OwnedAttributes::new().with_topic(topic))
        }
    }
}

/// A polled message and whether its header block has been read.
#[derive(Debug)]
struct Held {
    msg: BorrowedMessage<'static>,
    /// Set by the first header read: whether the block parsed. librdkafka
    /// writes the parsed list into the message with no lock, so the parse
    /// runs once, and a block that failed is not parsed again.
    parsed: OnceLock<bool>,
    /// How many times librdkafka was asked for the header list.
    #[cfg(test)]
    header_reads: AtomicU32,
}

impl Held {
    fn new(msg: BorrowedMessage<'static>) -> Held {
        Held {
            msg,
            parsed: OnceLock::new(),
            #[cfg(test)]
            header_reads: AtomicU32::new(0),
        }
    }

    /// The message's parsed header list, parsing the block on the first call.
    /// `None` when the message has no header block or it failed to parse.
    fn header_list(&self) -> Option<*const rdsys::rd_kafka_headers_t> {
        let read = || {
            #[cfg(test)]
            self.header_reads.fetch_add(1, Ordering::Relaxed);
            let mut list = std::ptr::null_mut();
            // SAFETY: the message is live while `self` is. The client writes
            // the parsed list into the message only on the first call, which
            // runs inside `parsed`'s initializer, so no other read races it.
            let err = unsafe { rdsys::rd_kafka_message_headers(self.msg.ptr(), &raw mut list) };
            (err == RD_KAFKA_RESP_ERR_NO_ERROR).then_some(list.cast_const())
        };
        if !*self.parsed.get_or_init(|| read().is_some()) {
            return None;
        }
        read()
    }
}

impl AttributeSource for Held {
    fn header_count(&self) -> usize {
        // SAFETY: the message owns the list and frees it only when destroyed.
        self.header_list()
            .map_or(0, |list| unsafe { rdsys::rd_kafka_header_cnt(list) })
    }

    fn header(&self, index: usize) -> Option<Header<'_>> {
        let list = self.header_list()?;
        // The client casts the index to `int`, so an index past the count
        // could wrap onto a header.
        // SAFETY: as in `header_count`.
        if index >= unsafe { rdsys::rd_kafka_header_cnt(list) } {
            return None;
        }
        let (mut name, mut value, mut size) = (std::ptr::null(), std::ptr::null(), 0);
        // SAFETY: as in `header_count`; the index is below the count, and the
        // out pointers are written only on success.
        let err = unsafe {
            rdsys::rd_kafka_header_get_all(
                list,
                index,
                &raw mut name,
                &raw mut value,
                &raw mut size,
            )
        };
        if err != RD_KAFKA_RESP_ERR_NO_ERROR {
            return None;
        }
        // SAFETY: on success the name points into the header the list holds,
        // with a trailing NUL. The client gives no length, so a name holding a
        // NUL reads up to it.
        let name = unsafe { CStr::from_ptr(name) }.to_bytes();
        let value = if value.is_null() {
            None
        } else {
            // SAFETY: a value that is not null is `size` bytes in the list.
            Some(unsafe { std::slice::from_raw_parts(value.cast::<u8>(), size) })
        };
        Some(Header { name, value })
    }

    fn topic(&self) -> Option<&str> {
        let topic = self.msg.topic_ptr();
        // Only a message with no partition lacks a topic object, and a
        // partition queue delivers none.
        if topic.is_null() {
            return None;
        }
        // SAFETY: the message holds a reference on its topic object until it
        // is destroyed, and the topic's name is NUL-terminated.
        unsafe { CStr::from_ptr(rdsys::rd_kafka_topic_name(topic)) }
            .to_str()
            .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::KafkaSourceConfig;
    use crate::context::SourceHooks;
    use proptest::prelude::*;
    use rdkafka::Offset;
    use rdkafka::error::RDKafkaErrorCode;
    use spate_core::checkpoint::Checkpointer;
    use spate_core::error::ErrorClass;
    use spate_core::source::SourceCtx;

    /// A noted epoch reaches the cache when it changes or its offset moves
    /// below the last one noted, and an epoch below 0 is ignored.
    #[test]
    fn a_lane_notes_an_epoch_when_it_changes_or_moves_down() {
        let shared = Shared::new(None, -1);
        let mut noted = None;
        shared.note(&mut noted, 4, -1);
        assert_eq!(noted, None);
        shared.note(&mut noted, 4, 1);
        shared.note(&mut noted, 9, 2);
        assert_eq!(noted, Some((9, 2)));
        assert_eq!(shared.epochs.lock().expect("epochs").at(9), 2);
        // The log diverged below the last noted offset: the entry above goes.
        shared.note(&mut noted, 6, 2);
        let epochs = shared.epochs.lock().expect("epochs");
        assert_eq!((epochs.at(5), epochs.at(6), epochs.at(9)), (1, 2, 2));
        drop(epochs);
        assert_eq!(noted, Some((6, 2)));
        // The same epoch further on changes nothing.
        shared.note(&mut noted, 20, 2);
        assert_eq!(noted, Some((6, 2)));
    }

    /// A watermark commits the epoch of the record before it, and a repeated
    /// commit of the same watermark reads the same epoch.
    #[test]
    fn a_watermark_takes_the_epoch_of_the_record_before_it() {
        let shared = Shared::new(Some(5), 1);
        let mut noted = None;
        shared.note(&mut noted, 9, 2);
        assert_eq!(shared.epoch_before(9), 1);
        assert_eq!(shared.epoch_before(9), 1);
        assert_eq!(shared.epoch_before(10), 2);
        assert_eq!(shared.epoch_before(i64::MIN + 1), -1);
    }

    /// A lane waits for every batch it issued to reach a watermark, and one that
    /// has issued nothing waits for nothing. Regression for #1709.
    #[test]
    fn a_lane_waits_for_what_it_issued_to_reach_a_watermark() {
        assert!(issued_batches_settled(None, i64::MIN));
        assert!(!issued_batches_settled(Some(5), 4));
        assert!(issued_batches_settled(Some(5), 5));
        assert!(!issued_batches_settled(Some(5), 6));
    }

    /// A return that may have blocked always reads. A zero-timeout one reads
    /// every [`ZERO_TIMEOUT_READ_EVERY`], so a lane beside a busy sibling still
    /// reads. Regression for #1709.
    #[test]
    fn the_read_is_due_on_a_blocking_return_and_every_nth_zero_timeout() {
        let mut empty = 0;
        assert!(read_is_due(Duration::from_millis(1), &mut empty));
        assert_eq!(empty, 0);
        for _ in 1..ZERO_TIMEOUT_READ_EVERY {
            assert!(!read_is_due(Duration::ZERO, &mut empty));
        }
        assert!(read_is_due(Duration::ZERO, &mut empty));
        assert!(
            !read_is_due(Duration::ZERO, &mut empty),
            "the count restarts"
        );
    }

    proptest! {
        /// However records and gaps interleave and however many records are
        /// acknowledged, the watermark stops at or below the first record not
        /// acknowledged. Regression for #1709.
        #[test]
        fn a_commit_never_passes_an_unacknowledged_record(
            gaps in proptest::collection::vec(0i64..4, 1..24),
            trailing in 0i64..4,
            acknowledged in any::<proptest::sample::Index>(),
        ) {
            let partition = PartitionId(0);
            let mut cp = Checkpointer::new();
            let mut issuer = cp.handle();
            cp.begin_epoch(&[partition], 1);

            let mut issue = |offset| {
                let ack = issuer.issue(partition, offset);
                ack.accept_for_test();
                ack
            };
            let mut covered = None;
            let mut records = Vec::new();
            let mut retiring = Vec::new();
            let mut next = 0;
            for gap in gaps {
                let offset = next + gap;
                if let Some(last) = offset_to_retire(Offset::Offset(offset), covered) {
                    retiring.push(issue(last));
                }
                records.push((offset, issue(offset)));
                covered = Some(offset + 1);
                next = offset + 1;
            }
            if let Some(last) = offset_to_retire(Offset::Offset(next + trailing), covered) {
                retiring.push(issue(last));
            }
            drop(retiring);

            let split = acknowledged.index(records.len() + 1);
            let held = records.split_off(split);
            drop(records);
            cp.drain();
            let watermark = cp.take_watermarks().last().map_or(0, |(_, w)| *w);
            match held.first() {
                Some((first, _)) => prop_assert!(watermark <= *first, "{watermark} past {first}"),
                None => prop_assert_eq!(watermark, next + trailing),
            }
        }
    }

    /// The parse state each held message carries outside tests fits in two
    /// words; its size depends on the platform's `OnceLock`.
    #[test]
    fn the_parse_state_is_at_most_two_words() {
        let size = size_of::<OnceLock<bool>>();
        assert!(size <= 2 * size_of::<usize>(), "{size} bytes");
    }

    /// A lane's `UnknownTopicOrPartition` is fatal, and its reason names the
    /// partition the lane polls.
    #[test]
    fn a_lane_poll_error_is_fatal_and_names_its_partition() {
        let cfg = KafkaSourceConfig::new("orders", "g");
        let store = crate::KafkaStoreConfig::new(crate::testutil::refused_broker());
        let role = crate::config::Consumer::member(&cfg, 0);
        let consumer: BaseConsumer<SourceContext> = cfg
            .base(&store, false)
            .create(&role, SourceHooks::default())
            .expect("consumer");
        let consumer = Arc::new(consumer);
        let mut position = TopicPartitionList::new();
        position.add_partition("orders", 3);
        consumer.assign(&position).expect("local assign");
        let queue = consumer
            .split_partition_queue("orders", 3)
            .expect("partition queue");
        let cp = Checkpointer::new();
        let lane = KafkaLane::new(
            LaneId(0),
            PartitionId(3),
            queue,
            Arc::clone(&consumer),
            SourceCtx::new(cp.handle()).issuer,
            position,
            Arc::new(Shared::new(None, -1)),
            Report::new(false, "orders"),
        );
        let err = lane.poll_error(&KafkaError::MessageConsumption(
            RDKafkaErrorCode::UnknownTopicOrPartition,
        ));
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert!(
            spate_core::error::chain(&err).contains("partition 3 poll: "),
            "{err}"
        );
    }
}
