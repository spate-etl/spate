//! The one constructor for every Kafka client this crate builds: the shared
//! librdkafka configuration, the passthrough denylist derived from it, and
//! the context every client runs under.
//!
//! A client's configuration is built in one order: the defaults the
//! passthrough may replace, then the passthrough (the store's `rdkafka:`
//! merged with the component's), then the properties the framework owns. An owned property wins over the same key string. Its
//! aliases and `topic.`-prefixed twins are refused at load instead, because
//! `ClientConfig` applies its keys in hash order and either spelling could
//! land last.
//!
//! Each role declares its owned properties once, through [`Keys`]. The same
//! declarations set the properties on the client and decide which
//! passthrough keys [`Base::denied`] refuses, so a role cannot set a property
//! without refusing it in the passthrough.

use crate::error::redacted_client_error;
use rdkafka::client::{Client, ClientContext};
use rdkafka::config::{FromClientConfigAndContext, RDKafkaLogLevel};
use rdkafka::consumer::{BaseConsumer, Consumer as _, ConsumerContext};
use rdkafka::error::{IsError as _, KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::BorrowedMessage;
use rdkafka::producer::{DeliveryResult, ProducerContext};
use rdkafka::statistics::Statistics;
use rdkafka::topic_partition_list::TopicPartitionListElem;
use rdkafka::types::RDKafkaRespErr;
use rdkafka::util::IntoOpaque;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use spate_core::clock::{Clock as _, SystemClock};
use spate_core::config::{
    ConfigError, Denylist, DurationBounds, ReservedKeyError, Secret, SectionPath, check_duration,
};
use spate_core::error::{REPLY_TEXT_MAX_CHARS, capped_list, cut_to};
use spate_core::hash::FastSet;
use spate_core::task::spawn_thread;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ffi::{CStr, CString};
use std::fmt;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

/// How long dropping a client may hold the thread that drops it.
pub(crate) const CLOSE_WAIT: Duration = Duration::from_secs(10);

/// Drop `clients` on a thread of their own, and wait up to `wait` for the
/// drop to end. Returns whether it ended in time. A drop which panics counts
/// as ended, and `spawn_thread` logs the panic.
///
/// A consumer's close can wait with no bound, as on a silent group
/// coordinator, behind an unanswered commit, or after a fatal error leaves
/// librdkafka's group running. The thread then ends when the close does, or
/// with the process.
pub(crate) fn close_in_background<T: Send + 'static>(clients: T, wait: Duration) -> bool {
    match spawn_thread("spate-kafka-close", move || drop(clients)) {
        Ok(thread) => thread
            .join_by(SystemClock.now() + wait, &SystemClock)
            .is_some(),
        // The refused closure, and the clients in it, dropped here.
        Err(e) => {
            tracing::warn!(error = %e, "could not start the clients' close");
            true
        }
    }
}

/// The longest the committed-offset read before an assignment may take.
pub(crate) const COMMITTED_LOOKUP_MAX: Duration = Duration::from_secs(10);

/// librdkafka's default `max.poll.interval.ms`.
const DEFAULT_MAX_POLL_INTERVAL: Duration = Duration::from_secs(300);

/// The bound on the committed-offset read made before each assignment, for
/// a consumer configured by `cc`: a quarter of its `max.poll.interval.ms`,
/// at most 10 s. librdkafka's poll-interval clock keeps running during the
/// read, and a member that outlasts the interval leaves the group.
///
/// The interval is read back from librdkafka, which takes spellings a plain
/// parse refuses, such as `8000ms`. The Kafka feed's consumer thread waits
/// for a commit's answer up to the same bound, for the same reason.
pub(crate) fn committed_lookup_timeout(cc: &ClientConfig) -> Duration {
    let max_poll = cc
        .create_native_config()
        .ok()
        .and_then(|native| native.get("max.poll.interval.ms").ok())
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(DEFAULT_MAX_POLL_INTERVAL, Duration::from_millis);
    (max_poll / 4).min(COMMITTED_LOOKUP_MAX)
}

/// Whether the client names its rack (`client.rack`), which lets a broker
/// send its fetches to a follower (KIP-392).
pub(crate) fn fetches_from_followers(cc: &ClientConfig) -> bool {
    cc.get("client.rack").is_some_and(|rack| !rack.is_empty())
}

/// Global librdkafka properties whose names start with `topic.`. librdkafka
/// looks a name up as a global property before it strips `topic.`, so these
/// keep their prefix.
const GLOBAL_TOPIC_PROPERTIES: [&str; 6] = [
    "topic.metadata.refresh.interval.ms",
    "topic.metadata.refresh.fast.interval.ms",
    "topic.metadata.refresh.fast.cnt",
    "topic.metadata.refresh.sparse",
    "topic.metadata.propagation.max.ms",
    "topic.blacklist",
];

/// librdkafka's aliases that a passthrough can set, outside TLS and SASL,
/// each with the name librdkafka writes it to.
const ALIASES: [(&str, &str); 8] = [
    ("bootstrap.servers", "metadata.broker.list"),
    ("acks", "request.required.acks"),
    ("delivery.timeout.ms", "message.timeout.ms"),
    ("compression.type", "compression.codec"),
    ("linger.ms", "queue.buffering.max.ms"),
    ("retries", "message.send.max.retries"),
    ("max.in.flight", "max.in.flight.requests.per.connection"),
    ("max.partition.fetch.bytes", "fetch.message.max.bytes"),
];

/// The longest topic name Apache Kafka and Redpanda accept. It also keeps a
/// name inside librdkafka's 512-byte limit, past which rdkafka's
/// `fetch_metadata` unwraps a NULL handle and panics the thread.
const MAX_TOPIC_NAME_LEN: usize = 249;

/// Checks `topic` against the naming rule Apache Kafka and Redpanda share: not
/// empty, not `.` or `..`, and at most [`MAX_TOPIC_NAME_LEN`] characters, each
/// an ASCII letter or digit, `.`, `_` or `-`.
///
/// # Errors
///
/// The reason, without the key, for the caller to anchor at its topic key.
pub(crate) fn check_topic_name(topic: &str) -> Result<(), String> {
    if topic.is_empty() {
        return Err("must not be empty".to_string());
    }
    if topic == "." || topic == ".." {
        return Err("must not be `.` or `..`".to_string());
    }
    if let Some(c) = topic
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
    {
        return Err(format!(
            "holds {c:?}; a topic name takes only ASCII letters, digits, `.`, `_` and `-`"
        ));
    }
    if topic.len() > MAX_TOPIC_NAME_LEN {
        return Err(format!(
            "is longer than {MAX_TOPIC_NAME_LEN} characters, the brokers' limit"
        ));
    }
    Ok(())
}

/// The librdkafka property `key` writes, under one spelling per property:
/// `topic.` stripped from a topic property and an alias replaced by its
/// target. Names match case-sensitively, as librdkafka's do.
pub(crate) fn canonical(key: &str) -> &str {
    if GLOBAL_TOPIC_PROPERTIES.contains(&key) {
        return key;
    }
    let name = key.strip_prefix("topic.").unwrap_or(key);
    // In topic scope `enable.auto.commit` is librdkafka's alias of the topic
    // property `auto.commit.enable`, distinct from the global one.
    if name != key && name == "enable.auto.commit" {
        return "auto.commit.enable";
    }
    ALIASES
        .iter()
        .find(|(alias, _)| *alias == name)
        .map_or(name, |(_, target)| target)
}

/// Whether `timeout` is in librdkafka's `message.timeout.ms` range of 1ms to
/// `i32::MAX` milliseconds.
///
/// librdkafka reads the timeout in whole milliseconds and reads `0` as no
/// timeout, so a positive value under a millisecond would remove the bound.
///
/// # Errors
///
/// The reason, without the key, for the caller to anchor at its timeout key.
pub(crate) fn check_message_timeout(timeout: Duration) -> Result<(), String> {
    const MESSAGE_TIMEOUT: DurationBounds = DurationBounds::at_least(Duration::from_millis(1))
        .at_most(Duration::from_millis(i32::MAX as u64));
    check_duration(timeout, MESSAGE_TIMEOUT).map_err(|e| {
        format!("{e}: librdkafka reads whole milliseconds up to i32::MAX and reads 0 as no timeout")
    })
}

/// One client's place in a connector: its `client.id` suffix, whether it
/// reports statistics, and the properties it owns.
pub(crate) trait Role {
    /// The role's name in the default `client.id`, such as `consumer`.
    fn name(&self) -> &'static str;

    /// Whether the client emits statistics at the section's
    /// `statistics_interval`.
    fn statistics(&self) -> bool;

    /// The client's index among identical clients of one section, appended to
    /// its `client.id` as `-<k>`. `None` for a role built once.
    fn instance(&self) -> Option<usize> {
        None
    }

    /// librdkafka properties this role sets unless the passthrough sets them.
    fn defaults(&self) -> &'static [(&'static str, &'static str)] {
        &[]
    }

    /// Declare the properties this role owns beyond the base.
    fn declare(&self, keys: &mut Keys<'_>);
}

/// The recorder a [`Role`] declares its owned properties through. Building a
/// client sets each property; validating a passthrough records only which
/// keys are owned.
pub(crate) struct Keys<'c> {
    config: Option<&'c mut ClientConfig>,
    owned: Vec<(&'static str, &'static str)>,
}

impl Keys<'_> {
    /// Own `key`: set it to `value` after the passthrough, and refuse it,
    /// with `why`, in the passthrough.
    pub(crate) fn own(&mut self, key: &'static str, value: &str, why: &'static str) {
        self.own_if(true, key, || value.to_owned(), why);
    }

    /// Own `key` whether or not `set` holds, and set it only when it does.
    pub(crate) fn own_if(
        &mut self,
        set: bool,
        key: &'static str,
        value: impl FnOnce() -> String,
        why: &'static str,
    ) {
        self.owned.push((key, why));
        if set && let Some(cc) = self.config.as_deref_mut() {
            cc.set(key, value());
        }
    }

    /// Refuse `key` in the passthrough without setting it.
    pub(crate) fn forbid(&mut self, key: &'static str, why: &'static str) {
        self.owned.push((key, why));
    }

    /// Set `key` without owning it, from a typed field or as a rewrite of a
    /// passthrough value. The passthrough may still name it, and the section
    /// checks that conflict itself.
    pub(crate) fn set(&mut self, key: &str, value: &str) {
        if let Some(cc) = self.config.as_deref_mut() {
            cc.set(key, value);
        }
    }
}

/// The first key of `rdkafka` that `keys` owns, under any spelling.
fn check_owned(keys: &Keys<'_>, rdkafka: &Passthrough) -> Result<(), ReservedKeyError> {
    Denylist::new(&keys.owned)
        .normalized_by(|key| Cow::Borrowed(canonical(key)), "librdkafka property")
        .check("rdkafka", rdkafka.keys())
}

/// The first key of a store's `rdkafka` that every role owns, under any
/// spelling. `root_ca` is whether the store sets `tls.root_ca`.
///
/// # Errors
///
/// The [`ReservedKeyError`] naming that key and why the framework owns it.
pub(crate) fn store_denied(rdkafka: &Passthrough, root_ca: bool) -> Result<(), ReservedKeyError> {
    let base = Base {
        section: COMPONENT_TYPE,
        brokers: "",
        rdkafka: Cow::Borrowed(rdkafka),
        statistics_interval: Duration::ZERO,
        openssl_env: false,
        root_ca,
        ca_pem: None,
    };
    let mut keys = Keys {
        config: None,
        owned: Vec::new(),
    };
    base.declare_shared(&mut keys, false);
    check_owned(&keys, rdkafka)
}

/// A store's librdkafka properties, or a component's merged over them. Its
/// values are [`Secret`], as a store's can carry credentials.
pub(crate) type Passthrough = BTreeMap<String, Secret>;

/// A component's own `rdkafka` as a [`Passthrough`].
pub(crate) fn passthrough(own: &BTreeMap<String, String>) -> Passthrough {
    own.iter()
        .map(|(k, v)| (k.clone(), Secret::from(v.as_str())))
        .collect()
}

/// The passthrough a component's clients read: `merged`, the store's map with
/// the component's merged over it, once it is known, and `own`, the
/// component's map alone, before.
pub(crate) fn passthrough_or<'a>(
    merged: Option<&'a Passthrough>,
    own: &BTreeMap<String, String>,
) -> Cow<'a, Passthrough> {
    match merged {
        Some(map) => Cow::Borrowed(map),
        None => Cow::Owned(passthrough(own)),
    }
}

/// The first property `wanted` matches and its value, read from `merged` as
/// [`passthrough_or`] reads it, else from `own`.
pub(crate) fn find_property<'a>(
    merged: Option<&'a Passthrough>,
    own: &'a BTreeMap<String, String>,
    wanted: impl Fn(&str) -> bool,
) -> Option<(&'a str, &'a str)> {
    match merged {
        Some(map) => map
            .iter()
            .find(|(key, _)| wanted(key))
            .map(|(key, value)| (key.as_str(), value.expose())),
        None => own
            .iter()
            .find(|(key, _)| wanted(key))
            .map(|(key, value)| (key.as_str(), value.as_str())),
    }
}

/// The store's `rdkafka` and a component's, merged into one passthrough.
///
/// `store_at` is the store's position and `at` the component's, such as
/// `stores.orders.kafka` and `source.kafka`.
///
/// # Errors
///
/// [`ConfigError::Component`] at the component's key when the two maps set
/// one librdkafka property, under any spelling.
pub(crate) fn merge_passthrough(
    store: &Passthrough,
    store_at: &SectionPath,
    own: &BTreeMap<String, String>,
    at: &SectionPath,
) -> Result<Passthrough, ConfigError> {
    for key in own.keys() {
        if let Some(theirs) = store.keys().find(|k| canonical(k) == canonical(key)) {
            return Err(at.invalid(
                &format!("rdkafka.\"{key}\""),
                format!(
                    "sets the same property as `{store_at}.rdkafka.\"{theirs}\"`; \
                     set it in one place"
                ),
            ));
        }
    }
    let mut merged = store.clone();
    merged.extend(passthrough(own));
    Ok(merged)
}

/// librdkafka's `statistics.interval.ms` range, with `0s` for off.
const STATISTICS_INTERVAL: DurationBounds = DurationBounds::at_least(Duration::from_millis(1))
    .at_most(Duration::from_hours(24))
    .or_zero();

/// The key that selects Kafka in a `source:`, `sink:` or `feed:` section.
pub(crate) const COMPONENT_TYPE: &str = "kafka";

/// What every client of one connector section shares: its store's brokers,
/// its passthrough and its statistics interval.
pub(crate) struct Base<'a> {
    /// The section's path in the pipeline configuration, such as
    /// `source.kafka`.
    pub(crate) section: &'static str,
    /// The store's `brokers`.
    pub(crate) brokers: &'a str,
    /// The passthrough: the store's `rdkafka` merged with the component's,
    /// or one of the two maps alone where a check reads it.
    pub(crate) rdkafka: Cow<'a, Passthrough>,
    pub(crate) statistics_interval: Duration,
    /// Whether `SSL_CERT_FILE` or `SSL_CERT_DIR` is set, read once by the
    /// caller. On Linux, cargo exports both to every process it runs, so a
    /// test passes the value instead of reading it.
    pub(crate) openssl_env: bool,
    /// Whether the store sets `tls.root_ca`, which owns librdkafka's CA
    /// properties.
    pub(crate) root_ca: bool,
    /// The bundle the store's `tls.root_ca` builds, set as `ssl.ca.pem`.
    /// `None` where no client is built, as in validation.
    pub(crate) ca_pem: Option<&'a str>,
}

/// Why the passthrough may not name a CA property while `tls.root_ca` is set.
const ROOT_CA_CONFLICT: &str = "conflicts with the typed `tls.root_ca` field; set one, not both";

// Hand-written: `ca_pem` prints as its length.
impl fmt::Debug for Base<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Base {
            section,
            brokers,
            rdkafka,
            statistics_interval,
            openssl_env,
            root_ca,
            ca_pem,
        } = self;
        f.debug_struct("Base")
            .field("section", section)
            .field("brokers", brokers)
            .field("rdkafka", rdkafka)
            .field("statistics_interval", statistics_interval)
            .field("openssl_env", openssl_env)
            .field("root_ca", root_ca)
            .field("ca_pem_bytes", &ca_pem.map(str::len))
            .finish()
    }
}

impl<'a> Base<'a> {
    /// This base with `ca_pem`, the bundle the store's `tls.root_ca` built,
    /// for each client it creates.
    pub(crate) fn trusting(self, ca_pem: Option<&'a str>) -> Self {
        Base { ca_pem, ..self }
    }

    fn declare(&self, keys: &mut Keys<'_>, role: &dyn Role) {
        self.declare_shared(keys, role.statistics());
        role.declare(keys);
    }

    /// Declare the properties every role owns. `statistics.interval.ms` is
    /// owned whether or not `statistics` holds, and set only when it does.
    fn declare_shared(&self, keys: &mut Keys<'_>, statistics: bool) {
        keys.own(
            "bootstrap.servers",
            self.brokers,
            "owned by the store's typed `brokers` field",
        );
        keys.own(
            "allow.auto.create.topics",
            "false",
            "forced off: a write to, or a metadata read of, a missing topic \
             must fail, and never create the topic with the broker's defaults",
        );
        keys.own_if(
            statistics && !self.statistics_interval.is_zero(),
            "statistics.interval.ms",
            || self.statistics_interval.as_millis().to_string(),
            "owned by the component's typed `statistics_interval` field",
        );
        if self.root_ca {
            keys.own_if(
                self.ca_pem.is_some(),
                "ssl.ca.pem",
                || self.ca_pem.unwrap_or_default().to_owned(),
                ROOT_CA_CONFLICT,
            );
            for key in [
                "ssl.ca.location",
                "ssl.ca.certificate.stores",
                "enable.ssl.certificate.verification",
            ] {
                keys.forbid(key, ROOT_CA_CONFLICT);
            }
        }
    }

    /// The librdkafka configuration of `role`'s client.
    pub(crate) fn config(&self, role: &dyn Role) -> ClientConfig {
        let mut cc = new_config();
        // rdkafka reads the log facade by default; tracing filters these events.
        cc.set_log_level(RDKafkaLogLevel::Debug);
        // Before the passthrough, which replaces any of them it sets.
        for (key, value) in role.defaults() {
            cc.set(*key, *value);
        }
        for (k, v) in self.rdkafka.iter() {
            cc.set(k, v.expose());
        }
        crate::security::apply_ca_default(&mut cc, &self.rdkafka, self.root_ca, self.openssl_env);
        // librdkafka reads an empty value as unset and sends `rdkafka`.
        let passed = self
            .rdkafka
            .get("client.id")
            .map(Secret::expose)
            .filter(|v| !v.is_empty());
        let id = match (passed, role.instance()) {
            (Some(_), None) => None,
            (Some(id), Some(k)) => Some(format!("{id}-{k}")),
            (None, instance) => {
                let kind = self.section.split('.').next().unwrap_or(self.section);
                let id = format!("spate-{kind}-{}", role.name());
                Some(match instance {
                    Some(k) => format!("{id}-{k}"),
                    None => id,
                })
            }
        };
        if let Some(id) = id {
            cc.set("client.id", id);
        }
        self.declare(
            &mut Keys {
                config: Some(&mut cc),
                owned: Vec::new(),
            },
            role,
        );
        cc
    }

    /// The first passthrough key that any of `roles` owns, under any
    /// spelling.
    ///
    /// # Errors
    ///
    /// The [`ReservedKeyError`] naming that key and why the role owns it.
    pub(crate) fn denied(&self, roles: &[&dyn Role]) -> Result<(), ReservedKeyError> {
        let mut keys = Keys {
            config: None,
            owned: Vec::new(),
        };
        for role in roles {
            self.declare(&mut keys, *role);
        }
        check_owned(&keys, &self.rdkafka)
    }

    /// Whether `statistics_interval` is `0s` or in librdkafka's range of 1ms
    /// to 24h.
    ///
    /// librdkafka reads the interval in whole milliseconds and reads `0` as
    /// off, so a positive value under a millisecond would silently disable
    /// statistics.
    ///
    /// # Errors
    ///
    /// The reason, without the key, for the caller to anchor at
    /// `statistics_interval`.
    pub(crate) fn check_statistics_interval(&self) -> Result<(), String> {
        check_duration(self.statistics_interval, STATISTICS_INTERVAL).map_err(|e| {
            format!(
                "{e}: 0s disables statistics, and librdkafka reads whole milliseconds up to 24h"
            )
        })
    }

    /// Build `role`'s client under `hooks`.
    ///
    /// # Errors
    ///
    /// librdkafka's refusal, rendered without any property value.
    pub(crate) fn create<T, H>(&self, role: &dyn Role, hooks: H) -> Result<T, String>
    where
        H: Hooks,
        T: FromClientConfigAndContext<SpateContext<H>>,
    {
        construct(&self.config(role), SpateContext(hooks, role.instance()))
            .map_err(|e| redacted_client_error(&e))
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the one place a Kafka client configuration starts"
)]
fn new_config() -> ClientConfig {
    ClientConfig::new()
}

fn construct<T, C>(config: &ClientConfig, context: C) -> Result<T, KafkaError>
where
    C: ClientContext,
    T: FromClientConfigAndContext<C>,
{
    // Ahead of the first OpenSSL call, which librdkafka makes in the first client
    // whatever its protocol, this leaves OpenSSL 3's exit handler unregistered:
    // it frees state librdkafka's threads still use, which kills a process that
    // exits with a client alive. OpenSSL 4 has none, and a build against the
    // system OpenSSL can still link 3.
    #[cfg(feature = "tls")]
    openssl_sys::init();
    #[expect(
        clippy::disallowed_methods,
        reason = "the one place a Kafka client is built"
    )]
    T::from_config_and_context(config, context)
}

/// The callbacks a role adds to its client's context.
pub(crate) trait Hooks: Send + Sync + 'static {
    /// A statistics snapshot, on the client's polling thread.
    fn stats(&self, _statistics: Statistics) {}

    /// An error event from the client numbered `instance` among its role's
    /// clients, on the client's polling thread.
    fn error(&self, error: KafkaError, reason: &str, instance: Option<usize>) {
        log_error(&error, reason, instance);
    }
}

impl Hooks for () {}

/// The events waiting on `consumer`'s queue, of every kind.
pub(crate) fn queued_events<C: ConsumerContext>(consumer: &BaseConsumer<C>) -> usize {
    let rk = consumer.client().native_ptr();
    // SAFETY: `consumer` keeps `rk` live for the call. `BaseConsumer::new`
    // refuses a client with no consumer queue when `group.id` is set, and
    // every consumer this crate builds sets it, so the handle is not null.
    unsafe { take_queue_length(rdkafka::bindings::rd_kafka_queue_get_consumer(rk)) }
}

/// The events waiting on `consumer`'s fetch queue for `partition` of `topic`,
/// counted on the queue it forwards to while it forwards, or `None` when the
/// client cannot get that partition.
#[cfg(test)]
pub(crate) fn queued_on_partition<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    topic: &str,
    partition: i32,
) -> Option<usize> {
    let topic = CString::new(topic).ok()?;
    let rk = consumer.client().native_ptr();
    // SAFETY: `consumer` keeps `rk` live for the call, and `topic` is a
    // NUL-terminated string that outlives it.
    let q =
        unsafe { rdkafka::bindings::rd_kafka_queue_get_partition(rk, topic.as_ptr(), partition) };
    if q.is_null() {
        return None;
    }
    // SAFETY: `q` is the non-null handle from the call above, used nowhere
    // after this one, and `consumer` keeps its client live.
    Some(unsafe { take_queue_length(q) })
}

/// The events waiting on `q`, which the call then releases.
///
/// # Safety
///
/// `q` is a non-null handle from an `rd_kafka_queue_get_*` call whose client
/// is live for the call, and the caller does not use it afterwards.
unsafe fn take_queue_length(q: *mut rdkafka::bindings::rd_kafka_queue_t) -> usize {
    // SAFETY: the caller's contract.
    unsafe {
        let n = rdkafka::bindings::rd_kafka_queue_length(q);
        rdkafka::bindings::rd_kafka_queue_destroy(q);
        n
    }
}

/// Create the client's object for each partition in `tpl`, so that a pause
/// before `assign` reaches it.
///
/// `pause` skips a partition whose topic the client has not seen, which is
/// every partition at a client's first assignment. Getting the partition's
/// queue creates the topic and the partition as `assign` would, and sets no
/// forwarding.
pub(crate) fn create_partitions<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    tpl: &TopicPartitionList,
) {
    let rk = consumer.client().native_ptr();
    for elem in tpl.elements() {
        // Always converts: librdkafka stores the list's names NUL-terminated,
        // so none holds an inner NUL.
        let Ok(topic) = CString::new(elem.topic()) else {
            continue;
        };
        // SAFETY: `consumer` keeps `rk` live for the call, and `topic` is a
        // NUL-terminated string that outlives it. For a consumer the handle is
        // null only when the topic cannot be created, and a non-null handle is
        // released before the next one.
        unsafe {
            let q = rdkafka::bindings::rd_kafka_queue_get_partition(
                rk,
                topic.as_ptr(),
                elem.partition(),
            );
            if !q.is_null() {
                rdkafka::bindings::rd_kafka_queue_destroy(q);
            }
        }
    }
}

/// How many times a drop's serve reads the length of a consumer's queue.
pub(crate) const DROP_SERVE_PASSES: usize = 4;

/// Serves the events on `consumer`'s queue before a drop releases it, reading
/// the queue's length up to [`DROP_SERVE_PASSES`] times.
pub(crate) fn serve_queued<C: ConsumerContext>(consumer: &BaseConsumer<C>) {
    serve_passes(consumer, DROP_SERVE_PASSES, || {});
}

/// Serves as many events as `consumer`'s queue holds at each read of its
/// length, for up to `passes` reads, and returns at a read of 0. `counted`
/// runs after each read that finds events.
///
/// A poll cannot report an empty queue, so each pass serves the count it read
/// and cannot follow a growing queue. librdkafka sorts log and statistics
/// events ahead of a rebalance, so one arriving during a pass takes a poll of
/// its count, and a later pass serves the rebalance. A rebalance still queued
/// after the last pass is left for close.
pub(crate) fn serve_passes<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    passes: usize,
    mut counted: impl FnMut(),
) {
    for _ in 0..passes {
        let queued = queued_events(consumer);
        if queued == 0 {
            return;
        }
        counted();
        for _ in 0..queued {
            // A served message stores no offset, since the caller owns
            // `enable.auto.offset.store`, so it is dropped. The
            // error hook has logged an error.
            let _ = consumer.poll(Duration::ZERO);
        }
    }
}

/// The next offset the application reads on the one partition in `list`, or
/// [`Offset::Invalid`] until a served op sets it, with the leader epoch of the
/// record or marker before it, or -1 when none is known.
///
/// Takes the client, topic and partition locks and makes no broker call. It
/// reads through the list's `elems` pointer because `elements()` allocates.
pub(crate) fn read_position<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    list: &mut TopicPartitionList,
) -> (Offset, i32) {
    debug_assert_eq!(list.count(), 1, "one partition per position read");
    // SAFETY: the client pointer is valid while `consumer` is borrowed, and
    // `list` holds the one element the reads below dereference, written only
    // under this exclusive borrow.
    unsafe {
        rdkafka::bindings::rd_kafka_position(consumer.client().native_ptr(), list.ptr());
        let elem = (*list.ptr()).elems;
        (
            Offset::from_raw((*elem).offset),
            rdkafka::bindings::rd_kafka_topic_partition_get_leader_epoch(elem),
        )
    }
}

/// The leader epoch the broker sent with `message`, or -1 when it sent none.
pub(crate) fn message_epoch(message: &BorrowedMessage<'_>) -> i32 {
    // SAFETY: `message` keeps the pointer valid while it is borrowed, and the
    // call only reads it.
    unsafe { rdkafka::bindings::rd_kafka_message_leader_epoch(message.ptr()) }
}

/// The value of `message`'s last header named `name`, or `None` when it has
/// no such header or the header's value is null. librdkafka compares the
/// names, since rdkafka's `Headers` accessors panic on a name that is not
/// UTF-8, and any producer can send one.
pub(crate) fn last_header(message: &BorrowedMessage<'_>, name: &CStr) -> Option<Vec<u8>> {
    let mut headers = std::ptr::null_mut();
    let (mut value, mut size) = (std::ptr::null(), 0);
    // SAFETY: `message` keeps its pointer and the header list it lends valid
    // while it is borrowed, and librdkafka sets the list whenever it reports
    // no error. `name` ends in a NUL, and the out pointers are live locals. A
    // found value is `size` bytes librdkafka owns, copied before the borrow
    // ends.
    unsafe {
        let code = rdkafka::bindings::rd_kafka_message_headers(message.ptr(), &raw mut headers);
        if code.is_error() {
            return None;
        }
        let code = rdkafka::bindings::rd_kafka_header_get_last(
            headers,
            name.as_ptr(),
            &raw mut value,
            &raw mut size,
        );
        if code.is_error() || value.is_null() {
            return None;
        }
        Some(std::slice::from_raw_parts(value.cast::<u8>(), size).to_vec())
    }
}

/// The element of `tpl` for `partition` of `topic`, or null when it has none.
fn find_elem(
    tpl: &TopicPartitionList,
    topic: &str,
    partition: i32,
) -> *mut rdkafka::bindings::rd_kafka_topic_partition_t {
    let Ok(topic) = CString::new(topic) else {
        return std::ptr::null_mut();
    };
    // SAFETY: `tpl` owns its list while it is borrowed, and `topic` outlives
    // the call, which keeps neither pointer.
    unsafe {
        rdkafka::bindings::rd_kafka_topic_partition_list_find(tpl.ptr(), topic.as_ptr(), partition)
    }
}

/// The leader epoch `tpl` holds for `partition` of `topic`, or -1 when it
/// holds none or has no such element.
pub(crate) fn epoch_of(tpl: &TopicPartitionList, topic: &str, partition: i32) -> i32 {
    let elem = find_elem(tpl, topic, partition);
    if elem.is_null() {
        return -1;
    }
    // SAFETY: `elem` is a non-null element of the list `tpl` owns, which is
    // borrowed across the read.
    unsafe { rdkafka::bindings::rd_kafka_topic_partition_get_leader_epoch(elem) }
}

/// Sets the leader epoch of `tpl`'s element for `partition` of `topic`, and
/// does nothing when it has no such element. An epoch below 0 sends none.
pub(crate) fn set_epoch(tpl: &mut TopicPartitionList, topic: &str, partition: i32, epoch: i32) {
    let elem = find_elem(tpl, topic, partition);
    if elem.is_null() {
        return;
    }
    // SAFETY: `elem` is a non-null element of the list `tpl` owns, written
    // under this exclusive borrow.
    unsafe { rdkafka::bindings::rd_kafka_topic_partition_set_leader_epoch(elem, epoch) }
}

/// The most partitions one consumer takes in one assignment. Each takes a
/// lane or a tracker entry and a librdkafka toppar, about 6 KiB resident, and
/// the source pauses and resumes each one in turn as it accepts them.
pub(crate) const MAX_ASSIGNED: usize = 10_000;

/// The most partitions one list in a message names. A message can hold
/// several lists, such as one per topic.
pub(crate) const MAX_SHOWN_PARTITIONS: usize = 64;

/// `partitions` as a message lists them: at most [`MAX_SHOWN_PARTITIONS`],
/// then a count of the rest.
pub(crate) fn shown_partitions<I>(partitions: I) -> String
where
    I: IntoIterator<Item: fmt::Display, IntoIter: ExactSizeIterator>,
{
    capped_list(partitions, MAX_SHOWN_PARTITIONS)
}

/// `topic` and its `partitions` as a message names them, listed by
/// [`shown_partitions`]. An item can carry more than the number, such as an
/// offset beside it.
pub(crate) fn named_partitions<I>(topic: &str, partitions: I) -> String
where
    I: IntoIterator<Item: fmt::Display, IntoIter: ExactSizeIterator>,
{
    let partitions = partitions.into_iter();
    let noun = if partitions.len() == 1 {
        "partition"
    } else {
        "partitions"
    };
    format!("`{topic}` {noun} {}", shown_partitions(partitions))
}

/// [`named_partitions`] for each topic of `partitions`, joined with `; `.
pub(crate) fn named_by_topic<'a>(partitions: impl IntoIterator<Item = (&'a str, i32)>) -> String {
    let mut topics: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
    for (topic, partition) in partitions {
        topics.entry(topic).or_default().push(partition);
    }
    topics
        .iter()
        .map(|(topic, partitions)| named_partitions(topic, partitions))
        .collect::<Vec<_>>()
        .join("; ")
}

/// The group's committed offset for each partition of `tpl`, read within
/// `budget`. `None` when nothing was read: the lookup failed, or no time was
/// left for it. A partition with an error in the reply keeps the error in the
/// list. Each of these logs a warning naming the partitions, as
/// [`named_by_topic`] lists them.
///
/// `tpl` has passed [`check_assignment`]: a topic name that is not UTF-8
/// panics here.
pub(crate) fn read_committed<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    tpl: &TopicPartitionList,
    budget: Duration,
) -> Option<TopicPartitionList> {
    let asked = || named_by_topic(tpl.elements().iter().map(|e| (e.topic(), e.partition())));
    if budget.is_zero() {
        tracing::warn!(
            partitions = %asked(),
            "no time left for the committed offset lookup; librdkafka resolves the start offsets"
        );
        return None;
    }
    match consumer.committed_offsets(tpl.clone(), budget) {
        Ok(committed) => {
            for (error, partitions) in failed_by_error(&committed) {
                tracing::warn!(
                    %error,
                    %partitions,
                    "committed offset lookup failed; librdkafka resolves the start offsets"
                );
            }
            Some(committed)
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                partitions = %asked(),
                "committed offset lookup failed; librdkafka resolves the start offsets"
            );
            None
        }
    }
}

/// Each distinct error among the elements of `list`, with the partitions that
/// have it as [`named_by_topic`] lists them.
fn failed_by_error(list: &TopicPartitionList) -> Vec<(String, String)> {
    let elements = list.elements();
    let mut failed: BTreeMap<String, Vec<(&str, i32)>> = BTreeMap::new();
    for elem in &elements {
        if let Err(e) = elem.error() {
            let partition = (elem.topic(), elem.partition());
            failed.entry(e.to_string()).or_default().push(partition);
        }
    }
    failed
        .into_iter()
        .map(|(error, partitions)| (error, named_by_topic(partitions)))
        .collect()
}

/// Why [`check_assignment`] refused a group's assignment.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// More partitions than [`MAX_ASSIGNED`].
    Count(usize),
    /// A partition of a topic other than the ones the consumer reads.
    Topic,
    /// A partition number below zero.
    Negative(i32),
    /// The same partition listed twice.
    Repeated(i32),
}

impl Refused {
    /// The reason a fatal stop gives, naming the topics read.
    pub(crate) fn reason(&self, topics: &[&str]) -> String {
        match self {
            Self::Count(n) => format!(
                "the group assigned {n} partitions to one consumer, above the limit of \
                 {MAX_ASSIGNED}"
            ),
            Self::Topic => {
                let names: Vec<String> = topics.iter().map(|t| format!("`{t}`")).collect();
                format!(
                    "the group offered a partition of a topic other than {}",
                    names.join(" or ")
                )
            }
            Self::Negative(p) => format!("the group assigned partition {p}, below zero"),
            Self::Repeated(p) => format!("the group assigned partition {p} twice"),
        }
    }
}

/// Check a group's assignment `tpl` for a consumer of `topics`: at most
/// [`MAX_ASSIGNED`] elements, each a distinct partition, numbered from zero,
/// of one of `topics`. It reads each name through the list's `elems` pointer,
/// since `elem.topic()` panics on a name that is not UTF-8, and a group's
/// reply can carry one.
pub(crate) fn check_assignment(tpl: &TopicPartitionList, topics: &[&str]) -> Result<(), Refused> {
    let count = tpl.count();
    if count > MAX_ASSIGNED {
        return Err(Refused::Count(count));
    }
    if count == 0 {
        return Ok(());
    }
    // SAFETY: `tpl` owns a valid list of `count` elements, which nothing
    // writes while it is borrowed here.
    let elems = unsafe { std::slice::from_raw_parts((*tpl.ptr()).elems, count) };
    let mut seen = FastSet::default();
    for elem in elems {
        // SAFETY: librdkafka stores each element's name as a NUL-terminated
        // string the list owns.
        let name = unsafe { std::ffi::CStr::from_ptr(elem.topic) }.to_bytes();
        let Some(topic) = topics.iter().position(|t| t.as_bytes() == name) else {
            return Err(Refused::Topic);
        };
        if elem.partition < 0 {
            return Err(Refused::Negative(elem.partition));
        }
        if !seen.insert((topic, elem.partition)) {
            return Err(Refused::Repeated(elem.partition));
        }
    }
    Ok(())
}

/// The last offset no record holds when the position reads `position` and
/// everything below `covered_to` is accounted for, or `None` when nothing lies
/// between them. A logical position means no served op has set it, and with
/// nothing accounted for an offset of 0 has nothing below it.
pub(crate) fn offset_to_retire(position: Offset, covered_to: Option<i64>) -> Option<i64> {
    let Offset::Offset(position) = position else {
        return None;
    };
    (position > covered_to.unwrap_or(0)).then(|| position - 1)
}

/// Writes the offset each element of `tpl` names into that element, with one
/// ListOffsets request per leader: the log start for `Offset::Beginning`, the
/// end for `Offset::End`, as `isolation.level` reads it. Blocks for up to
/// `timeout`. A refusal is reported, where a client's own lookup retries it.
///
/// # Errors
///
/// When any partition's answer is a refusal, with nothing written to the list.
pub(crate) fn list_offsets<C: ClientContext>(
    client: &Client<C>,
    tpl: &mut TopicPartitionList,
    timeout: Duration,
) -> KafkaResult<()> {
    let timeout = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);
    // SAFETY: the client pointer is valid while `client` is borrowed, and `tpl`
    // owns its list across the call. `rd_kafka_offsets_for_times` writes each
    // result into the list and keeps neither pointer past the call.
    let code = unsafe {
        rdkafka::bindings::rd_kafka_offsets_for_times(client.native_ptr(), tpl.ptr(), timeout)
    };
    if code.is_error() {
        return Err(KafkaError::MetadataFetch(code.into()));
    }
    Ok(())
}

/// The offset `at` names on `partition` of `topic`, read with one ListOffsets
/// request as [`list_offsets`] reads it: the log start for
/// `Offset::Beginning`, the end for `Offset::End`. Blocks for up to `timeout`.
///
/// # Errors
///
/// When the answer is a refusal or names no offset.
pub(crate) fn list_offset<C: ClientContext>(
    client: &Client<C>,
    topic: &str,
    partition: i32,
    at: Offset,
    timeout: Duration,
) -> KafkaResult<i64> {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, at)?;
    list_offsets(client, &mut tpl, timeout)?;
    let read = tpl
        .find_partition(topic, partition)
        .ok_or(KafkaError::MetadataFetch(RDKafkaErrorCode::BadMessage))?;
    listed_offset(&read)
}

/// A librdkafka queue that receives the answer to one request.
struct ReplyQueue<C: ConsumerContext + 'static> {
    /// Keeps the client alive for the queue's whole life.
    _consumer: Arc<BaseConsumer<C>>,
    queue: *mut rdkafka::bindings::rd_kafka_queue_t,
}

// SAFETY: librdkafka's API may be called from any thread
// (librdkafka INTRODUCTION.md, "Threads and callbacks"), and the queue
// is owned by one value, used by one thread at a time.
unsafe impl<C: ConsumerContext + 'static> Send for ReplyQueue<C> {}

impl<C: ConsumerContext + 'static> ReplyQueue<C> {
    fn new(consumer: &Arc<BaseConsumer<C>>) -> Self {
        // SAFETY: the client pointer is valid while `consumer` is borrowed, and
        // the returned value keeps the client alive.
        let queue =
            unsafe { rdkafka::bindings::rd_kafka_queue_new(consumer.client().native_ptr()) };
        Self {
            _consumer: Arc::clone(consumer),
            queue,
        }
    }

    /// Waits up to `timeout` for an event and returns what `read` takes from it,
    /// or `None` when none came. The event is valid only during `read`.
    fn poll<T>(
        &self,
        timeout: Duration,
        read: impl FnOnce(*mut rdkafka::bindings::rd_kafka_event_t) -> T,
    ) -> Option<T> {
        let timeout = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);
        // SAFETY: `queue` is valid until `drop`.
        let event = unsafe { rdkafka::bindings::rd_kafka_queue_poll(self.queue, timeout) };
        if event.is_null() {
            return None;
        }
        let taken = read(event);
        // SAFETY: the event is owned here, and nothing uses it after this.
        unsafe { rdkafka::bindings::rd_kafka_event_destroy(event) };
        Some(taken)
    }
}

impl<C: ConsumerContext + 'static> Drop for ReplyQueue<C> {
    fn drop(&mut self) {
        // SAFETY: `queue` came from `rd_kafka_queue_new` on `consumer`, which is
        // still alive, and nothing uses it after this. librdkafka drops a reply
        // that arrives once the queue is gone.
        unsafe { rdkafka::bindings::rd_kafka_queue_destroy(self.queue) };
    }
}

/// A commit sent by [`send_commit`], waiting for the group's answer on a queue of
/// its own. Dropping it abandons the wait, and a commit left unanswered may still
/// reach the broker, which checks its generation.
pub(crate) struct PendingCommit<C: ConsumerContext + 'static> {
    reply: ReplyQueue<C>,
}

impl<C: ConsumerContext + 'static> PendingCommit<C> {
    /// Waits up to `timeout` for the group's answer.
    ///
    /// # Errors
    ///
    /// The commit's failure, or `OperationTimedOut` when no answer came in time.
    pub(crate) fn wait(&self, timeout: Duration) -> KafkaResult<()> {
        self.poll(timeout).unwrap_or(Err(KafkaError::ConsumerCommit(
            RDKafkaErrorCode::OperationTimedOut,
        )))
    }

    /// Waits up to `timeout` for the group's answer, and `None` when none came.
    /// An answer is taken once, so a call after `Some` waits out `timeout`
    /// and returns `None`.
    pub(crate) fn poll(&self, timeout: Duration) -> Option<KafkaResult<()>> {
        let code = self.reply.poll(timeout, |event| {
            // SAFETY: `poll` passes a live event.
            unsafe { rdkafka::bindings::rd_kafka_event_error(event) }
        })?;
        if code.is_error() {
            return Some(Err(KafkaError::ConsumerCommit(code.into())));
        }
        Some(Ok(()))
    }
}

/// Sends a commit of exactly `tpl`, or with `None` of every offset stored for
/// the consumer's current assignment, without waiting for its answer, so several
/// clients' commits can be in flight together. `rd_kafka_commit` in its sync form
/// has no bound: a request queued to a broker that has stopped answering is
/// requeued for as long as the broker stays silent.
///
/// # Errors
///
/// When the commit cannot be queued.
pub(crate) fn send_commit<C: ConsumerContext + 'static>(
    consumer: &Arc<BaseConsumer<C>>,
    tpl: Option<&TopicPartitionList>,
) -> KafkaResult<PendingCommit<C>> {
    let offsets = tpl.map_or(std::ptr::null_mut(), TopicPartitionList::ptr);
    let reply = ReplyQueue::new(consumer);
    // SAFETY: the client and the queue are alive for the call, and
    // `rd_kafka_commit_queue` copies `offsets`, which may be null.
    let code = unsafe {
        rdkafka::bindings::rd_kafka_commit_queue(
            consumer.client().native_ptr(),
            offsets,
            reply.queue,
            None,
            std::ptr::null_mut(),
        )
    };
    if code.is_error() {
        return Err(KafkaError::ConsumerCommit(code.into()));
    }
    Ok(PendingCommit { reply })
}

/// Asks the coordinator of `group` to describe it, without waiting for the
/// answer. The request fails after `timeout`, which librdkafka limits to an hour.
fn describe_group<C: ConsumerContext + 'static>(
    consumer: &Arc<BaseConsumer<C>>,
    group: &CStr,
    timeout: Duration,
) -> ReplyQueue<C> {
    use rdkafka::bindings::{
        rd_kafka_AdminOptions_destroy, rd_kafka_AdminOptions_new,
        rd_kafka_AdminOptions_set_request_timeout, rd_kafka_DescribeConsumerGroups,
        rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS,
    };
    let timeout = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);
    let reply = ReplyQueue::new(consumer);
    let mut groups = [group.as_ptr()];
    // SAFETY: the client, the queue and `groups` are alive for the calls, and
    // librdkafka copies the name and the options. A null error buffer of size
    // zero is never written. The options are destroyed once, after their use.
    unsafe {
        let rk = consumer.client().native_ptr();
        let options = rd_kafka_AdminOptions_new(rk, RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS);
        rd_kafka_AdminOptions_set_request_timeout(options, timeout, std::ptr::null_mut(), 0);
        rd_kafka_DescribeConsumerGroups(
            rk,
            groups.as_mut_ptr(),
            groups.len(),
            options,
            reply.queue,
        );
        rd_kafka_AdminOptions_destroy(options);
    }
    reply
}

/// The description in `event`, the answer to a [`describe_group`], or the
/// failure it carries. The pointer belongs to `event` and is not null.
///
/// # Safety
///
/// `event` is a live event of the request's queue.
unsafe fn described(
    event: *mut rdkafka::bindings::rd_kafka_event_t,
) -> Result<*const rdkafka::bindings::rd_kafka_ConsumerGroupDescription_t, RDKafkaErrorCode> {
    use rdkafka::bindings::{
        rd_kafka_ConsumerGroupDescription_error, rd_kafka_DescribeConsumerGroups_result_groups,
        rd_kafka_error_code, rd_kafka_event_DescribeConsumerGroups_result, rd_kafka_event_error,
    };
    // SAFETY: every pointer below belongs to `event`, which the caller keeps
    // alive, and each one librdkafka may return null is checked before use.
    // `groups` has `count` entries, so it is read only when `count` is not zero.
    unsafe {
        let code = rd_kafka_event_error(event);
        if code.is_error() {
            return Err(code.into());
        }
        let result = rd_kafka_event_DescribeConsumerGroups_result(event);
        if result.is_null() {
            return Err(RDKafkaErrorCode::BadMessage);
        }
        let mut count = 0;
        let groups = rd_kafka_DescribeConsumerGroups_result_groups(result, &raw mut count);
        if count == 0 {
            return Err(RDKafkaErrorCode::BadMessage);
        }
        let group = *groups;
        let error = rd_kafka_ConsumerGroupDescription_error(group);
        if !error.is_null() {
            return Err(rd_kafka_error_code(error).into());
        }
        Ok(group)
    }
}

/// The partitions of some topics that a group's members own.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Owners {
    pub(crate) partitions: Vec<(Arc<str>, i32)>,
    /// The lowest member id in the group.
    pub(crate) lowest: Option<String>,
}

/// A group as its coordinator describes it.
#[derive(Debug)]
pub(crate) struct GroupRead {
    state: rdkafka::bindings::rd_kafka_consumer_group_state_t,
    /// Each member's id, and the partitions it was assigned.
    members: Vec<(String, Vec<(String, i32)>)>,
}

impl GroupRead {
    /// The partitions of `topics` that the members own, and the lowest member
    /// id, or `None` unless the group is stable. In any other state the members
    /// can be listed without their partitions.
    pub(crate) fn owners(self, topics: &[&Arc<str>]) -> Option<Owners> {
        use rdkafka::bindings::rd_kafka_consumer_group_state_t::RD_KAFKA_CONSUMER_GROUP_STATE_STABLE;
        if self.state != RD_KAFKA_CONSUMER_GROUP_STATE_STABLE {
            return None;
        }
        let partitions = self
            .members
            .iter()
            .flat_map(|(_, owned)| owned)
            .filter_map(|(name, partition)| {
                let topic = topics.iter().find(|t| t.as_ref() == name.as_str())?;
                Some((Arc::clone(topic), *partition))
            })
            .collect();
        let lowest = self.members.into_iter().map(|(id, _)| id).min();
        Some(Owners { partitions, lowest })
    }
}

/// Reads the members of `group` and their partitions from its coordinator,
/// within `timeout`.
///
/// # Errors
///
/// The request's failure, or `OperationTimedOut` when no answer came in time.
pub(crate) fn read_group<C: ConsumerContext + 'static>(
    consumer: &Arc<BaseConsumer<C>>,
    group: &str,
    timeout: Duration,
) -> KafkaResult<GroupRead> {
    use rdkafka::bindings::{
        rd_kafka_ConsumerGroupDescription_member, rd_kafka_ConsumerGroupDescription_member_count,
        rd_kafka_ConsumerGroupDescription_state, rd_kafka_MemberAssignment_partitions,
        rd_kafka_MemberDescription_assignment, rd_kafka_MemberDescription_consumer_id,
    };
    let reply = describe_group(consumer, &CString::new(group)?, timeout);
    // SAFETY: `text` is called below on NUL-terminated strings the event owns.
    let text = |s| unsafe { CStr::from_ptr(s) }.to_string_lossy().into_owned();
    let read = reply.poll(timeout, |event| {
        // SAFETY: `poll` passes a live event, and every pointer below belongs to
        // it. Each member index is below the member count, and `elems` has `cnt`
        // entries. An assignment and its list are checked for null.
        unsafe {
            let group = described(event)?;
            let members = (0..rd_kafka_ConsumerGroupDescription_member_count(group))
                .map(|i| {
                    let member = rd_kafka_ConsumerGroupDescription_member(group, i);
                    let id = text(rd_kafka_MemberDescription_consumer_id(member));
                    let assignment = rd_kafka_MemberDescription_assignment(member);
                    let list = if assignment.is_null() {
                        std::ptr::null()
                    } else {
                        rd_kafka_MemberAssignment_partitions(assignment)
                    };
                    let owned = if list.is_null() {
                        Vec::new()
                    } else {
                        let count = usize::try_from((*list).cnt).unwrap_or(0);
                        (0..count)
                            .map(|k| {
                                let owned = &*(*list).elems.add(k);
                                (text(owned.topic), owned.partition)
                            })
                            .collect()
                    };
                    (id, owned)
                })
                .collect();
            Ok(GroupRead {
                state: rd_kafka_ConsumerGroupDescription_state(group),
                members,
            })
        }
    });
    read.unwrap_or(Err(RDKafkaErrorCode::OperationTimedOut))
        .map_err(KafkaError::GroupListFetch)
}

/// What the group coordinator says about a static member's join.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JoinAnswer {
    /// The group is waiting for its members to rejoin, and the member is one of
    /// them.
    Held,
    /// The group does not list the member, or is not waiting for joins.
    NotHeld,
    /// The coordinator gave no description of the group.
    Failed(RDKafkaErrorCode),
}

impl JoinAnswer {
    /// The answer for a group in `state` that has the member when `listed`.
    ///
    /// A process that stopped without leaving keeps its entry until its session
    /// times out. In a group that is not waiting for joins, the entry can be that
    /// process's, so it does not count. In a group that is, the two look the same
    /// and the earlier entry reads as `Held`.
    fn of(state: rdkafka::bindings::rd_kafka_consumer_group_state_t, listed: bool) -> Self {
        use rdkafka::bindings::rd_kafka_consumer_group_state_t::RD_KAFKA_CONSUMER_GROUP_STATE_PREPARING_REBALANCE;
        if listed && state == RD_KAFKA_CONSUMER_GROUP_STATE_PREPARING_REBALANCE {
            Self::Held
        } else {
            Self::NotHeld
        }
    }
}

/// A request sent by [`ask_for_join`], waiting for its answer on a queue of its
/// own. Dropping it abandons the wait.
pub(crate) struct JoinQuery<C: ConsumerContext + 'static> {
    reply: ReplyQueue<C>,
    instance: CString,
}

impl<C: ConsumerContext + 'static> JoinQuery<C> {
    /// Waits up to `timeout` for the answer, and `None` when none came. An
    /// answer is taken once.
    pub(crate) fn poll(&self, timeout: Duration) -> Option<JoinAnswer> {
        self.reply
            .poll(timeout, |event| self.read(event))
            .map(|read| read.unwrap_or_else(JoinAnswer::Failed))
    }

    /// The answer in `event`, a live event of this query's queue.
    fn read(
        &self,
        event: *mut rdkafka::bindings::rd_kafka_event_t,
    ) -> Result<JoinAnswer, RDKafkaErrorCode> {
        use rdkafka::bindings::{
            rd_kafka_ConsumerGroupDescription_member,
            rd_kafka_ConsumerGroupDescription_member_count,
            rd_kafka_ConsumerGroupDescription_state, rd_kafka_MemberDescription_group_instance_id,
        };
        // SAFETY: `event` outlives this call, and every pointer below belongs to
        // it. Each member index is below the group's member count, and an
        // instance id is checked for null.
        unsafe {
            let group = described(event)?;
            let listed = (0..rd_kafka_ConsumerGroupDescription_member_count(group)).any(|i| {
                let member = rd_kafka_ConsumerGroupDescription_member(group, i);
                let id = rd_kafka_MemberDescription_group_instance_id(member);
                !id.is_null() && CStr::from_ptr(id) == self.instance.as_c_str()
            });
            Ok(JoinAnswer::of(
                rd_kafka_ConsumerGroupDescription_state(group),
                listed,
            ))
        }
    }
}

/// Asks the coordinator of `group` whether it holds the join of the member with
/// the `group.instance.id` `instance`, without waiting for the answer. The
/// request fails after `timeout`, which librdkafka limits to an hour. `None` when
/// a name has a NUL byte, which no client can have.
pub(crate) fn ask_for_join<C: ConsumerContext + 'static>(
    consumer: &Arc<BaseConsumer<C>>,
    group: &str,
    instance: &str,
    timeout: Duration,
) -> Option<JoinQuery<C>> {
    let group = CString::new(group).ok()?;
    let instance = CString::new(instance).ok()?;
    let reply = describe_group(consumer, &group, timeout);
    Some(JoinQuery { reply, instance })
}

/// The offset [`list_offsets`] wrote into `elem`.
///
/// # Errors
///
/// The element's own failure, or `OffsetNotAvailable` for anything that is not
/// a concrete offset.
pub(crate) fn listed_offset(elem: &TopicPartitionListElem<'_>) -> KafkaResult<i64> {
    elem.error()?;
    match elem.offset() {
        Offset::Offset(offset) => Ok(offset),
        _ => Err(KafkaError::MetadataFetch(
            RDKafkaErrorCode::OffsetNotAvailable,
        )),
    }
}

/// What the group last told a consumer about its membership.
struct Membership {
    generation: i32,
    member_id: Option<String>,
}

/// The membership `consumer` holds, or `None` when it has no group. The call
/// blocks on the client's main thread, as `assign` does.
fn membership<C: ConsumerContext>(consumer: &BaseConsumer<C>) -> Option<Membership> {
    // SAFETY: the client pointer is valid while `consumer` is borrowed. The
    // metadata is owned here, is checked for NULL before it is read, and is
    // destroyed before the block ends. The member id is a NUL-terminated string
    // the metadata owns, and is copied before the destroy.
    unsafe {
        let metadata =
            rdkafka::bindings::rd_kafka_consumer_group_metadata(consumer.client().native_ptr());
        if metadata.is_null() {
            return None;
        }
        let member_id = rdkafka::bindings::rd_kafka_consumer_group_metadata_member_id(metadata);
        let membership = Membership {
            generation: rdkafka::bindings::rd_kafka_consumer_group_metadata_generation_id(metadata),
            member_id: (!member_id.is_null() && *member_id != 0)
                .then(|| CStr::from_ptr(member_id).to_string_lossy().into_owned()),
        };
        rdkafka::bindings::rd_kafka_consumer_group_metadata_destroy(metadata);
        Some(membership)
    }
}

/// The generation id `consumer` holds, or `-1` when it holds none: it has not
/// joined, the group has told it its generation is gone, or it has no group. The
/// call blocks on the client's main thread, as `assign` does.
pub(crate) fn group_generation<C: ConsumerContext>(consumer: &BaseConsumer<C>) -> i32 {
    membership(consumer).map_or(-1, |m| m.generation)
}

/// Whether the group coordinator has given `consumer` a member id. A dynamic
/// member gets one at once and then waits for the group's rebalance. A static
/// member gets one only when its join completes. The call blocks on the client's
/// main thread, as `assign` does.
pub(crate) fn has_member_id<C: ConsumerContext>(consumer: &BaseConsumer<C>) -> bool {
    member_id(consumer).is_some()
}

/// The member id the group coordinator gave `consumer`. The call blocks on the
/// client's main thread, as `assign` does.
pub(crate) fn member_id<C: ConsumerContext>(consumer: &BaseConsumer<C>) -> Option<String> {
    membership(consumer)?.member_id
}

/// Log a librdkafka error event under the `librdkafka` target, with the
/// client's `instance` as the `consumer` field when it has one, and `reason`
/// cut to [`REPLY_TEXT_MAX_CHARS`].
pub(crate) fn log_error(error: &KafkaError, reason: &str, instance: Option<usize>) {
    let reason = cut_to(reason, REPLY_TEXT_MAX_CHARS);
    tracing::warn!(target: "librdkafka", consumer = instance, %error, "{reason}");
}

/// A consumer role's rebalance callback.
pub(crate) trait ConsumerHooks: Hooks + Sized {
    /// librdkafka's rebalance event, run inside the poll that delivers it.
    fn rebalance(
        &self,
        consumer: &BaseConsumer<SpateContext<Self>>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    );
}

/// A producer role's delivery callback.
pub(crate) trait ProducerHooks: Hooks {
    type DeliveryOpaque: IntoOpaque;

    /// One message's delivery report, on the producer's poll thread.
    fn delivery(&self, result: &DeliveryResult<'_>, opaque: Self::DeliveryOpaque);
}

impl ProducerHooks for () {
    type DeliveryOpaque = ();

    fn delivery(&self, _result: &DeliveryResult<'_>, _opaque: ()) {}
}

/// The context every client runs under: librdkafka's log lines go to
/// `tracing` under the `librdkafka` target, and everything else goes to the
/// role's hooks. It carries the role's instance, which names the consumer on
/// each line it forwards.
pub(crate) struct SpateContext<H>(H, Option<usize>);

impl<H> Deref for SpateContext<H> {
    type Target = H;

    fn deref(&self) -> &H {
        &self.0
    }
}

impl<H: Hooks> ClientContext for SpateContext<H> {
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        use RDKafkaLogLevel as L;
        match level {
            L::Emerg | L::Alert | L::Critical | L::Error => {
                tracing::error!(target: "librdkafka", consumer = self.1, fac, "{log_message}");
            }
            L::Warning => {
                tracing::warn!(target: "librdkafka", consumer = self.1, fac, "{log_message}");
            }
            L::Notice | L::Info => {
                tracing::info!(target: "librdkafka", consumer = self.1, fac, "{log_message}");
            }
            L::Debug => {
                tracing::debug!(target: "librdkafka", consumer = self.1, fac, "{log_message}");
            }
        }
    }

    fn stats(&self, statistics: Statistics) {
        self.0.stats(statistics);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        self.0.error(error, reason, self.1);
    }
}

impl<H: ConsumerHooks> ConsumerContext for SpateContext<H> {
    fn rebalance(
        &self,
        base_consumer: &BaseConsumer<Self>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        self.0.rebalance(base_consumer, err, tpl);
    }
}

impl<H: ProducerHooks> ProducerContext for SpateContext<H> {
    type DeliveryOpaque = H::DeliveryOpaque;

    fn delivery(&self, result: &DeliveryResult<'_>, opaque: H::DeliveryOpaque) {
        self.0.delivery(result, opaque);
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// Marks each element of `list` whose topic `error` maps to an error with
    /// that error, as a broker's answer would.
    pub(crate) fn mark_errors(
        list: &mut TopicPartitionList,
        error: impl Fn(&str, i32) -> Option<rdkafka::types::RDKafkaRespErr>,
    ) {
        let marks: Vec<_> = list
            .elements()
            .iter()
            .map(|e| error(e.topic(), e.partition()))
            .collect();
        let count = list.count();
        // SAFETY: `list` owns `count` elements at `elems`, written only under
        // this exclusive borrow, and `elements()` above lists them in order.
        unsafe {
            let elems = (*list.ptr()).elems;
            for (i, mark) in marks.into_iter().enumerate().take(count) {
                if let Some(code) = mark {
                    (*elems.add(i)).err = code;
                }
            }
        }
    }

    /// A client over exactly `properties`, outside every role, under
    /// `hooks`: for a test that needs a configuration no role builds.
    pub(crate) fn raw<T, H>(properties: &[(&str, &str)], hooks: H) -> T
    where
        H: Hooks,
        T: FromClientConfigAndContext<SpateContext<H>>,
    {
        let mut cc = new_config();
        for (key, value) in properties {
            cc.set(*key, *value);
        }
        construct(&cc, SpateContext(hooks, None)).expect("client")
    }
}

#[cfg(test)]
mod tests {
    use super::testing::mark_errors;
    use super::*;
    use crate::config::Consumer;
    use crate::context::SourceHooks;
    use crate::feed::{FeedRole, KafkaFeedConfig, Trusted};
    use crate::security::tests::assert_ca_cases;
    use crate::sink::{KafkaSinkConfig, SinkRole};
    use crate::testutil::mock::MockKafka;
    use crate::testutil::raw::{Raw as _, raw_config};
    use crate::{KafkaSourceConfig, KafkaStoreConfig};
    use rdkafka::admin::AdminClient;
    use rdkafka::consumer::BaseConsumer;
    use rdkafka::producer::BaseProducer;
    use spate_core::config::ConfigError;
    use std::sync::mpsc;

    /// A join is held only while the group waits for joins with the member listed.
    #[test]
    fn a_join_is_held_only_in_a_rebalancing_group_that_lists_the_member() {
        use rdkafka::bindings::rd_kafka_consumer_group_state_t::*;
        for state in [
            RD_KAFKA_CONSUMER_GROUP_STATE_UNKNOWN,
            RD_KAFKA_CONSUMER_GROUP_STATE_PREPARING_REBALANCE,
            RD_KAFKA_CONSUMER_GROUP_STATE_COMPLETING_REBALANCE,
            RD_KAFKA_CONSUMER_GROUP_STATE_STABLE,
            RD_KAFKA_CONSUMER_GROUP_STATE_DEAD,
            RD_KAFKA_CONSUMER_GROUP_STATE_EMPTY,
        ] {
            let held = state == RD_KAFKA_CONSUMER_GROUP_STATE_PREPARING_REBALANCE;
            let expected = if held {
                JoinAnswer::Held
            } else {
                JoinAnswer::NotHeld
            };
            assert_eq!(JoinAnswer::of(state, true), expected, "{state:?}");
            assert_eq!(JoinAnswer::of(state, false), JoinAnswer::NotHeld);
        }
    }

    /// A consumer in the group `g` of the brokers at `bootstrap`.
    fn group_consumer(bootstrap: &str) -> Arc<BaseConsumer> {
        let consumer = raw_config()
            .set("bootstrap.servers", bootstrap)
            .set("group.id", "g")
            .build()
            .expect("create the consumer");
        Arc::new(consumer)
    }

    /// A broker that does not describe groups fails the request. The mock is one.
    #[test]
    fn a_group_the_broker_does_not_describe_is_a_failure() {
        let cluster = MockKafka::new();
        let consumer = group_consumer(&cluster.bootstrap_servers());
        let query = ask_for_join(&consumer, "g", "a", spate_test::HANG).expect("no NUL");
        let answer = query.poll(spate_test::HANG);
        assert!(matches!(answer, Some(JoinAnswer::Failed(_))), "{answer:?}");
    }

    /// Dropping an unanswered request gives up its reference to the consumer.
    #[test]
    fn a_dropped_request_about_a_join_releases_the_consumer() {
        let consumer = group_consumer(&crate::testutil::refused_broker());
        let query = ask_for_join(&consumer, "g", "a", spate_test::HANG).expect("no NUL");
        assert_eq!(query.poll(Duration::ZERO), None);
        drop(query);
        assert_eq!(Arc::strong_count(&consumer), 1);
    }

    /// A described group in `state` with `members`, each an id and the
    /// partitions it owns.
    fn group(
        state: rdkafka::bindings::rd_kafka_consumer_group_state_t,
        members: &[(&str, &[(&str, i32)])],
    ) -> GroupRead {
        let owned = |list: &[(&str, i32)]| list.iter().map(|(t, p)| ((*t).into(), *p)).collect();
        GroupRead {
            state,
            members: members
                .iter()
                .map(|(id, list)| ((*id).into(), owned(list)))
                .collect(),
        }
    }

    /// Only a stable group says who owns its partitions.
    #[test]
    fn a_group_that_is_not_stable_names_no_owners() {
        use rdkafka::bindings::rd_kafka_consumer_group_state_t::*;
        let work: Arc<str> = Arc::from("work");
        for state in [
            RD_KAFKA_CONSUMER_GROUP_STATE_UNKNOWN,
            RD_KAFKA_CONSUMER_GROUP_STATE_PREPARING_REBALANCE,
            RD_KAFKA_CONSUMER_GROUP_STATE_COMPLETING_REBALANCE,
            RD_KAFKA_CONSUMER_GROUP_STATE_STABLE,
            RD_KAFKA_CONSUMER_GROUP_STATE_DEAD,
            RD_KAFKA_CONSUMER_GROUP_STATE_EMPTY,
        ] {
            let owners = group(state, &[("a", &[("work", 0)])]).owners(&[&work]);
            let stable = state == RD_KAFKA_CONSUMER_GROUP_STATE_STABLE;
            assert_eq!(owners.is_some(), stable, "{state:?}");
        }
    }

    /// The owners are the partitions of the topics asked about, over every
    /// member, with the lowest member id.
    #[test]
    fn a_stable_group_names_the_owners_of_the_topics_asked_about() {
        use rdkafka::bindings::rd_kafka_consumer_group_state_t::RD_KAFKA_CONSUMER_GROUP_STATE_STABLE as STABLE;
        let [work, retry]: [Arc<str>; 2] = [Arc::from("work"), Arc::from("work-retry")];
        let members: &[(&str, &[(&str, i32)])] = &[
            ("c", &[("work", 1), ("other", 0)]),
            ("a", &[]),
            ("b", &[("work-retry", 0), ("work", 0)]),
        ];
        let owners = group(STABLE, members).owners(&[&work, &retry]).unwrap();
        let partitions = vec![(work.clone(), 1), (retry, 0), (work, 0)];
        let lowest = Some("a".to_owned());
        assert_eq!(owners, Owners { partitions, lowest });
    }

    /// A group read that no broker answers fails once its time is up, and
    /// gives up its reference to the consumer.
    #[test]
    fn an_unanswered_group_read_fails_and_releases_the_consumer() {
        let consumer = group_consumer(&crate::testutil::refused_broker());
        let limit = Duration::from_millis(100);
        let failed = read_group(&consumer, "g", limit).expect_err("no broker answers");
        assert!(matches!(failed, KafkaError::GroupListFetch(_)), "{failed}");
        assert_eq!(Arc::strong_count(&consumer), 1);
    }

    /// A name with a NUL byte is asked about by no request.
    #[test]
    fn a_name_with_a_nul_byte_sends_no_request() {
        let consumer = group_consumer(&crate::testutil::refused_broker());
        let limit = Duration::from_secs(1);
        assert!(ask_for_join(&consumer, "g\0", "a", limit).is_none());
        assert!(ask_for_join(&consumer, "g", "a\0", limit).is_none());
    }

    /// Pins the brokers' naming rule at each of its edges: the length limit,
    /// every character class, and the two names refused whole.
    #[test]
    fn check_topic_name_follows_the_broker_rule() {
        for name in ["a".repeat(249), "a.b_c-D9".to_string(), "...".to_string()] {
            assert_eq!(check_topic_name(&name), Ok(()), "{name}");
        }
        for (name, reason) in [
            (String::new(), "must not be empty"),
            ("a".repeat(250), "is longer than 249 characters"),
            ("orders/enriched".to_string(), "holds '/'"),
            (".".to_string(), "must not be `.` or `..`"),
            ("..".to_string(), "must not be `.` or `..`"),
            ("ü".to_string(), "holds 'ü'"),
            ("a b".to_string(), "holds ' '"),
            ("a\0".to_string(), "holds '\\0'"),
        ] {
            let why = check_topic_name(&name).expect_err(&name);
            assert!(why.starts_with(reason), "{name:?}: {why}");
        }
    }

    /// Pins that failed partitions are grouped by their error, each group
    /// with its own partitions, and that a partition with no error is in none.
    #[test]
    fn failed_partitions_are_grouped_by_their_error() {
        let mut list = TopicPartitionList::new();
        for (topic, partition) in [("a", 0), ("a", 1), ("a", 2), ("b", 0)] {
            list.add_partition(topic, partition);
        }
        assert_eq!(failed_by_error(&list), []);
        let denied = RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED;
        let unknown = RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART;
        mark_errors(&mut list, |topic, partition| match (topic, partition) {
            ("a", 1) => None,
            ("a", 2) => Some(unknown),
            _ => Some(denied),
        });
        let text = |code: RDKafkaRespErr| KafkaError::OffsetFetch(code.into()).to_string();
        let mut expected = [
            (text(denied), "`a` partition 0; `b` partition 0".to_owned()),
            (text(unknown), "`a` partition 2".to_owned()),
        ];
        expected.sort();
        assert_eq!(failed_by_error(&list), expected);
    }

    /// An assignment passes when each element is a distinct partition,
    /// numbered from zero, of one of the topics, the same partition number on
    /// two of them included. Each refusal names its cause.
    #[test]
    fn an_assignment_is_checked_against_its_topics() {
        let list = |entries: &[(&str, i32)]| {
            let mut tpl = TopicPartitionList::new();
            for (topic, partition) in entries {
                tpl.add_partition(topic, *partition);
            }
            tpl
        };
        let both = ["units", "units-retry"];
        for (entries, topics, expected) in [
            (&[][..], &both[..], Ok(())),
            (&[("units", 0), ("units-retry", 0)][..], &both[..], Ok(())),
            (&[("units", 0), ("units", 1)][..], &both[..], Ok(())),
            (&[("units", 0)][..], &both[..1], Ok(())),
            (
                &[("units", 0), ("units", 0)][..],
                &both[..],
                Err(Refused::Repeated(0)),
            ),
            (&[("other", 0)][..], &both[..], Err(Refused::Topic)),
            (
                &[("units", 0), ("other", 0)][..],
                &both[..],
                Err(Refused::Topic),
            ),
            (
                &[("units", 0), ("units-retry", 0)][..],
                &both[..1],
                Err(Refused::Topic),
            ),
            (&[("units", -1)][..], &both[..], Err(Refused::Negative(-1))),
            (
                &[("units", -1), ("units", 0)][..],
                &both[..],
                Err(Refused::Negative(-1)),
            ),
        ] {
            assert_eq!(
                check_assignment(&list(entries), topics),
                expected,
                "{entries:?} on {topics:?}"
            );
        }
        // librdkafka builds a group's empty assignment with no element storage.
        assert_eq!(
            check_assignment(&TopicPartitionList::with_capacity(0), &both),
            Ok(())
        );
    }

    /// A message names every partition up to the cap, and past it a count of
    /// the rest.
    #[test]
    fn a_message_names_partitions_up_to_the_cap() {
        let listed = (0..64)
            .map(|p| p.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        for (count, text) in [
            (1, "`units` partition 0".to_owned()),
            (2, "`units` partitions 0, 1".to_owned()),
            (64, format!("`units` partitions {listed}")),
            (65, format!("`units` partitions {listed} and 1 more")),
        ] {
            let partitions: Vec<i32> = (0..count).collect();
            assert_eq!(named_partitions("units", &partitions), text);
        }
    }

    /// Each topic is named once, with its own partitions in the order given.
    #[test]
    fn partitions_are_named_under_their_topic() {
        assert_eq!(
            named_by_topic([("units", 4), ("units-retry", 3), ("units", 0)]),
            "`units` partitions 4, 0; `units-retry` partition 3"
        );
    }

    /// An assignment of [`MAX_ASSIGNED`] partitions passes and one more is
    /// refused before any element is read.
    #[test]
    fn an_assignment_above_the_cap_is_refused() {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_range("units", 0, i32::try_from(MAX_ASSIGNED).unwrap() - 1);
        assert_eq!(check_assignment(&tpl, &["units"]), Ok(()));
        tpl.add_partition("other", 0);
        assert_eq!(
            check_assignment(&tpl, &["units"]),
            Err(Refused::Count(MAX_ASSIGNED + 1))
        );
    }

    /// Each refusal's reason names its cause, and a topic refusal the topics
    /// read.
    #[test]
    fn each_refusal_names_its_cause() {
        assert_eq!(
            Refused::Count(10_001).reason(&["orders"]),
            "the group assigned 10001 partitions to one consumer, above the limit of 10000"
        );
        assert_eq!(
            Refused::Topic.reason(&["orders"]),
            "the group offered a partition of a topic other than `orders`"
        );
        assert_eq!(
            Refused::Topic.reason(&["units", "units-retry"]),
            "the group offered a partition of a topic other than `units` or `units-retry`"
        );
        assert_eq!(
            Refused::Negative(-1).reason(&["orders"]),
            "the group assigned partition -1, below zero"
        );
        assert_eq!(
            Refused::Repeated(3).reason(&["orders"]),
            "the group assigned partition 3 twice"
        );
    }

    /// A topic name that is not UTF-8 is refused, with no read of the name
    /// through `elem.topic()`, which panics on one.
    #[test]
    fn a_name_that_is_not_utf8_is_not_on_the_topics() {
        let tpl = TopicPartitionList::new();
        // SAFETY: `tpl` owns a valid list, and librdkafka copies the name.
        unsafe {
            rdkafka::bindings::rd_kafka_topic_partition_list_add(tpl.ptr(), c"\xff".as_ptr(), 0);
        }
        assert_eq!(
            check_assignment(&tpl, &["units", "units-retry"]),
            Err(Refused::Topic)
        );
    }

    /// A value whose drop waits until it is released, or for `HANG`.
    struct Held(mpsc::Receiver<()>);

    impl Drop for Held {
        fn drop(&mut self) {
            let _ = self.0.recv_timeout(spate_test::HANG);
        }
    }

    /// Pins that a close ending inside its wait reports that it ended.
    #[test]
    fn a_close_in_background_that_ends_reports_it() {
        assert!(close_in_background((), spate_test::HANG));
    }

    /// Pins that a close still running at the end of its wait reports it, and
    /// is left running.
    #[test]
    fn a_close_in_background_still_running_reports_it() {
        let (release, held) = mpsc::channel();
        assert!(!close_in_background(Held(held), Duration::ZERO));
        release.send(()).expect("the close is still running");
    }

    /// The position rule: only a concrete position past what is covered
    /// retires offsets, and it retires through the offset below the position.
    /// Regression for #1709.
    #[test]
    fn the_position_rule_advances_only_past_what_is_covered() {
        for logical in [
            Offset::Invalid,
            Offset::Stored,
            Offset::End,
            Offset::Beginning,
            Offset::OffsetTail(1),
        ] {
            assert_eq!(offset_to_retire(logical, None), None, "{logical:?}");
            assert_eq!(offset_to_retire(logical, Some(5)), None, "{logical:?}");
        }
        assert_eq!(offset_to_retire(Offset::Offset(4), Some(5)), None);
        assert_eq!(offset_to_retire(Offset::Offset(5), Some(5)), None);
        assert_eq!(offset_to_retire(Offset::Offset(6), Some(5)), Some(5));
        assert_eq!(offset_to_retire(Offset::Offset(0), None), None);
        assert_eq!(offset_to_retire(Offset::Offset(1), None), Some(0));
    }

    /// A consumer with no group holds no group metadata, and reads no
    /// generation and no member id.
    #[test]
    fn a_consumer_with_no_group_reads_no_membership() {
        let consumer: BaseConsumer<crate::context::SourceContext> = testing::raw(
            &[("bootstrap.servers", "127.0.0.1:1")],
            SourceHooks::default(),
        );
        assert_eq!(group_generation(&consumer), -1);
        assert!(!has_member_id(&consumer));
    }

    /// `pairs` as a map, of `String` values for a component's `rdkafka` or
    /// of [`Secret`](spate_core::config::Secret) values for a store's.
    fn map<V: for<'a> From<&'a str>>(pairs: &[(&str, &str)]) -> BTreeMap<String, V> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), V::from(v)))
            .collect()
    }

    /// `message.timeout.ms` takes whole milliseconds from 1 to `i32::MAX`,
    /// and a refusal gives librdkafka's reason for the bound.
    #[test]
    fn check_message_timeout_takes_1ms_to_i32_max_milliseconds() {
        const DAY: u64 = 24 * 60 * 60;
        for timeout in [
            Duration::ZERO,
            Duration::from_micros(999),
            Duration::from_nanos(999_999),
            Duration::from_millis(i32::MAX as u64 + 1),
            Duration::from_millis(i32::MAX as u64) + Duration::from_nanos(1),
            Duration::from_secs(25 * DAY),
        ] {
            assert!(check_message_timeout(timeout).is_err(), "{timeout:?}");
        }
        assert_eq!(
            check_message_timeout(Duration::ZERO).unwrap_err(),
            "must be from 1ms to 24days 20h 31m 23s 647ms; found 0s: librdkafka reads whole \
             milliseconds up to i32::MAX and reads 0 as no timeout"
        );
        for timeout in [
            Duration::from_millis(1),
            Duration::from_micros(1000),
            Duration::from_secs(24 * DAY),
            Duration::from_millis(i32::MAX as u64),
        ] {
            check_message_timeout(timeout).unwrap_or_else(|why| panic!("{timeout:?}: {why}"));
        }
    }

    /// One config per section, each over `rdkafka`, unvalidated, and the
    /// store they share.
    struct Sections {
        store: KafkaStoreConfig,
        source: KafkaSourceConfig,
        sink: KafkaSinkConfig,
        feed: Trusted,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Section {
        Source,
        Sink,
        Feed,
    }

    impl Sections {
        fn over(rdkafka: &BTreeMap<String, String>) -> Sections {
            let store = KafkaStoreConfig::new("localhost:9092");
            let mut source = KafkaSourceConfig::new("orders", "spate");
            source.rdkafka = rdkafka.clone();
            let mut sink = KafkaSinkConfig::new("orders-out");
            sink.rdkafka = rdkafka.clone();
            let section: spate_core::config::FeedSection = serde_yaml::from_str(
                "kafka:\n  group_id: workers\n  topic: units\n  \
                 retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
                 attempt_topic: units-attempts\n",
            )
            .unwrap();
            let mut feed = KafkaFeedConfig::from_section(&section).unwrap();
            feed.rdkafka = rdkafka.clone();
            Sections {
                feed: Trusted::without_bundle(feed, store.clone()),
                store,
                source,
                sink,
            }
        }

        /// Every role, with its section and its base.
        fn roles(&self, openssl_env: bool) -> Vec<(Section, Base<'_>, Box<dyn Role + '_>)> {
            let mut roles: Vec<(Section, Base<'_>, Box<dyn Role + '_>)> = vec![
                (
                    Section::Source,
                    self.source.base(&self.store, openssl_env),
                    Box::new(Consumer(&self.source, None)),
                ),
                (
                    Section::Sink,
                    self.sink.base(&self.store, openssl_env),
                    Box::new(SinkRole {
                        config: &self.sink,
                        probe: false,
                    }),
                ),
                (
                    Section::Sink,
                    self.sink.base(&self.store, openssl_env),
                    Box::new(SinkRole {
                        config: &self.sink,
                        probe: true,
                    }),
                ),
            ];
            for role in FeedRole::ALL {
                roles.push((
                    Section::Feed,
                    self.feed.base(openssl_env),
                    Box::new(self.feed.client(role)),
                ));
            }
            roles
        }

        /// Every role's configuration, labelled `<section>-<role>`.
        fn configs(&self, openssl_env: bool) -> Vec<(String, ClientConfig)> {
            self.roles(openssl_env)
                .into_iter()
                .map(|(_, base, role)| {
                    let label = format!("{}-{}", base.section, role.name());
                    (label, base.config(&*role))
                })
                .collect()
        }

        /// Set the store's `tls.root_ca`.
        fn set_root_ca(&mut self) {
            self.store.tls.root_ca = Some(std::path::PathBuf::from("/etc/spate/private-ca.pem"));
            self.feed = Trusted::without_bundle((*self.feed).clone(), self.store.clone());
        }

        fn validate(&self, section: Section) -> Result<(), ConfigError> {
            match section {
                Section::Source => self.source.validate(),
                Section::Sink => self.sink.validate(),
                Section::Feed => self.feed.validate(),
            }
        }
    }

    /// Keys a role carries that the passthrough may still set: the CA
    /// default, the `client.id` default, each role's [`Role::defaults`], and
    /// the sink's typed compression, which is a conflict rule of its own.
    const NOT_OWNED: [&str; 5] = [
        "ssl.ca.location",
        "client.id",
        "fetch.queue.backoff.ms",
        "metadata.max.age.ms",
        "compression.codec",
    ];

    /// Whether `section`'s roles carry `key` with the passthrough free to set
    /// it: [`NOT_OWNED`], and the source's reset policy, which its consumer
    /// rewrites only from `latest`. A feed consumer owns the reset policy.
    fn not_owned(section: Section, key: &str) -> bool {
        NOT_OWNED.contains(&key) || (section == Section::Source && key == "auto.offset.reset")
    }

    /// Every spelling librdkafka accepts for `key`: itself, its
    /// `topic.`-prefixed form, and each alias of the same property.
    fn spellings(key: &str) -> Vec<String> {
        let mut out = vec![key.to_owned(), format!("topic.{key}")];
        for (alias, target) in ALIASES {
            for name in [alias, target] {
                if name != key && canonical(name) == canonical(key) {
                    out.push(name.to_owned());
                }
            }
        }
        out
    }

    /// For each pair, librdkafka writes the alias to the property `canonical`
    /// names: the value set under the alias reads back under the target, and
    /// the `topic.` form maps to the same name.
    #[test]
    fn canonical_names_match_librdkafka_aliases() {
        for (alias, target) in ALIASES {
            assert_eq!(canonical(alias), canonical(target), "{alias}");
            assert_eq!(canonical(alias), target, "{alias}");
            assert_eq!(
                canonical(&format!("topic.{alias}")),
                target,
                "topic.{alias}"
            );
            let value = match target {
                "metadata.broker.list" => "broker-a:9092",
                "request.required.acks" => "-1",
                "message.timeout.ms" => "12345",
                "queue.buffering.max.ms" => "20",
                "message.send.max.retries" => "3",
                "max.in.flight.requests.per.connection" => "4",
                "fetch.message.max.bytes" => "1048577",
                _ => "gzip",
            };
            let mut cc = raw_config();
            cc.set(alias, value);
            let native = cc.create_native_config().expect("native config");
            assert_eq!(
                native.get(target).as_deref(),
                Ok(value),
                "{alias} writes {target}"
            );
        }
        assert_eq!(
            canonical("topic.metadata.propagation.max.ms"),
            "topic.metadata.propagation.max.ms"
        );
        assert_eq!(canonical("topic.request.required.acks"), canonical("acks"));
    }

    /// `auto.commit.enable` is librdkafka's legacy topic property, distinct
    /// from the global `enable.auto.commit` the source owns, and
    /// `topic.enable.auto.commit` is the topic property's alias.
    #[test]
    fn auto_commit_enable_is_not_an_alias_of_enable_auto_commit() {
        for key in ["auto.commit.enable", "topic.enable.auto.commit"] {
            let mut cc = raw_config();
            cc.set(key, "false");
            let native = cc.create_native_config().expect("native config");
            assert_eq!(
                native.get("enable.auto.commit").as_deref(),
                Ok("true"),
                "{key}"
            );
            assert_eq!(canonical(key), "auto.commit.enable", "{key}");
        }
        assert_ne!(
            canonical("auto.commit.enable"),
            canonical("enable.auto.commit")
        );
    }

    /// Each key a role sets is refused in its section's passthrough under
    /// every spelling, so no role sets a property the passthrough could race.
    #[test]
    fn every_key_a_role_sets_is_refused_in_the_passthrough() {
        let empty = Sections::over(&BTreeMap::new());
        for (section, base, role) in empty.roles(false) {
            let cc = base.config(&*role);
            for key in cc.config_map().keys() {
                if not_owned(section, key) {
                    continue;
                }
                for spelling in spellings(key) {
                    let sections = Sections::over(&map(&[(&spelling, "x")]));
                    let err = sections
                        .validate(section)
                        .expect_err(&format!("{section:?} {} accepts {spelling}", role.name()))
                        .to_string();
                    assert!(
                        err.contains(&format!("rdkafka.\"{spelling}\" cannot be overridden")),
                        "{err}"
                    );
                }
            }
        }
    }

    /// An owned key wins over the same key in an unvalidated passthrough, and
    /// a producer role's durability reaches librdkafka.
    #[test]
    fn owned_values_win_over_an_unvalidated_passthrough() {
        let empty = Sections::over(&BTreeMap::new());
        for (section, base, role) in empty.roles(false) {
            let expected = base.config(&*role);
            let wrong: BTreeMap<String, String> = expected
                .config_map()
                .keys()
                .filter(|k| !not_owned(section, k))
                .map(|k| ((*k).to_owned(), "wrong".to_owned()))
                .collect();
            let wronged = Sections::over(&wrong);
            let (_, wronged_base, wronged_role) = wronged
                .roles(false)
                .into_iter()
                .find(|(s, _, r)| *s == section && r.name() == role.name())
                .unwrap();
            let cc = wronged_base.config(&*wronged_role);
            for (key, value) in expected.config_map() {
                if !not_owned(section, key) {
                    assert_eq!(
                        cc.get(key),
                        Some(value),
                        "{section:?} {} {key}",
                        role.name()
                    );
                }
            }
            if matches!(role.name(), "producer" | "probe") {
                let native = cc.create_native_config().expect("native config");
                assert_eq!(native.get("request.required.acks").as_deref(), Ok("-1"));
                assert_eq!(native.get("enable.idempotence").as_deref(), Ok("true"));
            }
        }
    }

    /// The wrapper logs each librdkafka level under the `librdkafka` target
    /// with the facility, at the mapped level, and with the `consumer` field
    /// only when the client has an instance.
    #[test]
    fn the_wrapper_logs_every_level_to_the_librdkafka_target() {
        use RDKafkaLogLevel as L;
        for instance in [None, Some(1)] {
            let context = SpateContext((), instance);
            for (level, expected) in [
                (L::Emerg, "ERROR"),
                (L::Alert, "ERROR"),
                (L::Critical, "ERROR"),
                (L::Error, "ERROR"),
                (L::Warning, "WARN"),
                (L::Notice, "INFO"),
                (L::Info, "INFO"),
                (L::Debug, "DEBUG"),
            ] {
                let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
                    context.log(level, "FACIL", "the message");
                });
                assert_eq!(lines.len(), 1, "{level:?}: {lines:#?}");
                let line = &lines[0];
                assert!(line.contains(expected), "{level:?}: {line}");
                assert!(line.contains("librdkafka"), "{level:?}: {line}");
                assert!(line.contains("fac=\"FACIL\""), "{level:?}: {line}");
                assert!(line.contains("the message"), "{level:?}: {line}");
                assert_eq!(
                    line.contains("consumer=1"),
                    instance.is_some(),
                    "{instance:?} {level:?}: {line}"
                );
            }
        }
    }

    /// An epoch set on an element reads back, and a partition the list does
    /// not hold takes none and reads -1.
    #[test]
    fn an_epoch_set_on_an_element_reads_back() {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("t", 0, Offset::Offset(5))
            .expect("offset");
        assert_eq!(epoch_of(&tpl, "t", 0), -1);
        set_epoch(&mut tpl, "t", 0, 7);
        assert_eq!(epoch_of(&tpl, "t", 0), 7);
        set_epoch(&mut tpl, "t", 1, 9);
        set_epoch(&mut tpl, "u", 0, 9);
        assert_eq!(epoch_of(&tpl, "t", 1), -1);
        assert_eq!(epoch_of(&tpl, "t", 0), 7);
        assert_eq!(tpl.count(), 1);
        assert!(
            find_elem(&tpl, "t\0", 0).is_null(),
            "a name with a NUL finds nothing"
        );
    }

    /// A property set in the store's map and the component's, under any
    /// spelling librdkafka reads as one, is refused at the component's key,
    /// naming the store's spelling. One row per alias the overlap check
    /// folds.
    #[test]
    fn a_property_in_both_maps_is_refused_under_each_alias() {
        let store_at = SectionPath::unplaced(crate::client::COMPONENT_TYPE);
        let at = spate_core::config::SectionPath::sink(COMPONENT_TYPE);
        for (theirs, ours) in [
            ("queue.buffering.max.ms", "linger.ms"),
            ("message.send.max.retries", "retries"),
            ("max.in.flight.requests.per.connection", "max.in.flight"),
            ("fetch.message.max.bytes", "max.partition.fetch.bytes"),
            ("client.id", "client.id"),
            ("debug", "topic.debug"),
        ] {
            let err =
                merge_passthrough(&map(&[(theirs, "1")]), &store_at, &map(&[(ours, "1")]), &at)
                    .expect_err("overlap");
            assert_eq!(
                err.to_string(),
                format!(
                    "sink.kafka.rdkafka.\"{ours}\": sets the same property as \
                     `kafka.rdkafka.\"{theirs}\"`; set it in one place"
                ),
                "{ours}"
            );
        }
    }

    /// Two maps with no property in common merge into one holding both.
    #[test]
    fn disjoint_maps_merge_into_one() {
        let merged = merge_passthrough(
            &map(&[("fetch.min.bytes", "1")]),
            &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            &map(&[("linger.ms", "5")]),
            &spate_core::config::SectionPath::sink(COMPONENT_TYPE),
        )
        .expect("disjoint");
        assert_eq!(merged, map(&[("fetch.min.bytes", "1"), ("linger.ms", "5")]));
    }

    /// A store's property and a component's both reach the client, and an
    /// owned property is set over the passthrough.
    #[test]
    fn a_store_property_and_a_component_property_both_reach_the_client() {
        let mut store = KafkaStoreConfig::new("broker-a:9092");
        store.rdkafka = map(&[("socket.timeout.ms", "1234")]);
        let mut source = KafkaSourceConfig::new("orders", "spate");
        source.rdkafka = map(&[("fetch.min.bytes", "7")]);
        let source = source
            .resolve(
                &store,
                &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            )
            .expect("resolves");
        let cc = source.client_config(&store);
        assert_eq!(cc.get("socket.timeout.ms"), Some("1234"));
        assert_eq!(cc.get("fetch.min.bytes"), Some("7"));
        assert_eq!(cc.get("bootstrap.servers"), Some("broker-a:9092"));
        assert_eq!(cc.get("enable.auto.commit"), Some("true"));
    }

    /// A store's credential reaches the consumer as written, and the merge
    /// leaves the source's own `rdkafka` as configured.
    #[test]
    fn a_store_credential_reaches_the_consumer_and_stays_out_of_the_source_map() {
        let mut store = KafkaStoreConfig::new("broker-a:9092");
        store.rdkafka = map(&[("sasl.password", "hunter2")]);
        let mut source = KafkaSourceConfig::new("orders", "spate");
        source.rdkafka = map(&[("fetch.min.bytes", "7")]);
        let source = source
            .resolve(
                &store,
                &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            )
            .expect("resolves");
        let cc = source.client_config(&store);
        assert_eq!(cc.get("sasl.password"), Some("hunter2"));
        assert_eq!(cc.get("fetch.min.bytes"), Some("7"));
        assert_eq!(source.rdkafka, map(&[("fetch.min.bytes", "7")]));
    }

    /// A store's `client.id` is the consumers' id, suffixed per consumer.
    #[test]
    fn a_store_client_id_is_suffixed_per_consumer() {
        let mut store = KafkaStoreConfig::new("localhost:9092");
        store.rdkafka = map(&[("client.id", "etl")]);
        let mut source = KafkaSourceConfig::new("orders", "spate");
        source.consumers = 2;
        let source = source
            .resolve(
                &store,
                &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            )
            .expect("resolves");
        let base = source.base(&store, false);
        assert_eq!(
            base.config(&Consumer::member(&source, 1)).get("client.id"),
            Some("etl-1")
        );
    }

    /// `Base`'s `Debug` prints no value of the merged passthrough, from
    /// either map.
    #[test]
    fn base_debug_prints_no_value_from_either_map() {
        let mut store = KafkaStoreConfig::new("localhost:9092");
        store.rdkafka = map(&[("sasl.password", "hunter2")]);
        let mut source = KafkaSourceConfig::new("orders", "spate");
        source.rdkafka = map(&[("client.id", "hunter3")]);
        let source = source
            .resolve(
                &store,
                &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            )
            .expect("resolves");
        let printed = format!("{:?}", source.base(&store, false));
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(!printed.contains("hunter3"), "{printed}");
        assert!(
            printed.contains("\"sasl.password\": <redacted>"),
            "{printed}"
        );
    }

    /// A producer property in the store, read by the source's consumer, is
    /// ignored by librdkafka with a warning that names it, logged at `warn`
    /// under the `librdkafka` target when a poll serves it. A broker's line
    /// can be queued ahead of it.
    #[test]
    fn a_producer_property_in_the_store_is_warned_by_the_consumer() {
        let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
        store.rdkafka = map(&[("queue.buffering.max.messages", "1000")]);
        let source = KafkaSourceConfig::new("orders", "spate")
            .resolve(
                &store,
                &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            )
            .expect("resolves");
        let consumer: BaseConsumer<crate::context::SourceContext> = source
            .base(&store, false)
            .create(&Consumer(&source, None), SourceHooks::default())
            .expect("consumer");
        let line = crate::testutil::stop_at(&consumer, "queue.buffering.max.messages");
        // The level and target the formatter writes; a bare `WARN` would
        // also match the line's `fac="CONFWARN"`.
        assert!(line.contains("WARN librdkafka:"), "{line}");
    }

    /// A role with no error hook of its own, such as the admin client, logs
    /// each error event as a warning under the `librdkafka` target.
    #[test]
    fn the_default_error_hook_logs_a_warning() {
        let context = SpateContext((), None);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            context.error(
                KafkaError::Global(rdkafka::error::RDKafkaErrorCode::AllBrokersDown),
                "1/1 brokers are down",
            );
        });
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert!(lines[0].contains("WARN"), "{}", lines[0]);
        assert!(lines[0].contains("librdkafka"), "{}", lines[0]);
        assert!(lines[0].contains("1/1 brokers are down"), "{}", lines[0]);
    }

    /// The warning quotes the error's text cut to the bound, counted in
    /// characters, with `…` where it was cut.
    #[test]
    fn the_error_warning_cuts_the_text_to_the_bound() {
        let context = SpateContext((), None);
        let kept = "é".repeat(REPLY_TEXT_MAX_CHARS);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            context.error(
                KafkaError::Global(RDKafkaErrorCode::AllBrokersDown),
                &format!("{kept}tail"),
            );
        });
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert!(lines[0].contains(&format!("{kept}…")), "{}", lines[0]);
        assert!(!lines[0].contains("tail"), "{}", lines[0]);
    }

    /// A source running several consumers suffixes each one's `client.id`
    /// with its index, its own id or the passthrough's, and changes nothing
    /// else. One consumer keeps the unsuffixed id.
    #[test]
    fn consumer_client_ids_are_suffixed_above_one() {
        let configs = |count: usize, shared: &[(&str, &str)], own: &[(&str, &str)]| {
            let mut store = KafkaStoreConfig::new("localhost:9092");
            store.rdkafka = map(shared);
            let mut source = KafkaSourceConfig::new("orders", "spate");
            source.consumers = count;
            source.rdkafka = map(own);
            let source = source
                .resolve(
                    &store,
                    &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
                )
                .expect("resolves");
            (0..count)
                .map(|k| {
                    source
                        .base(&store, false)
                        .config(&Consumer::member(&source, k))
                })
                .collect::<Vec<ClientConfig>>()
        };
        let ids = |configs: &[ClientConfig]| -> Vec<String> {
            configs
                .iter()
                .map(|cc| cc.get("client.id").unwrap_or_default().to_owned())
                .collect()
        };
        let tls = [
            ("security.protocol", "SASL_SSL"),
            ("ssl.ca.location", "/etc/ca.pem"),
        ];

        assert_eq!(ids(&configs(1, &tls, &[])), ["spate-source-consumer"]);
        let three = configs(3, &tls, &[]);
        assert_eq!(
            ids(&three),
            [
                "spate-source-consumer-0",
                "spate-source-consumer-1",
                "spate-source-consumer-2"
            ]
        );
        let mut rest: Vec<_> = three
            .iter()
            .map(|cc| {
                let mut keys = cc.config_map();
                keys.remove("client.id");
                keys.into_iter()
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .collect::<Vec<_>>()
            })
            .collect();
        rest.dedup();
        assert_eq!(rest.len(), 1, "only client.id differs: {rest:#?}");
        assert!(
            rest[0].contains(&("ssl.ca.location".to_owned(), "/etc/ca.pem".to_owned())),
            "{rest:#?}"
        );

        assert_eq!(ids(&configs(1, &[], &[("client.id", "app")])), ["app"]);
        assert_eq!(
            ids(&configs(3, &[], &[("client.id", "app")])),
            ["app-0", "app-1", "app-2"]
        );
    }

    /// The source's consumers back a full partition queue off for 10 ms
    /// unless the passthrough sets `fetch.queue.backoff.ms`, and no other
    /// client sets it.
    #[test]
    fn only_the_source_shortens_the_fetch_queue_backoff() {
        let defaults = Sections::over(&BTreeMap::new());
        for (section, base, role) in defaults.roles(false) {
            let expected = matches!(section, Section::Source).then_some("10");
            assert_eq!(
                base.config(&*role).get("fetch.queue.backoff.ms"),
                expected,
                "{} {}",
                base.section,
                role.name()
            );
        }
        let passed = Sections::over(&map(&[("fetch.queue.backoff.ms", "1000")]));
        passed
            .validate(Section::Source)
            .expect("the backoff is not owned");
        for (_, base, role) in passed.roles(false) {
            assert_eq!(
                base.config(&*role).get("fetch.queue.backoff.ms"),
                Some("1000"),
                "{} {}",
                base.section,
                role.name()
            );
        }
    }

    /// Each role sends its own `client.id` unless the passthrough names one,
    /// which then reaches every client unchanged.
    #[test]
    fn each_role_sends_its_client_id() {
        let ids: Vec<(String, Option<String>)> = Sections::over(&BTreeMap::new())
            .configs(false)
            .into_iter()
            .map(|(label, cc)| (label, cc.get("client.id").map(str::to_owned)))
            .collect();
        let expected = [
            "spate-source-consumer",
            "spate-sink-producer",
            "spate-sink-probe",
            "spate-feed-consumer",
            "spate-feed-producer",
            "spate-feed-depth",
            "spate-feed-admin",
            "spate-feed-reader",
            "spate-feed-follower",
            "spate-feed-gate",
            "spate-feed-refetch",
        ];
        assert_eq!(
            ids.iter().map(|(_, id)| id.as_deref()).collect::<Vec<_>>(),
            expected.map(Some).to_vec(),
        );

        let quota = Sections::over(&map(&[("client.id", "quota-key")]));
        for (label, cc) in quota.configs(false) {
            assert_eq!(cc.get("client.id"), Some("quota-key"), "{label}");
        }
        for section in [Section::Source, Section::Sink, Section::Feed] {
            quota.validate(section).expect("client.id is not owned");
        }

        let oauth = Sections::over(&map(&[("sasl.oauthbearer.client.id", "svc")]));
        for (_, base, role) in oauth.roles(false) {
            assert!(base.denied(&[&*role]).is_ok(), "{}", role.name());
            assert_eq!(
                base.config(&*role).get("client.id"),
                Some(
                    format!(
                        "spate-{}-{}",
                        base.section.split('.').next().unwrap(),
                        role.name()
                    )
                    .as_str()
                )
            );
        }
    }

    /// An empty `client.id`, which librdkafka reads as unset, leaves the
    /// default in place.
    #[test]
    fn an_empty_client_id_keeps_the_spate_default() {
        let sections = Sections::over(&map(&[("client.id", "")]));
        for (label, cc) in sections.configs(false) {
            let native = cc.create_native_config().expect("native config");
            let expected = format!("spate-{}", label.replacen(".kafka-", "-", 1));
            assert_eq!(native.get("client.id"), Ok(expected), "{label}");
        }
    }

    /// Every role's configuration carries `probe` only in a vendored-OpenSSL
    /// `tls` build with no CA named and no OpenSSL environment override, and
    /// keeps a named CA as given. Regression for #825.
    #[test]
    fn every_role_reads_the_openssl_environment() {
        assert_ca_cases(
            "client::tests::every_role_reads_the_openssl_environment",
            |rdkafka| {
                let sections = Sections::over(&rdkafka);
                sections
                    .configs(crate::security::openssl_env_overrides())
                    .into_iter()
                    .map(|(label, cc)| (&*label.leak(), cc))
                    .collect()
            },
        );
    }

    /// A value librdkafka refuses names its key and never itself.
    #[test]
    fn every_role_withholds_a_rejected_value() {
        let sections = Sections::over(&map(&[("debug", "all,hunter2")]));
        for (_, base, role) in sections.roles(false) {
            let err = match role.name() {
                "consumer" | "depth" | "follower" | "refetch" => base
                    .create::<BaseConsumer<SpateContext<SourceHooks>>, _>(
                        &*role,
                        SourceHooks::default(),
                    )
                    .err(),
                "admin" => base
                    .create::<AdminClient<SpateContext<()>>, _>(&*role, ())
                    .err(),
                _ => base
                    .create::<BaseProducer<SpateContext<()>>, _>(&*role, ())
                    .err(),
            }
            .unwrap_or_else(|| panic!("{} accepted the value", role.name()));
            assert!(err.contains("debug"), "{err}");
            assert!(!err.contains("unter2"), "{err}");
        }
    }

    /// A PEM bundle as an entry builds it from `tls.root_ca`.
    const BUNDLE: &str = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n";

    /// With the store's `tls.root_ca` set, every role's client takes the
    /// entry's bundle as `ssl.ca.pem` and gets no `ssl.ca.location`, the
    /// `probe` default included. A base with no bundle, as validation builds,
    /// sets neither.
    #[test]
    fn every_role_takes_the_root_ca_bundle() {
        let mut sections = Sections::over(&BTreeMap::new());
        sections.set_root_ca();
        for (_, base, role) in sections.roles(false) {
            let label = format!("{}-{}", base.section, role.name());
            let unbuilt = base.config(&*role);
            assert_eq!(unbuilt.get("ssl.ca.pem"), None, "{label}");
            assert_eq!(unbuilt.get("ssl.ca.location"), None, "{label}");
            let built = base.trusting(Some(BUNDLE)).config(&*role);
            assert_eq!(built.get("ssl.ca.pem"), Some(BUNDLE), "{label}");
            assert_eq!(built.get("ssl.ca.location"), None, "{label}");
        }
    }

    /// While the store sets `tls.root_ca`, the passthrough may not name a CA
    /// property or turn certificate verification off, under any spelling.
    /// Without it, it may.
    #[test]
    fn root_ca_refuses_the_passthrough_ca_keys() {
        for key in [
            "ssl.ca.location",
            "ssl.ca.pem",
            "ssl.ca.certificate.stores",
            "enable.ssl.certificate.verification",
        ] {
            for spelling in spellings(key) {
                let mut sections = Sections::over(&map(&[(&spelling, "x")]));
                for (_, base, role) in sections.roles(false) {
                    let label = format!("{}-{} {spelling}", base.section, role.name());
                    assert!(base.denied(&[&*role]).is_ok(), "{label}");
                }
                sections.set_root_ca();
                for (_, base, role) in sections.roles(false) {
                    let label = format!("{}-{} {spelling}", base.section, role.name());
                    let err = base.denied(&[&*role]).expect_err(&label).to_string();
                    assert!(
                        err.starts_with(&format!(
                            "rdkafka.\"{spelling}\" cannot be overridden: conflicts with the \
                             typed `tls.root_ca` field; set one, not both"
                        )),
                        "{label}: {err}"
                    );
                }
            }
        }
    }

    /// A store with `tls.root_ca` and, when given, `security.protocol`, read
    /// two ways, with the path its errors start at: the `stores:` entry a
    /// source names, at `stores.cluster.kafka`, and a store built in code, at
    /// `kafka`.
    fn load_with_root_ca(protocol: Option<&str>) -> [(&'static str, Result<(), ConfigError>); 2] {
        let mut body = "      brokers: localhost:9092\n      \
                        tls:\n        root_ca: /etc/spate/private-ca.pem\n"
            .to_owned();
        let mut store = KafkaStoreConfig::new("localhost:9092");
        store.tls.root_ca = Some(std::path::PathBuf::from("/etc/spate/private-ca.pem"));
        if let Some(protocol) = protocol {
            body.push_str(&format!(
                "      rdkafka:\n        security.protocol: \"{protocol}\"\n"
            ));
            store
                .rdkafka
                .insert("security.protocol".to_owned(), protocol.into());
        }
        let yaml = format!(
            "pipeline: {{ name: demo }}\nstores:\n  cluster:\n    kafka:\n{body}\
             source:\n  store: cluster\n  kafka: {{ topic: orders, group_id: spate }}\n\
             sink: {{ memory: {{}} }}\n"
        );
        let cfg = spate_core::config::PipelineConfig::from_str(&yaml).expect("loads");
        [
            (
                "stores.cluster.kafka",
                crate::KafkaSource::from_component_config(&cfg.source).map(drop),
            ),
            ("kafka", store.validate()),
        ]
    }

    /// A store's `tls.root_ca` loads only under `ssl` or `sasl_ssl`, which
    /// librdkafka reads after leading whitespace and in any case, and is
    /// refused at the key under any other protocol or none.
    #[cfg(feature = "tls")]
    #[test]
    fn root_ca_needs_a_protocol_that_verifies_the_broker() {
        for protocol in [
            None,
            Some("plaintext"),
            Some("sasl_plaintext"),
            Some(" PLAINTEXT"),
        ] {
            for (path, loaded) in load_with_root_ca(protocol) {
                let msg = loaded
                    .expect_err(&format!("{path} {protocol:?}"))
                    .to_string();
                assert_eq!(
                    msg,
                    format!(
                        "{path}.tls.root_ca: needs `rdkafka.\"security.protocol\"` set to ssl \
                         or sasl_ssl, the protocols under which librdkafka verifies the broker"
                    ),
                    "{protocol:?}"
                );
            }
        }
        for protocol in ["ssl", "SASL_SSL", " ssl", "sasl_ssl"] {
            for (path, loaded) in load_with_root_ca(Some(protocol)) {
                loaded.unwrap_or_else(|e| panic!("{path} {protocol:?}: {e}"));
            }
        }
    }

    /// Without the `tls` feature, `tls.root_ca` is refused at the key with
    /// the rebuild instruction, in a store read either way.
    #[cfg(not(feature = "tls"))]
    #[test]
    fn root_ca_needs_the_tls_feature() {
        for (path, loaded) in load_with_root_ca(None) {
            let msg = loaded.expect_err(path).to_string();
            assert!(
                msg.starts_with(&format!("{path}.tls.root_ca: requests TLS/SASL")),
                "{msg}"
            );
            assert!(msg.contains("kafka-tls"), "{msg}");
        }
    }

    /// `Debug` on a base shows every passthrough key and none of the values,
    /// and the CA bundle's length and none of its text.
    #[test]
    fn base_debug_never_prints_passthrough_values() {
        let rdkafka = map(&[
            ("ssl.key.pem", "PRIVATE-KEY"),
            (
                "sasl.oauthbearer.client.credentials.client.secret",
                "hunter2",
            ),
        ]);
        let base = Base {
            section: "source.kafka",
            brokers: "localhost:9092",
            rdkafka: Cow::Owned(rdkafka),
            statistics_interval: Duration::from_secs(5),
            openssl_env: false,
            root_ca: true,
            ca_pem: Some("-----BEGIN CERTIFICATE-----\nMIIB\n"),
        };
        let printed = format!("{base:?}");
        assert!(!printed.contains("PRIVATE-KEY"), "{printed}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(printed.contains("\"ssl.key.pem\": <redacted>"), "{printed}");
        assert!(!printed.contains("MIIB"), "{printed}");
        assert!(printed.contains("ca_pem_bytes: Some(33)"), "{printed}");
    }

    /// Pins that building a TLS client leaves OpenSSL's exit handler
    /// unregistered. Regression for #1752.
    #[cfg(feature = "tls")]
    #[test]
    fn a_tls_client_leaves_openssl_running_through_process_exit() {
        use rdkafka::producer::{BaseProducer, DefaultProducerContext};

        spate_test_support::assert_openssl_runs_through_exit(
            "client::tests::a_tls_client_leaves_openssl_running_through_process_exit",
            || {
                let mut config = new_config();
                config
                    .set("bootstrap.servers", "127.0.0.1:1")
                    .set("security.protocol", "ssl")
                    .set("ssl.ca.location", "probe");
                let client: BaseProducer<DefaultProducerContext> =
                    construct(&config, DefaultProducerContext).unwrap();
                drop(client);
            },
        );
    }

    /// Pins that librdkafka narrows a `statistics.interval.ms` of 2^32 to
    /// `0`, which it reads as off, so the 24h ceiling of
    /// `STATISTICS_INTERVAL` also keeps such a value out.
    #[test]
    fn librdkafka_wraps_a_statistics_interval_at_2_pow_32() {
        let mut cc = new_config();
        cc.set("statistics.interval.ms", "4294967296");
        let native = cc.create_native_config().expect("native config");
        assert_eq!(native.get("statistics.interval.ms"), Ok("0".to_owned()));
    }
}
