//! The credentials provider the SDK client loads through: it runs each load
//! on a task of its own, so a load outlives the call that started it. Also
//! builds the providers an `sqs` store's identity keys name.

use crate::store::SqsStoreConfig;
use aws_config::SdkConfig;
use aws_config::profile::ProfileFileCredentialsProvider;
use aws_config::provider_config::ProviderConfig;
use aws_config::sts::AssumeRoleProvider;
use aws_credential_types::Credentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider, future};
use spate_core::error::{cut_chain, find_source};
use spate_core::task::{self, TaskHandle};
use std::error::Error;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::sync::watch;
use tracing::Instrument as _;

/// How long one load runs before it ends as timed out: the longest bound
/// of any call the client makes.
pub(crate) const LOAD_BOUND: Duration = crate::client::RECEIVE_OPERATION_TIMEOUT;

/// How long before expiry the SDK's identity cache refreshes on every call.
/// A finished load nobody awaited is handed out only while the cache would
/// keep its credentials.
const REFRESH_BUFFER: Duration = Duration::from_secs(60);

/// How long before expiry a failed load starts to fail the calls. After a
/// failure it takes as temporary, the SDK's identity cache serves the
/// credentials it holds for up to 90 s, or half their time left if that is
/// longer, without checking their expiry. With this much time left or less,
/// that pause could outlast them.
const LAST_STRETCH: Duration = Duration::from_secs(90);

/// How long a call waits for a load while the credentials in use are not in
/// their [`LAST_STRETCH`]. Half the shortest renewal period, so an extension
/// sent while a load is slow still reaches SQS.
const EARLY_WAIT: Duration = Duration::from_millis(500);

type Outcome = Result<Credentials, Arc<CredentialsError>>;

/// A load under way or finished, until a caller takes its outcome.
struct Load {
    outcome: watch::Receiver<Option<Outcome>>,
    /// Aborted when the load leaves the slot or the provider drops.
    _task: TaskHandle<()>,
}

/// What a call does with the slot: await a load, or take credentials a
/// load nobody awaited left behind.
enum Joined {
    Await(watch::Receiver<Option<Outcome>>),
    Ready(Credentials),
}

/// What a [`SharedLoad`] keeps between calls.
#[derive(Default)]
struct Slot {
    load: Option<Load>,
    /// The credentials handed out last, which the identity cache holds.
    last: Option<Credentials>,
}

/// Wraps the client's credentials provider so that each load runs on a task
/// of its own, and no failed load leaves the SDK signing with expired
/// credentials.
///
/// The SDK runs a load inside the call that needs credentials, and a call
/// given up at its timeout drops it. Here a dropped call leaves the load
/// running, and the next call awaits it. At most one load runs at a time,
/// on the runtime that polled the call that started it. A load ends when it
/// finishes, after [`LOAD_BOUND`], or when this provider drops. A finished
/// load is handed out once: to every call awaiting it, or else to the next
/// call, and the call after that starts a new load.
///
/// The SDK's identity cache starts to refresh credentials minutes before
/// they expire. Until their [`LAST_STRETCH`], a call waits [`EARLY_WAIT`]
/// for the load, and a failure is marked so that the cache keeps the
/// credentials it has. From then on a call waits for the load to end, and
/// its failure fails the call.
///
/// In `aws-runtime` 1.12.0, a refresh starts 5 minutes before the expiry of
/// credentials that had 20 minutes or less left when they were loaded, and 60
/// minutes before for 90 minutes or more. For any time in between, it starts
/// 15 minutes before. The credentials of a `credential_process` are refreshed
/// 10 seconds before they expire. After a failed refresh, the cache waits 1 to
/// 10 minutes before it tries again.
pub(crate) struct SharedLoad {
    inner: SharedCredentialsProvider,
    now: fn() -> SystemTime,
    slot: Mutex<Slot>,
}

impl SharedLoad {
    pub(crate) fn new(inner: SharedCredentialsProvider) -> Self {
        // The expiry is a provider's wall-clock time, compared as the SDK's
        // identity cache compares it.
        Self::with_clock(inner, spate_core::clock::wall_now)
    }

    pub(crate) fn with_clock(inner: SharedCredentialsProvider, now: fn() -> SystemTime) -> Self {
        Self {
            inner,
            now,
            slot: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Joins the load under way, takes the one left behind, or starts one.
    fn join_or_start(&self) -> Joined {
        let mut slot = self.lock();
        if let Some(load) = slot.load.take() {
            // A closed channel with no outcome is a load its runtime dropped.
            let running = load.outcome.borrow().is_none() && load.outcome.has_changed().is_ok();
            if running {
                let outcome = load.outcome.clone();
                slot.load = Some(load);
                return Joined::Await(outcome);
            }
            // The ones handed out last are not handed out again: the service
            // may have rejected them since.
            if let Some(Ok(credentials)) = &*load.outcome.borrow()
                && slot.last.as_ref() != Some(credentials)
                && credentials
                    .expiry()
                    .is_none_or(|expiry| expiry > (self.now)() + REFRESH_BUFFER)
            {
                return Joined::Ready(credentials.clone());
            }
        }
        let (send, outcome) = watch::channel(None);
        let task = task::spawn(
            "sqs-credentials-load",
            load(self.inner.clone(), self.now, send).instrument(tracing::Span::current()),
        );
        slot.load = Some(Load {
            outcome: outcome.clone(),
            _task: task,
        });
        Joined::Await(outcome)
    }

    /// Waits for the load `outcome` comes from, and clears the slot if it
    /// still holds that load.
    async fn finish(&self, mut outcome: watch::Receiver<Option<Outcome>>) -> Outcome {
        let got = outcome
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|got| got.clone());
        let mut slot = self.lock();
        if slot
            .load
            .as_ref()
            .is_some_and(|load| load.outcome.same_channel(&outcome))
        {
            slot.load = None;
        }
        got.unwrap_or_else(|| Err(failure("the credentials load was cancelled")))
    }

    /// The time left on the credentials handed out last. `None` before the
    /// first, and for credentials with no expiry.
    fn time_left(&self) -> Option<Duration> {
        let expiry = self.lock().last.as_ref()?.expiry()?;
        Some(expiry.duration_since((self.now)()).unwrap_or_default())
    }

    /// `e` marked for the identity cache by the time left once the load has
    /// failed: keep serving the credentials it has, or fail the call.
    fn mark(&self, e: Arc<CredentialsError>) -> CredentialsError {
        match self.time_left() {
            None => CredentialsError::provider_error(Shared(e)),
            Some(left) if left > LAST_STRETCH => CredentialsError::source_expired(Shared(e)),
            Some(_) => CredentialsError::non_recoverable(Shared(e)),
        }
    }
}

impl ProvideCredentials for SharedLoad {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(async move {
            // `EARLY_WAIT` more, so that a wait cut short never ends in the
            // last stretch.
            let early = self
                .time_left()
                .is_some_and(|left| left > LAST_STRETCH + EARLY_WAIT);
            let got = match self.join_or_start() {
                Joined::Ready(credentials) => Ok(credentials),
                Joined::Await(outcome) if early => {
                    // Real time, as in `load`.
                    tokio::time::timeout(EARLY_WAIT, self.finish(outcome))
                        .await
                        .unwrap_or_else(|_| {
                            Err(failure(format!(
                                "the credentials are still loading after {EARLY_WAIT:?}; a later \
                                 call uses them"
                            )))
                        })
                }
                Joined::Await(outcome) => self.finish(outcome).await,
            };
            match got {
                Ok(credentials) => {
                    self.lock().last = Some(credentials.clone());
                    Ok(credentials)
                }
                Err(e) => Err(self.mark(e)),
            }
        })
    }
}

/// A failed load that `why` describes.
fn failure(why: impl Into<Box<dyn Error + Send + Sync>>) -> Arc<CredentialsError> {
    Arc::new(CredentialsError::provider_error(why))
}

impl fmt::Debug for SharedLoad {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedLoad")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

/// Runs one load of `inner` and sends its outcome. The provider runs on a
/// task of its own so that a panic in it reaches the callers as an error.
/// Credentials that have expired by `now` are a failed load.
async fn load(
    inner: SharedCredentialsProvider,
    now: fn() -> SystemTime,
    send: watch::Sender<Option<Outcome>>,
) {
    // Aborting the load drops this handle, which ends the provider's own
    // future too.
    let mut call = task::spawn("sqs-credentials-provider", async move {
        inner.provide_credentials().await
    });
    // Real time: the client's provider serves every call and holds no feed
    // clock, and the SDK times those calls on tokio time.
    let outcome = match tokio::time::timeout(LOAD_BOUND, &mut call).await {
        Ok(Ok(Ok(credentials))) if credentials.expiry().is_some_and(|e| e <= now()) => Err(
            CredentialsError::provider_error("the provider returned expired credentials"),
        ),
        Ok(Ok(result)) => result,
        Ok(Err(join)) => Err(CredentialsError::provider_error(ended(join))),
        Err(_) => Err(CredentialsError::provider_timed_out(LOAD_BOUND)),
    };
    if let Err(e) = &outcome {
        tracing::warn!(error = %cut_chain(e), "loading AWS credentials failed");
    }
    send.send_replace(Some(outcome.map_err(Arc::new)));
}

/// What a provider task that did not return says of how it ended.
fn ended(join: tokio::task::JoinError) -> String {
    if !join.is_panic() {
        return "the credentials load was cancelled".to_owned();
    }
    let payload = join.into_panic();
    format!(
        "the credentials provider panicked: {}",
        task::panic_text(&*payload)
    )
}

/// The credentials of `profile` alone, loaded over `conf`'s HTTP client,
/// region, timeouts and retry. A role, web identity or SSO login the profile
/// names makes its call with those settings.
pub(crate) fn profile_credentials(
    profile: &str,
    conf: &ProviderConfig,
) -> SharedCredentialsProvider {
    SharedCredentialsProvider::new(NamedProfile {
        name: profile.to_owned(),
        inner: ProfileFileCredentialsProvider::builder()
            .configure(conf)
            .profile_name(profile)
            .build(),
    })
}

/// `role_arn` assumed through STS with `store`'s external ID and session
/// name. The base credentials, HTTP client, region, timeouts, retry and any
/// shared endpoint come from `sdk`.
pub(crate) async fn assume_role(
    store: &SqsStoreConfig,
    role_arn: &str,
    sdk: &SdkConfig,
) -> SharedCredentialsProvider {
    let mut role = AssumeRoleProvider::builder(role_arn).configure(sdk);
    if let Some(id) = &store.external_id {
        role = role.external_id(id.expose());
    }
    if let Some(name) = &store.role_session_name {
        role = role.session_name(name);
    }
    SharedCredentialsProvider::new(AssumedRole(role.build().await))
}

/// An assumed role whose `Debug` omits the request it sends. The SDK's
/// derived `Debug` prints the `AssumeRole` input, `external_id` included.
struct AssumedRole(AssumeRoleProvider);

impl fmt::Debug for AssumedRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AssumedRole").finish_non_exhaustive()
    }
}

impl ProvideCredentials for AssumedRole {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        self.0.provide_credentials()
    }
}

/// A profile's provider whose error names the profile when the profile
/// holds no credentials. The SDK then fails with "the credential provider
/// was not enabled" and no source, naming neither the profile nor a cause.
#[derive(Debug)]
struct NamedProfile {
    name: String,
    inner: ProfileFileCredentialsProvider,
}

impl ProvideCredentials for NamedProfile {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(async move {
            self.inner.provide_credentials().await.map_err(|e| {
                if matches!(e, CredentialsError::CredentialsNotLoaded(_)) && e.source().is_none() {
                    CredentialsError::not_loaded(format!(
                        "the AWS profile `{}` holds no credentials",
                        self.name
                    ))
                } else {
                    e
                }
            })
        })
    }
}

/// One load's error, handed to each caller that awaited the load. It prints
/// the load's error chain, cut to the bound of a client's error text.
///
/// It has no source. The identity cache searches the source chain for the
/// SDK's own marks, which its providers nest at any depth, and only the one
/// [`SharedLoad::mark`] sets may reach it. [`failed_load`] finds the load's
/// error.
struct Shared(Arc<CredentialsError>);

impl fmt::Display for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The error this one is wrapped in says that a load failed.
        let e: &(dyn Error + 'static) = match (&*self.0, self.0.source()) {
            (CredentialsError::ProviderError(_), Some(cause)) => cause,
            _ => &*self.0,
        };
        f.write_str(&cut_chain(e))
    }
}

/// The text `Display` prints: the SDK logs an error's `Debug`, and the
/// load's own holds the raw HTTP response.
impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl Error for Shared {}

/// The error of the credentials load that failed the call `e` came from.
pub(crate) fn failed_load<'a>(e: &'a (dyn Error + 'static)) -> Option<&'a (dyn Error + 'static)> {
    find_source::<Shared>(e).map(|shared| &*shared.0 as _)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_stub::{ScriptedCredentials, keys, test_wall};
    use spate_core::clock::tokio::{Stopwatch, SystemClock};
    use spate_core::error::{REPLY_TEXT_MAX_CHARS, chain};
    use std::time::UNIX_EPOCH;
    use tokio::time::timeout;

    const MS: Duration = Duration::from_millis(1);

    /// Pins that an assumed role's `Debug` omits the store's `external_id`,
    /// which the SDK's own `Debug` prints.
    #[tokio::test]
    async fn an_assumed_role_prints_no_external_id() {
        let sdk = aws_config::defaults(crate::client::behavior_version())
            .region(aws_config::Region::new("eu-west-2"))
            .credentials_provider(SharedCredentialsProvider::new(keys(None)))
            .load()
            .await;
        let mut store = SqsStoreConfig::new();
        store.external_id = Some("spate-external-hunter3".into());
        let role = assume_role(&store, "arn:aws:iam::111122223333:role/reader", &sdk).await;
        let printed = format!("{role:?}");
        assert!(printed.contains("AssumedRole"), "{printed}");
        assert!(!printed.contains("hunter3"), "{printed}");
    }

    /// Answers each load with keys that never expire after `d`.
    fn every_load_takes(d: Duration) -> Arc<ScriptedCredentials> {
        ScriptedCredentials::new(move |_| {
            Box::pin(async move {
                tokio::time::sleep(d).await;
                Ok(keys(None))
            })
        })
    }

    /// Pins that a call given up during a load leaves it running, that the
    /// calls after it share that one load, and that the call after those
    /// starts a new one.
    #[tokio::test(start_paused = true)]
    async fn overlapping_calls_share_one_inner_load() {
        let inner = every_load_takes(1_200 * MS);
        let wrapper = SharedLoad::new(inner.provider());
        assert!(
            timeout(500 * MS, wrapper.provide_credentials())
                .await
                .is_err()
        );
        let (b, c) = tokio::join!(wrapper.provide_credentials(), wrapper.provide_credentials());
        assert_eq!(b.unwrap().access_key_id(), "AKIDSCRIPTED");
        assert_eq!(c.unwrap().access_key_id(), "AKIDSCRIPTED");
        assert_eq!(inner.started(), 1);
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 2);
    }

    /// Pins that a load nobody awaits when it finishes is handed to the
    /// next call, once, even past the SDK cache's own load timeout.
    #[tokio::test(start_paused = true)]
    async fn a_finished_load_is_handed_out_once() {
        let inner = every_load_takes(Duration::from_secs(40));
        let wrapper = SharedLoad::new(inner.provider());
        assert!(
            timeout(Duration::from_secs(1), wrapper.provide_credentials())
                .await
                .is_err()
        );
        tokio::time::sleep(Duration::from_secs(40)).await;
        assert_eq!(inner.finished(), 1);
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 1);
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 2);
    }

    /// Fails the first load with "no profile" after `d`; later loads
    /// answer at once.
    fn first_load_fails_after(d: Duration) -> Arc<ScriptedCredentials> {
        ScriptedCredentials::new(move |n| {
            Box::pin(async move {
                if n == 0 {
                    tokio::time::sleep(d).await;
                    return Err(CredentialsError::provider_error("no profile"));
                }
                Ok(keys(None))
            })
        })
    }

    /// Pins that a failed load reaches the call awaiting it with its cause,
    /// and that a failure nobody awaited is never handed to a later call.
    #[tokio::test(start_paused = true)]
    async fn a_failed_load_reaches_its_caller_and_is_not_kept() {
        let inner = first_load_fails_after(Duration::ZERO);
        let wrapper = SharedLoad::new(inner.provider());
        let e = wrapper.provide_credentials().await.unwrap_err();
        assert_eq!(
            chain(&e),
            "an error occurred while loading credentials: no profile"
        );
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 2);

        let inner = first_load_fails_after(Duration::from_secs(1));
        let wrapper = SharedLoad::new(inner.provider());
        assert!(
            timeout(500 * MS, wrapper.provide_credentials())
                .await
                .is_err()
        );
        inner.until_finished(1).await;
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 2);
    }

    /// Pins that a provider that panics fails the call with the panic's
    /// text, and that the next call starts a new load.
    #[tokio::test(start_paused = true)]
    async fn a_panicking_load_reads_as_an_error() {
        let inner = ScriptedCredentials::new(|n| {
            Box::pin(async move {
                assert!(n > 0, "boom");
                Ok(keys(None))
            })
        });
        let wrapper = SharedLoad::new(inner.provider());
        let e = wrapper.provide_credentials().await.unwrap_err();
        assert!(chain(&e).contains("panicked: boom"), "{}", chain(&e));
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 2);
    }

    /// The first load never answers; later loads answer at once.
    fn first_load_hangs() -> Arc<ScriptedCredentials> {
        ScriptedCredentials::new(|n| {
            Box::pin(async move {
                if n == 0 {
                    std::future::pending::<()>().await;
                }
                Ok(keys(None))
            })
        })
    }

    /// Pins that a call joins a load that has not answered within its
    /// bound, and that past [`LOAD_BOUND`] the next call starts a new one.
    #[tokio::test(start_paused = true)]
    async fn a_stuck_load_is_started_over_after_its_bound() {
        let inner = first_load_hangs();
        let wrapper = SharedLoad::new(inner.provider());
        let second = Duration::from_secs(1);
        assert!(
            timeout(second, wrapper.provide_credentials())
                .await
                .is_err()
        );
        tokio::time::sleep(Duration::from_secs(29)).await;
        assert!(
            timeout(second, wrapper.provide_credentials())
                .await
                .is_err()
        );
        assert_eq!(inner.started(), 1, "a call inside the bound joins the load");
        tokio::time::sleep(LOAD_BOUND - Duration::from_secs(30)).await;
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 2);
    }

    /// Pins that a load whose runtime was dropped is started over on the
    /// next call, which does not wait on the dead load.
    #[test]
    fn a_load_its_runtime_dropped_is_started_over() {
        let paused = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap()
        };
        let inner = every_load_takes(Duration::from_secs(1));
        let wrapper = SharedLoad::new(inner.provider());
        paused().block_on(async {
            assert!(
                timeout(500 * MS, wrapper.provide_credentials())
                    .await
                    .is_err()
            );
        });
        let got = paused().block_on(wrapper.provide_credentials());
        assert_eq!(got.unwrap().access_key_id(), "AKIDSCRIPTED");
        assert_eq!(inner.started(), 2);
    }

    /// The fixed instant the clock-taking tests read as now.
    fn fixed_now() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_000_000)
    }

    /// Pins that a load nobody awaited is handed out only while its keys
    /// have more than the refresh buffer left.
    #[tokio::test(start_paused = true)]
    async fn a_kept_result_inside_the_refresh_buffer_is_not_handed_out() {
        for (left, handed_out) in [(59, false), (60, false), (61, true)] {
            let expiry = fixed_now() + Duration::from_secs(left);
            let inner = ScriptedCredentials::new(move |_| {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    Ok(keys(Some(expiry)))
                })
            });
            let wrapper = SharedLoad::with_clock(inner.provider(), fixed_now);
            assert!(
                timeout(500 * MS, wrapper.provide_credentials())
                    .await
                    .is_err()
            );
            inner.until_finished(1).await;
            wrapper.provide_credentials().await.unwrap();
            let loads = if handed_out { 1 } else { 2 };
            assert_eq!(inner.started(), loads, "{left} s left");
        }
    }

    /// Hands `first` out, then fails each load after `d` with `e`.
    fn then_fails(
        first: Credentials,
        d: Duration,
        e: fn() -> CredentialsError,
    ) -> Arc<ScriptedCredentials> {
        ScriptedCredentials::new(move |n| {
            let first = first.clone();
            Box::pin(async move {
                if n == 0 {
                    return Ok(first);
                }
                tokio::time::sleep(d).await;
                Err(e())
            })
        })
    }

    /// The mark on `e`, after checking that the identity cache can find no
    /// other in its source chain.
    fn only_mark(e: &CredentialsError) -> &'static str {
        let mut next = e.source();
        while let Some(source) = next {
            assert!(
                source.downcast_ref::<CredentialsError>().is_none(),
                "{source}"
            );
            next = source.source();
        }
        match e {
            CredentialsError::ProviderError(_) => "none",
            CredentialsError::SourceExpired(_) => "keep serving",
            CredentialsError::NonRecoverable(_) => "fail",
            other => panic!("{other:?}"),
        }
    }

    fn nested_mark() -> CredentialsError {
        CredentialsError::provider_error(CredentialsError::non_recoverable("refused"))
    }

    /// Pins the mark a failed load carries by the time left on the
    /// credentials handed out before it, and that the SDK's own mark, nested
    /// in the load's error, is not in reach of the cache.
    #[tokio::test(start_paused = true)]
    async fn a_failed_load_is_marked_by_the_time_left() {
        for (left, mark) in [
            (Some(89), "fail"),
            (Some(90), "fail"),
            (Some(91), "keep serving"),
            (None, "none"),
        ] {
            let expiry = left.map(|s| fixed_now() + Duration::from_secs(s));
            let inner = then_fails(keys(expiry), Duration::ZERO, nested_mark);
            let wrapper = SharedLoad::with_clock(inner.provider(), fixed_now);
            wrapper.provide_credentials().await.unwrap();
            let e = wrapper.provide_credentials().await.unwrap_err();
            assert_eq!(only_mark(&e), mark, "{left:?} left");
        }
        let inner = ScriptedCredentials::new(|_| Box::pin(async { Err(nested_mark()) }));
        let first = SharedLoad::new(inner.provider());
        let e = first.provide_credentials().await.unwrap_err();
        assert_eq!(only_mark(&e), "none", "nothing handed out");
    }

    /// Pins that the time left is read once the load has failed, and that a
    /// wait which could end in the last stretch is not cut short.
    #[tokio::test(start_paused = true)]
    async fn a_wait_near_the_last_stretch_runs_to_the_loads_end() {
        for left in [
            LAST_STRETCH + EARLY_WAIT - 100 * MS,
            LAST_STRETCH + EARLY_WAIT,
        ] {
            let first = keys(Some(test_wall() + left));
            let inner = then_fails(first, Duration::from_secs(2), nested_mark);
            let wrapper = SharedLoad::with_clock(inner.provider(), test_wall);
            wrapper.provide_credentials().await.unwrap();
            let e = wrapper.provide_credentials().await.unwrap_err();
            assert_eq!(only_mark(&e), "fail", "{left:?} left");
            assert_eq!(inner.finished(), 2, "{left:?} left: the call waited");
        }
    }

    /// Pins that a call waits [`EARLY_WAIT`] for a load while the credentials
    /// handed out last have time left, and that the load goes on.
    #[tokio::test(start_paused = true)]
    async fn an_early_wait_is_cut_short() {
        let first = keys(Some(test_wall() + Duration::from_secs(600)));
        let inner = then_fails(first, Duration::from_secs(2), nested_mark);
        let wrapper = SharedLoad::with_clock(inner.provider(), test_wall);
        wrapper.provide_credentials().await.unwrap();
        let started = Stopwatch::start(&SystemClock);
        let e = wrapper.provide_credentials().await.unwrap_err();
        assert_eq!(started.elapsed(&SystemClock), EARLY_WAIT);
        assert_eq!(only_mark(&e), "keep serving");
        assert!(
            chain(&e)
                .ends_with("the credentials are still loading after 500ms; a later call uses them"),
            "{}",
            chain(&e)
        );
        inner.until_finished(2).await;
    }

    /// Pins that credentials already expired when a load answers with them
    /// are a failed load.
    #[tokio::test(start_paused = true)]
    async fn expired_credentials_are_a_failed_load() {
        for (left, expired) in [(0, true), (1, false)] {
            let expiry = fixed_now() + Duration::from_secs(left);
            let inner =
                ScriptedCredentials::new(move |_| Box::pin(async move { Ok(keys(Some(expiry))) }));
            let wrapper = SharedLoad::with_clock(inner.provider(), fixed_now);
            let got = wrapper.provide_credentials().await;
            assert_eq!(got.is_err(), expired, "{left} s left: {got:?}");
        }
    }

    /// Pins that a finished load nobody awaited is not handed out when it
    /// holds the credentials handed out last, which SQS may have rejected.
    #[tokio::test(start_paused = true)]
    async fn a_kept_result_equal_to_the_last_is_not_handed_out() {
        let inner = every_load_takes(Duration::from_secs(1));
        let wrapper = SharedLoad::new(inner.provider());
        wrapper.provide_credentials().await.unwrap();
        assert!(
            timeout(500 * MS, wrapper.provide_credentials())
                .await
                .is_err()
        );
        inner.until_finished(2).await;
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 3);
    }

    /// Pins that a failed load prints none of the HTTP response its error
    /// holds, in `Display` or `Debug`.
    #[tokio::test]
    async fn a_failed_load_prints_no_raw_response() {
        let inner = ScriptedCredentials::new(|_| {
            Box::pin(async {
                Err(CredentialsError::provider_error(crate::error::denied_with(
                    "hunter2",
                )))
            })
        });
        let wrapper = SharedLoad::new(inner.provider());
        let e = wrapper.provide_credentials().await.unwrap_err();
        for shown in [chain(&e), format!("{e:?}")] {
            assert!(shown.contains("AccessDenied"), "{shown}");
            assert!(!shown.contains("hunter2"), "{shown}");
        }
    }

    /// Pins one warning per failed load, however many calls gave up on it.
    #[test]
    fn a_failed_credentials_load_warns_once() {
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(async {
                    let inner = first_load_fails_after(Duration::from_secs(1));
                    let wrapper = SharedLoad::new(inner.provider());
                    for _ in 0..2 {
                        assert!(
                            timeout(200 * MS, wrapper.provide_credentials())
                                .await
                                .is_err()
                        );
                    }
                    wrapper.provide_credentials().await.unwrap_err();
                    assert_eq!(inner.started(), 1);
                });
        });
        assert_eq!(
            lines,
            [
                " WARN spate_sqs::credentials: loading AWS credentials failed error=an error \
              occurred while loading credentials: no profile"
            ]
        );
    }

    /// The warning for a failed load is cut to the bound a client's error
    /// text is cut to, however long the provider's error, and keeps the end of
    /// it: a `credential_process` can print its error last.
    #[test]
    fn a_failed_load_warning_is_cut_to_the_reply_bound() {
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(async {
                    let inner = ScriptedCredentials::new(|_| {
                        Box::pin(async {
                            Err(CredentialsError::provider_error(format!(
                                "{} session expired",
                                "x".repeat(4 * REPLY_TEXT_MAX_CHARS)
                            )))
                        })
                    });
                    SharedLoad::new(inner.provider())
                        .provide_credentials()
                        .await
                        .unwrap_err();
                });
        });
        let head = "an error occurred while loading credentials: ";
        let end = " session expired";
        let half = REPLY_TEXT_MAX_CHARS / 2;
        let (before, after) = (
            "x".repeat(half - head.chars().count()),
            "x".repeat(half - end.chars().count()),
        );
        assert_eq!(
            lines,
            [format!(
                " WARN spate_sqs::credentials: loading AWS credentials failed \
                 error={head}{before}…{after}{end}"
            )]
        );
    }

    /// Pins that a call taking a load's outcome late leaves a newer load in
    /// the slot, so a call during that newer load joins it.
    #[tokio::test(start_paused = true)]
    async fn a_late_taker_leaves_a_newer_load_in_place() {
        use std::future::{Future as _, poll_fn};
        use std::task::Poll;
        let inner = every_load_takes(Duration::from_secs(1));
        let wrapper = SharedLoad::new(inner.provider());
        let mut late = std::pin::pin!(wrapper.provide_credentials());
        let mut pending = std::pin::pin!(wrapper.provide_credentials());
        assert!(poll_fn(|cx| Poll::Ready(late.as_mut().poll(cx).is_pending())).await);
        inner.until_finished(1).await;
        wrapper.provide_credentials().await.unwrap();
        assert!(poll_fn(|cx| Poll::Ready(pending.as_mut().poll(cx).is_pending())).await);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(inner.started(), 2);
        late.await.unwrap();
        wrapper.provide_credentials().await.unwrap();
        assert_eq!(inner.started(), 2, "a call during the second load joins it");
    }

    /// Pins that a load stuck past [`LOAD_BOUND`] fails the
    /// call awaiting it as timed out.
    #[tokio::test(start_paused = true)]
    async fn a_load_stuck_past_its_bound_fails_as_timed_out() {
        let inner = first_load_hangs();
        let wrapper = SharedLoad::new(inner.provider());
        let e = wrapper.provide_credentials().await.unwrap_err();
        assert_eq!(
            chain(&e),
            "an error occurred while loading credentials: credentials provider timed out after \
             60 seconds"
        );
    }

    /// Pins the placeholder a provider panic with a payload that is not a
    /// string reaches the call with.
    #[tokio::test(start_paused = true)]
    async fn a_non_string_panic_reads_as_the_placeholder() {
        let inner =
            ScriptedCredentials::new(|_| Box::pin(async move { std::panic::panic_any(7_u32) }));
        let wrapper = SharedLoad::new(inner.provider());
        let e = wrapper.provide_credentials().await.unwrap_err();
        assert_eq!(
            chain(&e),
            "an error occurred while loading credentials: the credentials provider panicked: \
             non-string panic payload"
        );
    }

    /// Pins that a panic with a formatted message, as `unwrap` and `expect`
    /// raise, reaches the call with its text.
    #[tokio::test(start_paused = true)]
    async fn a_formatted_panic_reads_as_its_text() {
        let inner = ScriptedCredentials::new(|n| {
            Box::pin(async move {
                assert!(n > 0, "boom on load {n}");
                Ok(keys(None))
            })
        });
        let wrapper = SharedLoad::new(inner.provider());
        let e = wrapper.provide_credentials().await.unwrap_err();
        assert!(
            chain(&e).contains("panicked: boom on load 0"),
            "{}",
            chain(&e)
        );
    }
}
