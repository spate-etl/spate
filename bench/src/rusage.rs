//! Peak resident set, CPU time, system time and voluntary context switches,
//! read from the kernel's own accounting, and two readings of the process as
//! it is now: its thread count and its current resident set.
//!
//! One `getrusage` call answers all four. The first two are the figures a
//! wall-clock number cannot supply on its own: how much memory the machine had
//! to find, and how much of the elapsed time was work rather than waiting.
//!
//! The last two show contention that neither wall time nor an allocation count
//! shows. A thread that blocks on a lock another thread holds gives up its CPU,
//! which the kernel counts as a voluntary context switch, and the waking and
//! sleeping it takes shows as system time. Like CPU time, both are running
//! totals.
//!
//! They are taken at different moments, though, and the difference matters.
//! CPU time is a running total, so it is read at the two ends of the measured
//! region and differenced. The resident set is a high-water mark that cannot be
//! reset, so it needs the gate below instead.
//!
//! # Readings of the process as it is now
//!
//! [`thread_count`] and [`resident_bytes`] answer "how much now", which
//! `getrusage` cannot: its resident figure is the peak. A caller that wants
//! the peak of one phase samples them while the phase runs. They come from
//! `proc_pidinfo` on macOS and from `/proc/self/status` on Linux and Android,
//! and read `None` elsewhere. spate-core's `process_` gauges read the same two
//! figures through `metrics_process`, but each of its readings also lists every
//! open file descriptor, so its cost grows with the sockets a run holds. These
//! read nothing else.
//!
//! A joined thread stays in the thread count until the kernel reaps it, and on
//! Linux and macOS that can be after the join returns. A caller that reads a
//! baseline after joining a thread takes a [`CountedThread`] on that thread
//! and waits until it reads uncounted.
//!
//! On macOS freed memory can stay counted as resident, so the current figure
//! need not fall when a large buffer is dropped. On Linux it falls.
//!
//! # Why a watch rather than a reading
//!
//! `ru_maxrss` is monotonic for the life of the process and cannot be reset, so
//! a bare reading answers "what did this *process* peak at", which is rarely the
//! question. A case that builds a corpus before measuring may peak while
//! building it, and that peak has nothing to do with the code under test.
//!
//! [`PeakWatch`] is a **validity gate, not a subtraction**. It takes a baseline
//! when setup is done, before any warm-up, since a warm-up runs the same
//! routine and would otherwise set the mark the measurement is then judged
//! against, and reports the process peak only if the process rose above that
//! baseline afterwards. What that buys is narrow: it shows running the case
//! set the mark, so the number is about the case rather than about whatever
//! preceded it. It does not remove the baseline from the figure. The value
//! reported is the process peak, and anything still resident from setup is
//! inside it.
//!
//! A case that never sets the mark reports no `peak_rss_bytes` at all and says
//! so in a note. An absent metric is not a zero: the comparator leaves it out
//! of the table rather than rendering a hundred-percent drop.
//!
//! # One record per process
//!
//! The harness runs one process per (case, replicate) for this reason. A peak
//! taken over ten replicates is not comparable with a peak taken over one, and
//! a second case in the same process would inherit the first one's high-water
//! mark.
//!
//! # How fine the CPU figure is
//!
//! Only as fine as the kernel's accounting. `getrusage` reports CPU time at the
//! scheduler's tick on some platforms, which for a short measured region can be
//! coarser than the five-percent floor a difference has to clear. Wall time is
//! the figure to read when the two disagree.

/// Peak resident set size of this process, in bytes, or `None` if the kernel
/// declined to say.
///
/// # The unit differs by platform, and getting it wrong is a 1024× error
///
/// `getrusage` returns `ru_maxrss` in **kilobytes on Linux** and in **bytes on
/// macOS**. Both are `long`, both are plausible-looking numbers, and a harness
/// that picked one convention would report a figure 1024× wrong on the other
/// platform while looking entirely healthy. The `cfg` below is why this
/// function exists rather than three lines inline at the call site, and
/// `the_peak_is_a_rising_high_water_mark_in_bytes` pins the unit in both
/// directions.
#[must_use]
pub fn peak_rss_bytes() -> Option<u64> {
    let usage = raw_usage()?;
    let raw = u64::try_from(usage.ru_maxrss).ok()?;

    // Enumerated rather than split with a catch-all: `ru_maxrss` is bytes on
    // every Darwin kernel, kibibytes on Linux, and *pages* on Solaris and
    // illumos, where a `* 1024` fallback under-reports by 4-8× while compiling
    // perfectly. An unknown platform reports nothing.
    #[cfg(target_vendor = "apple")]
    {
        Some(raw)
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        // Kibibytes: this is the kernel's `VmHWM`, which `/proc/self/status`
        // prints as `kB` and means KiB.
        Some(raw * 1024)
    }
    #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
    {
        let _ = raw;
        None
    }
}

/// CPU time this process has consumed, user plus system, in nanoseconds.
///
/// Unlike the resident set this is a running total rather than a high-water
/// mark, so a difference between two readings is a real quantity and no gate is
/// needed.
#[must_use]
pub fn cpu_ns() -> Option<u64> {
    let figures = Figures::from(&raw_usage()?);
    Some(figures.user_ns.saturating_add(figures.system_ns))
}

/// CPU time this process has spent in the kernel on its own behalf, in
/// nanoseconds. A running total, as [`cpu_ns`] is.
#[must_use]
pub fn system_ns() -> Option<u64> {
    Some(Figures::from(&raw_usage()?).system_ns)
}

/// How many times this process's threads have given up the CPU before their
/// time slice ended, mostly to wait: on a lock, on I/O or on a sleep. A running
/// total.
///
/// Darwin's `getrusage` leaves this at zero and counts every switch as
/// involuntary, so the figure means something on Linux only.
#[must_use]
pub fn voluntary_switches() -> Option<u64> {
    Some(Figures::from(&raw_usage()?).voluntary_switches)
}

/// The running totals of one `getrusage` reading, in the units this module
/// reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Figures {
    user_ns: u64,
    system_ns: u64,
    voluntary_switches: u64,
}

impl From<&libc::rusage> for Figures {
    fn from(usage: &libc::rusage) -> Self {
        Self {
            user_ns: timeval_ns(usage.ru_utime),
            system_ns: timeval_ns(usage.ru_stime),
            // A negative count is not a count; the kernel never reports one.
            voluntary_switches: u64::try_from(usage.ru_nvcsw).unwrap_or(0),
        }
    }
}

/// A `timeval` in nanoseconds, saturating, with a negative field read as zero.
fn timeval_ns(tv: libc::timeval) -> u64 {
    let secs = u64::try_from(tv.tv_sec).unwrap_or(0);
    let usecs = u64::try_from(tv.tv_usec).unwrap_or(0);
    secs.saturating_mul(1_000_000_000)
        .saturating_add(usecs.saturating_mul(1_000))
}

fn raw_usage() -> Option<libc::rusage> {
    // SAFETY: `rusage` is a plain struct of integer fields, with no references,
    // no niches and no padding an all-zero pattern could make invalid, so zero is a
    // valid inhabitant of the type and this is a sound way to obtain one to
    // write into.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `getrusage` takes a `who` selector and a pointer it initializes
    // for a valid selector. `usage` is a live, correctly-aligned, unaliased
    // `rusage` for the whole call, and `RUSAGE_SELF` is valid. Soundness does
    // not rest on the return value: `mem::zeroed` above already left `usage`
    // fully initialized, so reading it would be defined whatever `getrusage`
    // did. The error branch discards it because a partially-written value is
    // not a measurement, not because reading it would be unsound.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &raw mut usage) } != 0 {
        return None;
    }
    Some(usage)
}

/// How many threads this process has at the moment of the call, or `None` on
/// a platform this module does not read.
///
/// A joined thread stays in the count until the kernel reaps it, which on
/// Linux and on macOS can be after the join returns. [`CountedThread`] tells
/// when it has left.
#[must_use]
pub fn thread_count() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        task_info().and_then(|info| u64::try_from(info.pti_threadnum).ok())
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        status_threads(&status()?)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "android")))]
    {
        None
    }
}

/// One thread as [`thread_count`] counts it, to tell when a joined thread has
/// left the count.
///
/// Take it on the thread itself with [`CountedThread::current`], and read it
/// from any thread of the same process.
#[derive(Debug, Clone)]
pub struct CountedThread {
    /// The kernel's 64-bit thread id, which it never reuses.
    #[cfg(target_os = "macos")]
    id: u64,
    /// `/proc/<pid>/task/<tid>`, which goes once the kernel reaps the thread.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    task: std::path::PathBuf,
}

impl CountedThread {
    /// The calling thread, or `None` on a platform this module does not read.
    #[must_use]
    pub fn current() -> Option<Self> {
        #[cfg(target_os = "macos")]
        {
            let mut id = 0u64;
            // SAFETY: `pthread_self` names the calling thread, which is alive
            // for the whole call, and `id` is a live, unaliased `u64` the call
            // writes its id into.
            let status = unsafe { libc::pthread_threadid_np(libc::pthread_self(), &raw mut id) };
            (status == 0).then_some(Self { id })
        }
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            // The link is relative to `/proc`: `<pid>/task/<tid>`.
            let link = std::fs::read_link("/proc/thread-self").ok()?;
            Some(Self {
                task: std::path::Path::new("/proc").join(link),
            })
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "android")))]
        {
            None
        }
    }

    /// Whether [`thread_count`] still counts the thread. Once this reads
    /// `false`, the count has fallen.
    ///
    /// # Errors
    ///
    /// When the kernel's answer cannot be read.
    pub fn is_counted(&self) -> std::io::Result<bool> {
        #[cfg(target_os = "macos")]
        {
            thread_listed(self.id)
        }
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            // The kernel drops the directory and the `Threads:` count under
            // one lock, so a reader sees both changes or neither.
            self.task.try_exists()
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "android")))]
        {
            let _ = self;
            Ok(false)
        }
    }
}

/// `PROC_PIDTHREADID64INFO` from `<sys/proc_info.h>`: the thread record
/// `PROC_PIDTHREADINFO` returns, looked up by the 64-bit thread id. libc does
/// not declare it.
#[cfg(target_os = "macos")]
const PROC_PIDTHREADID64INFO: libc::c_int = 15;

/// Whether the kernel lists thread `id` in this task. It removes a thread from
/// that list in the same step that lowers `pti_threadnum`, under the task's
/// lock, so the answer matches [`thread_count`].
#[cfg(target_os = "macos")]
fn thread_listed(id: u64) -> std::io::Result<bool> {
    // SAFETY: `proc_threadinfo` holds integer fields and a `c_char` array, so
    // every bit pattern is a valid value of it.
    listed(unsafe { pid_info::<libc::proc_threadinfo>(PROC_PIDTHREADID64INFO, id) })
}

/// Whether a thread record lookup found the thread. `ESRCH` is the kernel
/// finding no thread with the id, and any other error stays an error.
#[cfg(any(target_os = "macos", test))]
fn listed<T>(record: std::io::Result<T>) -> std::io::Result<bool> {
    match record {
        Ok(_) => Ok(true),
        Err(error) if error.raw_os_error() == Some(libc::ESRCH) => Ok(false),
        Err(error) => Err(error),
    }
}

/// This process's resident set at the moment of the call, in bytes, or `None`
/// on a platform this module does not read.
///
/// Unlike [`peak_rss_bytes`] it can fall. On macOS it often does not fall when
/// memory is freed; the module docs say more.
#[must_use]
pub fn resident_bytes() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        // Bytes: `pti_resident_size` is the kernel's byte count, not pages.
        task_info().map(|info| info.pti_resident_size)
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        status_resident_bytes(&status()?)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "android")))]
    {
        None
    }
}

/// The kernel's task record for this process. libc declares `proc_pidinfo`
/// for macOS alone, which is why the other Apple targets read `None`.
#[cfg(target_os = "macos")]
fn task_info() -> Option<libc::proc_taskinfo> {
    // SAFETY: `proc_taskinfo` holds integer fields alone, so every bit pattern
    // is a valid value of it.
    unsafe { pid_info(libc::PROC_PIDTASKINFO, 0) }.ok()
}

/// One `proc_pidinfo` record of `flavor` for this process, with `arg` as the
/// flavor reads it.
///
/// # Errors
///
/// The OS error when the call writes nothing, and an error of its own for a
/// short write, which sets no errno and can be an older record.
///
/// # Safety
///
/// Every bit pattern is a valid `T`: the kernel writes up to its size in
/// bytes into it.
#[cfg(target_os = "macos")]
unsafe fn pid_info<T>(flavor: libc::c_int, arg: u64) -> std::io::Result<T> {
    let pid = libc::c_int::try_from(std::process::id()).map_err(std::io::Error::other)?;
    let size = libc::c_int::try_from(std::mem::size_of::<T>()).map_err(std::io::Error::other)?;
    // SAFETY: the caller promises every bit pattern, the all-zero one among
    // them, is a valid `T`.
    let mut info: T = unsafe { std::mem::zeroed() };
    // SAFETY: the buffer is `info`, live and unaliased for the whole call, and
    // `size` is its exact length, so the kernel writes at most `size` bytes
    // into it, and any bytes it writes leave a valid `T`.
    let written = unsafe { libc::proc_pidinfo(pid, flavor, arg, (&raw mut info).cast(), size) };
    if written == size {
        Ok(info)
    } else if written == 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Err(std::io::Error::other(format!(
            "proc_pidinfo wrote {written} of {size} bytes of flavor {flavor}"
        )))
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn status() -> Option<String> {
    std::fs::read_to_string("/proc/self/status").ok()
}

/// The `Threads:` line of a `/proc/<pid>/status` text.
#[cfg(any(target_os = "linux", target_os = "android", test))]
fn status_threads(status: &str) -> Option<u64> {
    status_value(status, "Threads:")
}

/// The `VmRSS:` line of a `/proc/<pid>/status` text, in bytes. The kernel
/// prints it in KiB. `VmHWM:` beside it is the peak, which this is not.
#[cfg(any(target_os = "linux", target_os = "android", test))]
fn status_resident_bytes(status: &str) -> Option<u64> {
    status_value(status, "VmRSS:")?.checked_mul(1024)
}

#[cfg(any(target_os = "linux", target_os = "android", test))]
fn status_value(status: &str, key: &str) -> Option<u64> {
    status
        .lines()
        .find_map(|line| line.strip_prefix(key))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// A gate that reports the process peak only when running the case set it.
///
/// Construct it when setup is finished and the thing worth measuring is about
/// to begin, **before any warm-up** and not after. `ru_maxrss` is monotonic and a
/// warm-up runs the same routine, so a baseline taken afterwards finds the mark
/// already set by the routine's own first pass and reports nothing. Starting
/// before the warm-up keeps what the gate is for: excluding a case
/// whose *corpus building* set the mark, so the figure describes running the
/// case rather than preparing it.
#[derive(Debug, Clone, Copy)]
pub struct PeakWatch {
    baseline_rss: Option<u64>,
}

impl PeakWatch {
    /// Takes the baseline. Call this once setup is done and before the warm-up,
    /// so a peak reached while building the corpus disqualifies the figure
    /// rather than being reported as a measurement.
    #[must_use]
    pub fn start() -> Self {
        Self {
            baseline_rss: peak_rss_bytes(),
        }
    }

    /// The process peak in bytes, if the process rose above the baseline.
    ///
    /// The value is the peak itself, not the growth since the baseline: a
    /// high-water mark minus another high-water mark is not a quantity anything
    /// consumes. `None` means running the case never took the process above
    /// what setup had already made resident, so the only figure available
    /// describes the setup, and the harness reports nothing rather than that.
    #[must_use]
    pub fn peak_rss_bytes(self) -> Option<u64> {
        let baseline = self.baseline_rss?;
        let peak = peak_rss_bytes()?;
        (peak > baseline).then_some(peak)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Figures, PeakWatch, cpu_ns, listed, peak_rss_bytes, status_resident_bytes, status_threads,
        system_ns, timeval_ns,
    };

    #[test]
    fn only_a_missing_thread_reads_as_not_listed() {
        assert!(listed(Ok(())).expect("a record is a listed thread"));
        let missing = std::io::Error::from_raw_os_error(libc::ESRCH);
        assert!(!listed::<()>(Err(missing)).expect("ESRCH is a missing thread"));
        let denied = std::io::Error::from_raw_os_error(libc::EPERM);
        assert_eq!(
            listed::<()>(Err(denied))
                .expect_err("another errno stays an error")
                .raw_os_error(),
            Some(libc::EPERM)
        );
        let short = std::io::Error::other("a short write");
        assert!(
            listed::<()>(Err(short)).is_err(),
            "an error with no errno stays an error"
        );
    }

    #[test]
    fn the_status_parser_reads_threads_and_resident_kib() {
        let status = "Name:\tbench\nVmHWM:\t    9999 kB\nVmRSS:\t    1234 kB\nThreads:\t7\n";
        assert_eq!(status_threads(status), Some(7));
        assert_eq!(status_resident_bytes(status), Some(1234 * 1024));

        assert_eq!(status_threads("VmRSS:\t1234 kB\n"), None);
        assert_eq!(status_resident_bytes("Threads:\t7\n"), None);
        assert_eq!(status_threads("Threads:\tmany\n"), None);
        assert_eq!(
            status_resident_bytes(&format!("VmRSS:\t{} kB\n", u64::MAX)),
            None,
            "a figure that overflows in bytes is not a reading"
        );
    }

    /// One test rather than several, because they would interfere: the quantity
    /// under test is process-wide and monotonic, so a sibling that allocated
    /// more would decide this one's answer. Everything the module claims is
    /// asserted against a single ballast allocation, in order.
    #[test]
    fn the_peak_is_a_rising_high_water_mark_in_bytes() {
        let before = peak_rss_bytes().expect("the kernel tracks a peak for every process");
        assert!(before > 0, "a running process has a non-zero resident set");

        let watch = PeakWatch::start();

        // Touched rather than only allocated: an untouched allocation may
        // never be faulted in and would not move a resident-set figure at all.
        const BALLAST: usize = 256 << 20;
        let mut ballast: Vec<u8> = vec![0; BALLAST];
        for page in ballast.chunks_mut(4096) {
            page[0] = 1;
        }
        std::hint::black_box(&ballast);

        let peak = peak_rss_bytes().expect("readable");
        let grew = peak.saturating_sub(before);

        // The unit, pinned in BOTH directions, which a plausible-range check on
        // the absolute value cannot do. Measuring the *growth* against a known
        // allocation can: 256 MiB touched must move the mark by roughly
        // 256 MiB, and either 1024× error lands three orders of magnitude away.
        assert!(
            grew >= (BALLAST as u64) / 2,
            "touching {BALLAST} bytes moved the peak by only {grew} — the unit is \
             probably being read as larger than it is"
        );
        assert!(
            grew <= (BALLAST as u64) * 4,
            "touching {BALLAST} bytes moved the peak by {grew} — the unit is \
             probably being read as smaller than it is"
        );

        // Rising above the baseline is what makes a figure attributable, and
        // the figure is the peak itself rather than the growth. The mark is
        // monotonic and every call reads it afresh, so the reported figure
        // falls between the mark read before the call and the mark read after.
        // The growth sits a whole baseline below the peak, which the assertion
        // above proved non-zero, so it falls outside that window.
        let reported = watch
            .peak_rss_bytes()
            .expect("the ballast rose above the baseline");
        let after = peak_rss_bytes().expect("readable");
        assert!(
            (peak..=after).contains(&reported),
            "the watch reported {reported}, outside the [{peak}, {after}] the \
             mark held across the call — it is not reading the peak"
        );

        drop(ballast);
        assert!(
            peak_rss_bytes().expect("readable") >= peak,
            "the peak fell after a free, so this is a reading and not a high-water mark"
        );

        // A watch started now, after the ballast has already set the mark, sees
        // no rise and reports nothing. That is what keeps a case's
        // corpus-building cost from being emitted as if it were a measurement.
        let after_the_fact = PeakWatch::start();
        assert!(
            after_the_fact.peak_rss_bytes().is_none(),
            "a region that never became the high-water mark must report nothing"
        );
    }

    /// Each figure comes from its own field, in its own unit. Every field of
    /// the reading holds a distinct value, so reading the wrong one shows.
    #[test]
    fn each_figure_reads_its_own_field() {
        // SAFETY: `rusage` is plain integers, so zero is a valid value of it.
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        usage.ru_utime = libc::timeval {
            tv_sec: 1,
            tv_usec: 2,
        };
        usage.ru_stime = libc::timeval {
            tv_sec: 3,
            tv_usec: 4,
        };
        usage.ru_maxrss = 5;
        usage.ru_minflt = 6;
        usage.ru_majflt = 7;
        usage.ru_nvcsw = 8;
        usage.ru_nivcsw = 9;
        usage.ru_inblock = 10;
        usage.ru_oublock = 11;
        assert_eq!(
            Figures::from(&usage),
            Figures {
                user_ns: 1_000_002_000,
                system_ns: 3_000_004_000,
                voluntary_switches: 8,
            }
        );
    }

    #[test]
    fn a_timeval_saturates_and_reads_a_negative_field_as_zero() {
        let tv = |tv_sec, tv_usec| libc::timeval { tv_sec, tv_usec };
        assert_eq!(timeval_ns(tv(2, 500)), 2_000_500_000);
        assert_eq!(timeval_ns(tv(-1, 500)), 500_000);
        assert_eq!(timeval_ns(tv(1, -1)), 1_000_000_000);
        assert_eq!(timeval_ns(tv(libc::time_t::MAX, 0)), u64::MAX);
    }

    /// System time grows while the process makes system calls. The kernel
    /// may account it a tick at a time, so the loop runs until the figure
    /// moves, up to a bound no tick length reaches.
    #[test]
    fn system_time_grows_with_system_calls() {
        let start = system_ns().expect("the kernel answered");
        let grew = (0..2_000_000).any(|_| {
            std::hint::black_box(std::fs::metadata("/").is_ok());
            system_ns() > Some(start)
        });
        assert!(grew, "two million system calls added no system time");
    }

    /// A sleep blocks the thread, which Linux counts as a voluntary context
    /// switch. The loop stops at the first one it sees.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_sleep_counts_as_a_voluntary_switch() {
        let start = super::voluntary_switches().expect("the kernel answered");
        let grew = (0..1000).any(|_| {
            std::thread::sleep(std::time::Duration::from_millis(1));
            super::voluntary_switches() > Some(start)
        });
        assert!(grew, "a thousand sleeps counted no voluntary switch");
    }

    #[test]
    fn cpu_time_is_a_running_total_that_only_grows() {
        let first = cpu_ns().expect("the kernel accounts CPU time for every process");

        let mut acc = 0u64;
        for i in 0..5_000_000u64 {
            acc = acc.wrapping_add(i.wrapping_mul(2_654_435_761));
        }
        std::hint::black_box(acc);

        let second = cpu_ns().expect("readable");
        assert!(second >= first, "CPU time went backwards");
        assert!(
            second > first,
            "five million multiplies consumed no measurable CPU time"
        );
    }
}
