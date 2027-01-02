//! The thread check: one build, run at a few threads and at many, judged on
//! whether the many-thread runs contend on glibc's allocator.
//!
//! A pipeline whose threads grow blocks that another thread's glibc arena
//! owns takes that arena's lock on every growth. With many threads in one
//! arena, the threads queue on one lock. Wall time can hide that on a small
//! machine, and an allocation count cannot see it, but three figures do:
//!
//! - **Foreign free share.** Of the frees above the tcache size, each of which
//!   takes the owning arena's lock, the share whose block belonged to another
//!   thread's arena, read by `spate_test_support::arena`.
//! - **Voluntary context switches per million rows.** A thread that blocks on
//!   a held lock gives up its CPU, and the kernel counts that.
//! - **System time per million rows.** The waking and sleeping the lock takes.
//!
//! The foreign share of `realloc` growths is reported beside them and not
//! gated. It divides by the growths, so a build that makes fewer of them reads
//! a higher share from the same foreign growths.
//!
//! The last two are judged as a ratio, many threads over few, within one
//! build. A healthy pipeline does the same work per row at either count, so
//! the ratio stays near one; a pipeline whose threads queue on one lock does
//! more of both per row as threads are added.
//!
//! # The protocol
//!
//! A thread-check target is a bench target named `<name>_threads`, with
//! `harness = false`. The driver runs it once per scheduled run as
//! `<binary> --threads N`. The target checks the probe, runs its pipeline at
//! `N` threads, and prints one [`Reading`] line on stdout. It exits
//! [`EXIT_PROBE`] when the probe refuses the process, and [`EXIT_DELIVERY`]
//! when the run does not deliver every row by its deadline.
//!
//! # Exit codes
//!
//! [`EXIT_PASS`] when every gate holds, [`EXIT_GATE`] when one fails,
//! [`EXIT_DELIVERY`] when a run, the warm-up included, did not deliver every
//! row or did not finish, and [`EXIT_PROBE`] when the probe refused or read
//! nothing. An advisory run turns a failed gate into a pass and keeps the
//! other two, so a broken check still fails.
//!
//! 1 and 2 keep the meanings they have across the `bench` CLI: 1 when a step
//! before the runs failed, such as a target that does not build, and 2 when
//! the command line names nothing to run, or its parser refuses it.

use std::fmt::Write as _;

/// The thread count the many-thread runs use.
///
/// Sixteen is where a capture of many threads separated the legs in every
/// measured run: on 4 and 11 CPUs, glibc 2.39 and 2.41. At eight, a healthy
/// build also captures one thread in most runs, so eight is the baseline and
/// never gated on its own.
pub const MANY: usize = 16;

/// The thread count the baseline runs use.
pub const FEW: usize = 8;

/// The flag a thread-check target reads its thread count from.
pub const THREADS_FLAG: &str = "--threads";

/// The first field of a [`Reading`] line, which marks it among anything else
/// the target prints.
pub const LINE_TAG: &str = "spate-threads";

/// Every gate holds.
pub const EXIT_PASS: i32 = 0;
/// A gate failed.
pub const EXIT_GATE: i32 = 3;
/// A run did not deliver every row, or did not finish.
pub const EXIT_DELIVERY: i32 = 4;
/// The probe refused the process, or read no large free.
pub const EXIT_PROBE: i32 = 5;

/// What one run of a thread-check target measured.
///
/// The figures cover the pipeline run alone: the target reads them when its
/// corpus is ready and again when the run ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reading {
    /// The pipeline's thread count.
    pub threads: usize,
    /// Rows the sink was handed.
    pub rows: u64,
    /// Rows the corpus holds.
    pub expected_rows: u64,
    /// System time, in nanoseconds.
    pub system_ns: u64,
    /// Voluntary context switches.
    pub voluntary_switches: u64,
    /// `realloc` calls glibc served under an arena's lock.
    pub reallocs: u64,
    /// Those whose block belonged to another thread's arena.
    pub foreign_reallocs: u64,
    /// Frees above the tcache size.
    pub large_frees: u64,
    /// Those whose block belonged to another thread's arena.
    pub foreign_large_frees: u64,
}

impl Reading {
    /// The fields after [`LINE_TAG`], in order.
    const FIELDS: usize = 9;

    /// The line a target prints: [`LINE_TAG`], then each field, tab-separated.
    #[must_use]
    pub fn line(&self) -> String {
        format!(
            "{LINE_TAG}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            self.threads,
            self.rows,
            self.expected_rows,
            self.system_ns,
            self.voluntary_switches,
            self.reallocs,
            self.foreign_reallocs,
            self.large_frees,
            self.foreign_large_frees,
        )
    }

    /// The last [`Reading`] line in a target's stdout.
    ///
    /// # Errors
    ///
    /// When no line starts with [`LINE_TAG`], or the last one that does has
    /// the wrong number of fields or a field that is not a number.
    pub fn from_stdout(stdout: &str) -> Result<Self, String> {
        let line = stdout
            .lines()
            .rev()
            .find(|line| line.split('\t').next() == Some(LINE_TAG))
            .ok_or_else(|| format!("the target printed no line starting with {LINE_TAG}"))?;
        let fields: Vec<u64> = line
            .split('\t')
            .skip(1)
            .map(str::parse)
            .collect::<Result<_, _>>()
            .map_err(|e| format!("a field of '{line}' is not a number: {e}"))?;
        let [
            threads,
            rows,
            expected_rows,
            system_ns,
            voluntary_switches,
            reallocs,
            foreign_reallocs,
            large_frees,
            foreign_large_frees,
        ] = fields[..]
        else {
            return Err(format!(
                "'{line}' has {} fields after the tag, where {} were expected",
                fields.len(),
                Self::FIELDS
            ));
        };
        Ok(Self {
            threads: usize::try_from(threads).map_err(|e| format!("threads: {e}"))?,
            rows,
            expected_rows,
            system_ns,
            voluntary_switches,
            reallocs,
            foreign_reallocs,
            large_frees,
            foreign_large_frees,
        })
    }

    /// The share of growths whose block belonged to another thread's arena.
    #[must_use]
    pub fn foreign_growth_share(&self) -> f64 {
        share(self.foreign_reallocs, self.reallocs)
    }

    /// The share of large frees whose block belonged to another thread's arena.
    #[must_use]
    pub fn foreign_free_share(&self) -> f64 {
        share(self.foreign_large_frees, self.large_frees)
    }

    /// Voluntary context switches per million rows.
    #[must_use]
    pub fn switches_per_million_rows(&self) -> f64 {
        per_million(self.voluntary_switches, self.rows)
    }

    /// System time per million rows, in milliseconds.
    #[must_use]
    pub fn system_ms_per_million_rows(&self) -> f64 {
        per_million(self.system_ns, self.rows) / 1e6
    }
}

/// `part` over `whole`, or zero when `whole` is zero.
#[expect(
    clippy::cast_precision_loss,
    reason = "counts stay far below 2^53, where an f64 holds every integer"
)]
fn share(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        0.0
    } else {
        part as f64 / whole as f64
    }
}

/// `value` per million `rows`.
fn per_million(value: u64, rows: u64) -> f64 {
    share(value, rows) * 1e6
}

/// One run the driver makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Planned {
    /// The thread count to pass.
    pub threads: usize,
    /// Whether the reading is thrown away: the first pass warms the page
    /// cache, the broker and the binary.
    pub warmup: bool,
}

/// The runs for `replicates` measured pairs: one warm-up pass at both counts,
/// then each pair, alternating which count goes first so a drift across the
/// sitting lands on both counts alike.
#[must_use]
pub fn schedule(replicates: usize) -> Vec<Planned> {
    let run = |threads, warmup| Planned { threads, warmup };
    let mut runs = vec![run(FEW, true), run(MANY, true)];
    for replicate in 0..replicates {
        let (first, second) = if replicate % 2 == 0 {
            (FEW, MANY)
        } else {
            (MANY, FEW)
        };
        runs.push(run(first, false));
        runs.push(run(second, false));
    }
    runs
}

/// The bound each gate holds to.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bounds {
    /// The largest foreign free share any many-thread run may read.
    pub foreign_free_share: f64,
    /// The largest ratio of switches per million rows, many over few.
    pub switch_ratio: f64,
    /// The largest ratio of system time per million rows, many over few, when
    /// system time is gated.
    pub system_ratio: Option<f64>,
}

impl Default for Bounds {
    /// The share bound was set from runs of `arena_threads` at 16 threads,
    /// four of each build on 18 CPUs with glibc 2.41 and three on 4 CPUs with
    /// glibc 2.39:
    ///
    /// | figure | healthy | regressed |
    /// | --- | --- | --- |
    /// | foreign free share at 16 | 6.9% to 7.0% | 18.6% to 69.7% |
    ///
    /// It is set between one captured thread of sixteen and two. When a
    /// captured thread's large frees are all foreign, a healthy 7.0% works out
    /// at about 12.8% with one such thread and 18.6% with two. No run here had
    /// exactly one.
    ///
    /// The ratio bounds were set on 11 CPUs with glibc 2.41 and on 4 CPUs with
    /// glibc 2.39, two runs each:
    ///
    /// | figure | healthy | regressed |
    /// | --- | --- | --- |
    /// | switch ratio, 16 over 8 | 0.71 to 0.79 | 2.22 to 5.19 |
    /// | system time ratio, 16 over 8 | 0.90 to 1.45 | 1.61 to 4.71 |
    ///
    /// System time is reported and not gated: on 4 CPUs its healthy and
    /// regressed readings came within 0.16 of each other.
    fn default() -> Self {
        Self {
            foreign_free_share: 0.16,
            switch_ratio: 1.5,
            system_ratio: None,
        }
    }
}

/// Why the check could not judge the build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Broke {
    /// The probe refused the process or read no large free.
    Probe(String),
    /// A run did not deliver every row or did not finish.
    Delivery(String),
}

impl Broke {
    /// The exit code this earns, advisory or not.
    #[must_use]
    pub const fn exit_code(&self) -> i32 {
        match self {
            Self::Probe(_) => EXIT_PROBE,
            Self::Delivery(_) => EXIT_DELIVERY,
        }
    }
}

impl std::fmt::Display for Broke {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Probe(why) => write!(f, "the probe could not read this process: {why}"),
            Self::Delivery(why) => write!(f, "a run did not deliver: {why}"),
        }
    }
}

/// One gate's result.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Gate {
    /// The figure the gate read: the largest share, or the ratio.
    pub value: f64,
    /// The bound it held to, or `None` when the figure is reported only.
    pub bound: Option<f64>,
}

impl Gate {
    /// Whether the figure is gated and above its bound.
    #[must_use]
    pub fn failed(&self) -> bool {
        self.bound.is_some_and(|bound| self.value > bound)
    }
}

/// The judgement on one build's measured readings.
#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    /// The measured readings, in the order they ran.
    pub readings: Vec<Reading>,
    /// The largest foreign free share among the many-thread runs.
    pub foreign_free_share: Gate,
    /// The largest foreign growth share among the many-thread runs.
    pub foreign_growth_share: Gate,
    /// Switches per million rows, the many-thread median over the few-thread
    /// median.
    pub switch_ratio: Gate,
    /// System time per million rows, the same ratio.
    pub system_ratio: Gate,
}

impl Verdict {
    /// Whether every gate held.
    #[must_use]
    pub fn passed(&self) -> bool {
        ![
            self.foreign_free_share,
            self.foreign_growth_share,
            self.switch_ratio,
            self.system_ratio,
        ]
        .iter()
        .any(Gate::failed)
    }

    /// The exit code: [`EXIT_GATE`] for a failed gate unless `advisory`.
    #[must_use]
    pub fn exit_code(&self, advisory: bool) -> i32 {
        if self.passed() || advisory {
            EXIT_PASS
        } else {
            EXIT_GATE
        }
    }
}

/// Whether `reading` holds every row of its corpus.
///
/// # Errors
///
/// [`Broke::Delivery`], naming the thread count and both counts, when it
/// holds more or fewer.
pub fn delivered(reading: &Reading) -> Result<(), Broke> {
    if reading.rows == reading.expected_rows {
        return Ok(());
    }
    Err(Broke::Delivery(format!(
        "a run at {} threads delivered {} rows of {}",
        reading.threads, reading.rows, reading.expected_rows
    )))
}

/// A foreign free share bound from the command line: a fraction from 0 to
/// 1.
///
/// # Errors
///
/// Names the value when it does not parse, is not finite, or lies outside
/// 0 to 1. A `NaN` bound would hold every share.
pub fn parse_share(text: &str) -> Result<f64, String> {
    let share: f64 = text.parse().map_err(|e| format!("{text}: {e}"))?;
    if (0.0..=1.0).contains(&share) {
        Ok(share)
    } else {
        Err(format!("{text} is not a fraction from 0 to 1"))
    }
}

/// A ratio bound from the command line: finite and above 0.
///
/// # Errors
///
/// Names the value when it does not parse, is not finite, or is not above 0.
pub fn parse_ratio(text: &str) -> Result<f64, String> {
    let ratio: f64 = text.parse().map_err(|e| format!("{text}: {e}"))?;
    if ratio.is_finite() && ratio > 0.0 {
        Ok(ratio)
    } else {
        Err(format!("{text} is not a finite ratio above 0"))
    }
}

/// Judges the measured readings of one build.
///
/// Every many-thread run is held to the share bound, so one captured run
/// fails the gate. The ratios take each count's median, so one noisy run
/// moves neither.
///
/// # Errors
///
/// [`Broke::Delivery`] when a run's rows differ from its corpus, as
/// [`delivered`] reads them, and
/// [`Broke::Probe`] when a run read no large free, or a count has no readings.
pub fn judge(readings: &[Reading], bounds: &Bounds) -> Result<Verdict, Broke> {
    for reading in readings {
        delivered(reading)?;
        if reading.large_frees == 0 {
            return Err(Broke::Probe(format!(
                "a run at {} threads read no large free",
                reading.threads
            )));
        }
    }
    let at =
        |threads| -> Vec<&Reading> { readings.iter().filter(|r| r.threads == threads).collect() };
    let (few, many) = (at(FEW), at(MANY));
    if few.is_empty() || many.is_empty() {
        return Err(Broke::Probe(format!(
            "the readings hold {} runs at {FEW} threads and {} at {MANY}; both are needed",
            few.len(),
            many.len()
        )));
    }
    let ratio = |figure: fn(&Reading) -> f64| {
        let over = median(many.iter().map(|r| figure(r)));
        let under = median(few.iter().map(|r| figure(r)));
        if under > 0.0 {
            over / under
        } else if over > 0.0 {
            f64::INFINITY
        } else {
            1.0
        }
    };
    let largest = |figure: fn(&Reading) -> f64| many.iter().map(|r| figure(r)).fold(0.0, f64::max);
    Ok(Verdict {
        readings: readings.to_vec(),
        foreign_free_share: Gate {
            value: largest(Reading::foreign_free_share),
            bound: Some(bounds.foreign_free_share),
        },
        foreign_growth_share: Gate {
            value: largest(Reading::foreign_growth_share),
            bound: None,
        },
        switch_ratio: Gate {
            value: ratio(Reading::switches_per_million_rows),
            bound: Some(bounds.switch_ratio),
        },
        system_ratio: Gate {
            value: ratio(Reading::system_ms_per_million_rows),
            bound: bounds.system_ratio,
        },
    })
}

/// The median, the mean of the middle two for an even count. Zero for none.
fn median(values: impl Iterator<Item = f64>) -> f64 {
    let mut values: Vec<f64> = values.collect();
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    match values.len() {
        0 => 0.0,
        n if n % 2 == 1 => values[mid],
        _ => f64::midpoint(values[mid - 1], values[mid]),
    }
}

/// The verdict as Markdown: each run's figures, then each gate.
#[must_use]
pub fn markdown(verdict: &Verdict, advisory: bool) -> String {
    let mut out = String::new();
    let heading = match (verdict.passed(), advisory) {
        (true, _) => "Every gate held.",
        (false, false) => "A gate failed.",
        (false, true) => "A gate failed. This run is advisory, so it passes.",
    };
    let _ = writeln!(out, "### Thread check\n\n{heading}\n");
    let _ = writeln!(
        out,
        "| threads | rows | foreign free share | foreign growth share | switches per M rows | system ms per M rows |"
    );
    let _ = writeln!(out, "| ---: | ---: | ---: | ---: | ---: | ---: |");
    for r in &verdict.readings {
        let _ = writeln!(
            out,
            "| {} | {} | {:.2}% | {:.2}% | {:.1} | {:.2} |",
            r.threads,
            r.rows,
            r.foreign_free_share() * 100.0,
            r.foreign_growth_share() * 100.0,
            r.switches_per_million_rows(),
            r.system_ms_per_million_rows(),
        );
    }
    let _ = writeln!(out, "\n| gate | value | bound | result |");
    let _ = writeln!(out, "| --- | ---: | ---: | --- |");
    let rows = [
        (
            format!("largest foreign free share at {MANY} threads"),
            verdict.foreign_free_share,
            true,
        ),
        (
            format!("largest foreign growth share at {MANY} threads"),
            verdict.foreign_growth_share,
            true,
        ),
        (
            format!("switches per M rows, {MANY} over {FEW}"),
            verdict.switch_ratio,
            false,
        ),
        (
            format!("system time per M rows, {MANY} over {FEW}"),
            verdict.system_ratio,
            false,
        ),
    ];
    for (name, gate, percent) in rows {
        let shown = |v: f64| {
            if percent {
                format!("{:.2}%", v * 100.0)
            } else {
                format!("{v:.2}")
            }
        };
        let (bound, result) = match gate.bound {
            None => ("not gated".to_owned(), "reported"),
            Some(bound) if gate.failed() => (shown(bound), "**failed**"),
            Some(bound) => (shown(bound), "held"),
        };
        let _ = writeln!(
            out,
            "| {name} | {} | {bound} | {result} |",
            shown(gate.value)
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{
        Bounds, Broke, EXIT_DELIVERY, EXIT_GATE, EXIT_PASS, EXIT_PROBE, FEW, Gate, LINE_TAG, MANY,
        Planned, Reading, delivered, judge, markdown, median, parse_ratio, parse_share, schedule,
    };

    fn reading(threads: usize, foreign: u64, switches: u64, system_ns: u64) -> Reading {
        Reading {
            threads,
            rows: 1_000_000,
            expected_rows: 1_000_000,
            system_ns,
            voluntary_switches: switches,
            reallocs: 1000,
            foreign_reallocs: 2,
            large_frees: 1000,
            foreign_large_frees: foreign,
        }
    }

    /// Three healthy pairs: no capture, the same work per row at either count.
    fn healthy() -> Vec<Reading> {
        (0..3)
            .flat_map(|_| {
                [
                    reading(FEW, 2, 1000, 1_000_000),
                    reading(MANY, 2, 1000, 1_000_000),
                ]
            })
            .collect()
    }

    #[test]
    fn a_line_reads_back_as_the_reading_it_came_from() {
        let r = Reading {
            threads: 16,
            rows: 2,
            expected_rows: 3,
            system_ns: 4,
            voluntary_switches: 5,
            reallocs: 6,
            foreign_reallocs: 7,
            large_frees: 8,
            foreign_large_frees: 9,
        };
        let stdout = format!("starting\n{}\nstopped\n", r.line());
        assert_eq!(Reading::from_stdout(&stdout), Ok(r));
    }

    #[test]
    fn the_last_tagged_line_is_the_reading() {
        let first = reading(FEW, 1, 1, 1);
        let last = reading(MANY, 2, 2, 2);
        let stdout = format!("{}\n{}\n", first.line(), last.line());
        assert_eq!(Reading::from_stdout(&stdout), Ok(last));
    }

    #[test]
    fn a_missing_short_or_garbled_line_is_refused() {
        assert!(Reading::from_stdout("nothing here\n").is_err());
        assert!(Reading::from_stdout(&format!("{LINE_TAG}\t1\t2\n")).is_err());
        let long = format!("{}\t10", reading(FEW, 1, 1, 1).line());
        assert!(Reading::from_stdout(&long).is_err());
        let garbled = reading(FEW, 1, 1, 1).line().replace("\t1000\t", "\tmany\t");
        assert!(Reading::from_stdout(&garbled).is_err());
    }

    #[test]
    fn each_figure_divides_by_its_own_count() {
        let r = Reading {
            rows: 2_000_000,
            reallocs: 400,
            foreign_reallocs: 100,
            large_frees: 500,
            foreign_large_frees: 50,
            voluntary_switches: 6000,
            system_ns: 8_000_000,
            ..reading(MANY, 0, 0, 0)
        };
        assert!((r.foreign_growth_share() - 0.25).abs() < 1e-12);
        assert!((r.foreign_free_share() - 0.1).abs() < 1e-12);
        assert!((r.switches_per_million_rows() - 3000.0).abs() < 1e-9);
        assert!((r.system_ms_per_million_rows() - 4.0).abs() < 1e-9);
        let empty = Reading {
            rows: 0,
            reallocs: 0,
            large_frees: 0,
            ..r
        };
        assert!(empty.foreign_growth_share().abs() < f64::EPSILON);
        assert!(empty.foreign_free_share().abs() < f64::EPSILON);
        assert!(empty.switches_per_million_rows().abs() < f64::EPSILON);
    }

    /// One warm-up pass at both counts, then pairs that alternate which
    /// count runs first.
    #[test]
    fn the_schedule_warms_up_then_alternates_the_pairs() {
        let run = |threads, warmup| Planned { threads, warmup };
        assert_eq!(
            schedule(3),
            [
                run(FEW, true),
                run(MANY, true),
                run(FEW, false),
                run(MANY, false),
                run(MANY, false),
                run(FEW, false),
                run(FEW, false),
                run(MANY, false),
            ]
        );
        assert_eq!(schedule(0), [run(FEW, true), run(MANY, true)]);
    }

    #[test]
    fn a_healthy_build_holds_every_gate() {
        let verdict = judge(&healthy(), &Bounds::default()).expect("judged");
        assert!(verdict.passed(), "{verdict:?}");
        assert_eq!(verdict.exit_code(false), EXIT_PASS);
    }

    /// The share bound holds at the bound and fails just above it.
    #[test]
    fn the_share_gate_fails_just_above_its_bound() {
        let bounds = Bounds {
            foreign_free_share: 0.125,
            ..Bounds::default()
        };
        let with_share = |foreign| {
            let mut readings = healthy();
            readings[1].foreign_large_frees = foreign;
            judge(&readings, &bounds).expect("judged")
        };
        assert!(with_share(125).passed());
        assert!(!with_share(126).passed());
    }

    /// The default bound passes one captured thread of sixteen and fails two.
    #[test]
    fn the_default_share_bound_sits_between_one_captured_thread_and_two() {
        let with_share = |foreign| {
            let mut readings = healthy();
            readings[1].foreign_large_frees = foreign;
            judge(&readings, &Bounds::default()).expect("judged")
        };
        assert!(with_share(128).passed());
        assert!(!with_share(186).passed());
    }

    /// Every many-thread run is held to the bound, so one captured run among
    /// clean ones fails, which a median or a minimum would let pass.
    #[test]
    fn one_captured_many_thread_run_fails_the_share_gate() {
        let mut readings = healthy();
        readings[3].foreign_large_frees = 400;
        let verdict = judge(&readings, &Bounds::default()).expect("judged");
        assert!(verdict.foreign_free_share.failed());
        assert!((verdict.foreign_free_share.value - 0.4).abs() < 1e-12);
    }

    /// A captured thread at the few-thread count is harmless, so it is not
    /// gated.
    #[test]
    fn a_capture_at_the_few_thread_count_is_not_gated() {
        let mut readings = healthy();
        for r in readings.iter_mut().filter(|r| r.threads == FEW) {
            r.foreign_large_frees = 900;
        }
        assert!(
            judge(&readings, &Bounds::default())
                .expect("judged")
                .passed()
        );
    }

    /// The growth share is reported and never gated, and a run with no growth
    /// is judged.
    #[test]
    fn the_growth_share_is_reported_only() {
        let mut readings = healthy();
        readings[1].foreign_reallocs = 900;
        readings[3].reallocs = 0;
        readings[3].foreign_reallocs = 0;
        let verdict = judge(&readings, &Bounds::default()).expect("judged");
        assert!((verdict.foreign_growth_share.value - 0.9).abs() < 1e-12);
        assert!(verdict.passed(), "{verdict:?}");
    }

    /// Doubled switches per row at the many-thread count fail a 1.5 bound.
    #[test]
    fn the_switch_ratio_fails_above_its_bound() {
        let mut readings = healthy();
        for r in readings.iter_mut().filter(|r| r.threads == MANY) {
            r.voluntary_switches = 2000;
        }
        let verdict = judge(&readings, &Bounds::default()).expect("judged");
        assert!((verdict.switch_ratio.value - 2.0).abs() < 1e-12);
        assert!(verdict.switch_ratio.failed());
        assert!(!verdict.foreign_free_share.failed());
    }

    /// System time is reported and fails only when a bound is set.
    #[test]
    fn the_system_ratio_fails_only_when_gated() {
        let mut readings = healthy();
        for r in readings.iter_mut().filter(|r| r.threads == MANY) {
            r.system_ns = 3_000_000;
        }
        let reported = judge(&readings, &Bounds::default()).expect("judged");
        assert!((reported.system_ratio.value - 3.0).abs() < 1e-12);
        assert!(reported.passed());
        let gated = Bounds {
            system_ratio: Some(2.0),
            ..Bounds::default()
        };
        assert!(!judge(&readings, &gated).expect("judged").passed());
    }

    /// The ratios take each count's median, so one noisy run moves neither.
    #[test]
    fn one_noisy_run_does_not_move_a_ratio() {
        let mut readings = healthy();
        readings[1].voluntary_switches = 50_000;
        let verdict = judge(&readings, &Bounds::default()).expect("judged");
        assert!((verdict.switch_ratio.value - 1.0).abs() < 1e-12);
    }

    #[test]
    fn a_short_delivery_breaks_the_check() {
        let mut readings = healthy();
        readings[2].rows -= 1;
        let broke = judge(&readings, &Bounds::default()).expect_err("broke");
        assert!(matches!(broke, Broke::Delivery(_)), "{broke:?}");
        assert_eq!(broke.exit_code(), EXIT_DELIVERY);
    }

    #[test]
    fn a_run_that_read_no_large_free_breaks_the_check() {
        let mut readings = healthy();
        readings[4].large_frees = 0;
        let broke = judge(&readings, &Bounds::default()).expect_err("broke");
        assert!(matches!(broke, Broke::Probe(_)), "{broke:?}");
        assert_eq!(broke.exit_code(), EXIT_PROBE);
    }

    #[test]
    fn readings_at_one_count_only_break_the_check() {
        let few: Vec<Reading> = healthy().into_iter().filter(|r| r.threads == FEW).collect();
        assert!(matches!(
            judge(&few, &Bounds::default()),
            Err(Broke::Probe(_))
        ));
    }

    #[test]
    fn a_reading_delivered_when_its_rows_match_exactly() {
        let mut reading = reading(MANY, 2, 1000, 1_000_000);
        assert!(delivered(&reading).is_ok());
        for rows in [999_999, 1_000_001] {
            reading.rows = rows;
            let broke = delivered(&reading).expect_err("short or over");
            assert!(
                broke
                    .to_string()
                    .contains(&format!("16 threads delivered {rows} rows of 1000000")),
                "{broke}"
            );
        }
    }

    /// A bound that would turn its gate off, or could never hold, is refused.
    #[test]
    fn a_bound_is_finite_and_in_range() {
        for share in ["0", "0.125", "1"] {
            assert_eq!(parse_share(share), Ok(share.parse().unwrap()), "{share}");
        }
        for share in ["NaN", "inf", "-0.1", "1.01", "x"] {
            assert!(parse_share(share).is_err(), "{share}");
        }
        for ratio in ["0.5", "1.5"] {
            assert_eq!(parse_ratio(ratio), Ok(ratio.parse().unwrap()), "{ratio}");
        }
        for ratio in ["NaN", "inf", "-inf", "0", "-1", "x"] {
            assert!(parse_ratio(ratio).is_err(), "{ratio}");
        }
    }

    /// An advisory run passes a failed gate and nothing else.
    #[test]
    fn advisory_turns_a_failed_gate_into_a_pass() {
        let mut readings = healthy();
        readings[1].foreign_large_frees = 500;
        let verdict = judge(&readings, &Bounds::default()).expect("judged");
        assert_eq!(verdict.exit_code(false), EXIT_GATE);
        assert_eq!(verdict.exit_code(true), EXIT_PASS);
        assert!(markdown(&verdict, true).contains("advisory"));
    }

    #[test]
    fn a_gate_with_no_bound_never_fails() {
        let gate = Gate {
            value: f64::INFINITY,
            bound: None,
        };
        assert!(!gate.failed());
    }

    #[test]
    fn the_median_takes_the_middle() {
        let of = |values: &[f64]| median(values.iter().copied());
        assert!((of(&[3.0, 1.0, 2.0]) - 2.0).abs() < f64::EPSILON);
        assert!((of(&[4.0, 1.0, 3.0, 2.0]) - 2.5).abs() < f64::EPSILON);
        assert!((of(&[1.0, 2.0]) - 1.5).abs() < f64::EPSILON);
        assert!((of(&[5.0, 1.0, 4.0, 2.0, 3.0]) - 3.0).abs() < f64::EPSILON);
        assert!(of(&[]).abs() < f64::EPSILON);
    }

    /// A ratio over a zero baseline is one when both counts read zero, and
    /// infinite, so failing, when only the many-thread count does not.
    #[test]
    fn a_ratio_over_a_zero_baseline() {
        let mut readings = healthy();
        for r in &mut readings {
            r.voluntary_switches = 0;
        }
        let both_zero = judge(&readings, &Bounds::default()).expect("judged");
        assert!((both_zero.switch_ratio.value - 1.0).abs() < f64::EPSILON);
        for r in readings.iter_mut().filter(|r| r.threads == MANY) {
            r.voluntary_switches = 1;
        }
        let only_many = judge(&readings, &Bounds::default()).expect("judged");
        assert!(only_many.switch_ratio.value.is_infinite());
        assert!(only_many.switch_ratio.failed());
    }

    #[test]
    fn a_broken_check_says_why() {
        assert_eq!(
            Broke::Probe("no large free".to_owned()).to_string(),
            "the probe could not read this process: no large free"
        );
        assert_eq!(
            Broke::Delivery("9 of 10".to_owned()).to_string(),
            "a run did not deliver: 9 of 10"
        );
    }

    /// The report names each gate's result, and a failed one in bold.
    #[test]
    fn the_report_names_each_gate() {
        let mut readings = healthy();
        readings[1].foreign_large_frees = 500;
        let report = markdown(
            &judge(&readings, &Bounds::default()).expect("judged"),
            false,
        );
        assert!(report.contains("A gate failed."), "{report}");
        assert!(
            report.contains("| 50.00% | 16.00% | **failed** |"),
            "{report}"
        );
        assert!(report.contains("| 1.00 | 1.50 | held |"), "{report}");
        assert!(report.contains("| not gated | reported |"), "{report}");
    }
}
