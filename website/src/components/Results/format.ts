// Number formatting for a page that shows thirty-one metrics instead of four.
//
// WHY THIS EXISTS SEPARATELY FROM `Results/data.ts`
//
// A formatter written against four curated metrics is not a formatter for
// thirty-one. The assumptions stop holding — most sharply for `us`, which across the full metric set spans
// 0.677 microseconds to 117,936,638 microseconds. Six orders of magnitude
// through one `toFixed(3)` produces figures like:
//
//     gc_pause_p99_us      174078.000     should read  174 ms
//     gc_pause_total_us    4186788.000    should read  4.19 s
//     throttled_us         37661896.000   should read  37.7 s
//     ch_written_rows      150000000.00   should read  150M
//     duplicate_rows       0.00           should read  0
//
// A benchmark that publishes `4186788.000` has technically published the number
// and practically not: nobody reads that as four seconds, and a reader who
// cannot read a figure cannot check it.
//
// THE HEADLINE RANGES ARE PINNED
//
// The five default columns are the figures most readers will ever quote, so
// their rendering is fixed by test rather than left to whatever a later edit to
// the scaling ladder happens to produce. `format.test.ts` pins them.
//
// This module imports nothing, so `node --test` can load it directly.

/**
 * Format one measurement.
 *
 * Bytes, rates and core counts keep their plain forms. Times carry their own scaled
 * unit, because a column holding both 0.68 µs and 4.19 s cannot have one honest
 * header. Counts drop their decimals entirely: a count
 * of rows is an integer and `150000000.00` claims a precision that does not
 * exist.
 */
export function fmt(v: number, unit: string): string {
  if (!Number.isFinite(v)) return '—';

  if (unit === 'records/s') {
    if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`;
    if (v >= 1e3) return `${(v / 1e3).toFixed(0)}k`;
    return v.toFixed(0);
  }

  if (unit === 'bytes') {
    if (v >= 1e9) return `${(v / 1e9).toFixed(2)} GB`;
    if (v >= 1e6) return `${(v / 1e6).toFixed(0)} MB`;
    if (v >= 1e3) return `${(v / 1e3).toFixed(0)} kB`;
    return `${v.toFixed(0)} B`;
  }

  // Microseconds, scaled to something a person reads. Below a millisecond the
  // three decimals are kept, because that is the CPU-per-row figure and its
  // whole point is the third digit.
  if (unit === 'us') {
    const a = Math.abs(v);
    if (a < 1e3) return `${v.toFixed(3)} µs`;
    if (a < 1e6) return `${(v / 1e3).toFixed(a < 1e5 ? 1 : 0)} ms`;
    return `${(v / 1e6).toFixed(2)} s`;
  }

  if (unit === 'cores') return v.toFixed(2);

  // Counts. Integers, scaled once they stop being readable.
  if (unit === 'rows' || unit === 'count' || unit === 'messages') {
    const a = Math.abs(v);
    if (a >= 1e6) return `${(v / 1e6).toFixed(2)}M`;
    if (a >= 1e4) return `${(v / 1e3).toFixed(0)}k`;
    return v.toFixed(0);
  }

  return v.toFixed(2);
}

/**
 * What the sub-line under a figure says about its repetitions.
 *
 * Reporting "range not defined at zero" whenever the median is zero is accurate
 * and, on the duplicate-rows column, actively misleading: zero
 * duplicates in every repetition is the CORRECT result, and a reader meeting
 * that phrase three times reads it as a measurement that failed. The distinction
 * that matters is whether the repetitions agreed, so that is what it says.
 */
export function fmtReps(m: {
  n: number;
  lo: number;
  hi: number;
  value: number;
  unit: string;
  spread: number | null;
}): string {
  if (m.n < 2) return 'single repetition';
  if (m.lo === m.hi) return `no spread (${m.n} reps)`;
  if (m.spread == null) {
    return `${fmt(m.lo, m.unit)}–${fmt(m.hi, m.unit)}`;
  }
  return `range ${(m.spread * 100).toFixed(1)}%`;
}

