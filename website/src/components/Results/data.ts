// Types and contract rules for the results surface.
//
// Everything here is pure and runs at prerender time. It is separated from the
// components so that the decisions the fairness contract turns on are stated
// once, in terms a reader can check against methodology/: whether an arm is
// RANKED, and whether its result says that something LIMITED it.
//
// NOTHING IN THIS FILE MAY BRANCH ON AN ENTRANT ID
//
// Ordering, emphasis and eligibility derive from descriptor fields and from the
// measurement itself. `website/plugins/neutrality.test.js` enforces that, and it
// is the mechanism by which a vendor-run benchmark's neutrality claim becomes
// checkable rather than asserted.

// Imported WITH the extension, and it has to stay that way: `node --test` strips
// types but does not resolve the bundler's extensionless specifiers, so a test
// that reaches the contract predicates below cannot load this file without them.
// `tsconfig.json` sets `allowImportingTsExtensions` for exactly this.
import {PRIMARY_COLUMN} from './columns.ts';

export type Metric = {
  value: number;
  unit: string;
  higher_is_better: boolean;
  n: number;
  /** Smallest repetition. */
  lo: number;
  /** Largest repetition. */
  hi: number;
  /** Every repetition, ascending. At n=3 this is exactly [lo, value, hi]. */
  values: number[];
  /** (hi - lo) / median, or null where the median is zero and it has no meaning. */
  spread: number | null;
};

export type Row = {
  key: string;
  /** The sweep this reading came from. Only an arm's newest one is published. */
  sitting: string;
  group: string;
  entrant: string;
  variant_id: string;
  version: string | null;
  commit: string | null;
  env_id: string;
  harness_version: number;
  dataset_version: string;
  ts_ms: number;
  status: string;
  approach: string;
  wire_format: string | null;
  reps_counted: number;
  flags: string[];
  /**
   * The harness's own account of the repetition that produced `status`.
   *
   * This is where an `infra_bound` arm's REASON lives — which ceiling it was
   * measured against and what share of it the arm reached. Optional because a
   * record may carry no note at all.
   */
  note?: string | null;
  /**
   * The A/A spread this sweep's own control measured, when it ran one.
   *
   * The difference between two measurements of the same arm under two labels:
   * what the rig does when the system under test does not change. `null` for a
   * sweep that ran no control.
   */
  aa_spread?: number | null;
  /** Rows the system wrote to the destination. */
  landed_rows: number | null;
  /** Messages in the topic it read. */
  messages: number | null;
  /** The reasons its descriptor gives for its figures, limited to those that match this result. */
  explanations: {about: string; text: string}[];
  metrics: Record<string, Metric>;
  image_digest?: string;
  mode?: string;
};

/**
 * A sweep that happened and produced no publishable number.
 *
 * One per sitting rather than per repetition: a three-repetition failure is one
 * thing that went wrong. The comparability fields are carried so a group with
 * nothing but attempts can still be named on the page.
 */
export type Attempt = {
  group: string;
  entrant: string;
  variant_id: string;
  sitting: string;
  status: string;
  note: string | null;
  ts_ms: number;
  reps_counted: number;
  env_id: string;
  harness_version: number;
  dataset_version: string;
};

export type Variant = {
  id: string;
  label?: string;
  approach?: string;
  default?: boolean;
  unshipped?: string[];
  /** The resolved knob values this arm ran with. */
  knobs?: Record<string, string | number | boolean>;
  env?: Record<string, string>;
  reports?: {wire_format?: string};
  /**
   * Rule 6 — "why was throughput X and not 2X" — which the fairness contract
   * requires in the published results table.
   *
   * NO DESCRIPTOR CARRIES THIS YET. `harness/src/entrant.rs` does not validate
   * it and no `entrant.toml` sets it, so today it is always undefined and the
   * arm's disclosure says so in as many words. That is deliberate: a contract
   * clause that is not implemented should be visibly not implemented, because
   * silently omitting it makes the page look compliant when it is not.
   */
  binding_constraint?: string;
};

/**
 * A parsed `entrant.toml`, in full.
 *
 * The build plugin hands the site whatever the descriptor parsed to, unmodified,
 * so every field a system declares about itself is reachable here — and the
 * system profile page renders most of them. Declaring the shape beats reaching
 * for `any`, and it is also the list of what a new entrant may say for itself.
 */
export type Entrant = {
  entrant: {
    id: string;
    name: string;
    status: string;
    runtime: string;
    licence: string;
    vendor: string;
    language?: string[];
    kind?: string;
    homepage?: string;
    repo?: string;
    docs?: string;
  };
  display?: {short?: string; order?: number; hue?: number};
  maintainer?: {who?: string; reviewed_upstream?: boolean; review_url?: string};
  variants?: Variant[];
  planned?: {blockers?: string; tracking?: string; licence_gate?: string};
  guarantees?: {delivery?: string; durability?: string; interval_ms?: number};
  constraints?: {knob: string; exceeds: string; why: string}[];
  deviations?: {what?: string; why?: string; affects?: string[]}[];
  envelope?: {
    cpus?: string;
    memory?: string;
    container?: {role?: string; name?: string; cpus?: string; memory?: string}[];
  };
};

export type Env = {
  id: string;
  class: string;
  host?: {description?: string; cpu?: string; cores?: number};
  infra?: {broker?: {kind?: string; cpus?: string}; clickhouse?: {cpus?: string}};
};

export type Group = {
  key: string;
  env_id: string;
  harness_version: number;
  dataset_version?: string;
};

export type Data = {
  entrants: Entrant[];
  environments: Env[];
  rows: Row[];
  attempts: Attempt[];
  groups: Group[];
  counts: {files: number; lines: number; kept: number};
  generatedAt: string | null;
  /** Events in each message, from the workload's own file. */
  eventsPerMessage: number | null;
  /** Site path the results pages live under, with the site's base URL and a trailing slash. */
  basePath: string;
  /** The benchmark repository, for source links. */
  repoUrl: string;
};

export const EMPTY: Data = {
  entrants: [],
  environments: [],
  rows: [],
  attempts: [],
  groups: [],
  counts: {files: 0, lines: 0, kept: 0},
  generatedAt: null,
  eventsPerMessage: null,
  basePath: '/benchmarks/',
  repoUrl: 'https://github.com/spate-etl/benchmark',
};

/**
 * The metric the page ranks by, and the one the default order means.
 *
 * Taken from the column catalogue so there is exactly one answer to "which
 * metric leads" — a second literal here could drift from the table's first
 * column and nothing would catch it.
 */
export const PRIMARY = PRIMARY_COLUMN;

// ---------------------------------------------------------------------------
// The contract, as predicates
// ---------------------------------------------------------------------------

/**
 * Why a setup is shown but not ranked, or the empty string for one that is ranked.
 *
 * Rule 3 ranks every run that passes the correctness gates, except a `stripped` setup. A run that
 * the infrastructure slowed is ranked too, and [`limitedBy`] gives the label it carries. A status
 * or an approach that this build does not know is never ranked.
 */
export function unrankedBecause(r: Pick<Row, 'status' | 'approach'>): string {
  if (r.status !== 'ok' && r.status !== 'infra_bound') return r.status.replace(/_/g, ' ');
  return r.approach === 'realistic' ? '' : r.approach;
}

export const isRanked = (r: Row) => unrankedBecause(r) === '';

/**
 * What slowed a run, as the start of a sentence, or `null` when nothing in the test did.
 *
 * The record has a flag for each limit that ClickHouse's own counters show. It has none for the
 * broker, or for the ingest ceiling that applies when the counters are missing. An `infra_bound` run
 * without a ClickHouse flag gets the general name.
 */
export function limitedBy(r: Pick<Row, 'status' | 'flags'>): 'ClickHouse' | 'The test machine' | null {
  if (r.status !== 'infra_bound') return null;
  return r.flags.some((f) => f.startsWith('clickhouse_')) ? 'ClickHouse' : 'The test machine';
}

// ---------------------------------------------------------------------------
// Ordering
// ---------------------------------------------------------------------------

export const entrantOrder = (e: Entrant | undefined) => e?.display?.order ?? 1e9;

/**
 * Lane order within one comparability group.
 *
 * Ranked arms first, ordered by the PRIMARY metric in the direction that metric
 * declares. Everything else follows in descriptor order — `display.order`, then
 * the order the variants are declared in the descriptor.
 *
 * The fallback matters more than the ranking does. When nothing is
 * headline-eligible there is no measurement to order by, and the page says so
 * rather than presenting a descriptor's declaration order as if it were a
 * result.
 */
export function laneRank(
  rows: Row[],
  byId: Map<string, Entrant>,
): {order: Row[]; ranked: Map<string, number>} {
  const variantIndex = (r: Row) => {
    const vs = byId.get(r.entrant)?.variants ?? [];
    const i = vs.findIndex((v) => v.id === r.variant_id);
    return i < 0 ? vs.length : i;
  };
  const descriptor = (a: Row, b: Row) =>
    entrantOrder(byId.get(a.entrant)) - entrantOrder(byId.get(b.entrant)) ||
    variantIndex(a) - variantIndex(b) ||
    a.variant_id.localeCompare(b.variant_id);

  const rankable = rows.filter((r) => isRanked(r) && r.metrics[PRIMARY]);
  const hib = rankable[0]?.metrics[PRIMARY]?.higher_is_better ?? true;
  const byPrimary = [...rankable].sort((a, b) => {
    const av = a.metrics[PRIMARY].value;
    const bv = b.metrics[PRIMARY].value;
    return (hib ? bv - av : av - bv) || descriptor(a, b);
  });

  const ranked = new Map<string, number>();
  byPrimary.forEach((r, i) => ranked.set(r.key, i + 1));

  const rest = rows.filter((r) => !ranked.has(r.key)).sort(descriptor);
  return {order: [...byPrimary, ...rest], ranked};
}

// ---------------------------------------------------------------------------
// Formatting
//
// How a number is PRINTED lives in `format.ts`. What follows is only the
// non-numeric formatting the contract needs.
// ---------------------------------------------------------------------------

/**
 * A setup's label, with its insert format by ClickHouse's own name. Rule 5 puts the format beside
 * every result. It is added only when the label does not already name it.
 */
export function withFormat(label: string, id: string | null): string {
  const names: Record<string, string> = {
    native: 'Native',
    rowbinary: 'RowBinary',
    rowbinary_nt: 'RowBinaryWithNamesAndTypes',
    json_each_row: 'JSONEachRow',
  };
  const format = id === null ? 'insert format not declared' : (names[id] ?? id);
  // A longer name that starts with this one is a different format.
  return label.split(/\W+/).includes(format) ? label : `${label}, ${format}`;
}

export const iso = (ms: number) => new Date(ms).toISOString().slice(0, 10);

/** The descriptor's own label for an arm, falling back to its id. */
export function variantOf(e: Entrant | undefined, id: string): Variant | undefined {
  return (e?.variants ?? []).find((v) => v.id === id);
}

/**
 * An arm's label with its system's name taken off the front.
 *
 * Descriptors label variants for a flat list — "Spate · RowBinary",
 * "Flink 2.2.1 · RowBinary" — because until now the page had nowhere else to say
 * which system an arm belonged to. Under a system band it does, and repeating the
 * name on every lane makes five configurations of one system read as five
 * competitors all over again, which is the exact thing the grouping exists to
 * stop. Matched against the descriptor's own `name` and `display.short`, so this
 * is a string the entrant supplied about itself and not a name the site knows.
 */
export function armLabel(
  e: Entrant | undefined,
  v: Variant | undefined,
  fallback: string,
): string {
  const label = v?.label;
  if (!label) return fallback;
  for (const prefix of [e?.entrant.name, e?.display?.short].filter(Boolean) as string[]) {
    // The prefix must end where a word ends.
    if (label.toLowerCase().startsWith(prefix.toLowerCase()) && !/^\w/.test(label.slice(prefix.length))) {
      const rest = label.slice(prefix.length).replace(/^\s*[·:—-]\s*/, '').trim();
      if (rest) return rest;
    }
  }
  return label;
}
