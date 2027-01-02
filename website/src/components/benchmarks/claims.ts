// What the site says about the results and the test, worked out from the records and the descriptors.
// `scripts/benchmark-claims.mjs` prints all of it during the build, so a change of results shows what
// the page will say.
//
// Kept free of React and `@docusaurus/*` so that script and `node --test` can load it.
import {longDate} from '../../longDate.ts';
import {iso, limitedBy, type Attempt, type Entrant, type Row} from '../Results/data.ts';
import {fmt} from '../Results/format.ts';
import {headlineLanes, vendorLane} from './headline.ts';

type Reading = {value: number; lo: number; hi: number};

/** One quantity that systems are compared on. */
export type Measure = {of: (r: Row) => Reading | undefined; higherIsBetter: boolean};

const metric = (id: string, higherIsBetter: boolean): Measure => ({of: (r) => r.metrics[id], higherIsBetter});

export const MEASURES = {
  perCore: metric('rows_per_s_per_core', true),
  speed: metric('rows_per_s', true),
  cores: metric('cores_used', false),
  memory: metric('peak_anon_bytes', false),
  cpu: metric('cpu_us_per_row', false),
  databaseCpu: metric('ch_cpu_us_per_row', false),
  network: metric('ch_network_receive_bytes_per_row', false),
  totalCpu: {
    of: (r) => {
      const [a, b] = [r.metrics.cpu_us_per_row, r.metrics.ch_cpu_us_per_row];
      return a && b && {value: a.value + b.value, lo: a.lo + b.lo, hi: a.hi + b.hi};
    },
    higherIsBetter: false,
  },
} satisfies Record<string, Measure>;

/** Two figures this close are level, whatever the ranges behind them. */
const LEVEL = 1.05;

/** Whether the results do not separate two readings: they are within 5%, or their runs overlap. */
function level(a: Reading, b: Reading): boolean {
  return Math.max(a.value, b.value) <= Math.min(a.value, b.value) * LEVEL || (a.lo <= b.hi && b.lo <= a.hi);
}

/**
 * Where a system stands on a measure. `leads` has the nearest system and how many times better than
 * it the reading is. `behind` has the best system that is clearly better. `level` has every system
 * the results do not separate it from.
 */
export type Standing = {kind: 'leads'; next: Row; times: number} | {kind: 'level'; with: Row[]} | {kind: 'behind'; best: Row};

/** `undefined` when the system, or every other system, has no reading. */
export function standing(ours: Row, lanes: Row[], {of, higherIsBetter}: Measure): Standing | undefined {
  const mine = of(ours);
  const others = lanes
    .filter((r) => r !== ours)
    .flatMap((row) => {
      const reading = of(row);
      return reading ? [{row, reading}] : [];
    })
    .sort((a, b) => (higherIsBetter ? b.reading.value - a.reading.value : a.reading.value - b.reading.value));
  if (!mine || !others.length) return undefined;
  const apart = others.filter(({reading}) => !level(mine, reading));
  const better = apart.find(({reading}) => (higherIsBetter ? reading.value > mine.value : reading.value < mine.value));
  if (better) return {kind: 'behind', best: better.row};
  if (apart.length < others.length) return {kind: 'level', with: others.filter((o) => !apart.includes(o)).map((o) => o.row)};
  const next = others[0].reading.value;
  return {kind: 'leads', next: others[0].row, times: higherIsBetter ? mine.value / next : next / mine.value};
}

const WORDS = ['zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten'];

/** A whole number as the page writes it in a sentence. */
export const inWords = (n: number): string => WORDS[n] ?? n.toLocaleString('en-US');

export const capital = (s: string): string => s.charAt(0).toUpperCase() + s.slice(1);

/** `a`, `a and b`, or `a, b and c`. */
export function list(items: string[]): string {
  return items.length < 2 ? (items[0] ?? '') : `${items.slice(0, -1).join(', ')} and ${items[items.length - 1]}`;
}

/** `times` rounded down, in words. `null` under one and a half, where a percentage reads better. */
export function timesInWords(times: number): string | null {
  const halves = times < 3 ? Math.floor(times * 2) : Math.floor(times) * 2;
  if (halves < 3) return null;
  if (halves === 4) return 'twice';
  return `${inWords(Math.floor(halves / 2))}${halves % 2 ? ' and a half' : ''} times`;
}

const PARTS = ['half', 'a third', 'a quarter', 'a fifth', 'a sixth', 'a seventh', 'an eighth', 'a ninth', 'a tenth'];

/** The smallest of the named fractions that is still more than `1 / times`. `null` above a half. */
export function fractionInWords(times: number): string | null {
  const n = Math.min(Math.ceil(times) - 1, PARTS.length + 1);
  return n < 2 ? null : PARTS[n - 2];
}

/** How long a run took, in full words. */
export function durationInWords(seconds: number): string {
  const s = Math.round(seconds);
  if (s < 120) return `${s} seconds`;
  const rest = s % 60;
  return `${Math.floor(s / 60)} minutes${rest ? ` ${rest} ${rest === 1 ? 'second' : 'seconds'}` : ''}`;
}

/** Rows a system wrote, and the seconds it took. */
export function run(r: Row): {rows: number; seconds: number} | undefined {
  const rate = r.metrics.rows_per_s?.value;
  return rate && r.landed_rows ? {rows: r.landed_rows, seconds: r.landed_rows / rate} : undefined;
}

/** Microseconds a row, as core-minutes for each billion rows. */
export const coreMinutes = (usPerRow: number): number => (usPerRow * 1e3) / 60;

/** The columns of the results table, with what to say of a system that does better in one. */
const WINS: [keyof typeof MEASURES, string][] = [
  ['perCore', 'moved more rows per core'],
  ['speed', 'finished sooner'],
  ['cores', 'used fewer cores'],
  ['memory', 'used less memory'],
  ['databaseCpu', 'cost ClickHouse less CPU'],
  ['network', 'sent less data'],
];

export type Claims = {
  title: string;
  /** What the system leads on, one sentence each. */
  summary: string[];
  perCore: string | null;
  speed: string | null;
  memory: string | null;
  totalCpu: string | null;
  databaseCpu: string | null;
  /** Where another system does better in the table. */
  trade: string[];
  /** One sentence for each charted run that the infrastructure slowed. */
  limited: string[];
  /** The same, with the reason where the system's file gives one. */
  limitedWhy: string[];
  /** One sentence for each system whose default setup produced no figure. */
  failed: string[];
};

/** A system's short name. */
export function nameOf(entrants: Entrant[], id: string): string {
  const e = entrants.find((x) => x.entrant.id === id);
  return e?.display?.short ?? e?.entrant.name ?? id;
}

/** One sentence for each run that the infrastructure slowed. */
export function limitNotes(lanes: Row[], entrants: Entrant[]): string[] {
  return lanes.flatMap((r) => {
    const by = limitedBy(r);
    return by ? [`${by} slowed the ${nameOf(entrants, r.entrant)} run.`] : [];
  });
}

/** The day the results were measured, or the first and the last day. */
export function measuredOn(rows: Row[]): string {
  const days = rows.map((r) => iso(r.ts_ms)).sort();
  return [...new Set([days[0], days[days.length - 1]])].map(longDate).join(' to ');
}

/** Every claim on the page, for the results in one comparability group. */
export function pageClaims(rows: Row[], attempts: Attempt[], entrants: Entrant[]): Claims {
  const byId = new Map(entrants.map((e) => [e.entrant.id, e]));
  const name = (r: Row) => nameOf(entrants, r.entrant);
  const lanes = headlineLanes(rows, entrants);
  const ours = vendorLane(lanes, entrants);

  const claims: Claims = {
    title: 'Benchmarks',
    summary: [],
    perCore: null,
    speed: null,
    memory: null,
    totalCpu: null,
    databaseCpu: null,
    trade: [],
    limited: limitNotes(lanes, entrants),
    limitedWhy: lanes.flatMap((r) => explanation(r, 'infra_bound') ?? limitNotes([r], entrants)),
    failed: attempts
      .filter((a) => byId.get(a.entrant)?.variants?.find((v) => v.id === a.variant_id)?.default)
      .filter((a) => !lanes.some((r) => r.entrant === a.entrant))
      .map((a) => `${nameOf(entrants, a.entrant)} produced no valid result in this run.`),
  };
  if (!ours) return claims;

  const us = name(ours);
  const on = (m: keyof typeof MEASURES) => standing(ours, lanes, MEASURES[m]);
  const names = (rs: Row[]) => list(rs.map(name));
  const [speed, cpu, memory, totalCpu, databaseCpu] = [on('speed'), on('cpu'), on('memory'), on('totalCpu'), on('databaseCpu')];
  // A heading without a name reads as the best result of the test, so it has one unless the system leads.
  const finished = run(ours);
  if (finished) {
    const wrote = `${(finished.rows / 1e9).toFixed(2)} billion rows in ${durationInWords(finished.seconds)}`;
    claims.title = speed?.kind === 'leads' ? wrote : `${us} wrote ${wrote}`;
  }
  if (speed?.kind === 'leads') claims.summary.push(`${us} finished first.`);
  const fraction = memory?.kind === 'leads' ? fractionInWords(memory.times) : null;
  const used = [
    cpu?.kind === 'leads' && 'the least CPU',
    memory?.kind === 'leads' && (fraction ? `less than ${fraction} of the memory of any other system` : 'the least memory'),
  ].filter(Boolean);
  if (used.length) claims.summary.push(`${claims.summary.length ? 'It' : us} used ${used.join(', and ')}.`);

  const perCore = MEASURES.perCore.of(ours);
  if (perCore) claims.perCore = `Each ${on('perCore')?.kind === 'leads' ? '' : `${us} `}core moves ${rate(perCore.value)} rows a second`;

  if (speed?.kind === 'leads') {
    const times = timesInWords(speed.times);
    claims.speed = times
      ? `${capital(times)} the rate of the next system`
      : `${Math.floor((speed.times - 1) * 100)}% faster than the next system`;
  } else if (speed) {
    claims.speed = speed.kind === 'level' ? `Level with ${names(speed.with)} on speed` : `${name(speed.best)} is the fastest`;
  }

  if (memory?.kind === 'leads') {
    claims.memory = fraction ? `${capital(fraction)} of the memory of the next system` : 'The least memory of any system';
  } else if (memory) {
    claims.memory =
      memory.kind === 'level' ? `Level with ${names(memory.with)} on memory` : `${name(memory.best)} uses the least memory`;
  }

  if (totalCpu) {
    const [lead, still] = ['Count ClickHouse too, and', cpu?.kind === 'leads' ? 'still ' : ''];
    claims.totalCpu =
      totalCpu.kind === 'leads'
        ? `${lead} ${us} ${still}uses the least CPU`
        : totalCpu.kind === 'level'
          ? `${lead} ${us} is level with ${names(totalCpu.with)}`
          : `${lead} ${name(totalCpu.best)} uses the least CPU`;
  }

  if (databaseCpu) {
    const cost = (r: Row) => coreMinutes(MEASURES.databaseCpu.of(r)!.value).toFixed(1);
    const least = (a: Row, b: Row) => `Inside ClickHouse, ${name(a)} costs the least: ${cost(a)} against ${cost(b)} for ${name(b)}.`;
    claims.databaseCpu =
      databaseCpu.kind === 'leads'
        ? least(ours, databaseCpu.next)
        : databaseCpu.kind === 'behind'
          ? least(databaseCpu.best, ours)
          : `Inside ClickHouse, ${us} costs about the same as ${names(databaseCpu.with)}.`;
  }

  claims.trade = trade(ours, lanes, name);
  return claims;
}

/** What the page says about how the charted systems were tested. A fact the data does not hold is `null`. */
export type TestFacts = {work: string | null; guarantee: string | null; duplicates: string | null; runs: string; reviewed: string; extra: string[]};

export function testFacts(lanes: Row[], entrants: Entrant[], eventsPerMessage: number | null): TestFacts {
  const tested = entrants.filter((e) => lanes.some((r) => r.entrant === e.entrant.id));
  const wrote = lanes.map(run).find((x) => x !== undefined);
  const messages = lanes[0]?.messages;
  const intervals = tested.map((e) => e.guarantees?.interval_ms);
  const samples = lanes.map((r) => r.metrics.duplicate_rows);
  const reviewed = tested.filter((e) => e.entrant.vendor !== 'self' && e.maintainer?.reviewed_upstream);
  return {
    work:
      wrote && messages && eventsPerMessage
        ? `Read ${messages / 1e6} million Avro messages, split each one into ${eventsPerMessage} events, filter them, and write ${(wrote.rows / 1e9).toFixed(2)} billion rows.`
        : null,
    guarantee:
      tested.every((e) => e.guarantees?.delivery === 'at-least-once') && intervals.every((ms) => ms !== undefined)
        ? `Every system delivers at least once and saves its progress at least every ${inWords(Math.max(...intervals) / 1000)} seconds.`
        : null,
    // The largest run counts. The median hides duplicates that one run found.
    duplicates: samples.some((m) => m && m.hi > 0)
      ? 'A check on a sample found some duplicates, which at-least-once delivery allows.'
      : samples.every((m) => m)
        ? 'A check on a sample found no duplicates.'
        : null,
    runs: `${capital(inWords(Math.min(...lanes.map((r) => r.reps_counted))))} runs each`,
    reviewed: reviewed.length
      ? `Reviewed by the projects themselves: ${list(reviewed.map((e) => nameOf(entrants, e.entrant.id)))}.`
      : 'No other project has reviewed its setup yet.',
    extra: tested.flatMap((e) =>
      (e.envelope?.container ?? [])
        .filter((c) => c.role === 'control-plane')
        .map(
          (c) =>
            `${nameOf(entrants, e.entrant.id)} also had ${c.cpus} ${c.cpus === '1' ? 'core' : 'cores'} and ${gibibytes(c.memory)} for the process that coordinates it.`,
        ),
    ),
  };
}

/** `96g` as `96 GiB`. */
export const gibibytes = (limit: string | undefined): string | undefined => limit?.replace(/g$/i, ' GiB');

/** Bytes as the page prints them, in GB. */
export const gigabytes = (bytes: number): string => (bytes / 1e9).toFixed(1);

/** The systems that beat `ours` in a column, the one with most columns first, and what they gave up. */
function trade(ours: Row, lanes: Row[], name: (r: Row) => string): string[] {
  const against = (r: Row, m: keyof typeof MEASURES) => standing(ours, [ours, r], MEASURES[m])?.kind;
  const winners = lanes
    .filter((r) => r !== ours)
    .map((row) => ({row, wins: WINS.filter(([m]) => against(row, m) === 'behind').map(([, says]) => says)}))
    .filter((w) => w.wins.length)
    .sort((a, b) => b.wins.length - a.wins.length);
  if (!winners.length) return [];
  const sentences = winners.map(({row, wins}, i) => {
    const than = i ? '' : ` than ${name(ours)}’s default setup`;
    return `${name(row)} does better${than} in ${inWords(wins.length)} ${wins.length === 1 ? 'column' : 'columns'}: it ${list(wins)}.`;
  });
  const all = (m: keyof typeof MEASURES) => winners.every(({row}) => against(row, m) === 'leads');
  const more = [all('cpu') && 'CPU', all('memory') && 'memory'].filter(Boolean);
  const costs = [all('speed') && 'took longer', more.length > 0 && `used more ${list(more)}`].filter(Boolean);
  if (costs.length) sentences.push(`${winners.length === 1 ? 'It' : 'Each of them'} ${costs.join(', and ')}.`);
  return sentences;
}

/** The reason the system's file gives for a figure. The build keeps only the reasons that match the result. */
export function explanation(r: Row, about: string): string | undefined {
  return r.explanations?.find((x) => x.about === about)?.text;
}

/** Rows a second, as every chart and heading prints it. */
export const rate = (v: number): string => fmt(v, 'records/s');
