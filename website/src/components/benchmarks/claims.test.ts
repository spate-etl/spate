import assert from 'node:assert/strict';
import {test} from 'node:test';

import type {Attempt, Entrant, Metric, Row} from '../Results/data.ts';
import {durationInWords, fractionInWords, measuredOn, MEASURES, pageClaims, standing, testFacts, timesInWords} from './claims.ts';
import {entrant, metric, row} from './testRows.ts';

const more = MEASURES.speed;
const less = MEASURES.memory;
const speed = (v: number, lo?: number, hi?: number) => ({rows_per_s: metric(v, lo, hi)});
const memory = (v: number) => ({peak_anon_bytes: metric(v)});

/** Where the first of these systems stands against the rest. */
function stands(measure: typeof more, ...metrics: Record<string, Metric>[]): string | undefined {
  const lanes = metrics.map((m, i) => row(`s${i}`, m));
  const s = standing(lanes[0], lanes, measure);
  if (!s) return undefined;
  if (s.kind === 'leads') return `leads ${s.next.entrant} by ${s.times}`;
  return s.kind === 'level' ? `level with ${s.with.map((r) => r.entrant)}` : `behind ${s.best.entrant}`;
}

test('a system leads the nearest other one, in the direction that is better', () => {
  assert.equal(stands(more, speed(300), speed(100), speed(150)), 'leads s2 by 2');
  assert.equal(stands(less, memory(10), memory(40), memory(20)), 'leads s2 by 2');
});

test('a system behind names the best one', () => {
  assert.equal(stands(more, speed(100), speed(150), speed(300)), 'behind s2');
  assert.equal(stands(less, memory(100), memory(40), memory(20)), 'behind s2');
});

test('figures up to 5% apart are level, on both sides', () => {
  assert.equal(stands(more, speed(105), speed(100)), 'level with s1');
  assert.equal(stands(more, speed(100), speed(105)), 'level with s1');
  assert.equal(stands(more, speed(106), speed(100)), 'leads s1 by 1.06');
  assert.equal(stands(more, speed(100), speed(106)), 'behind s1');
});

test('figures further apart are level when their runs overlap', () => {
  assert.equal(stands(more, speed(120, 109, 125), speed(100, 95, 110)), 'level with s1');
  assert.equal(stands(more, speed(120, 111, 125), speed(100, 95, 110)), 'leads s1 by 1.2');
});

test('a system level with one and behind another is behind', () => {
  assert.equal(stands(more, speed(100), speed(102), speed(200)), 'behind s2');
});

test('a measure that only one system has makes no claim', () => {
  assert.equal(stands(more, speed(100), {}), undefined);
  assert.equal(stands(more, {}, speed(100)), undefined);
});

test('a multiple is rounded toward the weaker claim', () => {
  assert.deepEqual(
    [1.49, 1.54, 1.99, 2, 2.49, 2.5, 3.9, 12.6].map(timesInWords),
    [null, 'one and a half times', 'one and a half times', 'twice', 'twice', 'two and a half times', 'three times', '12 times'],
  );
  // The share used is always under the fraction named.
  assert.deepEqual(
    [2, 2.01, 3, 10, 10.3, 50].map(fractionInWords),
    [null, 'half', 'half', 'a ninth', 'a tenth', 'a tenth'],
  );
});

test('a run is given in seconds up to two minutes', () => {
  assert.deepEqual([84.5, 119, 120, 181, 314].map(durationInWords), ['85 seconds', '119 seconds', '2 minutes', '3 minutes 1 second', '5 minutes 14 seconds']);
});

test('results of two days give both days', () => {
  const day = (d: string) => row('alpha', {}, {ts_ms: Date.parse(`${d}T12:00:00Z`)});
  assert.equal(measuredOn([day('2026-11-02')]), 'November 2, 2026');
  assert.equal(measuredOn([day('2026-11-03'), day('2026-11-02')]), 'November 2, 2026 to November 3, 2026');
});

// ---------------------------------------------------------------------------
// The page
// ---------------------------------------------------------------------------

const entrants: Entrant[] = [entrant('Alpha', 'self'), entrant('Beta'), entrant('Gamma')];

/** A full set of figures. `rate` is in rows a second, `cpu` and `db` in microseconds a row, `mem` in bytes. */
const figures = (rate: number, cpu: number, db: number, mem: number) => ({
  rows_per_s_per_core: metric(1e6 / cpu), rows_per_s: metric(rate), cores_used: metric((rate * cpu) / 1e6),
  cpu_us_per_row: metric(cpu), ch_cpu_us_per_row: metric(db), peak_anon_bytes: metric(mem),
  ch_network_receive_bytes_per_row: metric(10),
});
const claimsOf = (rows: Row[], attempts: Attempt[] = []) => pageClaims(rows, attempts, entrants);
const ahead = row('Alpha', figures(3e7, 0.5, 0.4, 1e9), {landed_rows: 3e9});
const beta = row('Beta', figures(1e7, 1, 0.8, 4e9));
const gamma = row('Gamma', figures(5e6, 2, 0.9, 9e9));

test('a system that leads everywhere says so', () => {
  const c = claimsOf([ahead, beta, gamma]);
  assert.equal(c.title, '3.00 billion rows in 100 seconds');
  assert.deepEqual(c.summary, ['Alpha finished first.', 'It used the least CPU, and less than a third of the memory of any other system.']);
  assert.equal(c.perCore, 'Each core moves 2.00M rows a second');
  assert.equal(c.speed, 'Three times the rate of the next system');
  assert.equal(c.memory, 'A third of the memory of the next system');
  assert.equal(c.totalCpu, 'Count ClickHouse too, and Alpha still uses the least CPU');
  assert.equal(c.databaseCpu, 'Inside ClickHouse, Alpha costs the least: 6.7 against 13.3 for Beta.');
  assert.deepEqual([c.limited, c.failed], [[], []]);
});

test('when another system leads, every claim names it and the summary is empty', () => {
  const c = claimsOf([row('Alpha', figures(5e6, 2, 0.9, 9e9), {landed_rows: 3e9}), beta, row('Gamma', figures(3e7, 0.5, 0.4, 1e9))]);
  assert.deepEqual(c.summary, []);
  assert.equal(c.title, 'Alpha wrote 3.00 billion rows in 10 minutes');
  assert.equal(c.perCore, 'Each Alpha core moves 500k rows a second');
  assert.equal(c.speed, 'Gamma is the fastest');
  assert.equal(c.memory, 'Gamma uses the least memory');
  assert.equal(c.totalCpu, 'Count ClickHouse too, and Gamma uses the least CPU');
  assert.equal(c.databaseCpu, 'Inside ClickHouse, Gamma costs the least: 6.7 against 15.0 for Alpha.');
});

test('level figures are called level', () => {
  const c = claimsOf([ahead, row('Beta', figures(2.95e7, 0.51, 0.4, 1.01e9)), gamma]);
  assert.deepEqual(c.summary, []);
  assert.equal(c.speed, 'Level with Beta on speed');
  assert.equal(c.memory, 'Level with Beta on memory');
  assert.equal(c.totalCpu, 'Count ClickHouse too, and Alpha is level with Beta');
  assert.equal(c.databaseCpu, 'Inside ClickHouse, Alpha costs about the same as Beta.');
});

test('the summary has only what the system leads on', () => {
  const c = claimsOf([ahead, row('Beta', figures(4e7, 1, 0.8, 4e9)), gamma]);
  assert.deepEqual(c.summary, ['Alpha used the least CPU, and less than a third of the memory of any other system.']);
});

test('a lead in CPU that the database reverses does not say still', () => {
  const c = claimsOf([row('Alpha', figures(3e7, 0.9, 0.2, 1e9)), row('Beta', figures(1e7, 0.8, 0.8, 4e9))]);
  assert.equal(c.totalCpu, 'Count ClickHouse too, and Alpha uses the least CPU');
});

test('the systems that do better in a column are named, with what they gave up', () => {
  const thrifty = row('Beta', {...figures(1e7, 1, 0.2, 4e9), ch_network_receive_bytes_per_row: metric(5)});
  assert.deepEqual(claimsOf([ahead, thrifty, gamma]).trade, [
    'Beta does better than Alpha’s default setup in three columns: it used fewer cores, cost ClickHouse less CPU and sent less data.',
    'Gamma does better in one column: it used fewer cores.',
    'Each of them took longer, and used more CPU and memory.',
  ]);
  assert.deepEqual(claimsOf([ahead, row('Beta', figures(2.9e7, 0.6, 0.8, 4e9))]).trade, []);
});

test('only what every one of those systems gave up is said of each of them', () => {
  // Gamma is slower and uses more CPU, as Beta does, but it uses less memory.
  const c = claimsOf([ahead, beta, row('Gamma', figures(5e6, 2, 0.9, 1e8))]);
  assert.equal(c.trade[c.trade.length - 1], 'Each of them took longer, and used more CPU.');
});

test('a lead in speed under one and a half times is a percentage', () => {
  assert.equal(claimsOf([ahead, row('Beta', figures(2.4e7, 1, 0.8, 4e9))]).speed, '25% faster than the next system');
});

test('a limited run carries its label, and the reason where there is one', () => {
  const slowed = {status: 'infra_bound', flags: ['clickhouse_inserts_delayed']};
  const c = claimsOf([
    {...ahead, ...slowed},
    {...beta, ...slowed, explanations: [{about: 'infra_bound', text: 'Beta sends small inserts.'}]},
    gamma,
  ]);
  assert.deepEqual(c.limited, ['ClickHouse slowed the Alpha run.', 'ClickHouse slowed the Beta run.']);
  assert.deepEqual(c.limitedWhy, ['ClickHouse slowed the Alpha run.', 'Beta sends small inserts.']);
});

test('a default setup that produced no figure is named', () => {
  const failed = (id: string, variant_id = 'default') => ({...row(id, {}, {variant_id}), status: 'failed'}) as unknown as Attempt;
  const c = claimsOf([ahead, beta], [failed('Gamma'), failed('Beta', 'fast'), failed('Alpha')]);
  assert.deepEqual(c.failed, ['Gamma produced no valid result in this run.']);
  // Gamma has no lane here either, but only its other setup failed.
  assert.deepEqual(claimsOf([ahead, beta], [failed('Gamma', 'fast')]).failed, []);
});

test('the facts about the test come from the descriptors and the records', () => {
  const told = (id: string, over: Partial<Entrant> = {}): Entrant => ({
    ...entrant(id), guarantees: {delivery: 'at-least-once', interval_ms: 2000}, ...over,
  });
  const sampled = (r: Row, hi: number) => ({...r, messages: 2e6, metrics: {...r.metrics, duplicate_rows: metric(0, 0, hi)}});
  const split = told('Beta', {
    guarantees: {delivery: 'at-least-once', interval_ms: 5000},
    envelope: {cpus: '4', memory: '8g', container: [{role: 'data-plane', cpus: '4'}, {role: 'control-plane', cpus: '1', memory: '2g'}]},
  });
  const lanes = [sampled(ahead, 0), sampled(beta, 0)];
  assert.deepEqual(testFacts(lanes, [told('Alpha'), split, told('Gamma', {guarantees: {delivery: 'at-most-once'}})], 50), {
    work: 'Read 2 million Avro messages, split each one into 50 events, filter them, and write 3.00 billion rows.',
    guarantee: 'Every system delivers at least once and saves its progress at least every five seconds.',
    duplicates: 'A check on a sample found no duplicates.',
    runs: 'Three runs each',
    reviewed: 'No other project has reviewed its setup yet.',
    extra: ['Beta also had 1 core and 2 GiB for the process that coordinates it.'],
  });
  // The median of these runs is still zero.
  assert.equal(
    testFacts([lanes[0], sampled(beta, 5000)], [told('Alpha'), split], 50).duplicates,
    'A check on a sample found some duplicates, which at-least-once delivery allows.',
  );
  const bare = testFacts([ahead, {...lanes[1], reps_counted: 2}], [told('Alpha', {guarantees: {delivery: 'at-most-once'}}), split], null);
  assert.deepEqual([bare.work, bare.guarantee, bare.duplicates, bare.runs], [null, null, null, 'Two runs each']);
  // One system with a weaker guarantee is enough to drop the sentence, whatever it saves.
  const weaker = told('Beta', {guarantees: {delivery: 'at-most-once', interval_ms: 5000}});
  assert.equal(testFacts(lanes, [told('Alpha'), weaker], 50).guarantee, null);
  // The author's review of their own system is not a review by another project.
  const reviewed = {maintainer: {reviewed_upstream: true}};
  assert.equal(
    testFacts(lanes, [{...told('Alpha', reviewed), entrant: entrant('Alpha', 'self').entrant}, told('Beta', reviewed)], 50).reviewed,
    'Reviewed by the projects themselves: Beta.',
  );
});

test('without a vendor result the title is plain and nothing is claimed', () => {
  const c = claimsOf([beta, gamma]);
  assert.equal(c.title, 'Benchmarks');
  assert.deepEqual([c.summary, c.trade, c.perCore, c.speed, c.memory, c.totalCpu, c.databaseCpu], [[], [], null, null, null, null, null]);
});

test('a missing metric drops its own claim and no other', () => {
  const bare = (r: Row) => ({...r, metrics: {rows_per_s_per_core: r.metrics.rows_per_s_per_core, rows_per_s: r.metrics.rows_per_s}});
  const c = claimsOf([bare(ahead), bare(beta)]);
  assert.deepEqual([c.memory, c.totalCpu, c.databaseCpu], [null, null, null]);
  assert.equal(c.speed, 'Three times the rate of the next system');
});
