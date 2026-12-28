import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';

import {describe, type Recording} from './recording.ts';

const SCENARIOS = ['outage', 'kill', 'stop'] as const;
const load = (name: string): Recording => JSON.parse(readFileSync(new URL(`./${name}.json`, import.meta.url), 'utf8'));
const sum = (r: Recording, column: 1 | 2) => r.batches.reduce((n, b) => n + b[column], 0);

for (const name of SCENARIOS) {
  test(`the ${name} recording is whole`, () => {
    const r = load(name);
    assert.equal(r.scenario, name);
    assert.equal(r.distinct, r.produced, 'every record reached the table');
    assert.equal(sum(r, 1), r.rows, 'the batches add up to the rows');
    assert.equal(sum(r, 2), r.rows - r.distinct, 'the repeats add up');
    for (const times of [r.batches.map((b) => b[0]), r.events.map((e) => e.at_ms), (r.waiting ?? []).map((w) => w[0])]) {
      assert.deepEqual(times, [...times].sort((a, b) => a - b));
    }
  });

  /** The files are public, so they hold what is listed here and nothing about the machine beyond it. */
  test(`the ${name} recording holds only the expected keys`, () => {
    const r = load(name);
    const keys = ['batches', 'conditions', 'distinct', 'events', 'length_ms', 'produced', 'rows', 'scenario'];
    assert.deepEqual(Object.keys(r).sort(), name === 'outage' ? [...keys, 'waiting'] : keys);
    assert.deepEqual(Object.keys(r.conditions).sort(), ['clickhouse', 'cores', 'cpu', 'date', 'kafka', 'partitions', 'records_per_second', 'spate']);
  });
}

/** The page states one set of conditions for the three. */
test('the recordings were made together', () => {
  const [outage, kill, stop] = SCENARIOS.map((name) => load(name).conditions);
  assert.deepEqual(kill, outage);
  assert.deepEqual(stop, outage);
});

/** The page says that a kill repeats records and the recorded stop repeated none. */
test('the kill repeated records, and the stop and the outage repeated none', () => {
  assert.ok(sum(load('kill'), 2) > 0);
  assert.equal(sum(load('stop'), 2), 0);
  assert.equal(sum(load('outage'), 2), 0);
});

const MADE: Omit<Recording, 'scenario' | 'events'> = {
  conditions: load('kill').conditions,
  length_ms: 30_000,
  produced: 5_000,
  rows: 6_234,
  distinct: 5_000,
  batches: [
    [9_000, 1_000, 0],
    [14_500, 5_234, 1_234],
  ],
};

const words = (r: Recording) => describe(r).replaceAll('\u00a0', ' ');

test('the words follow a kill', () => {
  const events = [{at_ms: 10_000, what: 'killed'}, {at_ms: 12_000, what: 'restarted'}];
  assert.equal(
    words({...MADE, scenario: 'kill', events}),
    'A new process started 2.0 s after the kill. Its first batch landed 4.5 s after the kill. ' +
      '5,000 records were produced. No record was lost, and 1,234 were written twice.',
  );
});

test('the words follow a stop, and a loss', () => {
  const events = [{at_ms: 10_000, what: 'asked to stop'}, {at_ms: 10_500, what: 'exited'}, {at_ms: 12_500, what: 'restarted'}];
  assert.equal(
    words({...MADE, scenario: 'stop', events, rows: 4_990, distinct: 4_990}),
    'The process exited 0.5 s after the request, and a new one started 2.0 s later. ' +
      'Its first batch landed 4.5 s after the request. ' +
      '5,000 records were produced. 10 records were lost, and none was written twice.',
  );
});

test('the words follow an outage', () => {
  const outage: Recording = {
    ...MADE,
    scenario: 'outage',
    rows: 5_000,
    events: [{at_ms: 10_000, what: 'destination down'}, {at_ms: 70_000, what: 'destination back'}],
    waiting: [[9_000, 20, false], [11_000, 15, false], [13_000, 900, true], [71_000, 4_321, false], [72_000, 21, false], [73_500, 20, false]],
  };
  assert.equal(
    words(outage),
    'The destination was down for 60.0 s. The source paused 3.0 s after it went down, and up to 4,321 records waited at the source. ' +
      'The backlog was gone 3.5 s after the destination came back. ' +
      '5,000 records were produced. No record was lost, and none was written twice.',
  );
  assert.throws(() => describe({...outage, waiting: outage.waiting!.slice(0, 5)}), /ends before the backlog clears/);
  assert.throws(() => describe({...outage, events: []}), /has no "destination down"/);
});
