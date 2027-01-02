import assert from 'node:assert/strict';
import {test} from 'node:test';

import type {Attempt, Env, Row} from '../Results/data.ts';
import {displayedGroup} from './select.ts';
import {entrant, row} from './testRows.ts';

const entrants = [entrant('alpha', 'self'), entrant('beta'), entrant('gamma', 'other', {status: 'historical'})];
const hosts: Env[] = [{id: 'host', class: 'authoritative'}, {id: 'laptop', class: 'indicative'}];
const ran = (id: string, group: string, ts_ms: number, over: Partial<Row> = {}) => row(id, {}, {group, ts_ms, ...over});
const failed = (id: string, group: string, ts_ms: number) => ({...ran(id, group, ts_ms), status: 'failed'}) as unknown as Attempt;

/** The group shown, which must not turn on the order the results arrive in. */
function shown(rows: Row[], attempts: Attempt[] = []): string | null {
  const group = displayedGroup(rows, attempts, entrants, hosts);
  assert.equal(displayedGroup([...rows].reverse(), attempts, entrants, hosts), group);
  return group;
}

const old = [ran('alpha', 'old', 1), ran('beta', 'old', 2)];

test('a newer run of some systems does not replace an older run of all of them', () => {
  assert.equal(shown([...old, ran('alpha', 'new', 9)]), 'old');
});

test('the newest run wins among those that tried every active system', () => {
  // The historical system has no result in either, so it cannot be what makes a run complete.
  assert.equal(shown([...old, ran('alpha', 'new', 8), ran('beta', 'new', 9)]), 'new');
});

test('a result of a system that is not active does not make a run more complete', () => {
  assert.equal(shown([...old, ran('gamma', 'old', 3), ran('alpha', 'new', 8), ran('beta', 'new', 9)]), 'new');
});

test('a default setup that failed counts as tried, so the failure is shown', () => {
  assert.equal(shown([...old, ran('alpha', 'new', 8)], [failed('beta', 'new', 9)]), 'new');
});

test('other setups do not make a run complete', () => {
  const extra = [ran('alpha', 'new', 8), ran('alpha', 'new', 9, {variant_id: 'fast'}), ran('beta', 'new', 9, {variant_id: 'fast'})];
  assert.equal(shown([...old, ...extra]), 'old');
});

test('without a complete run, the one that tried most systems wins, then the newest', () => {
  assert.equal(shown([ran('alpha', 'a', 1), ran('beta', 'b', 2)]), 'b');
});

test('a run on a shared machine, or at a fixed rate, does not replace one on dedicated hardware', () => {
  const laptop = ['alpha', 'beta'].map((id) => ran(id, 'laptop', 9, {env_id: 'laptop'}));
  const sustained = ['alpha', 'beta'].map((id) => ran(id, 'host|mode-sustained', 9));
  assert.equal(shown([...old, ...laptop, ...sustained]), 'old');
  assert.equal(shown(laptop), 'laptop');
  assert.equal(shown(sustained), null);
});

test('no results show no group', () => {
  assert.equal(displayedGroup([], [], entrants, hosts), null);
});
