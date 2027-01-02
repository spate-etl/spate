import assert from 'node:assert/strict';
import {test} from 'node:test';

import {PRIMARY} from '../Results/data.ts';
import {headlineLanes, vendorLane} from './headline.ts';
import {entrant, metric, row} from './testRows.ts';

const entrants = [entrant('alpha', 'self'), entrant('beta')];
const at = (v: number) => ({[PRIMARY]: metric(v)});

test('a system is charted at its default setup, and a faster setup does not replace it', () => {
  const ours = row('alpha', at(100));
  const theirs = row('beta', at(50));
  const rows = [row('alpha', at(200), {variant_id: 'fast'}), ours, row('beta', at(90), {variant_id: 'fast'}), theirs];
  const lanes = headlineLanes(rows, entrants);
  assert.deepEqual(lanes, [ours, theirs]);
  assert.equal(vendorLane(lanes, entrants), ours);
});

test('a default setup that the infrastructure slowed keeps its lane', () => {
  const limited = row('beta', at(50), {status: 'infra_bound'});
  assert.deepEqual(headlineLanes([limited], entrants), [limited]);
});

test('a system has no lane without a ranked figure for its default setup', () => {
  for (const without of [
    row('beta', at(90), {variant_id: 'fast'}),
    row('beta', at(90), {approach: 'stripped'}),
    row('beta', {}),
    row('unknown', at(90)),
  ]) {
    assert.deepEqual(headlineLanes([without], entrants), []);
  }
});

test('the vendor is the entrant that declares it, whatever its name', () => {
  const lanes = [row('alpha', at(1)), row('beta', at(2))];
  assert.equal(vendorLane(lanes, [entrant('alpha'), entrant('beta', 'self')]), lanes[1]);
  assert.equal(vendorLane(lanes, [entrant('alpha'), entrant('beta')]), undefined);
});
