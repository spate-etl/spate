import assert from 'node:assert/strict';
import {test} from 'node:test';

import type {Connector} from '../../data/connectors.ts';
import {roleRows, speedClaim} from './rows.ts';

const entry = {role: 'source', summary: ''} as const;
const all: Connector[] = [
  {...entry, name: 'Shipped', crate: 'a', docs: '/a', since: '0.6.0'},
  {...entry, name: 'Next release', crate: 'b', docs: '/b', since: '0.7.0'},
  {...entry, name: 'Milestone', issue: 1},
  {...entry, name: 'Open to proposals'},
  {...entry, name: 'A sink', role: 'sink', issue: 2},
];

test('a role lists what the release ships as ready and what has a milestone as planned', () => {
  const [sources, sinks, queues, formats] = roleRows('0.6.0', all);
  assert.deepEqual([sources.title, sinks.title, queues.title, formats.title], ['Sources', 'Sinks', 'Work queues', 'Formats']);
  assert.deepEqual(sources.ready.map((c) => c.name), ['Shipped']);
  assert.deepEqual(sources.planned, ['Next release', 'Milestone']);
  assert.deepEqual([sinks.ready, sinks.planned], [[], ['A sink']]);
  assert.deepEqual(roleRows('0.7.0', all)[0].ready.map((c) => c.name), ['Shipped', 'Next release']);
});

test('the speed claim needs a million rows a second', () => {
  assert.equal(speedClaim(undefined), null);
  assert.equal(speedClaim(999_999), null);
  assert.equal(speedClaim(1_000_000), 'over a million rows a second per core');
});
