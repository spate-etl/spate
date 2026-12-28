import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import {test} from 'node:test';
import {fileURLToPath} from 'node:url';

import {CONNECTORS, linkOf, statusOf, TRACKER, type Connector, type Shipping} from './connectors.ts';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const FACADE = fs.readFileSync(path.resolve(HERE, '..', '..', '..', 'crates', 'spate', 'Cargo.toml'), 'utf8');

const shipping = CONNECTORS.filter((c): c is Shipping => 'since' in c);
const entry = {name: 'X', role: 'source', summary: ''} as const;
const from = (since: string): Connector => ({...entry, crate: 'spate-x', docs: '/x', since});

/** `spate-core` is no feature's crate: it is always there, and holds the in-process queue. */
test('the shipping entries are the crates the features of spate enable', () => {
  const features = FACADE.split(/^\[features\]$/m)[1].split(/^\[/m)[0];
  const enabled = new Set([...features.matchAll(/"dep:(spate-[a-z-]+)"/g)].map((m) => m[1]));
  assert.ok(enabled.has('spate-kafka'), 'the features section was not read');
  assert.deepEqual(new Set(shipping.map((c) => c.crate)), new Set([...enabled, 'spate-core']));
});

test('no two entries of one role share a name', () => {
  const keys = CONNECTORS.map((c) => `${c.role}: ${c.name}`);
  assert.deepEqual(keys, [...new Set(keys)]);
});

test('an entry is ready from the release that first holds it', () => {
  assert.equal(statusOf(from('0.6.0'), '0.6.0'), 'ready');
  assert.equal(statusOf(from('0.6.0'), '0.6.1'), 'ready');
  assert.equal(statusOf(from('0.6.1'), '0.6.0'), 'planned');
  assert.equal(statusOf(from('0.9.0'), '0.10.0'), 'ready');
  assert.equal(statusOf(from('0.10.0'), '0.9.0'), 'planned');
  assert.equal(statusOf(from('0.9.5'), '1.0.0'), 'ready');
});

test('an issue makes an entry planned, and an entry with neither is open', () => {
  assert.equal(statusOf({...entry, issue: 1}, '0.6.0'), 'planned');
  assert.equal(statusOf(entry, '0.6.0'), 'open');
});

test('an entry links its docs, before its release too, then its issue, then the tracker', () => {
  assert.deepEqual(linkOf(from('99.0.0')), {text: 'Docs', docs: '/x'});
  assert.deepEqual(linkOf({...entry, issue: 1}), {text: 'Follow', issue: 1});
  assert.deepEqual(linkOf(entry), {text: 'Discuss', issue: TRACKER});
});
