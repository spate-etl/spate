// What this file is for.
//
// `armLabel` decides the text under a system's name, and it is the one label on
// the results table the descriptor does not state outright: the site derives it
// by taking the system's own name off the front of the variant label. Get that
// wrong and an arm renders under a name no descriptor contains, which a reader
// has no way to check against `entrants/`.
//
// The stripping matches on `entrant.name` and `display.short`, so a descriptor
// can move this label without touching the site. That also means a change to
// either field is a change to what the page says, which is what the first test
// pins for every arm the archive publishes.
//
// Run with `npm test`.

import assert from 'node:assert/strict';
import {test} from 'node:test';

// The `.ts` extension is required by `node --test`, which resolves this path
// itself rather than through the bundler.
import {armLabel, withFormat, type Entrant, type Variant} from './data.ts';

/** An entrant carrying only the two fields the stripping matches against. */
const system = (name: string, short?: string): Entrant =>
  ({entrant: {name}, display: {short}}) as Entrant;

const arm = (id: string, label?: string): Variant => ({id, label});

test('every published arm renders without repeating its system name', () => {
  // The name, the short name and the label of each descriptor.
  for (const [name, short, label, shown] of [
    ['Spate', 'Spate', 'Spate · Native, lz4', 'Native, lz4'],
    ['Spate', 'Spate', 'Spate · RowBinaryWithNamesAndTypes', 'RowBinaryWithNamesAndTypes'],
    ['Spate', 'Spate', 'Spate · Native, zstd level 3', 'Native, zstd level 3'],
    ['Spate', 'Spate', 'Spate · Native, zstd level 1', 'Native, zstd level 1'],
    ['Vector', 'Vector', 'Vector · JSONEachRow', 'JSONEachRow'],
    ['Apache Flink', 'Flink', 'Flink · RowBinaryWithNamesAndTypes', 'RowBinaryWithNamesAndTypes'],
    [
      'Kafka Connect + clickhouse-kafka-connect',
      'Kafka Connect',
      'Kafka Connect · RowBinary, transform in ClickHouse',
      'RowBinary, transform in ClickHouse',
    ],
    ['ClickHouse Kafka table engine', 'ClickHouse Kafka', 'ClickHouse Kafka · Native, server to server', 'Native, server to server'],
  ]) {
    assert.equal(armLabel(system(name, short), arm('id', label), 'id'), shown);
  }
});

test('a variant that states no label falls back to its id', () => {
  assert.equal(armLabel(system('Vector', 'Vector'), arm('arrow'), 'arrow'), 'arrow');
  assert.equal(armLabel(undefined, undefined, 'arrow'), 'arrow');
});

test('a label that is only the system name keeps it rather than rendering empty', () => {
  assert.equal(armLabel(system('Vector', 'Vector'), arm('arrow', 'Vector'), 'arrow'), 'Vector');
});

test('the separator goes with the prefix, whichever one the descriptor used', () => {
  for (const sep of ['·', ':', '—', '-']) {
    const label = `Vector ${sep} ArrowStream`;
    assert.equal(armLabel(system('Vector', 'Vector'), arm('arrow', label), 'arrow'), 'ArrowStream', label);
  }
  // Padding around the separator is not required.
  assert.equal(armLabel(system('Vector', 'Vector'), arm('arrow', 'Vector:ArrowStream'), 'arrow'), 'ArrowStream');
});

// The prefix has to end where a word ends, so a short that runs out mid-word
// does not strip. Every case above ends its prefix on whitespace or a
// separator, so the boundary is invisible to them.
//
// The boundary does not reach a prefix that ends on a real word ending and is
// followed by more of the system's own name. "ClickHouse Kafka" against
// "ClickHouse Kafka engine · Distributed forward" strips to "engine ·
// Distributed forward", and nothing syntactic separates that from
// a version number after the name, which strips on purpose. That one is answered in the
// descriptor, by a variant label the short is an exact prefix of.
test('a label that merely opens with the same letters as the short is left alone', () => {
  assert.equal(
    armLabel(system('Vector', 'Vector'), arm('batched', 'Vectorised batch · RowBinary'), 'batched'),
    'Vectorised batch · RowBinary',
  );
});

test('a setup names its insert format once, by the name that ClickHouse gives it', () => {
  const same = (label: string, id: string) => assert.equal(withFormat(label, id), label);
  same('Native, lz4', 'native');
  same('RowBinary, transform in ClickHouse', 'rowbinary');
  same('RowBinaryWithNamesAndTypes', 'rowbinary_nt');
  same('JSONEachRow', 'json_each_row');
  assert.equal(withFormat('RowBinary', 'rowbinary_nt'), 'RowBinary, RowBinaryWithNamesAndTypes');
  assert.equal(withFormat('RowBinaryWithNamesAndTypes', 'rowbinary'), 'RowBinaryWithNamesAndTypes, RowBinary');
  assert.equal(withFormat('Batched', 'arrow_stream'), 'Batched, arrow_stream');
  assert.equal(withFormat('Batched', null), 'Batched, insert format not declared');
});
