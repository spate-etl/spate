import assert from 'node:assert/strict';
import {test} from 'node:test';

import {resultLine, select, type Row} from './filter.ts';

const ROWS: Row[] = [
  {name: 'Kafka', role: 'source', summary: 'Topics.', note: 'Hosted elsewhere.', status: 'ready'},
  {name: 'Kafka', role: 'sink', summary: 'Messages to a topic.', status: 'ready'},
  {name: 'Protobuf', role: 'format', summary: 'Decode.', status: 'planned'},
  {name: 'Kafka Streams', role: 'source', summary: 'A group.', status: 'open'},
  {name: 'S3', role: 'work queue', summary: 'Objects.', also: 'Amazon', status: 'open'},
];
const DEFAULT = {ready: true, planned: true, open: false};

test('every word must match, in the name, the text or the role, in any case', () => {
  assert.deepEqual(select(ROWS, 'KAFKA  sink', DEFAULT).on, [false, true, false, false, false]);
  assert.deepEqual(select(ROWS, 'hosted', DEFAULT).on, [true, false, false, false, false]);
  assert.deepEqual(select(ROWS, 'decode kafka', DEFAULT).on, [false, false, false, false, false]);
});

test('another name for the system or its role matches', () => {
  const all = {ready: true, planned: true, open: true};
  assert.deepEqual(select(ROWS, 'amazon s3', all).on, [false, false, false, false, true]);
  assert.deepEqual(select(ROWS, 'feed', all).on, [false, false, false, false, true]);
});

test('a match in a cleared status is hidden and counted there', () => {
  assert.deepEqual(select(ROWS, 'kafka', DEFAULT), {on: [true, true, false, false, false], hidden: {ready: 0, planned: 0, open: 1}});
  assert.deepEqual(select(ROWS, 'kafka', {ready: false, planned: false, open: true}), {
    on: [false, false, false, true, false],
    hidden: {ready: 2, planned: 0, open: 0},
  });
});

test('the result line names hidden matches during a search only', () => {
  const line = (query: string, shown = DEFAULT) => resultLine(select(ROWS, query, shown), query);
  assert.equal(line(' '), '3 connectors');
  assert.equal(line('kafka'), '2 connectors found. Hidden: 1 open to proposals');
  assert.equal(line('streams'), '0 connectors found. Hidden: 1 open to proposals');
  assert.equal(line('protobuf'), '1 connector found');
  assert.equal(line('zzz'), 'No match. The end of this page says what is not planned and how to propose a connector.');
  assert.equal(line('o', {ready: false, planned: false, open: true}), '2 connectors found. Hidden: 2 ready, 1 planned');
});
