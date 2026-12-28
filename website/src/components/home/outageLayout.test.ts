import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';

import type {Recording} from '../../data/recovery/recording.ts';
import {heroChart, inWords, WIDE} from './outageLayout.ts';

const css = readFileSync(new URL('../../css/home.css', import.meta.url), 'utf8');
const recorded: Recording = JSON.parse(readFileSync(new URL('../../data/recovery/outage.json', import.meta.url), 'utf8'));

/** Ten quiet seconds, a minute's climb to 600,000 and a fall over three seconds, in 90 seconds. */
const made: Recording = {
  ...recorded,
  length_ms: 90_000,
  events: [{at_ms: 10_000, what: 'destination down'}, {at_ms: 70_000, what: 'destination back'}],
  waiting: Array.from({length: 91}, (_, s): [number, number, boolean] => {
    const n = s <= 10 ? 0 : s <= 70 ? (s - 10) * 10_000 : Math.max(0, 600_000 - (s - 70) * 200_000);
    return [s * 1000, n, s >= 14 && s <= 70];
  }),
};

test('the shape follows the recording', () => {
  const {points, ticks} = heroChart(made);
  assert.deepEqual(points[0], {x: 0, y: 0});
  assert.deepEqual(points[40], {x: 40 / 90, y: 0.5});
  assert.equal(Math.max(...points.map((p) => p.y)), 1);
  assert.deepEqual(ticks.map((t) => t.text), ['0 s', '20 s', '40 s', '60 s', '80 s']);
  assert.equal(ticks[3].x, 60 / 90);
});

test('the moments and their words follow the recording', () => {
  const {moments} = heroChart(made);
  assert.deepEqual(
    moments.map((m) => [m.at, m.title, m.note]),
    [
      [10_000, 'The destination goes down', 'Records wait at the source'],
      [14_000, 'The queue is full', 'The source pauses'],
      [70_000, 'The destination is back', 'Up to 600,000 records waited'],
      [73_000, 'Caught up', 'No records lost'],
    ],
  );
  const some = heroChart({...made, distinct: made.produced - 1}).moments;
  assert.equal(some[3].note, '', 'a lost record takes the claim away');
});

test('a label that would touch the shape or leave the page is refused', () => {
  assert.ok(heroChart(recorded), 'the committed recording fits');
  const late = {...made, length_ms: 74_000, waiting: made.waiting!.slice(0, 75)};
  assert.throws(() => heroChart(late), /no room for "Caught up"/);
  const low = {...made, waiting: made.waiting!.map(([t, n, p]): [number, number, boolean] => [t, t < 69_000 ? n / 20 : n, p])};
  assert.throws(() => heroChart(low), /no room for "The queue is full"/);
  const early: Recording = {
    ...made,
    events: [{at_ms: 5_000, what: 'destination down'}, {at_ms: 20_000, what: 'destination back'}],
    waiting: made.waiting!.map(([t]) => [t, t < 5_000 || t > 22_000 ? 0 : 600_000, t >= 6_000 && t <= 20_000]),
  };
  assert.throws(() => heroChart(early), /no room for "The destination is back"/);
});

test('a count reads in millions from one million up', () => {
  assert.equal(inWords(999_999), '999,999');
  assert.equal(inWords(1_000_000), '1.00 million');
  assert.equal(inWords(1_182_625), '1.18 million');
});

test('the stylesheet lays the headline over the chart from the width the layout is made for', () => {
  assert.equal(css.split(`@container hero (min-width: ${WIDE}rem)`).length, 2);
});
