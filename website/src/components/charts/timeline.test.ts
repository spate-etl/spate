import assert from 'node:assert/strict';
import {test} from 'node:test';

import {labelBox, type Label} from './layout.ts';
import {short, timeline, type Run, type Timeline} from './timeline.ts';

const AXIS = 'rows in each batch, when it landed';
const WIDTHS = [560, 360];

const KILL: Run = {
  length: 30_000,
  max: 200_000,
  labelRows: 3,
  events: [{at: 10_000, what: 'killed'}, {at: 12_000, what: 'restarted'}],
  batches: [
    {at: -500, rows: 150_000, repeated: 0},
    {at: 8_000, rows: 20_000, repeated: 0},
    {at: 9_000, rows: 20_000, repeated: 0},
    {at: 13_000, rows: 200_000, repeated: 100_000},
    {at: 14_000, rows: 20_000, repeated: 0},
    {at: 30_500, rows: 10_000, repeated: 0},
  ],
};

type Box = {x0: number; y0: number; x1: number; y1: number};
const overlaps = (a: Box, b: Box) => a.x0 < b.x1 && b.x0 < a.x1 && a.y0 < b.y1 && b.y0 < a.y1;

/** Faults a reader would see: a label outside the viewBox, or touching a label, a bar or an event's line. */
function faults(l: Timeline): string[] {
  const repeats = l.bars.flatMap((b) => (b.again ? [b.again.label] : []));
  const labels: Label[] = [l.axisLabel, ...repeats, ...[...l.events, ...l.ticks, ...l.times].map((m) => m.label)];
  const marks: Box[] = [
    ...l.bars.map(({whole: r}) => ({x0: r.x, y0: r.y, x1: r.x + r.w, y1: r.y + r.h})),
    ...l.events.map((e) => ({x0: e.x - 1, y0: e.y0, x1: e.x + 1, y1: l.plot.y1})),
  ];
  return labels.flatMap((a, i) => {
    const box = labelBox(a);
    const found = labels.slice(i + 1).filter((b) => overlaps(box, labelBox(b))).map((b) => `${a.text} touches ${b.text}`);
    if (box.x0 < 0 || box.y0 < 0 || box.x1 > l.width || box.y1 > l.height) found.push(`${a.text} leaves the viewBox`);
    if (marks.some((m) => overlaps(box, m))) found.push(`${a.text} touches a mark`);
    return found;
  });
}

for (const width of WIDTHS) {
  test(`bars at ${width} units are in proportion, and no label touches anything`, () => {
    const l = timeline(KILL, width, AXIS);
    assert.deepEqual(faults(l), []);
    // The batches before and after the recording are left out.
    assert.equal(l.bars.length, 4);
    const [small, , big] = l.bars;
    assert.ok(Math.abs(big.whole.h / small.whole.h - 10) < 1e-9);
    assert.equal(big.whole.h, l.plot.y1 - l.plot.y0, 'a batch at the top of the scale fills the plot');
    assert.equal(big.again!.rect.h, big.whole.h / 2);
    assert.equal(big.again!.rect.y, big.whole.y);
    assert.equal(big.again!.label.text, '100,000 written twice');
    assert.equal(small.again, undefined);
    assert.ok(l.bars.every((b, i) => i === 0 || b.whole.x >= l.bars[i - 1].whole.x + b.whole.w + 2), 'bars stand apart');
  });

  test(`an event's line stands at its time at ${width} units`, () => {
    const l = timeline(KILL, width, AXIS);
    const span = l.plot.x1 - l.plot.x0;
    assert.ok(Math.abs(l.events[0].x - (l.plot.x0 + span / 3)) < 1e-9);
    // A bar is centred on its time.
    const {x, w} = l.bars[2].whole;
    assert.ok(Math.abs(x + w / 2 - (l.plot.x0 + (span * 13) / 30)) < 1e-9);
    assert.deepEqual(l.times.map((t) => t.label.text), ['0 s', '10 s', '20 s', '30 s']);
    assert.equal(l.times[1].at, l.events[0].x);
  });

  test(`events a moment apart, and one near the end, keep their labels apart at ${width} units`, () => {
    const events = [{at: 10_000, what: 'asked to stop'}, {at: 10_060, what: 'exited'}, {at: 27_000, what: 'destination back'}];
    const l = timeline({...KILL, events, batches: []}, width, AXIS);
    assert.deepEqual(faults(l), []);
    assert.deepEqual(l.events.map((e) => e.label.anchor), ['start', 'start', 'end']);
  });

  test(`runs with the same label rows line up at ${width} units`, () => {
    const events = [...KILL.events, {at: 12_500, what: 'ready'}];
    const [two, three] = [timeline(KILL, width, AXIS), timeline({...KILL, events}, width, AXIS)];
    assert.deepEqual(two.plot, three.plot);
    assert.equal(two.height, three.height);
    assert.throws(() => timeline({...KILL, events, labelRows: 2}, width, AXIS), /3 events do not fit in 2 rows/);
  });

  test(`a line at ${width} units follows its values`, () => {
    const {batches: _, ...rest} = KILL as Extract<Run, {batches: unknown}>;
    const l = timeline({...rest, line: [{at: 0, value: 0}, {at: 15_000, value: 100_000}, {at: 30_000, value: 200_000}]}, width, AXIS);
    assert.deepEqual(faults(l), []);
    assert.deepEqual(l.bars, []);
    const {x0, x1, y0, y1} = l.plot;
    assert.deepEqual(l.line, [{x: x0, y: y1}, {x: (x0 + x1) / 2, y: (y0 + y1) / 2}, {x: x1, y: y0}]);
  });
}

test('a bar at the start stays right of the axis', () => {
  const l = timeline({...KILL, batches: [{at: 0, rows: 9, repeated: 0}, {at: 1_000, rows: 9, repeated: 0}]}, 560, AXIS);
  assert.equal(l.bars[0].whole.x, l.plot.x0);
  assert.ok(Math.abs(l.bars[0].whole.w - l.bars[1].whole.w / 2) < 1e-9);
});

test('a chart refuses labels it cannot set', () => {
  assert.throws(() => timeline(KILL, 200, AXIS), /too narrow for the axis label/);
  const events = [{at: 1_000, what: 'killed'}, {at: 12_000, what: 'x'.repeat(40)}];
  assert.throws(() => timeline({...KILL, events}, 360, AXIS), /too narrow for the event/);
  const batches = [{at: 13_000, rows: 200_000, repeated: 100_000}, {at: 14_000, rows: 200_000, repeated: 0}];
  assert.throws(() => timeline({...KILL, batches}, 560, AXIS), /too narrow for 100,000 written twice/);
  assert.throws(() => timeline({...KILL, batches: [{at: 28_000, rows: 200_000, repeated: 9}]}, 560, AXIS), /too narrow for 9 written twice/);
  const late = [{at: 16_000, what: 'killed'}];
  assert.throws(() => timeline({...KILL, events: late, batches: batches.slice(0, 1)}, 560, AXIS), /too narrow for 100,000 written twice/);
});

test('an axis value is short', () => {
  assert.deepEqual([0, 500, 1_000, 2_500, 200_000, 1_000_000, 1_500_000].map(short), ['0', '500', '1k', '2.5k', '200k', '1M', '1.5M']);
});
