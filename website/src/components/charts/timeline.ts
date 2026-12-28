/**
 * The geometry of a recorded run: a value over time, with the run's events marked on it, in viewBox
 * units on the figures' type and spacing scale.
 */
import {ASCENT, GAP, LINE_BOX, MID, S1, S2, textW} from '../diagrams/scale.ts';
import {labelBox, niceScale, type Label, type Rect} from './layout.ts';

/** A batch as one bar, `repeated` of its `rows` being records an earlier batch held. */
export type Batch = {at: number; rows: number; repeated: number};

export type Run = {
  /** The time axis runs from zero to here, in milliseconds. */
  length: number;
  /** The largest value the axis must reach. Charts meant to be compared share one. */
  max: number;
  /** The rows kept for event labels, at least one for each event. Charts meant to be compared share this too. */
  labelRows: number;
  events: {at: number; what: string}[];
} & ({line: {at: number; value: number}[]} | {batches: Batch[]});

export type Timeline = {
  width: number;
  height: number;
  /** The filled line, as points from left to right. Empty on a bar chart. */
  line: {x: number; y: number}[];
  /** `whole` is the batch, and `again` its repeated part, at the top. */
  bars: {whole: Rect; again?: {rect: Rect; label: Label}}[];
  /** An event's line runs from its own label's row down to the base. */
  events: {x: number; y0: number; label: Label}[];
  ticks: {at: number; label: Label}[];
  times: {at: number; label: Label}[];
  axisLabel: Label;
  plot: {x0: number; x1: number; y0: number; y1: number};
};

const M = S1;
const PLOT_H = 160;
/** Baseline to baseline of the event labels. */
const ROW = LINE_BOX + S1;
/** From the base to the time labels, clear of the value axis's zero. */
const TIMES = S1 + S2;
/** The share of the time between two batches that a bar covers. */
const BAR = 0.6;

function label(text: string, x: number, y: number, anchor: Label['anchor']): Label {
  return {x, y, text, anchor, w: textW(text)};
}

/** 1500000 as `1.5M` and 200000 as `200k`. */
export function short(n: number): string {
  if (n >= 1e6) return `${Number((n / 1e6).toFixed(2))}M`;
  return n >= 1e3 ? `${Number((n / 1e3).toFixed(2))}k` : String(n);
}

/** A bar's width: a share of the shortest time between two batches, and at least 2 units. */
function barWidth(batches: Batch[], perMs: number): number {
  const gaps = batches.slice(1).map((b, i) => b.at - batches[i].at);
  const usual = [...gaps].sort((a, b) => a - b)[Math.floor(gaps.length / 2)] ?? 0;
  return Math.max(2, usual * perMs * BAR);
}

/** Whether `a` comes within `S1` of `b`. */
function near(a: Label, b: Rect): boolean {
  const l = labelBox(a);
  return l.x0 - S1 < b.x + b.w && b.x < l.x1 + S1 && l.y0 - S1 < b.y + b.h && b.y < l.y1 + S1;
}

/**
 * Lays `run` out `width` units wide. Each event has a row of its own above the plot, the first at
 * the top, so events a moment apart keep their labels apart. A label stands right of its line, or
 * left of it where the right has no room.
 *
 * Throws when there are more events than label rows, or when a label does not fit or would touch a
 * bar or another event's line.
 */
export function timeline(run: Run, width: number, axisText: string): Timeline {
  const scale = niceScale(run.max, 3);
  const left = M + Math.max(...scale.ticks.map((t) => textW(short(t)))) + S2;
  // Room for half of the label under the end of the axis.
  const right = width - M - textW(`${Math.round(run.length / 1000)} s`) / 2;
  const top = M + LINE_BOX + GAP + run.labelRows * ROW + S1;
  const base = top + PLOT_H;
  const x = (ms: number) => left + (ms / run.length) * (right - left);
  const y = (v: number) => base - (v / scale.top) * PLOT_H;
  const refuse = (what: string): never => {
    throw new Error(`a ${width}-unit chart is too narrow for ${what}`);
  };

  if (run.events.length > run.labelRows) throw new Error(`${run.events.length} events do not fit in ${run.labelRows} rows`);
  const axisLabel = label(axisText, M, M + ASCENT, 'start');
  if (labelBox(axisLabel).x1 > width - M) refuse(`the axis label ${axisText}`);

  const events: Timeline['events'] = [];
  for (const [i, e] of run.events.entries()) {
    const at = x(e.at);
    const y0 = M + LINE_BOX + GAP + i * ROW;
    let l = label(e.what, at + S1, y0 + ASCENT, 'start');
    if (labelBox(l).x1 > width - M) l = label(e.what, at - S1, y0 + ASCENT, 'end');
    // Only an earlier event's line reaches this row.
    if (events.some((o) => labelBox(l).x0 < o.x + S1 && o.x < labelBox(l).x1) || labelBox(l).x0 < M) refuse(`the event ${e.what}`);
    events.push({x: at, y0, label: l});
  }

  const batches = 'batches' in run ? run.batches.filter((b) => b.at >= 0 && b.at <= run.length) : [];
  const w = barWidth(batches, (right - left) / run.length);
  const bars = batches.map((b): Timeline['bars'][number] => {
    // A batch at the very start keeps the part of its bar right of the axis.
    const from = Math.max(left, x(b.at) - w / 2);
    const whole = {x: from, y: y(b.rows), w: x(b.at) + w / 2 - from, h: base - y(b.rows)};
    if (b.repeated === 0) return {whole};
    const rect = {...whole, h: base - y(b.repeated)};
    const text = `${b.repeated.toLocaleString('en-US')} written twice`;
    return {whole, again: {rect, label: label(text, whole.x + whole.w + S2, rect.y + rect.h / 2 + MID, 'start')}};
  });
  for (const {again} of bars) {
    if (!again) continue;
    if (labelBox(again.label).x1 > width - M) refuse(again.label.text);
    if (bars.some((b) => near(again.label, b.whole)) || events.some((e) => near(again.label, {x: e.x, y: e.y0, w: 0, h: base - e.y0}))) {
      refuse(again.label.text);
    }
  }

  const step = niceScale(run.length / 1000, 4).ticks.filter((t) => t * 1000 <= run.length);
  const times = step.map((t) => ({at: x(t * 1000), label: label(`${t} s`, x(t * 1000), base + TIMES + ASCENT, 'middle' as const)}));
  times.forEach((t, i) => {
    if (labelBox(t.label).x1 > width - M || (i > 0 && labelBox(times[i - 1].label).x1 + S1 > labelBox(t.label).x0)) refuse('its times');
  });

  return {
    width,
    height: base + TIMES + LINE_BOX + M,
    line: 'line' in run ? run.line.map((p) => ({x: x(p.at), y: y(p.value)})) : [],
    bars,
    events,
    ticks: scale.ticks.map((t) => ({at: y(t), label: label(short(t), left - S2, y(t) + MID, 'end')})),
    times,
    axisLabel,
    plot: {x0: left, x1: right, y0: top, y1: base},
  };
}
