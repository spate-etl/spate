/**
 * Where the parts of the homepage's outage chart sit, for the width at which the headline lies over
 * it. Positions across and up are shares of the chart, so the drawing stretches with the page.
 */
import {lost, outageOf, type Recording} from '../../data/recovery/recording.ts';

/** The narrowest chart the headline lies over, and its height, in rem. `home.css` holds the same width in its container query. */
export const WIDE = 80;
export const HEIGHT = 29.75;
/** Clear space above the chart's highest point. */
const HEADROOM = 8;
/** The page's gutter at its widest. */
const GUTTER = 4;
const GAP = 0.75;
/** A label's two lines, and a character of its 1.1875rem bold type. */
const LABEL_H = 3.25;
const CHAR = 0.65;

export type Moment = {
  /** Milliseconds into the recording. */
  at: number;
  title: string;
  note: string;
  /** Which part of the label `x` places, or `gutter` for one at the page's edge. */
  anchor: 'gutter' | 'start' | 'middle' | 'end';
  x: number;
  y: number;
  /** Whether the label lies inside the shape. */
  inside: boolean;
};

export type HeroChart = {
  /** The outline from left to right, each point a share of the width and of the height. */
  points: {x: number; y: number}[];
  moments: Moment[];
  /** Whole seconds along the axis. */
  ticks: {x: number; text: string}[];
};

/** 1182625 as `1.18 million`, and a smaller number in full. */
export function inWords(n: number): string {
  return n >= 1e6 ? `${(n / 1e6).toFixed(2)} million` : n.toLocaleString('en-US');
}

/** Lays an outage out. Throws when a label would leave the page or touch the shape. */
export function heroChart(r: Recording): HeroChart {
  const {down, paused, back, clear, most} = outageOf(r);
  const points = (r.waiting ?? []).map(([at, n]) => ({x: at / r.length_ms, y: n / most}));
  const across = (rem: number) => rem / WIDE;
  const up = (rem: number) => rem / HEIGHT;

  /** The shape's heights between two places, those at the ends included. */
  const heights = (x0: number, x1: number): number[] => {
    const at = (x: number) => {
      const i = points.findIndex((p) => p.x >= x);
      if (i <= 0) return points[i < 0 ? points.length - 1 : 0].y;
      const [a, b] = [points[i - 1], points[i]];
      return a.y + ((b.y - a.y) * (x - a.x)) / (b.x - a.x);
    };
    return [at(x0), ...points.filter((p) => p.x > x0 && p.x < x1).map((p) => p.y), at(x1)];
  };
  const width = (title: string, note: string) => across(Math.max(title.length, note.length) * CHAR);
  const refuse = (what: string): never => {
    throw new Error(`the outage chart has no room for "${what}"`);
  };
  /** A label standing on the shape. */
  const above = (title: string, x0: number, x1: number): number => {
    const y = Math.max(...heights(x0, x1)) + up(GAP);
    if (x0 < 0 || x1 > 1 || y + up(LABEL_H) > 1 + up(HEADROOM)) refuse(title);
    return y;
  };

  const goesDown = {title: 'The destination goes down', note: 'Records wait at the source'};
  const downFrom = across(GUTTER);
  const downY = above(goesDown.title, downFrom, downFrom + width(goesDown.title, goesDown.note));

  const pauses = {title: 'The queues are full', note: 'The source pauses'};
  const middle = (paused + 0.6 * (back - paused)) / r.length_ms;
  const half = width(pauses.title, pauses.note) / 2;
  if (Math.min(...heights(middle - half, middle + half)) < up(GAP + LABEL_H + GAP)) refuse(pauses.title);

  const isBack = {title: 'The destination is back', note: `Up to ${inWords(most)} records waited`};
  const backTo = back / r.length_ms - across(GAP);
  const backY = above(isBack.title, backTo - width(isBack.title, isBack.note), backTo);

  const caughtUp = {title: 'Caught up', note: lost(r) === 0 ? 'No records lost' : ''};
  // Right of the fall, at the height where the shape has gone for good.
  const level = 0.3;
  const top = points.reduce((a, b) => (b.y > a.y ? b : a));
  const last = points.filter((p) => p.x >= top.x && p.y > level - up(GAP)).pop() ?? top;
  const clearFrom = last.x + across(GAP);
  if (clearFrom + width(caughtUp.title, caughtUp.note) > 1) refuse(caughtUp.title);

  const seconds = r.length_ms / 1000;
  return {
    points,
    moments: [
      {at: down, ...goesDown, anchor: 'gutter', x: downFrom, y: downY, inside: false},
      {at: paused, ...pauses, anchor: 'middle', x: middle, y: up(GAP), inside: true},
      {at: back, ...isBack, anchor: 'end', x: backTo, y: backY, inside: false},
      {at: clear, ...caughtUp, anchor: 'start', x: clearFrom, y: level, inside: false},
    ],
    ticks: Array.from({length: Math.floor(seconds / 20) + 1}, (_, i) => ({x: (i * 20) / seconds, text: `${i * 20} s`})),
  };
}
