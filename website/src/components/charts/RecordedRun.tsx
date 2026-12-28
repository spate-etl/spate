/**
 * One recorded run over time: the records waiting at the source through an outage, or each batch at
 * the moment it reached the destination around a kill or a stop. The kill and the stop share a
 * scale and their label rows, so they compare side by side. The caption states every figure, read from the recording.
 */
import React, {useId} from 'react';

import {RECORDINGS} from '../../data/recovery';
import {describe, type Recording} from '../../data/recovery/recording';
import {S1, Text, atMostOneToOne, styles as frame} from '../diagrams/parts';
import {Hatches, SERIES, hatched} from './hatch';
import styles from './styles.module.css';
import {timeline, type Run, type Timeline} from './timeline';

/** The widths `GroupedBars` draws at. */
const WIDE = 560;
const NARROW = 360;
/** The series colour every mark takes. */
const COLOUR = 2;

const CHARTS: Record<Recording['scenario'], {name: string; axis: string}> = {
  outage: {name: 'Records waiting at the source through an outage', axis: 'records waiting at the source'},
  kill: {name: 'Batches written around a kill', axis: 'rows in each batch, when it landed'},
  stop: {name: 'Batches written around a stop', axis: 'rows in each batch, when it landed'},
};

function runOf(r: Recording): Run {
  const shared = {length: r.length_ms, events: r.events.map((e) => ({at: e.at_ms, what: e.what}))};
  if (r.waiting) {
    const line = r.waiting.map(([at, value]) => ({at, value}));
    return {...shared, max: Math.max(...line.map((p) => p.value)), labelRows: r.events.length, line};
  }
  const compared = [RECORDINGS.kill, RECORDINGS.stop];
  const drawn = compared.flatMap((o) => o.batches.filter(([at]) => at >= 0 && at <= o.length_ms));
  return {
    ...shared,
    max: Math.max(...drawn.map(([, rows]) => rows)),
    labelRows: Math.max(...compared.map((o) => o.events.length)),
    batches: r.batches.map(([at, rows, repeated]) => ({at, rows, repeated})),
  };
}

function Drawing({id, layout}: {id: string; layout: Timeline}): React.JSX.Element {
  const {line, bars, events, ticks, times, axisLabel, plot} = layout;
  const marks = [
    ...ticks.map(({at}) => `M${plot.x0 - S1} ${at} L${plot.x0} ${at}`),
    ...times.map(({at}) => `M${at} ${plot.y1} L${at} ${plot.y1 + S1}`),
  ].join(' ');
  const points = line.map((p) => `L${p.x.toFixed(1)} ${p.y.toFixed(1)}`).join(' ').replace('L', 'M');
  return (
    <>
      {bars.some((b) => b.again) && <Hatches id={id} series={[COLOUR]} />}
      {line.length > 0 && (
        <g className={SERIES[COLOUR]}>
          <path className={styles.area} d={`${points} L${line[line.length - 1].x.toFixed(1)} ${plot.y1} L${line[0].x.toFixed(1)} ${plot.y1} Z`} />
          <path className={styles.line} d={points} />
        </g>
      )}
      {bars.map(({whole, again}) => (
        <g key={whole.x} data-batch="">
          <rect className={`${SERIES[COLOUR]} ${styles.bar}`} x={whole.x} y={whole.y} width={whole.w} height={whole.h} />
          {again && <rect {...hatched(id, COLOUR)} data-again="" x={again.rect.x} y={again.rect.y} width={again.rect.w} height={again.rect.h} />}
        </g>
      ))}
      <path className={styles.axis} d={`M${plot.x0} ${plot.y0} L${plot.x0} ${plot.y1} L${plot.x1} ${plot.y1} ${marks}`} />
      {events.map(({x, y0, label}) => (
        <g key={label.text} data-event="">
          <path className={styles.event} d={`M${x} ${y0} L${x} ${plot.y1}`} />
          <Text x={label.x} y={label.y} lines={label.text} kind="label" anchor={label.anchor} />
        </g>
      ))}
      {bars.map(({again}) => again && <Text key={again.label.text} x={again.label.x} y={again.label.y} lines={again.label.text} kind="label" />)}
      {[...ticks, ...times].map(({label: l}) => (
        <Text key={l.text} x={l.x} y={l.y} lines={l.text} anchor={l.anchor} />
      ))}
      <Text x={axisLabel.x} y={axisLabel.y} lines={axisLabel.text} />
    </>
  );
}

export function RecordedRun({scenario}: {scenario: Recording['scenario']}): React.JSX.Element {
  const id = useId();
  const recording = RECORDINGS[scenario];
  const {name, axis} = CHARTS[scenario];
  const run = runOf(recording);
  const drawing = (width: number, frameClass: string, suffix: string) => {
    const layout = timeline(run, width, axis);
    const viewBox = `0 0 ${width} ${Math.ceil(layout.height)}`;
    return (
      <svg className={frameClass} viewBox={viewBox} style={atMostOneToOne(viewBox)} role="img" aria-label={name} aria-describedby={`${id}-caption`}>
        <Drawing id={`${id}${suffix}`} layout={layout} />
      </svg>
    );
  };
  return (
    <figure className={frame.figure}>
      {drawing(WIDE, frame.wide, 'w')}
      {drawing(NARROW, frame.narrow, 'n')}
      <figcaption id={`${id}-caption`} className={frame.caption}>
        {describe(recording)}
      </figcaption>
    </figure>
  );
}

/** One of the conditions the three recordings share. */
export function RunCondition({of}: {of: 'spate' | 'kafka' | 'clickhouse' | 'date' | 'machine' | 'rate'}): React.JSX.Element {
  const {conditions: c} = RECORDINGS.outage;
  if (of === 'machine') return <>{`${c.cpu} with ${c.cores} cores`}</>;
  if (of === 'rate') return <>{c.records_per_second.toLocaleString('en-US')}</>;
  return <>{c[of]}</>;
}
