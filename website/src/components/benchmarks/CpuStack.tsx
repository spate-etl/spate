import React from 'react';

import type {Entrant, Row} from '../Results/data';
import {coreMinutes, nameOf} from './claims';
import {vendorLane} from './headline';

/** The CPU of each system with the CPU that ClickHouse spent on its inserts, for each billion rows. */
export default function CpuStack({lanes, entrants}: {lanes: Row[]; entrants: Entrant[]}): React.JSX.Element {
  const ours = vendorLane(lanes, entrants);
  const bars = lanes.flatMap((row) => {
    const [pipeline, database] = [row.metrics.cpu_us_per_row?.value, row.metrics.ch_cpu_us_per_row?.value];
    return pipeline && database ? [{row, pipeline: coreMinutes(pipeline), database: coreMinutes(database)}] : [];
  });
  const max = Math.max(...bars.map((b) => b.pipeline + b.database));
  const width = (v: number) => ({width: `${((v / max) * 100).toFixed(2)}%`});
  return (
    <ol className="home-bars bench-stack">
      {bars.map(({row, pipeline, database}) => (
        <li key={row.key} data-ours={row === ours ? '' : undefined}>
          <span className="home-bars__name">
            {nameOf(entrants, row.entrant)}
            <small>
              {pipeline.toFixed(1)} + {database.toFixed(1)}
            </small>
          </span>
          <span className="home-bars__track" aria-hidden="true">
            <span style={width(pipeline)} />
            <span className="bench-stack__database" style={width(database)} />
          </span>
          <span className="home-bars__value">{(pipeline + database).toFixed(1)}</span>
        </li>
      ))}
    </ol>
  );
}
