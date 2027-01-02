import clsx from 'clsx';
import React from 'react';

import type {Entrant, Row} from '../Results/data';
import {nameOf} from './claims';
import {vendorLane} from './headline';

type Props = {
  lanes: Row[];
  entrants: Entrant[];
  /** The figure a bar draws. A system without one has no bar. */
  of: (r: Row) => number | undefined;
  format: (v: number) => string;
  /** Show the version that was measured beside each name. */
  versions?: boolean;
  /** For two lists side by side. */
  compact?: boolean;
};

/** One bar for each system, from zero, with its figure as text. */
export default function Bars({lanes, entrants, of, format, versions, compact}: Props): React.JSX.Element {
  const ours = vendorLane(lanes, entrants);
  const bars = lanes.flatMap((row) => {
    const value = of(row);
    return value === undefined ? [] : [{row, value}];
  });
  const max = Math.max(...bars.map((b) => b.value));
  return (
    <ol className={clsx('home-bars', compact && 'home-bars--compact')}>
      {bars.map(({row, value}) => (
        <li key={row.key} data-ours={row === ours ? '' : undefined}>
          <span className="home-bars__name">
            {nameOf(entrants, row.entrant)}
            {versions && <small> {row.version ?? row.commit}</small>}
          </span>
          <span className="home-bars__track" aria-hidden="true">
            <span style={{width: `${((value / max) * 100).toFixed(2)}%`}} />
          </span>
          <span className="home-bars__value">{format(value)}</span>
        </li>
      ))}
    </ol>
  );
}
