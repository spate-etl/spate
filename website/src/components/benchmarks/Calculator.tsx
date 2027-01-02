import React, {useState} from 'react';

import Band from '../home/Band';
import {PRIMARY, type Entrant, type Row} from '../Results/data';
import {nameOf} from './claims';
import {vendorLane} from './headline';

/** Rates are in millions of rows a second. */
const DEFAULT = 10;
const TOP = 30;

/** The cores each system needs for a rate the reader picks, from the measured rate of one core. */
export default function Calculator({lanes, entrants, notes}: {lanes: Row[]; entrants: Entrant[]; notes: string[]}): React.JSX.Element | null {
  const ours = vendorLane(lanes, entrants);
  const reached = ours?.metrics.rows_per_s?.value;
  // A rate above the one that was measured would be a claim the test does not support.
  const top = Math.max(1, Math.min(TOP, Math.floor((reached ?? 0) / 1e6)));
  const [rate, setRate] = useState(Math.min(DEFAULT, top));
  if (!ours || !reached) return null;
  const spoken = `${rate} million rows a second`;
  return (
    <Band id="size" ground="flood" title="How many cores would your load need?" lead={<p>Choose a rate. Each square is one core.</p>}>
      <div className="bench-rate">
        <strong>{spoken}</strong>
        <input
          type="range"
          min={1}
          max={top}
          step={1}
          value={rate}
          aria-label="Rows a second, in millions"
          aria-valuetext={spoken}
          onChange={(e) => setRate(Number(e.target.value))}
        />
      </div>
      <ul className="bench-cores">
        {lanes.map((r) => {
          const cores = Math.ceil((rate * 1e6) / r.metrics[PRIMARY].value);
          return (
            <li key={r.key} data-ours={r === ours ? '' : undefined}>
              <span>{nameOf(entrants, r.entrant)}</span>
              <span className="bench-cores__cells" aria-hidden="true">
                {Array.from({length: cores}, (_, i) => (
                  <span key={i} />
                ))}
              </span>
              <strong>
                {cores} {cores === 1 ? 'core' : 'cores'}
              </strong>
            </li>
          );
        })}
      </ul>
      <p className="home-note">
        An estimate: your rate divided by the measured rate of one core, rounded up. It leaves out the cores that Kafka and ClickHouse
        need. {notes.join(' ')}
      </p>
    </Band>
  );
}
