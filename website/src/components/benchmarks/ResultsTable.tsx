import Link from '@docusaurus/Link';
import React from 'react';

import {armLabel, isRanked, laneRank, limitedBy, unrankedBecause, variantOf, wireFormat, type Entrant, type Row} from '../Results/data';
import {coreMinutes, gigabytes, nameOf, rate} from './claims';

const COLUMNS: {title: string; metric: string; format: (v: number) => string}[] = [
  {title: 'Rows a second per core', metric: 'rows_per_s_per_core', format: rate},
  {title: 'Rows a second', metric: 'rows_per_s', format: rate},
  {title: 'Cores in use', metric: 'cores_used', format: (v) => v.toFixed(1)},
  {title: 'Peak memory, GB', metric: 'peak_anon_bytes', format: gigabytes},
  {title: 'ClickHouse CPU, core-min per billion rows', metric: 'ch_cpu_us_per_row', format: (v) => coreMinutes(v).toFixed(1)},
  // Bytes a row is the same number as gigabytes for each billion rows.
  {title: 'GB sent per billion rows', metric: 'ch_network_receive_bytes_per_row', format: (v) => v.toFixed(1)},
];

/** Every setup in the test, ranked setups first. */
export default function ResultsTable({rows, entrants, basePath}: {rows: Row[]; entrants: Entrant[]; basePath: string}): React.JSX.Element {
  const byId = new Map(entrants.map((e) => [e.entrant.id, e]));
  return (
    <div className="bench-table" tabIndex={0} role="region" aria-label="All the results">
      <table>
        <thead>
          <tr>
            <th scope="col">System and setup</th>
            {COLUMNS.map((c) => (
              <th key={c.metric} scope="col">
                {c.title}
              </th>
            ))}
            <th scope="col">Slowed by ClickHouse</th>
          </tr>
        </thead>
        <tbody>
          {laneRank(rows, byId).order.map((r) => {
            const e = byId.get(r.entrant);
            const by = limitedBy(r);
            return (
              <tr key={r.key}>
                <th scope="row">
                  <Link to={`${basePath}systems/${r.entrant}`}>{nameOf(entrants, r.entrant)}</Link> <small>{r.version ?? r.commit}</small>
                  <span>
                    {armLabel(e, variantOf(e, r.variant_id), r.variant_id)}
                    {!isRanked(r) && `, not ranked: ${unrankedBecause(r)}`}
                  </span>
                  <span>Insert format: {wireFormat(r.wire_format)}</span>
                </th>
                {COLUMNS.map(({metric, format}) => (
                  <td key={metric}>{r.metrics[metric] ? format(r.metrics[metric].value) : 'Not measured'}</td>
                ))}
                <td>{by === null ? 'No' : by === 'ClickHouse' ? 'Yes' : `${by} slowed it`}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
