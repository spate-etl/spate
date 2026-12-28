import Link from '@docusaurus/Link';
import React, {useRef, useState} from 'react';

import {CONNECTORS, linkOf, statusOf, TRACKER, type Role, type Status} from '../../data/connectors';
import {githubUrl} from '../../repoUrl';
import {useRelease} from '../../toolchain';
import {LABEL, resultLine, select, STATUSES, type Row} from './filter';

const GROUPS: {role: Role; id: string; title: string; lead: string}[] = [
  {role: 'source', id: 'sources', title: 'Sources', lead: 'Where records come from.'},
  {role: 'sink', id: 'sinks', title: 'Sinks', lead: 'Where records are written.'},
  {role: 'work queue', id: 'work-queues', title: 'Work queues', lead: 'Hand files to workers, for the S3 source. The docs call them feeds.'},
  {role: 'format', id: 'formats', title: 'Formats', lead: 'How records are decoded and encoded.'},
];

const issueUrl = (n: number) => `${githubUrl}/issues/${n}`;

function Entry({row, on}: {row: Row; on: boolean}): React.JSX.Element {
  const link = linkOf(row);
  const props = {children: link.text, 'aria-label': `${link.text}: ${row.name}, ${row.role}`};
  return (
    <li data-off={on ? undefined : ''}>
      <h3>{row.name}</h3>
      <p className="connectors__summary">
        {row.summary}
        {row.note && ` ${row.note}`}
      </p>
      <span className="connectors__status" data-status={row.status}>
        {LABEL[row.status]}
      </span>
      {'docs' in link ? <Link to={link.docs} {...props} /> : <Link href={issueUrl(link.issue)} {...props} />}
    </li>
  );
}

/**
 * Every connector, grouped by role, with a search and a filter per status.
 *
 * The built page holds every entry, and marks the ones the filter hides with
 * `data-off`. The stylesheet acts on the mark only where scripts run, so a
 * reader without them gets the whole list.
 */
export default function Connectors(): React.JSX.Element {
  const release = useRelease();
  const rows: Row[] = CONNECTORS.map((c) => ({...c, status: statusOf(c, release)}));
  const [query, setQuery] = useState('');
  const [shown, setShown] = useState<Record<Status, boolean>>({ready: true, planned: true, open: false});
  const result = useRef<HTMLParagraphElement>(null);
  const selection = select(rows, query, shown);
  const {on, hidden} = selection;
  const more = query.trim() ? STATUSES.filter((s) => hidden[s]) : [];

  const showMore = () => {
    setShown({...shown, ...Object.fromEntries(more.map((s) => [s, true]))});
    // The button goes away with the matches it brings in, and would take the focus with it.
    result.current?.focus();
  };

  return (
    <div className="connectors">
      <div className="connectors__head">
        <div className="connectors__frame">
          <h1>Connectors</h1>
          <p>Find the systems you run. If one is missing, you can propose it or write it yourself.</p>
          <div className="connectors__control">
            <label htmlFor="connector-search">Search connectors</label>
            <input
              id="connector-search"
              type="search"
              autoComplete="off"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
            />
          </div>
        </div>
      </div>
      <div className="connectors__frame connectors__body">
        <fieldset className="connectors__filter connectors__control">
          <legend>Show</legend>
          {STATUSES.map((s) => (
            <label key={s}>
              <input type="checkbox" checked={shown[s]} onChange={(e) => setShown({...shown, [s]: e.target.checked})} />
              {LABEL[s]} ({rows.filter((r) => r.status === s).length})
            </label>
          ))}
        </fieldset>
        <p className="connectors__key">
          Ready ships in the current release. Planned has a release milestone but no date. Open to proposals means it
          could be built and has no issue yet.
        </p>
        <div className="connectors__result connectors__control">
          <p role="status" ref={result} tabIndex={-1}>
            {resultLine(selection, query)}
          </p>
          {more.length > 0 && (
            <button type="button" onClick={showMore}>
              Show {more.reduce((n, s) => n + hidden[s], 0)} more
            </button>
          )}
        </div>
        {GROUPS.map(({role, id, title, lead}) => (
          <section key={id} aria-labelledby={id} data-off={rows.some((r, i) => r.role === role && on[i]) ? undefined : ''}>
            <div className="connectors__title">
              <h2 id={id}>{title}</h2>
              <p>{lead}</p>
            </div>
            <ul>{rows.map((row, i) => row.role === role && <Entry key={row.name} row={row} on={on[i]} />)}</ul>
          </section>
        ))}
        <div className="connectors__next">
          <div>
            <h2>Yours isn’t here?</h2>
            <p>A source or a sink is a small Rust trait. The guide has a complete one of each to start from.</p>
            <p>
              <Link to="/docs/user/extending/">Write a connector</Link>
            </p>
            <p>
              <Link href={`${githubUrl}/issues/new?template=4-feature.yml`}>Propose a connector</Link>
            </p>
          </div>
          <div>
            <h2>Not planned</h2>
            <ul>
              <li>Logs, metrics and packet capture on each host</li>
              <li>SaaS APIs, workflow engines, email and chat</li>
              <li>Vector and graph databases</li>
              <li>Change capture from Oracle, SQL Server and Db2</li>
              <li>Generic JDBC or ODBC</li>
              <li>OPC-UA, Modbus and CoAP</li>
              <li>FTP and SFTP</li>
            </ul>
            <p>
              <Link href={issueUrl(TRACKER)}>Read why each is not planned</Link>
            </p>
          </div>
        </div>
      </div>
    </div>
  );
}
