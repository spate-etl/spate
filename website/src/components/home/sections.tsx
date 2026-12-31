import Link from '@docusaurus/Link';
import {usePluginData} from '@docusaurus/useGlobalData';
import CodeBlock from '@theme/CodeBlock';
import MDXContent from '@theme/MDXContent';
import React from 'react';

import type {Role} from '../../data/connectors';
import Transform from '../../pages/_home/transform.mdx';
import {githubUrl} from '../../repoUrl';
import {useRelease, useReleased, useToolchain} from '../../toolchain';
import {specOf} from '../Results/columns';
import {laneRank, PRIMARY, type Entrant, type Env, type Row} from '../Results/data';
import {fmt} from '../Results/format';
import {headlineLanes, vendorLane} from '../benchmarks/headline';
import {RecordedRun} from '../charts/RecordedRun';
import Band from './Band';
import {roleRows} from './rows';

const DOCS = '/docs/user';

/** `2026-12-14` as `December 14, 2026`. */
const longDate = (day: string) =>
  new Date(`${day}T00:00:00Z`).toLocaleDateString('en-US', {timeZone: 'UTC', year: 'numeric', month: 'long', day: 'numeric'});

export function Delivery(): React.JSX.Element {
  return (
    <Band
      id="delivery"
      ground="flood"
      title="A record counts as done once it is written"
      lead={
        <p>
          After a crash, some records can arrive twice, so give the destination a way to drop duplicates.{' '}
          <Link to={`${DOCS}/concepts/delivery-guarantees`}>What at-least-once covers</Link>
        </p>
      }
    />
  );
}

function Ends({title, names}: {title: string; names: string[]}): React.JSX.Element {
  return (
    <div className="home-swap__end">
      <h3>{title}</h3>
      <ul>
        {names.map((n) => (
          <li key={n}>
            <code>{n}</code>
          </li>
        ))}
      </ul>
    </div>
  );
}

export function Swap(): React.JSX.Element {
  return (
    <Band
      id="transform"
      ground="dark"
      title="Change the ends and keep the transform"
      lead={
        <p>
          Your transform is ordinary Rust and names no connector. The engine names none either, so a connector you write plugs in the
          same way as ours.
        </p>
      }>
      <div className="home-swap">
        <Ends title="Pick a source" names={['KafkaSource', 'S3Source', 'impl Source']} />
        <div className="home-swap__code">
          <h3>Write the transform</h3>
          <MDXContent>
            <Transform />
          </MDXContent>
        </div>
        <Ends title="Pick a sink" names={['ClickHouseSink', 'KafkaSink', 'impl ShardWriter']} />
      </div>
      <p>
        The transform is from <Link href={`${githubUrl}/blob/main/crates/spate/examples/s3_backfill.rs`}>an S3 backfill</Link> that runs
        with nothing installed. <Link href={`${githubUrl}/tree/main/crates/spate/examples`}>Read complete pipelines</Link>
      </p>
    </Band>
  );
}

/** The trait a connector of each role implements, and the guide to writing one. */
const OWN: Record<Role, {name: string; guide: string}> = {
  source: {name: 'Source', guide: 'custom-source'},
  sink: {name: 'ShardWriter', guide: 'custom-sink'},
  'work queue': {name: 'Feed', guide: 'custom-feed'},
  format: {name: 'Deserializer', guide: 'custom-deserializer'},
};

const COLUMNS = ['Role', 'Ready now', 'Planned', 'Write your own with'];

// The stylesheet stacks both tables on a narrow page, which takes a table's role from its parts in
// some browsers, so each part states its own.
export function Connect(): React.JSX.Element {
  const rows = roleRows(useRelease());
  return (
    <Band
      id="connectors"
      title="Connect what you already run"
      lead={
        <p>
          Each connector crate is a Cargo feature, off by default. Planned ones have a release milestone but no date yet.{' '}
          <Link to="/connectors">See the full list or suggest one</Link>
        </p>
      }>
      <table className="home-table home-table--connect" role="table" aria-labelledby="connectors-title">
        <thead role="rowgroup">
          <tr role="row">
            {COLUMNS.map((c) => (
              <th key={c} scope="col" role="columnheader">
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody role="rowgroup">
          {rows.map(({role, title, ready, planned}) => (
            <tr key={role} role="row">
              <th scope="row" role="rowheader">
                {title}
              </th>
              <td role="cell" data-label={COLUMNS[1]}>
                <ul>
                  {ready.map((c) => (
                    <li key={c.name}>
                      <Link to={c.docs} aria-label={`${c.name}, ${role}`}>
                        {c.name}
                      </Link>
                    </li>
                  ))}
                </ul>
              </td>
              <td role="cell" data-label={COLUMNS[2]}>
                <ul className="home-list--run">
                  {planned.map((name) => (
                    <li key={name}>{name}</li>
                  ))}
                </ul>
              </td>
              <td role="cell" data-label={COLUMNS[3]}>
                <Link to={`${DOCS}/extending/${OWN[role].guide}`}>
                  <code>{OWN[role].name}</code>
                </Link>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </Band>
  );
}

const FAILURES: {when: string; then: string; link: string; to: string}[] = [
  {
    when: 'The destination slows down or stops',
    then: 'Queues fill to a fixed limit and the source pauses. Spate keeps polling, so a broker keeps the consumer in its group.',
    link: 'Backpressure',
    to: '/concepts/backpressure',
  },
  {
    when: 'A record fails to decode or transform',
    then: 'You choose per step: skip it and count it in a metric, or stop the pipeline.',
    link: 'Error policies',
    to: '/concepts/error-handling',
  },
  {
    when: 'The process is killed',
    then: 'The next one starts from the last saved position. Records written since then are sent again.',
    link: 'Delivery guarantees',
    to: '/concepts/delivery-guarantees',
  },
  {
    when: 'Work moves to another instance',
    then: 'Only confirmed records count as done, so the next instance picks up the rest.',
    link: 'Scaling out',
    to: '/deployment/scaling-out',
  },
  {
    when: 'The host asks it to stop',
    then: 'Reading stops, open batches are written and progress is saved, within a time limit you set. Work that is not finished by then is read again.',
    link: 'Graceful shutdown',
    to: '/guides/graceful-shutdown',
  },
];

export function Failures(): React.JSX.Element {
  return (
    <Band
      id="failures"
      ground="raised"
      title="What happens when something breaks"
      lead={<p>Two more recorded runs of the same pipeline. Each bar is one batch, at the moment it reached the destination.</p>}>
      <div className="home-runs">
        <div>
          <h3>The process is killed</h3>
          <RecordedRun scenario="kill" />
        </div>
        <div>
          <h3>The host asks it to stop</h3>
          <RecordedRun scenario="stop" />
        </div>
      </div>
      <table className="home-table home-table--failures" role="table" aria-labelledby="failures-title">
        <thead role="rowgroup">
          <tr role="row">
            {['When this happens', 'Spate does this', 'Details'].map((c) => (
              <th key={c} scope="col" role="columnheader">
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody role="rowgroup">
          {FAILURES.map(({when, then, link, to}) => (
            <tr key={when} role="row">
              <th scope="row" role="rowheader">
                {when}
              </th>
              <td role="cell">{then}</td>
              <td role="cell">
                <Link to={`${DOCS}${to}`}>{link}</Link>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </Band>
  );
}

type Field = {rows: Row[]; entrants: Entrant[]; environments: Env[]; basePath: string};

/** The headline configuration of each system in the benchmark's largest group. Without one of Spate's there is no section. */
export function Speed({rows, entrants, environments, basePath}: Field): React.JSX.Element | null {
  const lanes = headlineLanes(rows, entrants);
  const ours = vendorLane(lanes, entrants);
  if (!ours) return null;
  const byId = new Map(entrants.map((e) => [e.entrant.id, e]));
  const {order} = laneRank(lanes, byId);
  const of = (r: Row) => r.metrics[PRIMARY];
  const max = Math.max(...order.map((r) => of(r).value));
  const env = environments.find((e) => e.id === ours.env_id);
  const days = order.map((r) => new Date(r.ts_ms).toISOString().slice(0, 10)).sort();
  const measured = [...new Set([days[0], days[days.length - 1]])].map(longDate).join(' to ');
  return (
    <Band
      id="speed"
      title={`Each core moves ${fmt(of(ours).value, of(ours).unit)} rows a second`}
      lead={
        <>
          <p>Built for a production workload at tens of millions of events a second.</p>
          <p>The benchmark reads Avro from Kafka, transforms it and writes to ClickHouse. Spate’s author ran every system.</p>
        </>
      }>
      <ol className="home-bars">
        {order.map((r) => {
          const e = byId.get(r.entrant);
          return (
            <li key={r.key} data-ours={r === ours ? '' : undefined}>
              <span className="home-bars__name">
                {e?.display?.short ?? e?.entrant.name ?? r.entrant} <small>{r.version ?? r.commit}</small>
              </span>
              <span className="home-bars__track" aria-hidden="true">
                <span style={{width: `${((of(r).value / max) * 100).toFixed(2)}%`}} />
              </span>
              <span className="home-bars__value">{fmt(of(r).value, of(r).unit)}</span>
            </li>
          );
        })}
      </ol>
      <p className="home-note">
        {specOf(PRIMARY).label}, {of(ours).higher_is_better ? 'higher' : 'lower'} is better. {env?.host?.cores}-core {env?.host?.cpu}{' '}
        host, {measured}. Each system uses its best allowed setup. <Link to={basePath}>See the rules and all results</Link>
      </p>
    </Band>
  );
}

export function Before(): React.JSX.Element {
  return (
    <Band id="before" small title="Check these before you start">
      <ul className="home-checks">
        <li>
          <h3>You run it</h3>
          <p>Spate is a library. You build a Rust binary and deploy it yourself.</p>
        </li>
        <li>
          <h3>Duplicates</h3>
          <p>Delivery is at-least-once. No setting makes it exactly-once.</p>
        </li>
        <li>
          <h3>Releases</h3>
          <p>Spate is 0.x. A minor release can contain breaking changes.</p>
        </li>
        <li>
          <h3>Another tool may fit better</h3>
          <p>
            If your volume is low, or you prefer SQL or configuration, another tool is probably a better choice. The same is
            true if you need time windows or state for each key.
          </p>
        </li>
      </ul>
    </Band>
  );
}

export function Posts(): React.JSX.Element {
  const {posts} = usePluginData('recent-posts') as {posts: {title: string; permalink: string; date: string}[]};
  return (
    <Band
      id="posts"
      ground="raised"
      title="How it was built and measured"
      lead={
        <p>
          <Link to="/blog">Read the blog</Link>
        </p>
      }>
      <ul className="home-posts">
        {posts.map(({title, permalink, date}) => (
          <li key={permalink}>
            <Link to={permalink}>{title}</Link>
            <time dateTime={date}>{longDate(date)}</time>
          </li>
        ))}
      </ul>
    </Band>
  );
}

const FIRST_RUN = `git clone ${githubUrl}
cd spate
cargo run -p spate --example memory_pipeline`;

export function FirstRun(): React.JSX.Element {
  const {msrv} = useToolchain();
  const release = useRelease();
  const released = useReleased();
  return (
    <section id="first-run" className="home-band home-band--dark" data-theme="dark" aria-labelledby="first-run-title">
      <div className="home-frame home-first">
        <div>
          <h2 id="first-run-title" className="home-h2">
            Run it on your laptop
          </h2>
          <p>The first example runs in memory. You need Rust {msrv} and no broker.</p>
          <p>
            Latest release: <Link href={`${githubUrl}/blob/main/CHANGELOG.md`}>{release}</Link>, {longDate(released)}. Apache-2.0.
          </p>
        </div>
        <div className="home-first__code">
          <CodeBlock language="sh">{FIRST_RUN}</CodeBlock>
          <p>
            <Link to={`${DOCS}/getting-started/quickstart`}>Follow the quickstart</Link>
          </p>
        </div>
      </div>
    </section>
  );
}
