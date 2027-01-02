import Link from '@docusaurus/Link';
import CodeBlock from '@theme/CodeBlock';
import React from 'react';

import {PRIMARY, type Entrant, type Env, type Row} from '../components/Results/data';
import SiteLayout from '../components/SiteLayout';
import Bars from '../components/benchmarks/Bars';
import Calculator from '../components/benchmarks/Calculator';
import {capital, explanation, inWords, pageClaims, rate, run} from '../components/benchmarks/claims';
import CpuStack from '../components/benchmarks/CpuStack';
import {useField, type Field} from '../components/benchmarks/field';
import {headlineLanes, vendorLane} from '../components/benchmarks/headline';
import Hero from '../components/benchmarks/Hero';
import ResultsTable from '../components/benchmarks/ResultsTable';
import Band from '../components/home/Band';

const DESCRIPTION =
  'A reproducible comparison of streaming ETL systems on one pipeline, Kafka to Avro to ClickHouse, each on the same hardware under the same delivery guarantee.';

/** `96g` as `96 GiB`. */
const gibibytes = (limit: string | undefined) => limit?.replace(/g$/i, ' GiB');

function PerCore({lanes, entrants, ours, title, speed, memory, notes}: {
  lanes: Row[];
  entrants: Entrant[];
  ours: Row;
  title: string;
  speed: string | null;
  memory: string | null;
  notes: string[];
}): React.JSX.Element {
  const envelope = entrants.find((e) => e.entrant.id === ours.entrant)?.envelope;
  const why = (about: string) => lanes.flatMap((r) => explanation(r, about) ?? []);
  const left = why(PRIMARY);
  return (
    <Band
      id="per-core"
      title={title}
      lead={<p>This is the main result of the test: rows written a second, divided by the cores in use. Higher is better.</p>}>
      <Bars lanes={lanes} entrants={entrants} of={(r) => r.metrics[PRIMARY].value} format={rate} versions />
      <p className="home-note">{[...left, ...(left.length ? ['The next section counts it.'] : []), ...notes].join(' ')}</p>
      <div className="bench-panels">
        {speed && (
          <div>
            <h3>{speed}</h3>
            <p>Rows written a second. Higher is better.</p>
            <Bars lanes={lanes} entrants={entrants} of={(r) => r.metrics.rows_per_s?.value} format={rate} compact />
            <p>This is the whole system at full speed, inside the same {envelope?.cpus}-core limit.</p>
          </div>
        )}
        {memory && (
          <div>
            <h3>{memory}</h3>
            <p>Peak memory, in GB. Lower is better.</p>
            <Bars
              lanes={lanes}
              entrants={entrants}
              of={(r) => r.metrics.peak_anon_bytes?.value}
              format={(v) => (v / 1e9).toFixed(1)}
              compact
            />
            <p>
              Each system could use {gibibytes(envelope?.memory)}. This is what it used, and it might run with less.{' '}
              {why('peak_anon_bytes').join(' ')}
            </p>
          </div>
        )}
      </div>
    </Band>
  );
}

function Fact({title, children}: {title: string; children: React.ReactNode}): React.JSX.Element {
  return (
    <li>
      <h3>{title}</h3>
      <p>{children}</p>
    </li>
  );
}

function Rules({lanes, entrants, env, eventsPerMessage, basePath, repoUrl}: Omit<Field, 'rows' | 'attempts' | 'environments'> & {
  lanes: Row[];
  env: Env | undefined;
}): React.JSX.Element {
  const tested = entrants.filter((e) => lanes.some((r) => r.entrant === e.entrant.id));
  const envelope = tested[0]?.envelope;
  const broker = env?.infra?.broker;
  const wrote = lanes.map(run).find((x) => x !== undefined);
  const messages = lanes[0]?.messages;
  const save = Math.max(...tested.map((e) => e.guarantees?.interval_ms ?? 0)) / 1000;
  const runs = Math.min(...lanes.map((r) => r.reps_counted));
  const duplicates = lanes.some((r) => r.metrics.duplicate_rows?.value);
  const reviewed = tested
    .filter((e) => e.entrant.vendor !== 'self' && e.maintainer?.reviewed_upstream)
    .map((e) => e.display?.short ?? e.entrant.name);
  return (
    <Band
      id="rules"
      ground="dark"
      title="Every system got the same test"
      lead={
        <>
          <p>
            Each one had {envelope?.cpus} cores and {gibibytes(envelope?.memory)} to move the data. Kafka’s protocol was served by{' '}
            {capital(broker?.kind ?? 'the broker')} on {broker?.cpus} cores, and ClickHouse had {env?.infra?.clickhouse?.cpus}.
          </p>
          <p>
            <Link to={`${basePath}contract/rules`}>Read the full rules</Link>
          </p>
        </>
      }>
      <ul className="bench-facts bench-facts--three">
        {wrote && messages && eventsPerMessage && (
          <Fact title="The same work">
            Read {messages / 1e6} million Avro messages, split each one into {eventsPerMessage} events, filter them, and write{' '}
            {(wrote.rows / 1e9).toFixed(2)} billion rows.
          </Fact>
        )}
        {tested.every((e) => e.guarantees?.delivery === 'at-least-once') && (
          <Fact title="The same guarantee">
            Every system delivers at least once and saves its progress at least every {inWords(save)} seconds.
          </Fact>
        )}
        <Fact title="Measured from outside">
          ClickHouse counts the rows. A separate container reads CPU and memory. No system reports its own result.
        </Fact>
        <Fact title="Checked for lost rows">
          A run counts only if no row is lost and the checksum matches. A check on a sample{' '}
          {duplicates ? 'found some duplicates, which at-least-once delivery allows.' : 'found no duplicates.'}
        </Fact>
        <Fact title={`${capital(inWords(runs))} runs each`}>
          The systems take turns, and each figure is the median of a system’s runs.
        </Fact>
        <Fact title="Run by Spate’s author">
          Every setup is public.{' '}
          {reviewed.length ? `Reviewed by the projects themselves: ${reviewed.join(', ')}.` : 'No other project has reviewed its setup yet.'}{' '}
          <Link to={`${repoUrl}/blob/main/CONTRIBUTING.md`}>Suggest a better one</Link>
        </Fact>
      </ul>
    </Band>
  );
}

function Limits(): React.JSX.Element {
  return (
    <Band id="limits" title="What the test leaves out">
      <ul className="bench-facts">
        <Fact title="One workload">Spate’s author chose it. Your data and your transform will give other numbers.</Fact>
        <Fact title="The smallest memory">
          Each system had a high memory limit. The test does not show how little memory it can run with.
        </Fact>
        <Fact title="Windows and state">
          The transform handles one record at a time. Spate has no time windows or built-in state for each key.
        </Fact>
        <Fact title="More than one machine">
          Each system ran on a single machine, so the test does not show how it scales out.
        </Fact>
      </ul>
    </Band>
  );
}

function RunIt({env, basePath, repoUrl}: {env: string; basePath: string; repoUrl: string}): React.JSX.Element {
  const plan = `git clone ${repoUrl}
cd benchmark
cargo run -p spate-benchmark-harness --bin bench -- \\
  run '*' --dry-run --env ${env}`;
  return (
    <section id="run" className="home-band home-band--dark" data-theme="dark" aria-labelledby="run-title">
      <div className="home-frame home-first bench-run">
        <div>
          <h2 id="run-title" className="home-h2">
            Run your first pipeline
          </h2>
          <p>The quickstart runs a whole pipeline in memory. You need Rust and no broker.</p>
          <Link className="site-btn site-btn--primary" to="/docs/user/getting-started/quickstart">
            Run the quickstart
          </Link>
        </div>
        <div className="home-first__code bench-run__code">
          <p>Or repeat the benchmark. This prints the plan and runs nothing.</p>
          <CodeBlock language="sh">{plan}</CodeBlock>
          <p>
            <Link to={`${basePath}reproduce`}>What a full run needs</Link>
          </p>
        </div>
      </div>
    </section>
  );
}

export default function BenchmarksPage(): React.JSX.Element {
  const field = useField();
  const {rows, attempts, entrants, environments, basePath, repoUrl} = field;
  const claims = pageClaims(rows, attempts, entrants);
  // Every chart has the order of the first, the fastest system first, so a system keeps its place.
  const lanes = headlineLanes(rows, entrants).sort(
    (a, b) => (b.metrics.rows_per_s?.value ?? 0) - (a.metrics.rows_per_s?.value ?? 0),
  );
  const ours = vendorLane(lanes, entrants);
  const env = environments.find((e) => e.id === rows[0]?.env_id);
  return (
    <SiteLayout title="Benchmarks" description={DESCRIPTION} className="home benchmarks-page">
      <Hero lanes={lanes} entrants={entrants} env={env} claims={claims} />
      <Calculator lanes={lanes} entrants={entrants} notes={claims.limited} />
      {ours && claims.perCore && (
        <PerCore
          lanes={lanes}
          entrants={entrants}
          ours={ours}
          title={claims.perCore}
          speed={claims.speed}
          memory={claims.memory}
          notes={claims.limited}
        />
      )}
      {claims.totalCpu && (
        <Band
          id="database"
          ground="raised"
          title={claims.totalCpu}
          lead={
            <>
              <p>A pipeline can push its work onto the destination. This adds the CPU that ClickHouse spent on the inserts.</p>
              <p>Core-minutes for each billion rows. Lower is better.</p>
            </>
          }>
          <CpuStack lanes={lanes} entrants={entrants} />
          <p className="home-note">
            Solid is the pipeline and striped is ClickHouse. {claims.databaseCpu} Background merges are not counted.{' '}
            {claims.limited.join(' ')}
          </p>
        </Band>
      )}
      {rows.length > 0 && (
        <Band
          id="results"
          title="All the results"
          lead={
            <>
              <p>
                Every setup in the test, in order of rows a second per core. The charts above use each system’s default setup.
              </p>
              {claims.trade.length > 0 && <p>{claims.trade.join(' ')}</p>}
            </>
          }>
          <ResultsTable rows={rows} entrants={entrants} basePath={basePath} />
        </Band>
      )}
      {lanes.length > 0 && <Rules {...field} lanes={lanes} env={env} />}
      <Limits />
      {env && <RunIt env={env.id} basePath={basePath} repoUrl={repoUrl} />}
    </SiteLayout>
  );
}
