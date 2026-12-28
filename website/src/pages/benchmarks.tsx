import Link from '@docusaurus/Link';
import React, {useState} from 'react';

import Field from '../components/benchmarks/Field';
import {isoDate, useRichestGroup, useVendorArm} from '../components/benchmarks/vendorArm';
import {defaultColumnsFor, specOf} from '../components/Results/columns';
import {PRIMARY} from '../components/Results/data';
import {fmt} from '../components/Results/format';
import {metricsPresent} from '../components/Results/model';
import SiteLayout from '../components/SiteLayout';

const DESCRIPTION =
  'A reproducible comparison of streaming ETL systems on one fixed pipeline: Kafka to Avro to ClickHouse, every system on the same hardware under the same delivery guarantee.';
// The hero lead runs past what a search result shows, so the page
// description is a shorter one.
const META_DESCRIPTION =
  'A reproducible comparison of streaming ETL systems on one pipeline, Kafka to Avro to ClickHouse, each on the same hardware under the same delivery guarantee.';

function Headline() {
  const arm = useVendorArm();
  if (!arm) return null;
  const {row, entrant, basePath} = arm;
  const primary = row.metrics[PRIMARY];
  const tiles = ['rows_per_s', 'cores_used', 'peak_anon_bytes', 'duplicate_rows'].filter((id) => row.metrics[id]);
  const label = entrant.variants?.find((v) => v.id === row.variant_id)?.label ?? row.variant_id;
  return (
    <section className="bench-hero" aria-labelledby="bench-hero-title">
      <div className="site-container">
        <span className="bench-eyebrow">
          {specOf(PRIMARY).label} · {row.approach} arm · ranked
        </span>
        <h1 id="bench-hero-title" className="bench-hero__number">
          <span className="bench-hero__value">{fmt(primary.value, primary.unit)}</span>
          <span className="bench-hero__unit">rows/s per core</span>
        </h1>
        <p className="bench-mono bench-muted bench-hero__prov">
          {entrant.entrant.name} <span title="Run by the vendor of this benchmark">†</span> · {label} ·{' '}
          <span className="bench-chip">{row.version ?? row.commit}</span> · {row.env_id} · harness v{row.harness_version} ·
          corpus {row.dataset_version} · {isoDate(row.ts_ms)} · {row.reps_counted} reps
          {primary.spread !== null && ` · range ${(primary.spread * 100).toFixed(1)}%`}
        </p>
        <p className="site-lead bench-hero__lead">{DESCRIPTION}</p>
        <div className="bench-ctas">
          <Link className="site-btn site-btn--ghost" to={`${basePath}contract/rules`}>
            The fairness contract
          </Link>
          <Link className="site-btn site-btn--ghost" to={`${basePath}reproduce`}>
            Reproducing this
          </Link>
        </div>
        <div className="bench-proof__tiles bench-hero__tiles">
          {tiles.map((id) => {
            const m = row.metrics[id];
            return (
              <div key={id} className="bench-proof__tile">
                <span className="bench-proof__value">{fmt(m.value, m.unit)}</span>
                <span className="bench-proof__label">
                  {specOf(id).label}
                  {m.spread !== null && m.n > 1 ? ` · ±${(m.spread * 50).toFixed(1)}%` : ' · no spread'}
                </span>
              </div>
            );
          })}
        </div>
        <p className="bench-hero__coi">
          <span aria-hidden="true">†</span> Spate is run by the author of this benchmark. Every row of that system
          carries the dagger, and no published number is reported by the system that produced it: throughput is a
          count against the warehouse, CPU and memory are cgroup counters read by a sidecar.
        </p>
      </div>
    </section>
  );
}

function TheField() {
  const {rows, entrants, basePath, attempts} = useRichestGroup();
  const [metric, setMetric] = useState(PRIMARY);
  if (!rows.length) return null;
  const choices = defaultColumnsFor(metricsPresent(rows));
  const byId = new Map(entrants.map((e) => [e.entrant.id, e]));
  return (
    <section className="bench-field" aria-labelledby="field-title">
      <div className="site-container">
        <div className="bench-field__head">
          <h2 id="field-title" className="bench-h2 bench-h2--small">
            The field
          </h2>
          <div role="radiogroup" aria-label="Metric" className="bench-tabs">
            {choices.map((id) => (
              <button
                key={id}
                type="button"
                role="radio"
                aria-checked={metric === id}
                className={metric === id ? 'bench-tab bench-tab--on' : 'bench-tab'}
                onClick={() => setMetric(id)}>
                {specOf(id).label}
              </button>
            ))}
          </div>
        </div>
        <div className="bench-panel">
          <Field rows={rows} entrants={entrants} metric={metric} basePath={basePath} />
          {attempts.length > 0 && (
            <p className="field__legend">
              Attempted in the newest sitting and produced no number:{' '}
              {attempts
                .map((a) => `${byId.get(a.entrant)?.entrant.name ?? a.entrant} (${a.variant_id}, ${a.status})`)
                .join('; ')}
              .
            </p>
          )}
        </div>
        <p className="site-lead bench-field__more">
          Each system name opens its profile: every arm it declared, the configuration behind each number, and
          the deviations it declared.
        </p>
      </div>
    </section>
  );
}

export default function BenchmarksPage(): React.JSX.Element {
  return (
    <SiteLayout title="Benchmarks" description={META_DESCRIPTION} className="benchmarks-page">
      <Headline />
      <TheField />
    </SiteLayout>
  );
}
