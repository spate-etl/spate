import Link from '@docusaurus/Link';
import React from 'react';

import {RECORDINGS} from '../../data/recovery';
import {describe} from '../../data/recovery/recording';
import {RunCondition} from '../charts/RecordedRun';
import {heroChart, type Moment} from './outageLayout';
import {speedClaim} from './rows';

const RUNS = '/docs/user/concepts/delivery-guarantees#shutdown-and-crashes';
const share = (n: number) => `${(n * 100).toFixed(2)}%`;

function Label({moment}: {moment: Moment}): React.JSX.Element {
  const {at, title, note, anchor, x, y, inside} = moment;
  const place = {'--x': share(x), '--y': share(y)} as React.CSSProperties;
  return (
    <li className="home-moment" data-anchor={anchor} data-inside={inside ? '' : undefined} style={place}>
      <span className="home-moment__at">{Math.round(at / 1000)} s</span>
      <span>
        <strong>{title}</strong>
        {note && <span className="home-moment__note">{note}</span>}
      </span>
    </li>
  );
}

/**
 * What Spate is, over the recorded outage. Where the page has the width, the headline lies over the
 * chart and each moment is written at its place on it. Below that the chart follows the text, and
 * the moments follow the chart as a list.
 */
export default function Hero({perCore, benchmarks}: {perCore?: number; benchmarks: string}): React.JSX.Element {
  const run = RECORDINGS.outage;
  const {points, moments, ticks} = heroChart(run);
  const outline = points.map(({x, y}) => `${(x * 1000).toFixed(1)},${((1 - y) * 1000).toFixed(1)}`);
  const claim = speedClaim(perCore);
  return (
    <section className="home-hero" aria-labelledby="hero-title">
      <div className="home-hero__layers">
        <div className="home-frame home-hero__copy">
          <h1 id="hero-title" className="home-h1">
            Write the transform. <br />
            Spate owns delivery.
          </h1>
          <p>
            A Rust framework for at-least-once streaming ETL. Read from streams and object storage
            {claim ? (
              <>
                , and load <Link to={benchmarks}>{claim}</Link>.
              </>
            ) : (
              '.'
            )}
          </p>
          <div className="home-actions">
            <Link className="site-btn site-btn--primary" to="/docs/user/getting-started/quickstart">
              Run the quickstart
            </Link>
            <Link to="/connectors">See the connectors</Link>
          </div>
        </div>
        <figure className="home-outage">
          <div className="home-outage__chart">
            <svg
              viewBox="0 0 1000 1000"
              preserveAspectRatio="none"
              role="img"
              aria-label="Records waiting at the source while the destination is down for a minute"
              aria-describedby="outage-caption">
              <path d={`M0,1000 L${outline.join(' L')} L1000,1000 Z`} />
            </svg>
            <ol className="home-moments">
              {moments.map((m) => (
                <Label key={m.title} moment={m} />
              ))}
            </ol>
            <div className="home-axis" aria-hidden="true">
              {ticks.map(({x, text}) => (
                <span key={text} style={{'--x': share(x)} as React.CSSProperties}>
                  {text}
                </span>
              ))}
            </div>
          </div>
          <figcaption id="outage-caption" className="home-flood">
            <div className="home-frame">
              <p>
                Records waiting at the source in one recorded run, from Kafka <RunCondition of="kafka" /> to ClickHouse{' '}
                <RunCondition of="clickhouse" /> at <RunCondition of="rate" /> records a second. {describe(run)}{' '}
                <Link to={RUNS}>How the run was recorded</Link>
              </p>
            </div>
          </figcaption>
        </figure>
      </div>
    </section>
  );
}
