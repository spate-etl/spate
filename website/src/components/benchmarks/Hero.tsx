import Link from '@docusaurus/Link';
import React, {useEffect, useRef, useState} from 'react';

import type {Entrant, Env, Row} from '../Results/data';
import {limitedBy} from '../Results/data';
import {coreMinutes, durationInWords, measuredOn, nameOf, run, type Claims} from './claims';
import {vendorLane} from './headline';

/** How many seconds of a run the replay shows in one second. */
const REPLAY_SPEED = 60;

type Props = {lanes: Row[]; entrants: Entrant[]; env: Env | undefined; claims: Claims};

/** `m min s s`, for a label beside a block. */
function shortDuration(seconds: number): string {
  const s = Math.round(seconds);
  return s < 100 ? `${s} s` : `${Math.floor(s / 60)} min ${s % 60} s`;
}

/** The start of each `step` minutes up to `max` seconds. */
function axisTicks(max: number): number[] {
  const step = [1, 2, 5, 10, 20, 30, 60].find((m) => max / 60 / m <= 5) ?? 120;
  return Array.from({length: Math.floor(max / 60 / step) + 1}, (_, i) => i * step);
}

/** A clock that runs from zero to `end` seconds of a run. `null` while it is stopped. */
function useReplay(end: number): {time: number | null; play: () => void; stop: () => void} {
  const [time, setTime] = useState<number | null>(null);
  const frame = useRef(0);
  const stop = () => {
    cancelAnimationFrame(frame.current);
    setTime(null);
  };
  const play = () => {
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)');
    const start = performance.now();
    const tick = (now: number) => {
      const t = ((now - start) / 1000) * REPLAY_SPEED;
      if (t >= end || reduced.matches) {
        setTime(null);
        return;
      }
      setTime(Math.max(0, t));
      frame.current = requestAnimationFrame(tick);
    };
    setTime(0);
    frame.current = requestAnimationFrame(tick);
  };
  useEffect(() => () => cancelAnimationFrame(frame.current), []);
  return {time, play, stop};
}

/** The time and the cores each system needed for the same rows, each drawn as one block. */
export default function Hero({lanes, entrants, env, claims}: Props): React.JSX.Element {
  const ours = vendorLane(lanes, entrants);
  const blocks = lanes.flatMap((row) => {
    const done = run(row);
    const cores = row.metrics.cores_used?.value;
    const cpu = row.metrics.cpu_us_per_row?.value;
    if (!done || !cores || !cpu) return [];
    const by = limitedBy(row);
    const lines = [
      `${shortDuration(done.seconds)} on ${cores.toFixed(1)} cores`,
      `${Math.round((coreMinutes(cpu) * done.rows) / 1e9)} core-minutes of CPU`,
      ...(by ? [`${by} slowed this run`] : []),
    ];
    return [{row, name: nameOf(entrants, row.entrant), seconds: done.seconds, cores, lines}];
  });
  const end = Math.max(0, ...blocks.map((b) => b.seconds));
  const {time, play, stop} = useReplay(end);
  const host = env?.host;
  return (
    <section className="home-hero bench-hero" aria-labelledby="bench-hero-title">
      <div className="home-frame bench-hero__frame">
        <div className="bench-hero__head">
          <h1 id="bench-hero-title" className="home-h1">
            {claims.title}
          </h1>
          <div className="bench-hero__copy">
            <p>
              Each system ran the same pipeline on the same machine. {claims.summary.join(' ')} Spate’s author ran the test.
            </p>
            <div className="home-actions">
              <Link className="site-btn site-btn--primary" to="/docs/user/getting-started/quickstart">
                Run the quickstart
              </Link>
              <a href="#rules">See how the test works</a>
            </div>
          </div>
        </div>
        {blocks.length > 0 && (
          <ol className="bench-blocks" aria-label="Time and cores each system needed for the same rows">
            {blocks.map(({row, name, seconds, cores, lines}) => {
              const share = seconds / end;
              const text = [<strong key="name">{name}</strong>, ...lines.map((l) => <span key={l}>{l}</span>)];
              // A long block has no room beside it, so its text goes inside where the block is tall enough.
              const place = share < 0.5 ? 'beside' : cores >= text.length * 7.2 ? 'inside' : 'above';
              const filled = time === null ? 1 : Math.min(1, time / seconds);
              return (
                <li
                  key={row.key}
                  data-ours={row === ours ? '' : undefined}
                  data-text={place}
                  style={{'--share': `${(share * 100).toFixed(2)}%`, '--cores': cores.toFixed(2)} as React.CSSProperties}>
                  <div className="bench-blocks__box">
                    <div className="bench-blocks__fill" style={{width: `${(filled * 100).toFixed(2)}%`}}>
                      {place === 'inside' && (
                        <div className="bench-blocks__inside" aria-hidden="true">
                          {text}
                        </div>
                      )}
                    </div>
                  </div>
                  <div className="bench-blocks__text">{text}</div>
                </li>
              );
            })}
          </ol>
        )}
      </div>
      {blocks.length > 0 && (
        <div className="home-flood bench-hero__flood">
          <div className="home-frame">
            <div className="bench-hero__axis" aria-hidden="true">
              {axisTicks(end).map((m) => (
                <span key={m} style={{left: `${(((m * 60) / end) * 100).toFixed(2)}%`}}>
                  {m} min
                </span>
              ))}
            </div>
            <div className="bench-hero__caption">
              <p>
                Width is time and height is cores, so the area of a block is the CPU time it used.{' '}
                {ours && `${nameOf(entrants, ours.entrant)} ${ours.version ?? ours.commit} and the others`}
                {!ours && 'The systems'} ran on a {host?.cores}-core {host?.cpu} machine, {measuredOn(lanes)}.{' '}
                {[...claims.limitedWhy, ...claims.failed].join(' ')}
              </p>
              <div className="bench-replay">
                {time === null ? (
                  <button type="button" onClick={play}>
                    Replay at {REPLAY_SPEED} times the speed
                  </button>
                ) : (
                  <>
                    <span className="bench-replay__clock">{durationInWords(time)}</span>
                    <button type="button" onClick={stop}>
                      Stop the replay
                    </button>
                  </>
                )}
              </div>
            </div>
          </div>
        </div>
      )}
    </section>
  );
}
