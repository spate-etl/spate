/** The hatching the charts share: stripes of a series' colour over the page ground. */
import React from 'react';

import styles from './styles.module.css';

/** One class per series, in drawing order. */
export const SERIES = [styles.s0, styles.s1, styles.s2, styles.s3];
/** A hatch's stripe pitch, and a stripe's width within it. */
const HATCH = 6;
const STRIPE = 2.5;

/** The hatches of `series`, for the drawing `id` names. */
export function Hatches({id, series}: {id: string; series: number[]}): React.JSX.Element {
  return (
    <defs>
      {series.map((s) => (
        <pattern
          key={s}
          id={`${id}-hatch-${s}`}
          width={HATCH}
          height={HATCH}
          patternUnits="userSpaceOnUse"
          patternTransform="rotate(45)">
          <rect className={styles.ground} width={HATCH} height={HATCH} />
          <rect className={`${SERIES[s]} ${styles.stripe}`} width={STRIPE} height={HATCH} />
        </pattern>
      ))}
    </defs>
  );
}

/** The class and fill of a bar in `series`, hatched by the pattern `Hatches` drew for `id`. */
export function hatched(id: string, series: number): {className: string; style: React.CSSProperties} {
  return {className: `${SERIES[series]} ${styles.hatched}`, style: {fill: `url(#${id}-hatch-${series})`}};
}
