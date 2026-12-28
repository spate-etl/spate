import clsx from 'clsx';
import React from 'react';

type Props = {
  /** Names the section, and is the id a link reaches it by. */
  id: string;
  title: string;
  /** The text beside the heading. */
  lead?: React.ReactNode;
  /** The ground: the page's own, a step from it, the chart's field, or dark in both modes. */
  ground?: 'page' | 'raised' | 'flood' | 'dark';
  small?: boolean;
  children?: React.ReactNode;
};

/** One section of the homepage: a full-width ground, and a heading with its text beside it. */
export default function Band({id, title, lead, ground = 'page', small, children}: Props): React.JSX.Element {
  return (
    <section
      id={id}
      className={clsx('home-band', `home-band--${ground}`)}
      // The tokens of the dark ground, for everything inside.
      data-theme={ground === 'dark' ? 'dark' : undefined}
      aria-labelledby={`${id}-title`}>
      <div className="home-frame">
        <div className="home-head">
          <h2 id={`${id}-title`} className={clsx('home-h2', small && 'home-h2--small')}>
            {title}
          </h2>
          {lead && <div className="home-lead">{lead}</div>}
        </div>
        {children}
      </div>
    </section>
  );
}
