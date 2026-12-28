import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import type {Props} from '@theme/NotFound/Content';
import ThemedImage from '@theme/ThemedImage';
import clsx from 'clsx';
import React from 'react';

/** The 404 page: the status, one line of explanation and two ways back, over art that runs off both sides. */
export default function NotFoundContent({className}: Props): React.JSX.Element {
  return (
    <main className={clsx('site-main not-found', className)}>
      <div className="not-found__copy">
        <h1 className="not-found__title">No page at this address.</h1>
        <p className="site-lead">Check the URL, or start again from the docs.</p>
        <div className="not-found__actions">
          <Link className="site-btn site-btn--primary" to="/docs/user">
            Open documentation
          </Link>
          <Link className="not-found__home" to="/">
            Go to homepage
          </Link>
        </div>
      </div>
      <div className="not-found__art" aria-hidden="true">
        <ThemedImage sources={{light: useBaseUrl('/img/brand/not-found.svg'), dark: useBaseUrl('/img/brand/not-found-dark.svg')}} alt="" />
      </div>
    </main>
  );
}
