import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import ThemedImage from '@theme/ThemedImage';
import React from 'react';

import {FOOTER_LINKS} from '../../data/nav';

/** The site's footer: the logo, one row of links and the license. */
export default function SiteFooter(): React.JSX.Element {
  return (
    <footer className="site-footer">
      <div className="site-footer__inner">
        <Link to="/" className="site-footer__wordmark">
          <ThemedImage
            sources={{light: useBaseUrl('/img/brand/wordmark.svg'), dark: useBaseUrl('/img/brand/wordmark-dark.svg')}}
            alt="Spate"
            width={134}
            height={61}
          />
        </Link>
        <nav aria-label="Footer">
          <ul className="site-footer__links">
            {FOOTER_LINKS.map((item) => (
              <li key={item.label}>
                {item.href ? <Link href={item.href}>{item.label}</Link> : <Link to={item.to}>{item.label}</Link>}
              </li>
            ))}
          </ul>
        </nav>
        <span>Apache-2.0</span>
      </div>
    </footer>
  );
}
