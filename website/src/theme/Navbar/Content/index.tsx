import Link from '@docusaurus/Link';
import {useNavbarMobileSidebar} from '@docusaurus/theme-common/internal';
import NavbarColorModeToggle from '@theme/Navbar/ColorModeToggle';
import NavbarLogo from '@theme/Navbar/Logo';
import NavbarMobileSidebarToggle from '@theme/Navbar/MobileSidebar/Toggle';
import NavbarSearch from '@theme/Navbar/Search';
import SearchBar from '@theme/SearchBar';
import React from 'react';

import {NAV_ITEMS} from '@site/src/data/nav';
import {githubUrl} from '@site/src/repoUrl';

/**
 * The one navbar, on every page: the wordmark, then the primary links from
 * src/data/nav.ts, GitHub, search and the colour-mode toggle. On a phone the
 * links and the toggle move into the theme's mobile sidebar, which also holds
 * the docs tree.
 *
 * The swizzle CLI marks this component unsafe, so a theme upgrade that
 * changes the mobile sidebar toggle or the logo component needs a manual
 * check here rather than an automatic merge.
 */
export default function NavbarContent(): React.JSX.Element {
  const mobileSidebar = useNavbarMobileSidebar();
  return (
    <div className="navbar__inner">
      <div className="navbar__items">
        <NavbarLogo />
      </div>
      <div className="navbar__items navbar__items--right">
        <ul className="site-nav__links">
          {NAV_ITEMS.map((item) => (
            <li key={item.to}>
              <Link isNavLink to={item.to} className="site-nav__link" activeClassName="site-nav__link--active">
                {item.label}
              </Link>
            </li>
          ))}
          <li>
            <Link href={githubUrl} className="site-nav__link">
              GitHub
            </Link>
          </li>
        </ul>
        <NavbarSearch>
          <SearchBar />
        </NavbarSearch>
        <NavbarColorModeToggle className="site-nav__mode" />
        {!mobileSidebar.disabled && <NavbarMobileSidebarToggle />}
      </div>
    </div>
  );
}
