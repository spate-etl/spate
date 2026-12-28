import {githubUrl} from '../repoUrl';

/** The benchmark route's base path: the docs instance, the data plugin and the search index all key on it. */
export const BENCHMARKS_BASE = 'benchmarks';

/** The benchmark harness's own repository, distinct from the framework's. */
export const BENCHMARK_REPO = 'https://github.com/spate-etl/benchmark';

/** The primary navigation, shared by the marketing navbar and the docs navbar. */
export type NavItem = {label: string; to: string};

export const NAV_ITEMS: NavItem[] = [
  {label: 'Docs', to: '/docs/user/'},
  {label: 'Connectors', to: '/connectors'},
  {label: 'Benchmarks', to: `/${BENCHMARKS_BASE}/`},
  {label: 'Blog', to: '/blog/'},
];

/** One footer link. `to` is a site route, `href` an external address. */
export type FooterLink = {label: string; to?: string; href?: string};

export const FOOTER_LINKS: FooterLink[] = [
  {label: 'Docs', to: '/docs/user/'},
  {label: 'Connectors', to: '/connectors'},
  {label: 'Design decisions', to: '/docs/adr/'},
  {label: 'Changelog', href: `${githubUrl}/blob/main/CHANGELOG.md`},
  {label: 'docs.rs', href: 'https://docs.rs/spate'},
  {label: 'GitHub', href: githubUrl},
  {label: 'Security', href: `${githubUrl}/blob/main/SECURITY.md`},
  {label: 'Brand', to: '/brand'},
  {label: 'Privacy', to: '/privacy'},
];
