/**
 * Routes the end-to-end suite visits. `home`, `quickstart`, `kafkaSource`,
 * `instrumenting`, `deliveryGuarantees`, `benchmarks`, `blog`, `brand`, `connectors`,
 * `privacy`, `metrics`, `kafkaFeed`, `shutdown` and `monitoring` are the accessibility sweep's set; `installation` is a `docs-table.spec.ts`
 * fixture for a table that fits its column and carries no axe run of its
 * own; `clickdoomPost` is the one built page carrying an `<hr>`;
 * `architecture` and `multiSink` carry the concept figures, `releasePost03`
 * the grouped bar chart, and `compressionPost` two charts and an animated
 * figure; `engineeringTag` lists the posts tagged `engineering`, and `blog`
 * is the first page of the post list; `benchmarkSystem` is a system page with
 * tables wider than a phone. Paths are checked against the built
 * output, not derived from the source tree — Docusaurus strips numeric
 * directory prefixes.
 */
export const ROUTES = {
  home: '/',
  quickstart: '/docs/user/getting-started/quickstart',
  kafkaSource: '/docs/user/connectors/sources/kafka',
  instrumenting: '/docs/user/extending/instrumenting-connectors',
  deliveryGuarantees: '/docs/user/concepts/delivery-guarantees',
  installation: '/docs/user/getting-started/installation',
  clickdoomPost: '/blog/2026/09/12/running-doom-inside-clickhouse',
  benchmarks: '/benchmarks',
  benchmarkSystem: '/benchmarks/systems/spate',
  brand: '/brand',
  connectors: '/connectors',
  privacy: '/privacy',
  architecture: '/docs/user/concepts/architecture',
  multiSink: '/docs/user/concepts/multi-sink',
  metrics: '/docs/user/reference/metrics',
  monitoring: '/docs/user/deployment/monitoring',
  kafkaSink: '/docs/user/connectors/sinks/kafka',
  kafkaFeed: '/docs/user/connectors/feeds/kafka',
  sqsFeed: '/docs/user/connectors/feeds/sqs',
  assembling: '/docs/user/guides/assembling-a-pipeline',
  shutdown: '/docs/user/guides/graceful-shutdown',
  releasePost03: '/blog/releases/0.3',
  compressionPost: '/blog/compression-on-the-pipeline-threads',
  engineeringTag: '/blog/tags/engineering',
  blog: '/blog',
} as const;

export type RouteName = keyof typeof ROUTES;

/** A path the build has no page for, which the server answers with the 404 page. */
export const MISSING_ROUTE = '/no-page-at-this-address';

/**
 * `desktop` is the viewport #396 measured the defect at: a 1505px window,
 * where the docs column is at its full 720px. `phone` is a 390px window, narrow enough that the brand
 * page's widest specimen is capped by its frame.
 */
export const VIEWPORTS = {
  desktop: {width: 1505, height: 900},
  phone: {width: 390, height: 844},
} as const;

/** 1280px at 400% zoom, the width WCAG 2.2 SC 1.4.10 asks a page to reflow at. */
export const REFLOW = {width: 320, height: 800} as const;
