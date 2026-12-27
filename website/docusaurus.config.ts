import type { Config, PluginConfig } from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';
// Extensionless on purpose: `moduleResolution: bundler` rejects an explicit
// `.ts`, and Docusaurus loads this config through jiti, which transpiles
// nested TypeScript imports and resolves `.ts` itself.
import transclude from './src/remark/transclude';
import repoLinks from './src/remark/repoLinks';
import transcludeDeps from './src/plugins/transcludeDeps';
import benchData from './src/plugins/benchData';
import socialProof from './src/plugins/socialProof';
import {BENCHMARK_REPO, BENCHMARKS_BASE, NAV_ITEMS} from './src/data/nav';
import {readToolchain} from './src/data/manifest';
import prismTheme from './src/prismTheme';
// The site is deployed as a Cloudflare Worker at https://spate.kainth.dev/.
// organizationName/projectName drive the GitHub source links (githubUrl,
// editUrl, footer, and every `repo:` link on a page), not the deployed URL.
import {
  organizationName,
  projectName,
  githubUrl,
  SOURCE_REF,
} from './src/repoUrl';

// Client-side redirects that keep old published URLs alive. Registered only in
// CI (see the plugins array): plugin-client-redirects writes `<from>/index.html`
// AFTER the build, and on a case-INSENSITIVE filesystem (macOS APFS, dev
// laptops) a stub whose path differs from a real page only in case collapses
// onto that page and clobbers it. The deploy runs on ubuntu-latest, where the
// stubs and real pages coexist. Local builds drop the stubs.
//
// Entries:
//   - connectors/* -> connectors/{sources,sinks,formats}/* (connectors were
//     regrouped by role; every page below moved).
//   - guides/schema-validation -> connectors/sinks/clickhouse/schema-validation
//     (the page was entirely ClickHouse-specific, so it moved to the connector
//     it documents; see "Keep framework pages vendor-neutral" in
//     docs/developer/09-documentation.md).
//   - DESIGN -> user-guide/concepts (the design document was dissolved: its
//     rationale became docs/adr/, its invariants docs/INVARIANTS.md, and its
//     architecture prose the Concepts section).
//   - developer/testing -> developer/writing-a-test (the page was rewritten
//     under a new slug; its flake rules moved to developer/flaky-tests).
//   - developer/{benchmarks-and-fuzzing,per-record-path} ->
//     developer/performance, developer/code-style ->
//     developer/code-and-comments, developer/reading-a-review ->
//     developer/before-review (the developer guide was rewritten; fuzzing
//     moved to developer/writing-a-test).
//   - guides/manual-assembly -> guides/assembling-a-pipeline (the builder is
//     the only public assembly path; see ADR-0119).
//   - six unreleased readiness and sink-check records -> the one record that
//     replaced them before v0.7.0 (ADR-0134).
//
// A redirect whose `to` names a page that no longer exists FAILS the build, so
// deleting a page means deleting any redirect aimed at it. This is only caught
// with `CI=true` (see where the plugin is registered below).
const chConnector = '/docs/user-guide/connectors';
const adr = '/docs/adr';
const readiness = `${adr}/a-sink-reads-ready-by-shard-and-its-check-fails-the-run-only-on-a-change`;

const clientRedirects: PluginConfig = [
  '@docusaurus/plugin-client-redirects',
  {
    redirects: [
      { from: `${chConnector}/kafka`, to: `${chConnector}/sources/kafka` },
      { from: `${chConnector}/kafka-sink`, to: `${chConnector}/sinks/kafka` },
      { from: `${chConnector}/clickhouse`, to: `${chConnector}/sinks/clickhouse` },
      { from: `${chConnector}/clickhouse/aggregating-mergetree`, to: `${chConnector}/sinks/clickhouse/aggregating-mergetree` },
      { from: `${chConnector}/clickhouse/distributed-parity`, to: `${chConnector}/sinks/clickhouse/distributed-parity` },
      { from: `${chConnector}/clickhouse/multi-table`, to: `${chConnector}/sinks/clickhouse/multi-table` },
      { from: `${chConnector}/clickhouse/native-format`, to: `${chConnector}/sinks/clickhouse/native-format` },
      { from: `${chConnector}/clickhouse/performance-tuning`, to: `${chConnector}/sinks/clickhouse/performance-tuning` },
      { from: `${chConnector}/clickhouse/permissions`, to: `${chConnector}/sinks/clickhouse/permissions` },
      { from: `${chConnector}/avro`, to: `${chConnector}/formats/avro` },
      {
        from: '/docs/user-guide/guides/schema-validation',
        to: `${chConnector}/sinks/clickhouse/schema-validation`,
      },
      { from: '/docs/DESIGN', to: '/docs/user-guide/concepts' },
      { from: '/docs/developer/testing', to: '/docs/developer/writing-a-test' },
      { from: '/docs/developer/benchmarks-and-fuzzing', to: '/docs/developer/performance' },
      { from: '/docs/developer/per-record-path', to: '/docs/developer/performance' },
      { from: '/docs/developer/code-style', to: '/docs/developer/code-and-comments' },
      { from: '/docs/developer/reading-a-review', to: '/docs/developer/before-review' },
      {
        from: '/docs/user-guide/guides/manual-assembly',
        to: '/docs/user-guide/guides/assembling-a-pipeline',
      },
      { from: `${adr}/a-changed-clickhouse-placement-fails-the-run-through-a-sink-check`, to: readiness },
      { from: `${adr}/a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound`, to: readiness },
      { from: `${adr}/a-moved-clickhouse-replica-fails-the-run-while-another-fails`, to: readiness },
      { from: `${adr}/a-clickhouse-re-read-ends-within-the-check-round`, to: readiness },
      { from: `${adr}/a-clickhouse-sink-asks-its-replicas-up-to-32-at-once`, to: readiness },
      { from: `${adr}/a-sink-reads-ready-while-every-shard-has-a-replica-that-answers`, to: readiness },
    ],
  },
];

const config: Config = {
  title: 'Spate',
  tagline: 'At-least-once streaming ETL for Rust.',
  favicon: 'img/favicon.svg',

  // The SVG favicon serves modern browsers; the ICO and the touch icon serve
  // the rest and the search-result thumbnails. All three come out of
  // website/tools/brand/generate.sh.
  headTags: [
    { tagName: 'link', attributes: { rel: 'icon', href: '/favicon.ico', sizes: '16x16 32x32 48x48 64x64 128x128 256x256' } },
    { tagName: 'link', attributes: { rel: 'apple-touch-icon', href: '/img/apple-touch-icon.png' } },
  ],

  url: 'https://spate.kainth.dev',
  baseUrl: '/',
  // Facts a page states that the repository, not the page, owns.
  customFields: readToolchain(),
  organizationName,
  projectName,
  trailingSlash: false,

  // Broken internal links fail the build, and anchors are held to the same
  // standard: a link into a heading is a promise that the heading exists.
  onBrokenLinks: 'throw',
  onBrokenAnchors: 'throw',
  // A page and a docs-instance page at one path would otherwise both build
  // and only one of them serve.
  onDuplicateRoutes: 'throw',

  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  markdown: {
    hooks: {
      // `onBrokenLinks: 'throw'` above governs links Docusaurus has resolved
      // into routes. A Markdown link such as `[x](./other.md)` that resolves
      // to no file is this separate setting, whose default is 'warn'. (The
      // top-level `onBrokenMarkdownLinks` key this replaces is deprecated as
      // of 3.9.)
      onBrokenMarkdownLinks: 'throw',
    },
  },

  future: {
    // Rspack bundler + SWC/Lightning CSS in place of webpack + Babel + Terser.
    // Stable as of 3.10 and the default in v4.
    faster: true,
    v4: {
      // Required by `faster`: its `ssgWorkerThreads` refuses to start without
      // it.
      //
      // Enabled individually rather than as `v4: true`. The other v4 flag,
      // `useCssCascadeLayers`, changes CSS precedence over this site's custom
      // styles, and takes its own change with its own visual check.
      removeLegacyPostBuildHeadAttribute: true,
    },
  },

  // Loads the page-view beacon on the deployed hostname, unless the browser
  // opts out; /privacy states what it sends.
  clientModules: ['./src/analytics/clientModule.ts'],

  plugins: [
    // CI-only, as a standing precaution rather than for any entry currently
    // in the set (see clientRedirects above).
    process.env.CI === 'true' ? clientRedirects : false,
    // Not conditional. It registers which sources a page's fences are rendered
    // from, and a warm-cache local rebuild needs that as much as CI does.
    transcludeDeps,
    [benchData, {routeBasePath: BENCHMARKS_BASE, repoUrl: BENCHMARK_REPO}],
    // The newest published version, fetched at build time with a committed
    // fallback (src/data/social-proof.json).
    socialProof,
    [
      '@docusaurus/plugin-content-docs',
      {
        id: BENCHMARKS_BASE,
        // Written by scripts/sync-benchmark-docs.mjs before every build.
        path: '.benchmarks',
        routeBasePath: BENCHMARKS_BASE,
        sidebarPath: './sidebars.benchmarks.ts',
        // The tree is generated, so git holds no history for it.
        showLastUpdateTime: false,
        // The contract pages are rendered from methodology/; the rest sit in
        // docs/ under the same name.
        editUrl: ({docPath}) => {
          const m = /^contract\/(rules|envelope|measurement|comparability)\.md$/.exec(docPath);
          const source = m ? `methodology/${m[1] === 'rules' ? 'README' : m[1]}.md` : `docs/${docPath}`;
          return `${BENCHMARK_REPO}/edit/main/${source}`;
        },
      },
    ],
  ],

  themes: [
    [
      '@easyops-cn/docusaurus-search-local',
      {
        hashed: true,
        indexDocs: true,
        indexPages: true,
        indexBlog: true,
        // The user guide is read in place from the repo's docs/ tree; the
        // benchmark pages are rendered into .benchmarks before the build.
        docsDir: ['../docs', '.benchmarks'],
        docsRouteBasePath: ['/docs', `/${BENCHMARKS_BASE}`],
        highlightSearchTermsOnTargetPage: true,
        explicitSearchResultPath: true,
        ignoreCssSelectors: ['figure svg[role="img"]'],
      },
    ],
  ],

  presets: [
    [
      'classic',
      {
        docs: {
          // Read the repo docs/ tree in place, keeping docs/INVARIANTS.md,
          // docs/METRICS.md and the rest at the paths the root documents link
          // to.
          path: '../docs',
          routeBasePath: 'docs',
          sidebarPath: './sidebars.ts',
          // `sidebars.ts` lists the user guide's landing page itself, first and under its own label.
          sidebarItemsGenerator: async ({defaultSidebarItemsGenerator, ...args}) =>
            (await defaultSidebarItemsGenerator(args)).filter(
              (item) => !(item.type === 'doc' && item.id === 'user-guide/README'),
            ),
          editUrl: `${githubUrl}/edit/${SOURCE_REF}/docs/`,
          showLastUpdateTime: true,
          // Keep the Docusaurus defaults (they exclude `_*` MDX partials such as
          // 04-connectors/_securing-kafka.mdx from becoming pages). Setting
          // `exclude` replaces them, so they are repeated here.
          exclude: [
            '**/_*.{js,jsx,ts,tsx,md,mdx}',
            '**/_*/**',
            '**/*.test.{js,jsx,ts,tsx}',
            '**/__tests__/**',
          ],
          // Renders `file=`/`region=` fences from the sources under `crates/`
          // and `examples/` ("Add a code example" in
          // docs/developer/09-documentation.md). Registered BEFORE the
          // defaults, where `remarkPlugins` would run after them: the default
          // list ends with plugins that mutate the tree and can throw first
          // under this site's `onBrokenMarkdownLinks: 'throw'`, and a stale
          // region should report as a stale region.
          //
          // `repoLinks` runs first as well: the default list includes the
          // plugin that resolves Markdown links, and `repo:` is a scheme it does
          // not know. Resolving first means it only ever sees a finished URL.
          beforeDefaultRemarkPlugins: [
            transclude,
            [repoLinks, {githubUrl, sourceRef: SOURCE_REF}],
          ],
        },
        blog: {
          path: 'blog',
          blogTitle: 'Blog',
          blogDescription: 'Notes from building Spate: releases, benchmark runs, and what changed on the site.',
          blogSidebarCount: 10,
          // Tags are declared in `blog/tags.yml`, so a misspelt tag in a post
          // fails the build.
          onInlineTags: 'throw',
          // Keep the Docusaurus defaults and add the post guide, which is for
          // the person writing a post and would otherwise publish as one.
          exclude: [
            '**/_*.{js,jsx,ts,tsx,md,mdx}',
            '**/_*/**',
            '**/*.test.{js,jsx,ts,tsx}',
            '**/__tests__/**',
            'README.md',
          ],
          showReadingTime: false,
          // No archive page: the list is the archive.
          archiveBasePath: null,
          feedOptions: {
            type: ['rss', 'atom'],
            title: 'Spate blog',
            description: 'Notes from building Spate.',
            copyright: `Copyright © ${new Date().getFullYear()} Marcus Kainth.`,
            // A feed item carries a post's HTML without the site's CSS, so an
            // inline drawing renders there with no colours and no wide/narrow
            // switch, and its legend keys nothing. Every inline SVG and every
            // figure legend leaves the feeds; a figure's caption carries its
            // content in words and stays.
            createFeedItems: async ({defaultCreateFeedItems, ...params}) =>
              (await defaultCreateFeedItems(params)).map((item) => ({
                ...item,
                content: item.content
                  ?.replace(/<svg\b[\s\S]*?<\/svg>/g, '')
                  .replace(/<ul\b[^>]*aria-label="Legend"[\s\S]*?<\/ul>/g, ''),
              })),
          },
          // A post without a truncation marker lists in full; the list page
          // should show openings.
          onUntruncatedBlogPosts: 'throw',
          // The plugin appends the blog's path from the site directory, so the
          // base stops at website/.
          editUrl: `${githubUrl}/edit/${SOURCE_REF}/website/`,
        },
        sitemap: {
          // Docusaurus reads the date from git for docs pages; the rest carry
          // none rather than a build timestamp.
          lastmod: 'date',
          ignorePatterns: ['/search', '/blog/tags/**', '/blog/authors', '/blog/authors/**'],
        },
        pages: {
          // The homepage renders a region of a compiled example through the
          // same plugin the docs use ("Add a code example" in
          // docs/developer/09-documentation.md).
          beforeDefaultRemarkPlugins: [transclude],
        },
        theme: {
          customCss: ['./src/css/custom.css', './src/css/site.css', './src/css/benchmarks.css', './src/css/home.css'],
        },
      } satisfies Preset.Options,
    ],
  ],

  themeConfig: {
    image: 'img/brand/social-spate.png',
    // The theme emits the rest of the Open Graph set itself.
    metadata: [{property: 'og:type', content: 'website'}],
    colorMode: {
      defaultMode: 'dark',
      respectPrefersColorScheme: true,
    },
    navbar: {
      logo: {
        alt: 'Spate',
        src: 'img/brand/wordmark.svg',
        srcDark: 'img/brand/wordmark-dark.svg',
      },
      items: [
        ...NAV_ITEMS.map((item) => ({to: item.to, label: item.label, position: 'left' as const})),
        {
          href: githubUrl,
          label: 'GitHub',
          position: 'right',
        },
      ],
    },
    // No footer config: src/theme/Footer renders the site footer from
    // src/data/nav.ts on every page.
    prism: {
      // One dark block on both grounds; see src/prismTheme.ts.
      theme: prismTheme,
      darkTheme: prismTheme,
      additionalLanguages: ['rust', 'toml', 'bash', 'yaml', 'docker', 'json'],
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
