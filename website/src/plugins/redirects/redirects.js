// The old address of each page that moved. A published crate's docs cannot be
// edited, so an entry stays for as long as a release links to it.

const connectors = '/docs/user/connectors';
const clickhouse = `${connectors}/sinks/clickhouse`;
const readiness = '/docs/adr/a-sink-reads-ready-by-shard-and-its-check-fails-the-run-when-only-a-restart-helps';

/** One page each. */
const moved = [
  // Connectors are grouped by role.
  {from: '/docs/user-guide/connectors/kafka', to: `${connectors}/sources/kafka`},
  {from: '/docs/user-guide/connectors/kafka-sink', to: `${connectors}/sinks/kafka`},
  {from: '/docs/user-guide/connectors/clickhouse', to: clickhouse},
  {from: '/docs/user-guide/connectors/clickhouse/aggregating-mergetree', to: `${clickhouse}/column-types`},
  {from: '/docs/user-guide/connectors/clickhouse/distributed-parity', to: `${clickhouse}/distributed-parity`},
  {from: '/docs/user-guide/connectors/clickhouse/multi-table', to: clickhouse},
  {from: '/docs/user-guide/connectors/clickhouse/native-format', to: clickhouse},
  {from: '/docs/user-guide/connectors/clickhouse/performance-tuning', to: clickhouse},
  {from: '/docs/user-guide/connectors/clickhouse/permissions', to: clickhouse},
  {from: '/docs/user-guide/connectors/avro', to: `${connectors}/formats/avro`},
  // Each connector has one page, and its other topics are sections of it.
  {from: '/docs/user/connectors/sources/kafka/performance-tuning', to: `${connectors}/sources/kafka`},
  {from: '/docs/user-guide/connectors/sources/kafka/performance-tuning', to: `${connectors}/sources/kafka`},
  {from: '/docs/user/connectors/sinks/clickhouse/aggregating-mergetree', to: `${clickhouse}/column-types`},
  {from: '/docs/user/connectors/sinks/clickhouse/multi-table', to: clickhouse},
  {from: '/docs/user/connectors/sinks/clickhouse/native-format', to: clickhouse},
  {from: '/docs/user/connectors/sinks/clickhouse/performance-tuning', to: clickhouse},
  {from: '/docs/user/connectors/sinks/clickhouse/permissions', to: clickhouse},
  {from: '/docs/user/connectors/sinks/clickhouse/schema-validation', to: clickhouse},
  {from: '/docs/user-guide/connectors/sinks/clickhouse/aggregating-mergetree', to: `${clickhouse}/column-types`},
  {from: '/docs/user-guide/connectors/sinks/clickhouse/multi-table', to: clickhouse},
  {from: '/docs/user-guide/connectors/sinks/clickhouse/native-format', to: clickhouse},
  {from: '/docs/user-guide/connectors/sinks/clickhouse/performance-tuning', to: clickhouse},
  {from: '/docs/user-guide/connectors/sinks/clickhouse/permissions', to: clickhouse},
  {from: '/docs/user-guide/connectors/sinks/clickhouse/schema-validation', to: clickhouse},
  // The testing guide describes the test connectors.
  {from: '/docs/user/connectors/memory', to: '/docs/user/guides/testing-pipelines'},
  {from: '/docs/user-guide/connectors/memory', to: '/docs/user/guides/testing-pipelines'},
  // The page covered ClickHouse alone.
  {from: '/docs/user-guide/guides/schema-validation', to: clickhouse},
  // The builder is the one public way to assemble a pipeline (ADR-0119).
  {from: '/docs/user-guide/guides/manual-assembly', to: '/docs/user/guides/assembling-a-pipeline'},
  // Both features were removed. The work feed does their job.
  {from: '/docs/user-guide/concepts/work-assignment', to: '/docs/user/concepts/work-feed'},
  {from: '/docs/user-guide/connectors/coordination/nats', to: `${connectors}/feeds`},
  // The design document became the Concepts section, the records and the invariants.
  {from: '/docs/DESIGN', to: '/docs/user/concepts'},
  // Each loose file moved to the guide for its reader.
  {from: '/docs/METRICS', to: '/docs/user/reference/metrics'},
  {from: '/docs/INVARIANTS', to: '/docs/developer/invariants'},
  // The developer guide was rewritten under new names.
  {from: '/docs/developer/testing', to: '/docs/developer/writing-a-test'},
  {from: '/docs/developer/benchmarks-and-fuzzing', to: '/docs/developer/performance'},
  {from: '/docs/developer/per-record-path', to: '/docs/developer/performance'},
  {from: '/docs/developer/code-style', to: '/docs/developer/code-and-comments'},
  {from: '/docs/developer/reading-a-review', to: '/docs/developer/before-review'},
  // The benchmark removed both systems before it measured them.
  {from: '/benchmarks/systems/iggy', to: '/benchmarks'},
  {from: '/benchmarks/systems/redpanda-connect', to: '/benchmarks'},
  // One record replaced these six before a release held them (ADR-0134).
  {from: '/docs/adr/a-changed-clickhouse-placement-fails-the-run-through-a-sink-check', to: readiness},
  {from: '/docs/adr/a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound', to: readiness},
  {from: '/docs/adr/a-moved-clickhouse-replica-fails-the-run-while-another-fails', to: readiness},
  {from: '/docs/adr/a-clickhouse-re-read-ends-within-the-check-round', to: readiness},
  {from: '/docs/adr/a-clickhouse-sink-asks-its-replicas-up-to-32-at-once', to: readiness},
  {from: '/docs/adr/a-sink-reads-ready-while-every-shard-has-a-replica-that-answers', to: readiness},
  {from: '/docs/adr/a-sink-reads-ready-by-shard-and-its-check-fails-the-run-only-on-a-change', to: readiness},
];

/**
 * Directories, where one pattern redirects every page below `from`. `pages`
 * lists the pages the directory had when it moved, so the build fails when one
 * of them has nowhere to go. A page that moves again gets an entry in `moved`.
 */
const directories = [
  {
    from: '/docs/user-guide',
    to: '/docs/user',
    pages: [
      'concepts',
      'concepts/architecture',
      'concepts/backpressure',
      'concepts/delivery-guarantees',
      'concepts/error-handling',
      'concepts/multi-sink',
      'concepts/sink-sharding',
      'concepts/work-feed',
      'connectors',
      'connectors/feeds',
      'connectors/feeds/kafka',
      'connectors/feeds/sqs',
      'connectors/formats',
      'connectors/formats/avro',
      'connectors/formats/csv',
      'connectors/formats/json',
      'connectors/memory',
      'connectors/sinks',
      'connectors/sinks/clickhouse',
      'connectors/sinks/clickhouse/aggregating-mergetree',
      'connectors/sinks/clickhouse/column-types',
      'connectors/sinks/clickhouse/distributed-parity',
      'connectors/sinks/clickhouse/multi-table',
      'connectors/sinks/clickhouse/native-format',
      'connectors/sinks/clickhouse/performance-tuning',
      'connectors/sinks/clickhouse/permissions',
      'connectors/sinks/clickhouse/schema-validation',
      'connectors/sinks/kafka',
      'connectors/sources',
      'connectors/sources/datagen',
      'connectors/sources/kafka',
      'connectors/sources/s3',
      'deployment',
      'deployment/docker',
      'deployment/monitoring',
      'deployment/scaling-out',
      'deployment/tuning',
      'extending',
      'extending/contracts',
      'extending/custom-deserializer',
      'extending/custom-feed',
      'extending/custom-format',
      'extending/custom-operators',
      'extending/custom-sink',
      'extending/custom-source',
      'extending/instrumenting-connectors',
      'extending/vendor-clients',
      'getting-started',
      'getting-started/first-pipeline',
      'getting-started/installation',
      'getting-started/quickstart',
      'guides',
      'guides/assembling-a-pipeline',
      'guides/configuring-pipelines',
      'guides/graceful-shutdown',
      'guides/securing-connections',
      'guides/testing-pipelines',
      'reference',
      'reference/compatibility',
      'reference/configuration',
      'reference/glossary',
    ],
  },
];

module.exports = {moved, directories};
