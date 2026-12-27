// The old address of each page that moved. A published crate's docs cannot be
// edited, so an entry stays for as long as a release links to it.

const connectors = '/docs/user-guide/connectors';
const clickhouse = `${connectors}/sinks/clickhouse`;
const readiness = '/docs/adr/a-sink-reads-ready-by-shard-and-its-check-fails-the-run-only-on-a-change';

/** One page each. */
const moved = [
  // Connectors are grouped by role.
  {from: '/docs/user-guide/connectors/kafka', to: `${connectors}/sources/kafka`},
  {from: '/docs/user-guide/connectors/kafka-sink', to: `${connectors}/sinks/kafka`},
  {from: '/docs/user-guide/connectors/clickhouse', to: clickhouse},
  {from: '/docs/user-guide/connectors/clickhouse/aggregating-mergetree', to: `${clickhouse}/aggregating-mergetree`},
  {from: '/docs/user-guide/connectors/clickhouse/distributed-parity', to: `${clickhouse}/distributed-parity`},
  {from: '/docs/user-guide/connectors/clickhouse/multi-table', to: `${clickhouse}/multi-table`},
  {from: '/docs/user-guide/connectors/clickhouse/native-format', to: `${clickhouse}/native-format`},
  {from: '/docs/user-guide/connectors/clickhouse/performance-tuning', to: `${clickhouse}/performance-tuning`},
  {from: '/docs/user-guide/connectors/clickhouse/permissions', to: `${clickhouse}/permissions`},
  {from: '/docs/user-guide/connectors/avro', to: `${connectors}/formats/avro`},
  // The page covered ClickHouse alone.
  {from: '/docs/user-guide/guides/schema-validation', to: `${clickhouse}/schema-validation`},
  // The builder is the one public way to assemble a pipeline (ADR-0119).
  {from: '/docs/user-guide/guides/manual-assembly', to: '/docs/user-guide/guides/assembling-a-pipeline'},
  // Both features were removed. The work feed does their job.
  {from: '/docs/user-guide/concepts/work-assignment', to: '/docs/user-guide/concepts/work-feed'},
  {from: '/docs/user-guide/connectors/coordination/nats', to: `${connectors}/feeds`},
  // The design document became the Concepts section, the records and the invariants.
  {from: '/docs/DESIGN', to: '/docs/user-guide/concepts'},
  // The developer guide was rewritten under new names.
  {from: '/docs/developer/testing', to: '/docs/developer/writing-a-test'},
  {from: '/docs/developer/benchmarks-and-fuzzing', to: '/docs/developer/performance'},
  {from: '/docs/developer/per-record-path', to: '/docs/developer/performance'},
  {from: '/docs/developer/code-style', to: '/docs/developer/code-and-comments'},
  {from: '/docs/developer/reading-a-review', to: '/docs/developer/before-review'},
  // One record replaced these six before a release held them (ADR-0134).
  {from: '/docs/adr/a-changed-clickhouse-placement-fails-the-run-through-a-sink-check', to: readiness},
  {from: '/docs/adr/a-clickhouse-cluster-listing-fewer-shards-holds-readiness-for-a-bound', to: readiness},
  {from: '/docs/adr/a-moved-clickhouse-replica-fails-the-run-while-another-fails', to: readiness},
  {from: '/docs/adr/a-clickhouse-re-read-ends-within-the-check-round', to: readiness},
  {from: '/docs/adr/a-clickhouse-sink-asks-its-replicas-up-to-32-at-once', to: readiness},
  {from: '/docs/adr/a-sink-reads-ready-while-every-shard-has-a-replica-that-answers', to: readiness},
];

/**
 * Directories, where one pattern redirects every page below `from`. `pages`
 * lists the pages the directory had when it moved, so the build fails when one
 * of them has nowhere to go. A page that moves again gets an entry in `moved`.
 */
const directories = [];

module.exports = {moved, directories};
