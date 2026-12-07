/** The connector inventory the homepage renders. One entry per crate, as the README's table. */
export type Connector = {
  name: string;
  role: 'source' | 'sink' | 'source · sink' | 'source · sink · feed' | 'format' | 'feed';
  crate: string;
  feature: string;
  summary: string;
  docs: string;
};

export const CONNECTORS: Connector[] = [
  {
    name: 'Kafka',
    role: 'source · sink · feed',
    crate: 'spate-kafka',
    feature: 'kafka',
    summary: 'One consumer per process by default; partitions fan across pipeline threads as zero-copy lanes. The feed commits a unit once every record is written.',
    docs: '/docs/user-guide/connectors/sources/kafka',
  },
  {
    name: 'ClickHouse',
    role: 'sink',
    crate: 'spate-clickhouse',
    feature: 'clickhouse',
    summary: 'Native or RowBinary encoded on pipeline threads; one deduplication-tokened INSERT per batch.',
    docs: '/docs/user-guide/connectors/sinks/clickhouse',
  },
  {
    name: 'S3',
    role: 'source',
    crate: 'spate-object-store',
    feature: 's3',
    summary: 'Reads objects and byte ranges as work units from a feed, pinned to ETags; a bounded backfill ends on its own.',
    docs: '/docs/user-guide/connectors/sources/s3',
  },
  {
    name: 'SQS',
    role: 'feed',
    crate: 'spate-sqs',
    feature: 'sqs',
    summary: 'Work units in a standard queue, renewed while read and deleted once every record is written.',
    docs: '/docs/user-guide/connectors/feeds/sqs',
  },
  {
    name: 'Avro',
    role: 'format',
    crate: 'spate-avro',
    feature: 'avro',
    summary: 'Confluent wire format; schema-registry fetches never block a pipeline thread.',
    docs: '/docs/user-guide/connectors/formats/avro',
  },
  {
    name: 'CSV and TSV',
    role: 'format',
    crate: 'spate-csv',
    feature: 'csv',
    summary: 'Quote- and escape-aware framers, typed or untyped rows, with ClickHouse field rules.',
    docs: '/docs/user-guide/connectors/formats/csv',
  },
  {
    name: 'JSON',
    role: 'format',
    crate: 'spate-json',
    feature: 'json',
    summary: 'Single, NDJSON and array framings, with an optional SIMD backend.',
    docs: '/docs/user-guide/connectors/formats/json',
  },
  {
    name: 'Datagen',
    role: 'source',
    crate: 'spate-datagen',
    feature: 'datagen',
    summary: 'Referentially consistent storefront events; no broker to stand up first.',
    docs: '/docs/user-guide/connectors/sources/datagen',
  },
];
