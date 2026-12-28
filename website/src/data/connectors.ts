/** A connector's role in a pipeline, in the order the site lists them. */
export type Role = 'source' | 'sink' | 'work queue' | 'format';

type Entry = {
  name: string;
  role: Role;
  summary: string;
  /** What the Connectors page adds to the summary. */
  note?: string;
  /** Other names for the system, which a search matches and the page does not show. */
  also?: string;
};

/** Merged, with a docs page. `since` is the first release that holds it, which can be the next one. */
export type Shipping = Entry & {crate: string; docs: string; since: string};
/** Has its own issue and a release milestone. */
type Planned = Entry & {issue: number};
/** Any other entry is a row of the tracker with no issue of its own. */
export type Connector = Shipping | Planned | Entry;

export type Status = 'ready' | 'planned' | 'open';

/** The issue that lists every candidate, and what is not planned. */
export const TRACKER = 2092;

/** Whether release `a` is `b` or an earlier one. Both are X.Y.Z. */
function reached(a: string, b: string): boolean {
  const [x, y] = [a, b].map((v) => v.split('.').map(Number));
  const i = x.findIndex((n, k) => n !== y[k]);
  return i < 0 || x[i] < y[i];
}

/** An entry's status in the release `version`, which is the one the site describes. */
export function statusOf(c: Connector, version: string): Status {
  if ('since' in c) return reached(c.since, version) ? 'ready' : 'planned';
  return 'issue' in c ? 'planned' : 'open';
}

/** The entries `version` ships. */
export function readyIn(version: string): Shipping[] {
  return CONNECTORS.filter((c): c is Shipping => 'since' in c && statusOf(c, version) === 'ready');
}

/** Where an entry leads: its docs once it has them, and otherwise the issue to read or comment on. */
export function linkOf(c: Connector): {text: string; docs: string} | {text: string; issue: number} {
  if ('docs' in c) return {text: 'Docs', docs: c.docs};
  if ('issue' in c) return {text: 'Follow', issue: c.issue};
  return {text: 'Discuss', issue: TRACKER};
}

const DOCS = '/docs/user/connectors';
const CDC = 'CDC, change data capture';
const UNTESTED_BROKERS =
  'Amazon MSK, Confluent Cloud, Azure Event Hubs, WarpStream and AutoMQ use the same protocol and are untested.';

export const CONNECTORS: Connector[] = [
  {name: 'Kafka', role: 'source', summary: 'Topics, through a consumer group. Supports Apache Kafka and Redpanda.', note: UNTESTED_BROKERS, crate: 'spate-kafka', docs: `${DOCS}/sources/kafka`, since: '0.1.0'},
  {name: 'S3', role: 'source', summary: 'Backfills and new-object notifications. Supports AWS S3, RustFS, Ceph RGW and Garage, which sends no notifications.', also: 'Amazon, gzip, zstd, Zstandard', crate: 'spate-object-store', docs: `${DOCS}/sources/s3`, since: '0.1.0'},
  {name: 'Datagen', role: 'source', summary: 'Generated storefront events for demos and tests.', crate: 'spate-datagen', docs: `${DOCS}/sources/datagen`, since: '0.2.0'},
  {name: 'Google Cloud Storage', role: 'source', summary: 'Backfills and new-object notifications from GCS.', issue: 751},
  {name: 'Azure Blob Storage', role: 'source', summary: 'Backfills and new-object notifications.', issue: 752},
  {name: 'Parquet objects', role: 'source', summary: 'Each row read as a record, through the S3 source.', issue: 1185},
  {name: 'Apache Iggy', role: 'source', summary: 'Partitioned streams.', issue: 358},
  {name: 'NATS JetStream', role: 'source', summary: 'Streams, where Kafka is not run.'},
  {name: 'PostgreSQL', role: 'source', summary: 'Changes, through logical replication.', also: CDC},
  {name: 'HTTP', role: 'source', summary: 'Events pushed by any producer.'},
  {name: 'OpenTelemetry (OTLP)', role: 'source', summary: 'Logs and metrics, over gRPC or HTTP.', also: 'OTel'},
  {name: 'Google Pub/Sub', role: 'source', summary: 'Messages from a subscription.'},
  {name: 'Amazon Kinesis', role: 'source', summary: 'Records from a data stream.', also: 'AWS'},
  {name: 'UDP and TCP sockets', role: 'source', summary: 'Flow exports and syslog.'},
  {name: 'Apache Pulsar', role: 'source', summary: 'Partitioned topics.'},
  {name: 'Elasticsearch and OpenSearch', role: 'source', summary: 'A one-off export of an index.'},
  {name: 'MySQL and MariaDB', role: 'source', summary: 'Changes, from the binlog.', also: CDC},
  {name: 'MongoDB', role: 'source', summary: 'Changes, from change streams.', also: CDC},
  {name: 'Amazon SQS', role: 'source', summary: 'Queue messages read as records.', also: 'AWS'},
  {name: 'Apache Iceberg and Delta Lake', role: 'source', summary: 'Backfills from a lakehouse table.'},
  {name: 'Local files', role: 'source', summary: 'The S3 source over a directory.'},
  {name: 'ClickHouse', role: 'source', summary: 'Reads a table, to reshape it or move it between clusters.'},
  {name: 'Redis Streams', role: 'source', summary: 'A consumer group.'},
  {name: 'RabbitMQ', role: 'source', summary: 'Queues and streams.'},
  {name: 'MQTT', role: 'source', summary: 'Device telemetry.'},
  {name: 'Amazon DynamoDB Streams', role: 'source', summary: 'Changes from a DynamoDB table.', also: `AWS, ${CDC}`},
  {name: 'HDFS', role: 'source', summary: 'Files in a Hadoop cluster.'},

  {name: 'ClickHouse', role: 'sink', summary: 'Native or RowBinary inserts, across shards and replicas.', crate: 'spate-clickhouse', docs: `${DOCS}/sinks/clickhouse`, since: '0.1.0'},
  {name: 'Kafka', role: 'sink', summary: 'Messages to a topic. Supports Apache Kafka and Redpanda.', note: UNTESTED_BROKERS, crate: 'spate-kafka', docs: `${DOCS}/sinks/kafka`, since: '0.1.0'},
  {name: 'S3 objects', role: 'sink', summary: 'NDJSON or CSV objects.', also: 'Amazon, AWS', issue: 1187},
  {name: 'Apache Iggy', role: 'sink', summary: 'Messages to a stream.', issue: 359},
  {name: 'Parquet objects', role: 'sink', summary: 'Columnar files for query engines. Follows the S3 sink.'},
  {name: 'Google Cloud and Azure objects', role: 'sink', summary: 'The S3 sink on GCS and Azure Blob Storage.'},
  {name: 'Apache Iceberg', role: 'sink', summary: 'Commits to a lakehouse table.'},
  {name: 'Elasticsearch and OpenSearch', role: 'sink', summary: 'Bulk indexing.'},
  {name: 'HTTP', role: 'sink', summary: 'Batched POST requests to any endpoint.'},
  {name: 'PostgreSQL', role: 'sink', summary: 'Bulk loads with COPY. Covers TimescaleDB.'},
  {name: 'NATS JetStream', role: 'sink', summary: 'Messages to a stream.'},
  {name: 'Apache Doris and StarRocks', role: 'sink', summary: 'Batches through Stream Load.'},
  {name: 'Google BigQuery', role: 'sink', summary: 'Rows through the Storage Write API.'},
  {name: 'Grafana Loki', role: 'sink', summary: 'Log lines.'},
  {name: 'Prometheus remote write', role: 'sink', summary: 'Metrics to any compatible store.'},
  {name: 'OpenTelemetry (OTLP)', role: 'sink', summary: 'Telemetry to any collector.', also: 'OTel'},
  {name: 'InfluxDB line protocol', role: 'sink', summary: 'Metrics to InfluxDB, QuestDB and other time-series stores.'},
  {name: 'Splunk', role: 'sink', summary: 'Events through the HTTP Event Collector.'},
  {name: 'Delta Lake', role: 'sink', summary: 'Commits to a Delta table.'},
  {name: 'Snowflake', role: 'sink', summary: 'Rows through Snowpipe Streaming.'},
  {name: 'Amazon Kinesis', role: 'sink', summary: 'Records to a data stream.', also: 'AWS'},
  {name: 'Google Pub/Sub', role: 'sink', summary: 'Messages to a topic.'},
  {name: 'Blackhole and stdout', role: 'sink', summary: 'Measures a pipeline with no store behind it.'},
  {name: 'Pulsar, RabbitMQ, Redis, MQTT and SQS', role: 'sink', summary: 'Records handed to another broker.', also: 'Amazon, AWS'},
  {name: 'MongoDB, Cassandra, ScyllaDB, DynamoDB and MySQL', role: 'sink', summary: 'Rows to an operational store.', also: 'Amazon, AWS'},
  {name: 'DuckDB', role: 'sink', summary: 'An embedded analytical file.'},

  {name: 'Amazon SQS', role: 'work queue', summary: 'A standard queue shared by every worker.', also: 'AWS', crate: 'spate-sqs', docs: `${DOCS}/feeds/sqs`, since: '0.4.0'},
  {name: 'Kafka', role: 'work queue', summary: 'A work topic with retry and dead-letter topics.', crate: 'spate-kafka', docs: `${DOCS}/feeds/kafka`, since: '0.4.0'},
  {name: 'In-process', role: 'work queue', summary: 'One process, with nothing to run.', crate: 'spate-core', docs: `${DOCS}/feeds`, since: '0.4.0'},
  {name: 'Google Pub/Sub', role: 'work queue', summary: 'Arrives with Google Cloud Storage.', issue: 751},
  {name: 'Azure Event Grid', role: 'work queue', summary: 'Arrives with Azure Blob Storage.', issue: 752},
  {name: 'NATS JetStream', role: 'work queue', summary: 'For self-hosted object stores.'},
  {name: 'RabbitMQ', role: 'work queue', summary: 'Quorum queues.'},
  {name: 'Redis Streams', role: 'work queue', summary: 'A consumer group.'},
  {name: 'PostgreSQL', role: 'work queue', summary: 'A queue in a table.'},
  {name: 'Apache Pulsar', role: 'work queue', summary: 'A shared subscription.'},
  {name: 'Apache Iggy', role: 'work queue', summary: 'Follows the source.'},

  {name: 'Avro', role: 'format', summary: 'Decode, with a schema registry.', crate: 'spate-avro', docs: `${DOCS}/formats/avro`, since: '0.1.0'},
  {name: 'JSON', role: 'format', summary: 'Decode and encode, including NDJSON.', crate: 'spate-json', docs: `${DOCS}/formats/json`, since: '0.1.0'},
  {name: 'CSV and TSV', role: 'format', summary: 'Decode and encode.', crate: 'spate-csv', docs: `${DOCS}/formats/csv`, since: '0.6.0'},
  {name: 'Protobuf', role: 'format', summary: 'Decode, with a schema registry.', issue: 1186},
  {name: 'Avro and Protobuf encoding', role: 'format', summary: 'Encode, with a schema registry.'},
  {name: 'Debezium', role: 'format', summary: 'Change events already in Kafka.', also: CDC},
  {name: 'Avro files', role: 'format', summary: 'Avro objects in storage.'},
  {name: 'Length-delimited records', role: 'format', summary: 'Protobuf and other binary records in objects.'},
  {name: 'OTLP payloads', role: 'format', summary: 'Telemetry already in Kafka.', also: 'OTel, OpenTelemetry'},
  {name: 'NetFlow, IPFIX and sFlow', role: 'format', summary: 'Network flow records.'},
  {name: 'Syslog', role: 'format', summary: 'Lines from hosts and network devices.'},
  {name: 'dnstap', role: 'format', summary: 'DNS query logs.'},
  {name: 'BMP, BGP and MRT', role: 'format', summary: 'Routing data.'},
  {name: 'MessagePack', role: 'format', summary: 'Decode and encode.'},
  {name: 'JSON Schema', role: 'format', summary: 'JSON written through a schema registry.'},
  {name: 'AWS Glue Schema Registry', role: 'format', summary: 'Avro and Protobuf topics on Amazon MSK.'},
  {name: 'Snappy, LZ4, bzip2 and xz', role: 'format', summary: 'Compressed objects. Gzip and Zstandard are ready in the S3 source.', also: 'zstd'},
  {name: 'Arrow IPC', role: 'format', summary: 'Columnar batches between processes.'},
  {name: 'ORC', role: 'format', summary: 'Older Hadoop data.'},
  {name: 'CBOR and BSON', role: 'format', summary: 'Decode.'},
  {name: "Cap'n Proto and FlatBuffers", role: 'format', summary: 'Records read without a copy.'},
  {name: 'CEF, LEEF, GELF and logfmt', role: 'format', summary: 'Security and application logs.'},
];
