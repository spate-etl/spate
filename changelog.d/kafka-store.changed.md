**Breaking:** **The Kafka source, sink and feed read their connection from a `kafka` store** (`spate-kafka`)

A `kafka` store under `stores:` holds a Kafka cluster's connection: `brokers`, an `rdkafka` map of librdkafka properties that every client of the store sets, and `tls`. The Kafka source, sink and feed sections name the store with `store:` beside `kafka:`, and several sections can name one store. A section that names no store, or a store of another kind, fails with an error at `<section>.store`. `brokers` is no longer a key of the `kafka:` body, and a body that keeps it fails at load as an unknown field. Move the connection into a store:

```yaml
# before
source:
  kafka:
    brokers: kafka-1:9093
    topic: orders
    group_id: orders-etl
    rdkafka:
      security.protocol: sasl_ssl
      sasl.mechanism: SCRAM-SHA-256
      sasl.username: "${KAFKA_USER}"
      sasl.password: "${KAFKA_PASSWORD}"
sink:
  kafka:
    brokers: kafka-1:9093
    topic: orders-enriched
    rdkafka:
      security.protocol: sasl_ssl
      sasl.mechanism: SCRAM-SHA-256
      sasl.username: "${KAFKA_USER}"
      sasl.password: "${KAFKA_PASSWORD}"
      linger.ms: "20"

# after
stores:
  cluster:
    kafka:
      brokers: kafka-1:9093
      rdkafka:
        security.protocol: sasl_ssl
        sasl.mechanism: SCRAM-SHA-256
        sasl.username: "${KAFKA_USER}"
        sasl.password: "${KAFKA_PASSWORD}"
source:
  store: cluster
  kafka:
    topic: orders
    group_id: orders-etl
sink:
  store: cluster
  kafka:
    topic: orders-enriched
    rdkafka:
      linger.ms: "20"
```

Connection properties are read only from the store's `rdkafka`: `security.protocol`, `ssl.*`, `sasl.*`, `enable.ssl.*`, `enable.sasl.*`, `https.ca.*` and `enable_sasl_queue`, also under a `topic.` prefix. A component's own `rdkafka` refuses them at `<section>.rdkafka."<key>"`. In previous versions each section's `rdkafka` held them. Any other property can go in either map. The store's map is applied first, and a property that both maps set is refused at the component's key, also when the two maps spell it with two names librdkafka reads as one property. A property in the store that only one client role reads, such as the producer property `queue.buffering.max.messages` in a store a source also names, is ignored by clients of the other role, and each of those clients logs a librdkafka warning naming it. For an alias the warning names the property librdkafka maps it to, such as `queue.buffering.max.ms` for `linger.ms`.

A store's errors start at `stores.<name>.kafka`, such as `stores.cluster.kafka.brokers: must not be empty`. The store refuses a property that a component reading it owns, such as the source's `group.id`, at that position. The warning for a `sasl.password` sent over `sasl_plaintext` names the store's position, such as `stores.cluster.kafka.rdkafka."sasl.password"`, where it named the component's.

In code, `KafkaStoreConfig` is exported from the crate root and from `spate::kafka`. Build one with `KafkaStoreConfig::new(brokers)`, or read a `stores:` entry with `KafkaStoreConfig::from_component_config`. Its `rdkafka` map holds `Secret` values, which print as `<redacted>`: read one with `Secret::expose`, and set one from a `&str` or a `String` with `.into()`. `KafkaSource::new(config, store)`, `KafkaSink::new(config, store)`, `KafkaFeed::connect(config, store, io)` and `KafkaFeedPublisher::connect(config, store, io)` take the store, and report its errors under `kafka`, such as `kafka.brokers`. `KafkaSourceConfig::new(topic, group_id)` and `KafkaSinkConfig::new(topic)` no longer take the brokers, and `KafkaSourceConfig` and `KafkaSinkConfig` no longer have a `brokers` field. `KafkaSource::from_component_config` and `KafkaSink::from_component_config` read the store their section names. The new `KafkaFeed::from_section(section, io)` and `KafkaFeedPublisher::from_section(section, io)` build from the `feed:` section and the store it names.

`KafkaSourceConfig::from_component_config` refuses a section that names another component, at the section's path, such as ``source.s3: names `s3`, but the component reading it takes `kafka`; name it `kafka:` ``. In previous versions it read the body whatever component the section named.
