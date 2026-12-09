**Breaking:** **The Kafka sink builds through `KafkaSink::new` and `KafkaSink::from_component_config`** (`spate-kafka`)

`KafkaSink::from_component_config(section)` and `KafkaSink::new(config, store)` replace the free functions `spate_kafka::sink::from_component_config` and `spate_kafka::sink::build`, which are removed. The sources build the same way, and both are reachable from the crate root through `spate_kafka::KafkaSink`. The producers they create are unchanged.

`KafkaSinkConfig::from_component_config(section)` is new. It deserializes and validates the section without creating a producer, and its errors start at the section's path, such as `sinks.eu.kafka.topic: must not be empty`. It refuses a section that names another component, such as ``sinks.eu.s3: names `s3`, but the component reading it takes `kafka`; name it `kafka:` ``.
