**A `kafka` store takes a private CA in `tls.root_ca`** (`spate-kafka`)

The `kafka` store that the Kafka source, sink and feed read accepts core's `tls: { root_ca }` key, as the `s3` and `clickhouse` stores and the SQS connectors do. The file's certificates are trusted in addition to the system roots. The key needs the `kafka-tls` feature and `security.protocol` set to `ssl` or `sasl_ssl` in the store's `rdkafka`, and while it is set the store's `rdkafka` refuses `ssl.ca.location`, `ssl.ca.pem`, `ssl.ca.certificate.stores` and `enable.ssl.certificate.verification`.

A `security.protocol` with leading whitespace is now read as librdkafka reads it, for the plaintext-credential warning and the `kafka-tls` check.
