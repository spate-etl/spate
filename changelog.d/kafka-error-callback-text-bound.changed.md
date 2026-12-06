**Kafka clients quote at most 512 characters of librdkafka's error text** (`spate-kafka`)

The `librdkafka` warning for an error event, the Kafka feed's stop and rejection errors and its startup refusal, the Kafka sink's rejection reason, and the reasons the Kafka source and feed give for a failed poll show librdkafka's error text cut to 512 characters, with `…` where it was cut. A rejection is still recognized from the whole text. In previous versions they quoted the text whole, up to the 2,047 bytes librdkafka allows, cut on a byte with no mark.
