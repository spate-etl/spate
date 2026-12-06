**The Kafka feed quotes at most 512 characters of a topic setting** (`spate-kafka`)

The Kafka feed's startup refusals, and the lines the feed and its publisher log at connect, show a topic's `cleanup.policy` and `message.timestamp.type` cut to 512 characters, with `…` where they were cut. The checks still read the whole value. In previous versions the refusals and log lines quoted the value whole, however long the broker reported it.
