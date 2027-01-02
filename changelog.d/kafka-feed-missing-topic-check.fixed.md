**The Kafka feed asks again before it treats a topic as deleted** (`spate-kafka`)

A running Kafka feed no longer stops when one broker has not learned of a new topic yet. Each broker in a cluster learns of a topic on its own, so a job that started just after its topics were created could connect, and then stop with `Unknown topic or partition`. The feed now logs a `WARN`, asks the cluster again 5 seconds later, and stops only if the work, retry or attempt topic is still unknown. If the cluster lists the topics, the feed logs an `INFO` line and goes on.

A feed that has read a unit from the work or retry topic, or has a commit on it, stops at once when that topic is unknown, as before. If the topic was deleted and created again, the feed would read the new topic from the old offset. Any other deleted topic stops the feed about 5 seconds later than before. A bounded job fails on a deleted dead-letter topic at its next read of the topic, 15 seconds later than before.
