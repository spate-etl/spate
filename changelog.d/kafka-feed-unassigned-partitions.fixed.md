**The Kafka feed repairs a group that left partitions without an owner** (`spate-kafka`)

A Kafka feed no longer waits without end when its group assigned some partitions of the work or retry topic to no worker. Each broker learns of a new topic on its own, so a group can work out its assignment from a broker that does not know the topic yet. In previous versions, the units on those partitions waited until a worker joined or left the group, and the log had no warning.

The feed now asks the group who owns each partition, 5 seconds after an assignment. After a check that does not find an owner for every partition, the wait doubles, up to 60 seconds. If a partition has no owner, the feed logs a `WARN`, and one worker leaves the group and joins it again. The group then assigns every partition again. This is a rebalance, so each unit in progress is read again and uses one attempt.

If five assignments in a row are repaired and the next one still leaves a partition without an owner, the feed stops with an error that names the partitions.
