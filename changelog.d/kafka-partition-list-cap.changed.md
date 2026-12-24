**Each list of partitions in a Kafka log message names at most 64** (`spate-kafka`)

A list of partitions in a Kafka source or feed message now names at most 64 and ends with a count of the rest, such as `and 36 more`. In previous versions it named every partition. A message that covers two topics has a list for each.

- **Unreadable attempt partitions:** the feed's warning gives one reason per distinct error: ``reading the watermarks of `units-attempts` partitions 0, 1 and 62 more: …``. Previously it repeated the reason and the error for each partition.
- **Attempt partitions not read in time:** the warning reads ``before reading `units-attempts` partitions 1, 2``. Previously it read ``before reading `units-attempts` partitions [1, 2]``.
- **A follower that is behind:** each partition carries its offset: ``the attempt follower did not catch up within 30s on `units-attempts` partitions 1 (read to none), 2 (read to 41)``. Previously the offsets were in a second list: ``did not catch up on `units-attempts` partitions [1, 2] within 30s; it has read them up to offsets [none, 41]``.
- **End offsets that could not be read:** the `partitions` field reads `` `units` partitions 0, 1 ``. Previously it read `[("units", 0), ("units", 1)]`.
- **Partitions paused at the client:** the `partitions` field reads `0, 1`. Previously it read `[0, 1]`.
