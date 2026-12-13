---
title: Pausing a librdkafka partition drops its prefetch
description: "Pausing a partition in librdkafka discards its prefetch. Behind a slow sink, a Kafka source fetched each message about twice; a 2 s wait fixed it."
slug: kafka-pause-prefetch
authors: [marcus]
tags: [engineering]
---

Behind a sink with a slow-write tail, Spate's Kafka source received about two
messages from the broker for every row the sink wrote, and the sink wrote about
145,000 rows a second when it could take 340,000. Each backpressure pause called
librdkafka's `pause`, and librdkafka throws away the messages a paused partition
has already fetched, so each resume fetched them again. The Kafka source now
pauses a partition at the consumer only once 2 seconds have passed since a pause
with no poll of the lane. On the same rig it received about one message per row
written, and the sink wrote 301,000 to 353,000 rows a second.

<!-- truncate -->

## Two messages fetched for every row written

I measured the refetch on one laptop, an Apple M5 Max, with a single Apache
Kafka 4.4.0 broker in Docker beside the pipeline. A producer wrote 256-byte rows
into a topic with 8 partitions, and the pipeline read them on 2 pipeline threads
into a model sink. The sink had one shard with 2 write permits, and each write
of 50,000 rows took 256 ms, with one write in 20 taking four times as long. This
meant the sink could take about 340,000 rows a second on average. The rig picks
the slow writes at random, one in 20 on average, so a 30-second window with
fewer of them can run a little above that. Each combination of producer rate and
`backpressure.min_pause` ran three times, and each run was measured over a
30-second window after 15 seconds of warm-up.

With the producer at twice that rate, the sink wrote 142,000 to 149,000 rows a
second. Over the same windows the client received 1.78 to 2.02 messages from the
broker for each row the sink wrote. The count comes from
`spate_kafka_source_rx_messages_total`, the metric that reports librdkafka's own
`rxmsgs` statistic. In an earlier run of the same rig with 1 ms writes, the
runtime never paused, so the client received each message once.

The rig is a harness of my own and sits in none of Spate's benchmark tiers. Its
rates are wall-clock figures from a laptop, and they show a source held to less
than half of what its sink could take.

## Why the pipeline paused several times a second

Spate pauses the lanes of a pipeline thread while a sink shard waits for a write
permit, and the [Backpressure](/docs/user-guide/concepts/backpressure) page sets
out when. A pause raised this way now ends once no shard waits for a permit
([#2408](https://github.com/spate-etl/spate/pull/2408)). Because each pause
ended as soon as no shard waited, the slow tail produced 60 to 62 pauses in each
30-second window, and a pause lasted 0.21 to 0.24 seconds on average.

A paused lane delivers nothing, because the pipeline thread stops polling it at
once. Before the 2-second wait, the Kafka source also paused the partitions
behind the lane, with one call to `consumer.pause` on each consumer that owned
them.

## What librdkafka does when you pause a partition

The comment on `rd_kafka_pause_partitions` in `rdkafka.h` says that it will
"Pause producing or consumption for the provided list of partitions", and that
success or error comes back for each partition. The comment does not mention the
messages the pause throws away.

Inside librdkafka 2.16.0, a pause bumps the partition's op version
([`rdkafka_partition.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_partition.c#L2017-L2060)),
so every message already in the partition's fetch queue now carries an old
version. Before its next fetch, the fetcher sees the new version and purges the
old messages, then starts again from the position after the last message the
application took
([`rdkafka_fetcher.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_fetcher.c#L3714-L3747)).
This means everything the partition had prefetched is fetched a second time.

librdkafka's mock cluster reproduces the refetch with no broker to run. The
program below writes 1,000 messages, reads them all once, and then reads them
again in a new group with one `pause` and an immediate `resume` after the first
message. librdkafka's `rxmsgs` statistic counts the messages the client received
from the broker, so you can watch the same number in any librdkafka client that
sets `statistics.interval.ms`.

```toml
[dependencies]
rdkafka = "0.40"
```

```rust
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{ClientConfig, ClientContext, Offset};
use rdkafka::{Statistics, TopicPartitionList};

const TOPIC: &str = "events";
const MESSAGES: usize = 1000;

/// Keeps the client's `rxmsgs` from its latest statistics snapshot.
#[derive(Default)]
struct Received(AtomicI64);

impl ClientContext for Received {
    fn stats(&self, stats: Statistics) {
        self.0.store(stats.rxmsgs, Ordering::SeqCst);
    }
}

impl ConsumerContext for Received {}

/// Reads every message once, with a pause and a resume after the
/// first when `pause` is set, and returns how many messages the
/// client received.
fn received(brokers: &str, group: &str, pause: bool) -> i64 {
    let consumer: BaseConsumer<Received> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .set("statistics.interval.ms", "100")
        .create_with_context(Received::default())
        .expect("consumer");
    let mut partitions = TopicPartitionList::new();
    partitions
        .add_partition_offset(TOPIC, 0, Offset::Beginning)
        .expect("partition");
    consumer.assign(&partitions).expect("assign");

    let mut delivered = 0;
    while delivered < MESSAGES {
        if consumer.poll(Duration::from_millis(100)).is_none() {
            continue;
        }
        delivered += 1;
        if pause && delivered == 1 {
            // Let the fetcher queue the other 999 messages, then
            // pause and resume at once.
            std::thread::sleep(Duration::from_millis(500));
            consumer.pause(&partitions).expect("pause");
            consumer.resume(&partitions).expect("resume");
        }
    }
    // Serve statistics snapshots taken after the last delivery.
    let until = Instant::now() + Duration::from_millis(500);
    while Instant::now() < until {
        consumer.poll(Duration::from_millis(100));
    }
    consumer.context().0.load(Ordering::SeqCst)
}

fn main() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    cluster.create_topic(TOPIC, 1, 1).expect("topic");
    let brokers = cluster.bootstrap_servers();

    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .expect("producer");
    for i in 0..MESSAGES {
        let payload = i.to_string();
        producer
            .send(BaseRecord::<(), _>::to(TOPIC).payload(&payload))
            .expect("send");
    }
    producer.flush(Duration::from_secs(10)).expect("flush");

    println!("{MESSAGES} messages delivered to the application");
    let plain = received(&brokers, "a", false);
    let paused = received(&brokers, "b", true);
    println!("without a pause: {plain} received from the broker");
    println!("with one pause:  {paused} received from the broker");
}
```

```text
1000 messages delivered to the application
without a pause: 1000 received from the broker
with one pause:  1999 received from the broker
```

One pause cost 999 messages: everything after the first was fetched twice. A
pipeline that pauses 60 times in 30 seconds fetches again whatever each
partition had prefetched, on every one of those pauses.

## Why the source still pauses at the consumer

A paused lane already delivers nothing, so dropping the call to `consumer.pause`
would remove the refetch, but a topic with aborted transactions would then fetch
without a bound. librdkafka stops fetching for a partition once its queue
reaches `queued.min.messages` or `queued.max.messages.kbytes`. It drops an
aborted transaction's records as it parses a fetch response, and keeps the whole
response until the transaction's marker is polled. That response counts for
almost nothing against either limit, so a partition that nothing polls on keeps
fetching, and the memory it holds has no bound.

I measured that growth when I added a pause for a partition held at the
checkpoint ceiling
([ADR-0107](/docs/adr/a-partition-held-at-the-pending-ceiling-is-paused-at-its-source)).
A producer aborted 360 transactions, each 900 kB in size, behind a partition the
pipeline had stopped polling. With the call to `pause` removed, resident memory
grew by 321,440 KiB, about 314 MiB. With the pause in place, it grew by under 1
MiB. Each figure comes from one run against Apache Kafka in a container. The
[transaction
markers](/docs/user-guide/connectors/sources/kafka#transaction-markers) section
of the Kafka source page covers how the source reads them.

## Why the Kafka source waits 2 seconds

I made the Kafka source wait before pausing at the consumer because the refetch
is a cost of the Kafka client alone, so the fix belongs in the Kafka source, and
the `Source` contract that every connector implements stays as it was. The
source records when each partition's client pause falls due, and pauses it at
the consumer only then. A resume that arrives first makes no call to librdkafka,
so the partition keeps its prefetch, and the source keeps the time the pause
began until the pipeline thread polls the lane again.

I chose 2 seconds because it outlasts the pauses the rig measured. An average
pause lasted about 0.22 seconds, and the slowest write, four times 256 ms, took
about 1 second, so a pause behind even a slow write ends before it reaches the
consumer. The rig records only the average pause, so it cannot show what share
of pauses end within 2 seconds.

I weighed four other ways to set the wait, and
[ADR-0115](/docs/adr/a-kafka-source-pauses-its-client-after-two-seconds) records
them:

- Waiting for `backpressure.min_pause` saves little at small values, because at
  a `min_pause` of 50 ms most of the measured pauses would still outlast the
  wait and purge.
- A wait in the runtime would delay the pause of every source, and the S3 and
  datagen sources pause by setting a flag, so a wait would not save them a
  refetch.
- Telling the source why a lane is paused, and pausing at the consumer only at
  the checkpoint ceiling, would leave a long backpressure pause with no bound on
  a topic with aborted transactions.
- A configuration key would let you change the wait, and there's no evidence
  that anyone needs that configuration today.

## A lane no thread reached kept fetching

The first version of the Kafka source's 2-second wait
([#2417](https://github.com/spate-etl/spate/pull/2417)) lasted five hours on
`main` before a second change
([#2428](https://github.com/spate-etl/spate/pull/2428)) closed a gap in it. A
partition that is neither paused at the consumer nor polled takes in aborted
records without limit. Before the wait, every pause purged the partition, so
each such stretch ended at the next pause. The first version started a new
2-second wait on every pause, so a partition that kept being paused before its
wait ran out was never paused at the consumer.

A pipeline thread polls its lanes one at a time, round-robin. Under a sink that
pauses and resumes the thread several times a second, a lane can be resumed and
paused again before its turn comes. A lane the thread did not reach could keep
fetching for as long as the pauses kept coming.

The source now counts the time from the first pause after the lane's last poll,
across any pauses the runtime lifted in between
([ADR-0116](/docs/adr/a-kafka-source-counts-unpolled-time-toward-its-client-pause)).
To do that, each lane counts its polls, and a pause records its instant and the
count, so a later pause with the count unchanged keeps the earlier instant. A
lane polled between short pauses still keeps its prefetch. The cost on the read
path is one relaxed atomic increment per batch.

## One message fetched per row after the change

The laptop rig ran three times per arm against the first version of the 2-second
wait, at `backpressure.min_pause` values of 500 ms and 50 ms. The second change
affects only a lane that goes unpolled between pauses, and I did not measure it
on the rig.

The client received about one message per row written:

| Producer rate | `min_pause` | Messages per row, before | After |
| --- | --- | --- | --- |
| 2× the sink | 500 ms | 1.87–2.02 | 1.00–1.02 |
| 2× the sink | 50 ms | 1.78–1.97 | 1.00–1.08 |
| 80% of the sink | 500 ms | 1.89–1.99 | 0.98–1.00 |
| 80% of the sink | 50 ms | 1.87–1.97 | 0.99–1.00 |

The sink wrote about twice as many rows a second:

| Producer rate | `min_pause` | Rows a second, before | After |
| --- | --- | --- | --- |
| 2× the sink | 500 ms | 143k–149k | 338k–353k |
| 2× the sink | 50 ms | 142k–149k | 301k–351k |
| 80% of the sink | 500 ms | 142k–147k | 273k–278k |
| 80% of the sink | 50 ms | 142k–147k | 273k–278k |

At twice the sink's rate the source fell behind in every run, and the sink wrote
338,000 to 353,000 rows a second at 500 ms and 301,000 to 351,000 at 50 ms,
against the 340,000 it can take on average. With the producer at 80% of what the
sink could take, the source fell behind in every run before the change and in
none after it. A count just under 1.00 comes from rows fetched before the window
opened. Pauses per window rose at twice the sink's rate, to 381–410 at 500 ms,
because the source now keeps the sink busy.

Spate's own test of a single pause, `a_short_pause_keeps_the_prefetch`, reads a
first batch of 64 messages from a partition of 1,000, then pauses and resumes at
once. Before the change the client received 1,936 messages. It now receives
1,000.

## What the 2-second wait costs

For 2 seconds after the runtime pauses a lane, the partition keeps fetching up
to librdkafka's limits, and aborted records are not counted against them. I
measured that window with a producer writing about 4.2 MB a second of aborted
transactions behind a partition held at the checkpoint ceiling. Between the
ceiling and the client pause, the client took in 1.8 MB before the change and
9.9 MB after it, and each figure comes from one run. Because the window ends,
the client holds at most what the producer writes in those seconds.

The pause at the checkpoint ceiling now reaches the consumer up to
`backpressure.min_pause` plus 2 seconds after the partition reaches the ceiling,
and later when a pass of the source's control loop runs long. This means
`spate_checkpoint_ceiling_pauses_total` also counts ceiling pauses that never
reach the consumer, because the runtime lifted them within 2 seconds.

A lane that the runtime has resumed and the pipeline thread has not polled yet
still takes in aborted records with no bound in time. The source has no pause
for that lane, and had none before the 2-second wait either. I took no memory
figure under pauses that come and go several times a second.

The change ships in Spate 0.6. If your Kafka source pauses often behind a slow
sink, [Backpressure: pause and
resume](/docs/user-guide/connectors/sources/kafka#backpressure-pause-and-resume)
on the Kafka source page shows when a pause reaches the consumer, and what the
partition holds until it does.

