<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)"
          srcset="https://raw.githubusercontent.com/spate-etl/spate/main/website/static/img/brand/wordmark-dark.png">
  <source media="(prefers-color-scheme: light)"
          srcset="https://raw.githubusercontent.com/spate-etl/spate/main/website/static/img/brand/wordmark.png">
  <img alt="spate"
       src="https://raw.githubusercontent.com/spate-etl/spate/main/website/static/img/brand/wordmark.png"
       width="300">
</picture>

**At-least-once streaming ETL for Rust.**

Built for a production workload at tens of millions of events a second.

[![crates.io](https://img.shields.io/crates/v/spate.svg)](https://crates.io/crates/spate)
[![CI](https://img.shields.io/github/actions/workflow/status/spate-etl/spate/ci.yml?branch=main&label=CI)](https://github.com/spate-etl/spate/actions/workflows/ci.yml?query=branch%3Amain)
[![coverage](https://img.shields.io/codecov/c/github/spate-etl/spate?branch=main)](https://app.codecov.io/gh/spate-etl/spate)
[![docs.rs](https://img.shields.io/docsrs/spate)](https://docs.rs/spate)
[![MSRV](https://img.shields.io/crates/msrv/spate)](https://blog.rust-lang.org/)
[![OpenSSF Scorecard](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fapi.scorecard.dev%2Fprojects%2Fgithub.com%2Fspate-etl%2Fspate&query=%24.score&label=openssf%20scorecard&suffix=%20%2F%2010&color=blue)](https://scorecard.dev/viewer/?uri=github.com/spate-etl/spate)

[Documentation](https://spate.kainth.dev/) ·
[Benchmarks](https://spate.kainth.dev/benchmarks) ·
[Quickstart](https://spate.kainth.dev/docs/user/getting-started/quickstart)
· [Examples](crates/spate/examples) ·
[Changelog](CHANGELOG.md)

</div>

---

Spate is for teams that load millions of events a second into an analytical
store and must keep compute costs low. A pipeline is one Rust binary, and you do
not operate a cluster.

## Why Spate

- **It uses little compute for each record.** The Rust compiler turns your
  operators into one loop. The operator chain adds no memory allocation per
  record. A source, a deserializer or your own functions can still allocate. The
  [benchmarks](https://spate.kainth.dev/benchmarks) show the results and the method.
- **You do not write the delivery code.** Spate saves the position of a source
  only after the sink writes the records, or after your pipeline drops them on
  purpose.
- **A slow destination does not break the source.** When the sink cannot keep
  up, Spate pauses reading but continues to poll. A message broker therefore
  keeps the consumer in its group.
- **Your transform is ordinary Rust.** You use your own types, your own tests
  and your usual profiler.

[Why I built Spate](https://spate.kainth.dev/blog/why-i-built-spate) tells the
story behind the project.

## Try it

The first example runs a whole pipeline in memory. It needs Rust and no other
service:

```sh
git clone https://github.com/spate-etl/spate
cd spate
cargo run -p spate --example memory_pipeline
```

The [quickstart](https://spate.kainth.dev/docs/user/getting-started/quickstart)
explains this example step by step.

To use Spate in your own project, add the crate and the connectors you need:

```toml
[dependencies]
spate = { version = "0.6", features = ["kafka", "clickhouse", "avro"] }
```

No connector is on by default, so you compile only the ones you choose.

## A pipeline

You write the transform in Rust. A YAML file configures the connectors and the
tuning. This complete program uses a test source and a test sink:

```rust,no_run
use spate::prelude::*;
use spate_test::{TestDeserializer, TestEncoder, capture_sink, scripted_source};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = PipelineConfig::from_str(
        "pipeline: { name: demo, threads: 1 }\n\
         checkpoint: { interval: 100ms }\n\
         source: { scripted: {} }\n\
         sink: { capture: {} }",
    )?;
    let (source, _handle) = scripted_source();
    let (sink, _script) = capture_sink(1, 1);

    let report = Pipeline::from_config(config)?
        .sink(sink)?
        .chains(|ctx| {
            // The sink's YAML `chunk:` block, or the default.
            let chunk_cfg = ctx.chunk();
            chain_owned::<Vec<u8>, _>(TestDeserializer::split_on(b','), &ctx.pipeline, "main")
                .filter(|word: &Vec<u8>| !word.is_empty())
                .map(|word: Vec<u8>| word.to_ascii_uppercase())
                .sink(TestEncoder, KeyHashRouter, chunk_cfg, ctx.queues, ctx.budget)
                .build()
        })
        .run(source)?;

    report.log();
    std::process::exit(report.exit_code());
}
```

To connect real systems, replace the test source, the test sink and their
formats. The operators between them do not change.

`run` blocks until the pipeline stops. When the process receives a stop signal,
Spate takes no new work. It writes the records it already holds, within a time
limit that you set.

The [examples](crates/spate/examples/README.md) include complete production
pipelines, backfills and custom connectors.

## Is Spate a good fit?

Spate is a good fit if:

- you move a large volume of data, and compute is a real part of the cost
- your transform belongs in compiled code
- your team can build and operate a Rust service

Check these limits before you start:

- Spate has no SQL, materialized views or time windows. It also has no built-in
  state for each key. Your destination might provide these.
- Delivery is at-least-once. No setting makes it exactly-once.
- Each pipeline is Rust code that you build, deploy and maintain.

## Delivery guarantees

Delivery is at-least-once. This holds when partitions move between consumers,
when a pipeline stops and when it crashes.

**Some records can arrive twice.** After a crash, Spate reads again from the last
saved position. Some of those records can already be in the destination, so design
your tables to accept duplicates.

[Delivery guarantees](https://spate.kainth.dev/docs/user/concepts/delivery-guarantees)
explains how this works. It also links to the cases where a source or a feed can
lose a record.

## How it works

One process runs one pipeline:

1. **Extract.** Pipeline threads share the partitions of the source. Each thread
   reads its own partitions.
2. **Transform.** The same thread decodes each record and runs your operators.
   If a record fails, Spate skips it or stops the pipeline, as you choose.
   Metrics count both.
3. **Load.** The thread puts the encoded records into a queue for each shard of
   the destination. Workers write them in batches and retry a failed write.
4. **Commit.** When the destination confirms a batch, Spate can move the saved
   position of the source forward.

Each shard queue has a size limit. If the destination is slow, the queue fills
and Spate pauses the source, so waiting records do not fill the memory.

[Architecture](https://spate.kainth.dev/docs/user/concepts/architecture) has the
details. The [invariants](docs/developer/11-invariants.md) state the properties
that the engine must keep.

## Connectors

- **Sources** include Kafka and S3.
- **Sinks** include ClickHouse and Kafka.
- **Formats** include Avro, JSON and CSV.
- **Feeds** include Amazon SQS and Kafka. A feed tells a source which objects to
  read.

The [connectors page](https://spate.kainth.dev/connectors) lists every connector,
with the planned ones. If yours is not there, you can
[write it](https://spate.kainth.dev/docs/user/extending) against the same public
traits.

## Running it in production

- **Deploy** one binary and one YAML file. The
  [deployment guide](https://spate.kainth.dev/docs/user/deployment) covers containers,
  Kubernetes and tuning.
- **Scale out** with more replicas of the same binary. If the source is a message
  broker, the broker divides the partitions between them. If the source reads
  objects from storage, it takes its work from a feed, and the replicas share that
  feed.
  [Scaling out](https://spate.kainth.dev/docs/user/deployment/scaling-out) explains
  both.
- **Monitor** with Prometheus metrics and with health and readiness probes.
  [Monitoring](https://spate.kainth.dev/docs/user/deployment/monitoring) suggests the
  first alerts to set.

## Status

Spate is in active development, and its version is 0.x. A minor release can
contain breaking changes, and the [changelog](CHANGELOG.md) marks each one. Only
the newest minor release is supported.

## Documentation

- [User guide](https://spate.kainth.dev/docs/user) — concepts, guides, connectors and
  deployment.
- [API reference](https://docs.rs/spate) — every public type.
- [Decision records](docs/adr/README.mdx) — why Spate is designed this way, and
  which alternatives were rejected.
- [Developer guide](docs/developer/README.md) — how to build, test and measure
  Spate.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) says what to work on and how a change lands.
[AI_POLICY.md](AI_POLICY.md) applies to every contribution. The
[Code of Conduct](CODE_OF_CONDUCT.md) applies everywhere in the project.

If you find a vulnerability, report it through a
[private advisory](https://github.com/spate-etl/spate/security/advisories/new)
and never in a public issue. [SECURITY.md](SECURITY.md) has the details.

## License

Copyright 2026 Marcus Kainth.

Spate has the Apache License, Version 2.0. See [LICENSE](LICENSE).

[THIRD-PARTY.md](THIRD-PARTY.md) lists the licenses of the dependencies. Most
crates include their own notice in their published source.

You contribute under the same license, as Apache-2.0 §5 says. There is no CLA to
sign.
