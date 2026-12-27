# Pinned service images

The container suites boot real servers, and some run their clients in a pinned
image too. This tree records the image each one runs, one directory per service
and one per lane under it: a release line, or for `s3` a store:

```
ci/<service>/PRIMARY              the lane to use when nothing selects one
ci/<service>/<lane>/Dockerfile    the pin for that lane
ci/<service>/<lane>/CAPABILITIES  what the lane's server supports (optional)
ci/<service>/DOCS                 pages whose support claims the lanes back (optional)
ci/<service>/UNSUPPORTED          lanes that back no support claim (optional)
```

Each `Dockerfile` holds a single `FROM` carrying an exact release tag and the
digest that tag resolves to. The digest is the tag's image index, which each CI
architecture resolves to its own image. Nothing builds them. They exist so one
file names the image, readable by Dependabot, by the task runner, and by the
test harness.

Services and lanes are discovered from this tree. The task runner and the CI
classifier name no lane and no service beyond the one they are testing. The test
harness names none either, except the Kafka brokers and the S3 stores: each
`ci/kafka/<broker>/` lane needs that broker's startup in
`spate_test_support::KafkaBroker`, and each `ci/s3/<store>/` lane that store's
startup in `spate_test_support::S3Store`.

## Services

| Service | Lanes | Suite |
| --- | --- | --- |
| [`clickhouse`](clickhouse/README.md) | `lts-previous`, `lts`, `stable` | `spate-clickhouse`, and `spate`'s examples tier |
| [`debian`](debian/README.md) | `trixie` | `spate-kafka`'s `tls_system_ca`, as its vendored OpenSSL client image |
| [`elasticmq`](elasticmq/README.md) | `stable` | `spate-sqs`, `spate-test-support`'s smoke tests, and `spate`'s examples tier |
| [`kafka`](kafka/README.md) | `apache`, `redpanda` | `spate-kafka`, `spate`'s end-to-end suites, and `spate-test-support`'s smoke test |
| [`rust`](rust/README.md) | `stable` | `spate-kafka`'s `tls_system_ca`, as its system OpenSSL builder and client image |
| [`s3`](s3/README.md) | `rustfs`, `rgw`, `garage` | `spate-object-store`, with its throttling suite on a lane declaring `throttling`, `spate-kafka`'s notification suite on a lane declaring `notifications`, and `spate-test-support`'s smoke test |

A service's own README carries what is specific to it: which release lines it
has, or for `s3` which stores, its vendor's support window, and why those lanes.

## The convention

**Lane names describe a release line.** `lts` and `stable` mean whatever they
mean for that vendor today, so a lane keeps its name across a bump. A vendor with
no LTS line has no `lts` lane. The names are per-service and there is no shared
vocabulary to conform to. Under `ci/kafka/` a lane is a broker at its newest
release, and `SPATE_KAFKA_LANE` names a broker. Under `ci/s3/` a lane is a store
at its newest release, and `SPATE_S3_LANE` names a store.

**One environment variable per service**, `SPATE_<SERVICE>_LANE`, falling back
to the lane in `ci/<service>/PRIMARY`. Lanes are per-service, so a shared
variable would impose one vendor's release vocabulary on every other. The name
is derived from the directory, so declaring it is the directory.

**Resolving and pulling** goes through `cargo xtask container-image`:

```sh
cargo xtask container-image <service> <lane>           # print name:tag
cargo xtask container-image --ref <service> <lane>     # print name:tag@digest
cargo xtask container-image --pull <service> <lane>    # pull, re-tag, print name:tag
cargo xtask container-image --pull-all                 # every service's selected lane
cargo xtask container-image --extra-lanes <service>    # lanes needing their own CI job
cargo xtask container-image --selected-lane <service>  # print the selected lane
```

`cargo xtask integration-test` runs `--pull-all`, which walks this tree. Select a lane
through the environment:

```sh
SPATE_CLICKHOUSE_LANE=stable cargo xtask integration-test
```

`--pull` fetches by digest and re-tags locally, which is what makes a run use the
pinned bytes. An image docker already holds under that digest is re-tagged
without a request to the registry. testcontainers builds its image reference as
`name:tag` and has no digest form, and it creates the container before it pulls,
so the local tag is what it finds. `cargo xtask integration-test` runs it first,
and so does CI for a suite that does not pull its own image.

A pull that fails on a connection error, such as a reset or a timeout, or on a
500, 502, 503 or 504 from the registry runs again: three runs at most, 2 s and
then 4 s apart. Any other error, such as a digest the registry does not hold, a
denied repository or a rate limit, fails the first run. docker's message is the
only signal, so the patterns live in `TRANSIENT` and `CLOSED` in
`xtask/src/checks/container_image.rs`.

A bare `cargo nextest run --profile docker` skips that step, and testcontainers
then pulls the tag unverified. An exact release tag is not re-pushed, so the
bytes are the same; the digest is simply not checked. A suite that reads its
image with `--pull`, through `spate_test_support::container_image`, gets the
pinned digest on every run.

**Exact tags**, the vendor's full release version, so a bump diff names the
release it moved to: `YY.M.P.B` for ClickHouse, `MAJOR.POINT` for Debian,
`MAJOR.MINOR.PATCH` for ElasticMQ, Kafka and RustFS, `vMAJOR.MINOR.PATCH` for
Ceph and Garage, `MAJOR.MINOR.PATCH-bookworm` for Rust.

## Support claims

`cargo xtask tidy supported-versions` holds a page listed in `DOCS` to the lanes.
Every release line its `## Supported` table names, and every image tag its code
blocks run, must be a line some lane pins. A lane listed in `UNSUPPORTED` pins a
fixture and backs no claim, as a server the software refuses does.
Nothing else reads either file.

## What CI runs

The `containers` job runs the whole container tier on each service's primary
lane. For a service whose extra lanes `cargo xtask ci-changes` reads, any other
lane resolving to a different image gets a job of its own, one runner each. A
lane resolving to the primary lane's image is dropped, and
`cargo xtask ci-changes` logs which and why, so a service whose `stable` and
`lts` point at one release costs no extra job until they diverge.

The `containers` job runs on x86_64 and arm64; the extra lanes run on x86_64.

## Bumps

Dependabot moves the pins, with one `.github/dependabot.yml` entry per policy:
lanes held on a line share an entry and an `ignore` rule, and a lane that follows
every release gets its own. The `rust` lane shares its entry with
`examples/docker`, which pins the same image. Moving a *line* when a vendor's
support window shifts is a maintainer edit.

## When a lane goes red

The bump usually cannot be fixed inside its own pull request, so:

1. Leave the pull request open. Nothing here auto-merges, so the lane stays on
   its last green pin and no other pull request is blocked.
2. File the defect as its own issue if none is open.
3. Add an `ignore` entry to `.github/dependabot.yml` naming the exact versions,
   with a `Delete this when …` sentence and the issue number. The Rust
   workspace's `cargo` entry there is the worked example.
4. Close the bump pull request. The next run proposes the version after the
   ignored one.

## Adding a service

1. `ci/<service>/<lane>/Dockerfile` per release line you want covered, or per
   broker for `kafka` and per store for `s3`, each pinned by tag and digest, and
   a `ci/<service>/PRIMARY` naming the default. A new Kafka broker lane also adds
   its arm to `spate_test_support::Broker`, and a new S3 store lane its arm to
   `spate_test_support::Store` with its capabilities.
2. A `ci/<service>/README.md` naming those lines and the reasoning.
3. A row in the table above.
4. The suite's harness reads its manifest through the same helper.
5. `cargo xtask ci-changes` maps `ci/<service>/*` to that suite. A service with
   more than one lane the suite runs on also has its extra lanes read for the
   matrix, and a `containers.yml` job consuming them. A lane only one test boots is not read.
6. The Dependabot entries.

Steps 1 to 3 are this tree, and `cargo xtask integration-test` picks the service up from
them with no edit. Steps 5 and 6 name the service once each, because the
service-to-suite mapping and the bump policy are the two things that cannot be
derived. The [developer guide](../docs/developer/03-commands.md) needs no edit.
