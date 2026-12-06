# spate-object-store

The `object_store` client builder that the Spate pipeline framework's
object-storage connectors share. The S3 source builds every store it reads
through it. Its items are hidden and outside semver, and move with the
connectors that use them. Depend on the
[`spate`](https://crates.io/crates/spate) facade with feature `s3`.

## What a built client does

The URL's scheme picks the client: `s3://` and the other S3 URL forms build
the S3 client, and `file://` builds a local store. Any other scheme fails the
build.

An S3 client takes its settings in three layers, each replacing the one
before:

1. The `AWS_` environment, so the AWS credential chain and region resolve
   without configuration.
2. The client defaults: a 5 s connect timeout, a 30 s read timeout, idle
   connections recycled after 30 s, and the connector's `User-Agent`.
3. The connector's options. An option the S3 client does not know fails the
   build.

Every request goes through one HTTP connector. It verifies TLS against the
system trust store and the connector's `root_ca`, and marks a failed request
with where the client trusts a CA, so the connector's error for a rejected
certificate can name where to add one. It reads at most 64 KiB of a failure
answer's body. On a listing, it fails a page that repeats its continuation
token, and takes out each key `object_store` cannot address so the rest of the
page still lists.

## Related

- [`spate`](https://crates.io/crates/spate) — the facade an application depends
  on, with the Cargo snippet.
- [`spate-s3`](https://crates.io/crates/spate-s3) — the S3 source, which builds
  its stores here.
- [S3 source page](https://spate.kainth.dev/docs/user-guide/connectors/sources/s3)
  — the `store` options and `tls.root_ca`.
