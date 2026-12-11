**Breaking:** **The S3 source reads its connection from an `s3` store** (`spate-object-store`)

An `s3` store under `stores:` holds the S3 client's settings: `object_store`, the map of `object_store` options the source's `store` key held, and `tls`. The `s3` source section names the store with `store:` beside `s3:`. A source over an `s3://`, `s3a://`, or AWS or R2 `https://` URL must name one, and an empty store, `s3: {}`, takes its credentials and region from the environment. A source over a `file://` URL may name one, which then builds the store of an `s3://` job location.

```yaml
stores:
  exports:
    s3:
      object_store: { region: eu-west-2 }
source:
  s3: { url: "s3://my-bucket/exports/" }
  store: exports
```

`store` and `tls` inside the `s3:` body fail at load as unknown fields. A store's errors name its keys, such as `stores.exports.s3.object_store."endpont"`. An `object_store` key the S3 client does not know fails at load whatever URL the source reads; in previous versions it was checked only under an S3 URL. `tls.root_ca` beside a `file://` URL now loads; in previous versions it was refused.

`S3StoreConfig` is exported from `spate::s3`, and from `spate_object_store::s3` with the `s3` feature alone. Its `object_store` map holds `Secret` values, which print as `<redacted>`: read one with `Secret::expose`, and set one from a `&str` or a `String` with `.into()`. `ObjectSourceConfig` no longer has the `store` and `tls` fields.
