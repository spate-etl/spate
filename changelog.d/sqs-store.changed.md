**Breaking:** **The SQS feed reads its connection from an `sqs` store** (`spate-sqs`)

An `sqs` store under `stores:` holds the SQS feed's connection: `region`, `endpoint` and `tls`, with the meanings and defaults they had in the feed's body. Every key is optional, so on AWS with the region in the queue URL the store is `sqs: {}`. With none of the store's identity keys set, credentials still come from the AWS SDK's default provider chain. The `feed:` section names the store with `store:` beside `sqs:`. A section that names no store, or a store of another kind, fails with an error at `feed.store`. `region`, `endpoint` and `tls` are no longer keys of the `sqs:` body, and a body that keeps one fails as an unknown field. Move them into a store:

```yaml
# before
feed:
  sqs:
    queue_url: "http://127.0.0.1:9324/000000000000/jobs"
    region: eu-west-2
    endpoint: "http://127.0.0.1:9324"

# after
stores:
  work-queue:
    sqs:
      region: eu-west-2
      endpoint: "http://127.0.0.1:9324"
feed:
  store: work-queue
  sqs:
    queue_url: "http://127.0.0.1:9324/000000000000/jobs"
```

A store's errors start at `stores.<name>.sqs`, such as `stores.work-queue.sqs.endpoint` for an endpoint that is not an `http` or `https` URL. A missing region and an unusable `tls.root_ca` fail connecting at the store's `region` and `tls.root_ca`, where they named `feed.sqs.region` and `feed.sqs.tls.root_ca`.

In code, `SqsStoreConfig` is exported from the crate root and from `spate::sqs`. Build one with `SqsStoreConfig::new()` and set its fields, or read a `stores:` entry with `SqsStoreConfig::from_component_config`. `SqsFeed::connect(config, store, io)` takes the store and reports its errors under `sqs`, such as `sqs.endpoint`. `SqsFeedConfig` no longer has `region`, `endpoint` or `tls` fields. The new `SqsFeed::from_section(section, io)` builds from the `feed:` section and the store it names.
