**Breaking:** **The SQS feed builds from a public `SqsFeedConfig`** (`spate-sqs`)

`SqsFeed::connect` takes an `SqsFeedConfig` in place of the `feed:` section, beside the `SqsStoreConfig` that holds the connection. Code that passed the section calls `SqsFeed::from_section(&section, io)` instead. Code that builds its pipeline without a file starts from `SqsFeedConfig::new(queue_url)` and sets the public fields it needs. `connect` runs `SqsFeedConfig::validate` before it calls SQS, so a value in the `sqs:` body that `from_section` refuses is refused there too, as a configuration error.

`SqsFeedConfig` is `#[non_exhaustive]`, so code outside the crate builds it through `new` or `from_section`. The YAML keys and their defaults are unchanged, apart from `region`, `endpoint` and `tls`, which the `sqs` store holds.

The feed refuses an `attempt_cap` and a `settling_window` under a minute when the runtime or a lister run hands it the section, so a feed built from a config in code meets the same refusals as one built from the section.
