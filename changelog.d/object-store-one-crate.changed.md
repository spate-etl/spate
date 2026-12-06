**Breaking:** **The S3 source ships in `spate-object-store`** (`spate-object-store`)

The S3 source moves from `spate-s3` into `spate-object-store`, which holds Spate's object-storage sources behind a feature per backend. An application on the `spate` facade with feature `s3` changes nothing in its code: `spate::s3` names the same types, and pipeline files read the same. A crate that depends on `spate-s3` directly depends on `spate-object-store` with features `s3` and `source`, and imports the types from `spate_object_store::s3`. `spate-s3` gets no further release.

The source's log events move from the `spate_s3::…` targets to `spate_object_store::source::…`, so a `RUST_LOG` filter such as `spate_s3=debug` stops matching them. The move changes no metric name, unit id or job fingerprint.
