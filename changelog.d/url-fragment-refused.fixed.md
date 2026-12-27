**A URL with a `#` fragment fails at load** (`spate-core`, `spate-object-store`, `spate-sqs`, `spate-clickhouse`, `spate-avro`)

Every URL a connector checks now fails when it carries a fragment, even a bare `#`. The refusal names the key and quotes no part of the URL:

```text
source.s3.url: carries a fragment; write a `#` in the path as `%23`
```

In previous versions an S3 source `url` such as `s3://bucket/data/run#1/` read the objects under `data/run/` instead, and the job ended `Completed`. An `endpoint` with a fragment in the store's `object_store` could end the job `Completed` with no records.

The other URLs are the `s3` store's `metadata_endpoint`, `endpoint_url_sts` and `container_credentials_full_uri`, the SQS feed's `queue_url` and its store's `endpoint`, the ClickHouse replicas and `distributed.endpoint`, and the schema registry's `url`. A URL that the AWS environment sets for S3, or that the environment or shared config files set for SQS or STS, is checked when the pipeline connects. A connector of your own that checks a URL with `spate::config::UrlRule` refuses a fragment too.

A job `location` already refused a fragment, and its text changes. The query refusals of the S3 source's `url` and of `location` now say how to write a `?` in the prefix. The old and new texts are:

```text
old: carries a fragment, which names nothing in the location's store
new: carries a fragment; write a `#` in the path as `%23`

old: carries a query; the store does not read it; set credentials under the `s3` store's `object_store` or the environment
new: carries a query; write a `?` in the prefix as `%3F`; set credentials under the `s3` store's `object_store` or the environment
```

To migrate:

- Write a `#` in an S3 prefix as `%23`. If a past job read a `url` with a fragment, check which prefix its records came from.
- Remove the fragment from any other URL.
