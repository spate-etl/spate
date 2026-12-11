**Breaking:** **Every URL an `s3` store's client reads meets a rule** (`spate-object-store`)

Three more options in an `s3` store's `object_store` now fail at load. A `metadata_endpoint` or `endpoint_url_sts` fails when it is not a URL or carries userinfo or a query. A `container_credentials_full_uri` fails when it is not a URL or carries userinfo. In previous versions these loaded as written, and the client quoted a metadata or container URI whole in its errors.

The endpoint and these three options now meet the same rules when the `AWS_` environment sets them, such as `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_S3` or `AWS_METADATA_ENDPOINT`. That check runs when the source builds its client at connect. It refuses every value set, including one that run's credentials would not read and an empty one. The refusal names the store and the variable and quotes no part of the value:

```text
building the object store for s3://exports/data/: stores.exports.s3: the value AWS_ENDPOINT_URL sets carries a query; the store does not read it; set credentials under the `s3` store's `object_store` or the environment
```

Fix or unset the option or the variable. `proxy_url` and `container_credentials_relative_uri` are not checked.
