**An `s3` store fails at start when its client could send no request** (`spate-object-store`)

An `s3` store with an `http://` endpoint now needs `allow_http: "true"` in its `object_store`, or `AWS_ALLOW_HTTP=true` in the environment. Without either, the pipeline or the lister run fails when it builds the client, and the error names the option or the variable that set the endpoint:

```text
stores.exports.s3.object_store."endpoint": starts with http://, and neither `allow_http` under `object_store` nor AWS_ALLOW_HTTP sets the client to allow it
```

In previous versions the store opened and every request failed before it was sent, with the text `builder error`. A worker retried each object and then failed its unit back to the feed. A lister run or a solo run on the `memory` feed failed when it listed the objects.

An `http://` STS endpoint fails in the same place when the store takes its credentials from a web identity role. The client calls STS over `https://` alone, so `allow_http` does not help.

An endpoint, `metadata_endpoint`, `endpoint_url_sts` or `container_credentials_full_uri` with a scheme other than `http` or `https` now fails at load, or at connect when the environment sets it. This includes a URL that the run does not use, which had no effect in previous versions.

To migrate:

- For an `http://` endpoint, set `allow_http: "true"` in the store's `object_store`, or `AWS_ALLOW_HTTP=true` in the environment.
- For a web identity role, use an `https://` STS endpoint.
- For any other scheme, correct the scheme or remove the option.
