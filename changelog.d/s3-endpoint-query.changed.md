**Breaking:** **An `s3` store endpoint with a query fails at load** (`spate-object-store`)

An `endpoint` or `aws_endpoint_url_s3` in an `s3` store's `object_store` that carries a query, even a bare `?`, now fails at load under any spelling of the key. The client appends each object's path to the endpoint, so the path landed inside the query, and its errors quoted that URI with the query in it. In previous versions an endpoint with a query loaded in the S3 source's `store` map. Remove the query from the endpoint.

The S3 source's `url` and a job `location` still refuse a query, with new text. The `url` refusal no longer prints the redacted URL:

```text
source.s3.url: carries a query; the store does not read it; set credentials under the `s3` store's `object_store` or the environment
feed: `location` s3://ops/jobs/a/?<redacted>: carries a query; the store does not read it; set credentials under the `s3` store's `object_store` or the environment
```
