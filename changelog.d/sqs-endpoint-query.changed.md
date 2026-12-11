**Breaking:** **An `sqs` store `endpoint` with a query fails at load** (`spate-sqs`)

An `sqs` store `endpoint` that carries a query, even a bare `?`, now fails at load. The AWS SDK never sent that query, and it logged the query at WARN on every request. The refusal names no parameter or value:

```text
stores.work-queue.sqs.endpoint: carries a query; credentials come from the store's identity keys or the AWS SDK's default provider chain
```

In previous versions `feed.sqs.endpoint` loaded with a query. Remove the query from the endpoint.
