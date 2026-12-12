**Breaking:** **An SQS endpoint from the AWS configuration meets the store endpoint's rule** (`spate-sqs`)

When an `sqs` store sets no `endpoint`, the endpoint that `AWS_ENDPOINT_URL_SQS`, `AWS_ENDPOINT_URL` or the shared config file's `endpoint_url` sets now meets the rule the store's `endpoint` meets. Connecting fails at the store when that endpoint is empty, is not an `http` or `https` URL, or carries userinfo or a query. The refusal names the variable that holds the endpoint, or else the shared config files and the store's `profile` when it names one. It quotes no part of the value except a refused scheme:

```text
stores.work-queue.sqs: the SQS endpoint AWS_ENDPOINT_URL_SQS sets carries a query; credentials come from the store's identity keys or the AWS SDK's default provider chain
```

In previous versions the client was built with that endpoint, and the AWS SDK dropped a query from it with a WARN on every request. Fix the variable or the shared config files.
