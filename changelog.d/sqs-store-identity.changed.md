**Breaking:** **STS refusing a role stops the SQS feed, and an `sqs` store names its AWS identity** (`spate-sqs`)

STS answering 401 or 403 to a role a credentials load assumes is fatal in the SQS feed: connecting fails as refused, and after startup the feed returns the error to every call and the pipeline stops. This covers a role the store's `role_arn` names, a role a shared config profile names, and a web identity role (IRSA). In previous versions the feed retried such a load on every call. Throttling, any other STS answer and an STS endpoint that does not answer are still retried. Fix the role's trust policy or the caller's permissions, and restart the pipeline.

An `sqs` store takes four keys for the identity it calls SQS as:

```yaml
stores:
  work-queue:
    sqs:
      profile: queue-reader
      role_arn: "arn:aws:iam::111122223333:role/spate-queue-reader"
      external_id: "${QUEUE_EXTERNAL_ID}"
      role_session_name: spate-feed
```

`profile` names a profile in the AWS shared config and credentials files, and is the store's only credentials source. `role_arn` names an IAM role the store assumes through STS, from the profile's credentials or the default provider chain's. `external_id` and `role_session_name` go with the `AssumeRole` call, require `role_arn`, and are refused at load when their length or characters are ones STS refuses. With none of them set, credentials come from the default provider chain as before. `tls.root_ca` loads beside an `http://` `endpoint` when `role_arn` is set, since STS is called over TLS. In code, `SqsStoreConfig` has the matching fields, with `external_id` as a `Secret`.

With `role_arn` set, the STS endpoint that `AWS_ENDPOINT_URL_STS`, `AWS_ENDPOINT_URL` or the shared config files set meets the rule the store's `endpoint` meets, and connecting fails at the store when it does not. An `http://` STS endpoint connects and logs one warning at the store's `role_arn` that names where the endpoint came from, since the `AssumeRole` call and the credentials in its reply cross it in the clear:

```text
stores.work-queue.sqs.role_arn: the STS endpoint AWS_ENDPOINT_URL_STS sets uses http://; the credential is sent without TLS
```
