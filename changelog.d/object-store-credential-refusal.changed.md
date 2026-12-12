**Breaking:** **A credential service refusing the S3 source stops it** (`spate-object-store`)

A `401` or `403` from a service the S3 source gets credentials from fails the pipeline at once. The services are instance metadata, STS for a web identity role, and the container credentials endpoint that ECS task roles and EKS Pod Identity use. An S3 Express session the store refuses with `401` or `403` fails it the same way. The error names the status. In previous versions each of these was retried: a listing failed the lister run after retries, and each read was retried and its unit dead-lettered at the feed's cap.

`object_store` fetches new credentials 5 minutes before the old ones expire, or 1 minute before for an S3 Express session, so a refusal at that fetch stops the source while the old credentials are still valid. Fix the refusal on the credential service's side: the role, its trust policy, the pod's assignment, or the instance metadata setting.
