**Breaking:** **The S3 source names itself in each request's `User-Agent`** (`spate-object-store`)

Each request the S3 source sends carries `User-Agent: spate-object-store/<version>`, so a store's access logs tell Spate's requests apart. In previous versions it carried `object_store/<version>`. A bucket or IAM policy that allows requests on `aws:UserAgent` matching the old value stops matching them. The source's default replaces `AWS_USER_AGENT` from the environment, as its timeout defaults already replace `AWS_CONNECT_TIMEOUT`, `AWS_READ_TIMEOUT` and `AWS_POOL_IDLE_TIMEOUT`. Set `user_agent` in the `s3` store's `object_store` to send another value.

The `Debug` output of `ObjectSourceConfig` and `S3Source`, and the error from a store that cannot be built, print the source `url` with its userinfo, query and fragment redacted.
