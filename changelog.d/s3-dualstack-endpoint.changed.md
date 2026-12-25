**Breaking:** **An `s3` store honours `AWS_USE_DUALSTACK_ENDPOINT`** (`spate-object-store`)

With `AWS_USE_DUALSTACK_ENDPOINT=true` in the environment and no endpoint set, requests now go to AWS's dual-stack hosts. In previous versions the variable had no effect. The hosts are:

- `s3.dualstack.<region>.amazonaws.com` for path-style requests, the default
- `<bucket>.s3.dualstack.<region>.amazonaws.com` with `virtual_hosted_style_request` or an `https://<bucket>.s3…` source `url`
- `<bucket>.s3express-<zone>.dualstack.<region>.amazonaws.com` with `s3_express`

If the variable is set and egress is limited to an allowlist, add the new host before upgrading, or set `use_dualstack_endpoint: "false"` in the store's `object_store` options to keep the current one. The option also turns the hosts on without the variable.
