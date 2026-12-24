**The S3 source fails on a credential it cannot send** (`spate-object-store`)

A session token or access key id holding a byte that no HTTP header can carry, such as a newline, now fails the pipeline at the first request, with the reason `failed to parse header value`. In previous versions a session token like this caused a panic.
