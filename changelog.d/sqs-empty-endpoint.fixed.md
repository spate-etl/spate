**An empty AWS endpoint setting counts as unset** (`spate-sqs`)

The SQS feed now ignores `AWS_ENDPOINT_URL_SQS`, `AWS_ENDPOINT_URL_STS`, `AWS_ENDPOINT_URL` or an `endpoint_url` in the shared config files when its value is empty or only whitespace. The next source that sets an endpoint applies, or else the region's own endpoint. In previous versions an empty value stopped the feed at connect with `is not a URL: relative URL without a base`.
