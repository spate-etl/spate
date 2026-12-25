**Breaking:** **An `s3` store refuses a region or endpoint holding whitespace** (`spate-object-store`)

A `region`, a `default_region`, an endpoint or a credential URL that holds whitespace or a control character, such as a trailing newline, now fails at load. A value from the environment, such as `AWS_REGION`, fails when the source connects. The error names the option or the variable:

```text
stores.exports.s3: the value AWS_REGION sets holds whitespace or a control character
```

In previous versions the store loaded. A value the run did not use had no effect, such as the `region` beside a `url` that names its own. A region holding a space could also work with a custom endpoint. Remove the whitespace from the value.
