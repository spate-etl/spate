**An `s3` store refuses a region or endpoint holding whitespace** (`spate-object-store`)

A `region`, an endpoint or a credential URL that holds whitespace or a control character, such as a trailing newline, is now refused at load. A value from the environment, such as `AWS_REGION`, is refused when the source connects. The error names the option or the variable. In previous versions the store loaded.
