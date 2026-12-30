**The capture sink returns the rows it wrote** (`spate-test`)

`SinkScript::written_rows` returns the rows of every write that succeeded, in the order the writes started. Each row is a `Bytes`, which compares with a string or a byte slice, so a test can write `assert_eq!(script.written_rows(), ["ALPHA", "BETA"])`. Previously, a test had to decode the payload of each entry in `SinkScript::writes`. That list holds every attempt, so a test that decoded all of it counted a retried batch more than once.
