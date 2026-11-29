**The scripted source can refuse a call** (`spate-test`)

`SourceScript` can make the next `open`, `poll_events` or `commit`, or the next poll of a partition's lane, return an error of a chosen `SourceErrorKind`. A test can use it to check how a pipeline handles a failing source. The refused call changes nothing in the source, and `refusals_left` counts the refusals not yet served.
