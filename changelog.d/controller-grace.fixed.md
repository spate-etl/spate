**A source call that never returns no longer keeps `run` from returning after a stop** (`spate-core`)

`Pipeline::run` now gives up on a source call that has not returned 20 seconds after the drain deadline. This covers `open`, `poll_events`, the hand-back and the final commit. The run logs the source at `ERROR`, closes the feed and exits `Failed` with the component `source`, unless `run` knows of an earlier failure. A failure that the controller took just before the call that did not return can be missing from the report. In previous versions `run` waited without limit. The report lists the positions committed before the final commit when that is the call that did not return.

`spate_pipeline_state` now reads `failed` when `run` fails a run itself, such as after a pipeline thread that did not stop. In previous versions it kept the last state the controller set.

If you wrote a source with a final commit that can take longer than 20 seconds past the drain deadline, shorten its timeout. Such a run now exits `Failed`, although the commit can still land.
