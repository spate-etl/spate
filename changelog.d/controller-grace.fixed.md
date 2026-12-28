**A source call that never returns no longer keeps `run` from returning after a stop** (`spate-core`)

`Pipeline::run` now gives up on a source call that has not returned 20 seconds after the drain deadline. It logs the source at `ERROR`, closes the feed and exits `Failed`. In previous versions `run` waited without limit.

`spate_pipeline_state` now reads `failed` when `run` fails a run itself, such as after a pipeline thread that did not stop. In previous versions it kept the last state the controller set.

If you wrote a source with a final commit that can take longer than 20 seconds past the drain deadline, shorten its timeout. Such a run now exits `Failed`, although the commit can still land.
