**A sink probe that never answers no longer holds readiness** (`spate-core`)

Each sink's readiness probe is now cut off 30 seconds after it starts. A shard the probe has not covered by then reads not ready, the `sink probe failed` warning names the sink, `/readyz` reports `awaiting sink connection`, and the probe runs again 5 seconds later. In previous versions a probe that never answered stopped the probe task there for the rest of the run: the sinks-connected half of `/readyz` no longer changed, and no later probe ran. The bound is `spate_core::sink::CHECK_TIMEOUT`.
