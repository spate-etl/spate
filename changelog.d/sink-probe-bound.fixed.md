**A sink probe that never answers no longer holds readiness** (`spate-core`)

Each sink's readiness probe now fails when it has not answered within 30 seconds, and the warning names the sink. `/readyz` then reports `awaiting sink connection`, and the probe runs again 5 seconds later, as after any other failure. In previous versions a probe that never answered stopped the probe task there for the rest of the run: the sinks-connected half of `/readyz` no longer changed, and no later probe ran. The bound is `spate_core::sink::CHECK_TIMEOUT`.
