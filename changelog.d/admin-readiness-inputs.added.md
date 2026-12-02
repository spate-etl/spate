**A connector can hold `/readyz` until its startup work is done** (`spate-core`)

`Pipeline::readiness_input` registers a named condition, and `/readyz` answers 503 until the returned `ReadinessInput` is marked ready with `mark_ready`. Use it for work such as a lookup table's first load. `Pipeline::admin_addr` returns the address the admin server bound, which is useful when `admin.listen` names port 0. Neither is available under manual assembly with `PipelineRuntime::new`.
