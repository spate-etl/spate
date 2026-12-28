**A schema registry response over 8 MiB is refused** (`spate-avro`)

The registry client reads at most 8 MiB of a successful response. In previous versions it read the whole response into memory, so one very long answer from a wrong URL, a proxy or the registry could exhaust the process's memory. The schema id of a refused response is negatively cached for `negative_cache_ttl`, and its records follow the `ErrorPolicy`: Skip drops and counts them, and Fail stops the pipeline.
