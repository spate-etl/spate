**`/metrics` describes the CSV and TSV metrics** (`spate-csv`)

`spate_csv_deser_records_dropped_total` and `spate_tsv_deser_records_dropped_total` now have a `# HELP` line on `/metrics`, with the same text as [the page of the format](https://spate.kainth.dev/docs/user/connectors/formats/csv#metrics). Their names, types and labels are unchanged.

A recorder that stores units, such as `metrics_cloudwatch_embedded`, loses a unit that your program set on one of these metrics.
