**Breaking:** **A `Meter` takes a declared metric** (`spate-core`)

`Meter::counter`, `gauge`, `histogram`, `try_claim_gauge` and `claim_gauge_or_shadow` now take a metric that you declare with the new macro `metric!`, and its labels as types. `/metrics` shows the doc comment of the declaration as the metric's `# HELP` line. In previous versions the methods took a name and a slice of label pairs, and the metric had no description.

To migrate, replace each call:

```rust
// Before
let orders = meter.counter("orders_total", &[("channel", "web".into())]);

// After
spate::metric_label! {
    /// Where the order came from.
    struct Channel: "channel";
}
spate::metric! {
    /// Orders that the shop received.
    ORDERS_TOTAL: CounterFamily<Channel> = "orders_total";
}
let orders = meter.counter(&ORDERS_TOTAL, Channel::new("web"));
```

- Pass `()` for a metric with no label, and a tuple for two or three labels. For more, nest the tuples: `((A, B), (C, D))`.
- A label that only some roles of a connector set lists those roles: `struct Client: "client" in source, feed;`.
- Each metric needs a description.
- The name, the description and the label keys are fixed at compile time. A metric with a name built at run time uses the `metrics` macros, outside the `spate_` prefix.
- The name of a counter has to end in `_total`. If yours does not, rename it, and change the dashboards and alerts that read it.
- A name that starts with `spate_` or a role, or that holds a character outside `[a-z0-9_]`, is now a compile error. In previous versions it was a panic.
- A recorder that stores units, such as `metrics_cloudwatch_embedded`, loses a unit that your program set on such a metric.

The JSON format's `spate_json_deser_records_dropped_total` has a `# HELP` line. Its name, type and labels are unchanged.
