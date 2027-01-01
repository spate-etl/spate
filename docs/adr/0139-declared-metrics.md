---
description: "A metric is declared once, with its name, labels and description, and a Meter registers only a declared metric."
---

# ADR-0139 — A metric is declared once, and a `Meter` takes only a declaration

- **Status:** accepted
- **Date:** 2027-01-01
- **Supersedes:** [ADR-0008](0008-metrics-facade.md), for the consequence that a
  connector registers a family with ordinary `metrics` code
- **Superseded by:** —

## Context and problem statement

A connector or a pipeline author registered a metric through a `Meter` with a
name and a slice of label pairs. The metric had no description on `/metrics`.
The documentation site held its type, labels and description in a table written
by hand, which nothing compared with the code. The framework's own metrics are
declared once, and their rustdoc, their `HELP` text and their table come from
that declaration.

How does a metric that a `Meter` registers get the same three from one place?

## Considered options

- Methods that take a declaration, beside the methods that take a name
- A separate call that describes a metric by its name
- A declaration as the only argument that a `Meter` takes

## Decision outcome

Chosen option: "A declaration as the only argument that a `Meter` takes",
because a metric with no description then does not compile. With either of the
other options an author can leave the description out, and nothing reports it. A
separate call also repeats the name.

`metric!` declares the metric, and its doc comment is the description. The
labels are types, which `metric_label!` declares, so a wrong, a missing or a
swapped label does not compile.

A connector's declaration also names its scopes. A scope is the constant that
holds the component type, and the role. The runtime builds the full name of a
metric from the same constant and role, and the site's generator reads them from
the declaration. A scope written as text would be a second copy of the type.

Several roles of a connector can share one metric, and a label can apply to some
of them only. Such a label lists the roles that set it, and the site leaves it
out of the other tables. The alternative was one declaration for each role,
which repeats the name and the description.

Only a `Meter` from `Meter::runtime_scope`, which tests use, compares the scope
and the roles of each label with its own. A deserializer that wraps another one
can report a type of its own. A check in production would stop its pipeline over
a line that only the documentation needs.

The `metrics` facade stays the instrumentation API, as ADR-0008 decided. A
`Meter` still returns the facade's handles.

### Consequences

- Good, because the description of a metric has one copy, which the source, the
  site and `/metrics` all show.
- Good, because the compiler finds most bad names, which were panics at startup.
- Bad, because an author learns two macros before registering a first metric.
- Bad, because the name and the description are fixed at compile time. A metric
  with a name built at run time has to use the facade, outside the `spate_`
  prefix.
- Bad, because a connector with no test that calls `Meter::runtime_scope` can
  declare a wrong scope, and the site then shows a name that is never exported.
- Bad, because the compiler accepts a label in a role that the label does not
  list. Only a test with `Meter::runtime_scope` finds it.

### Confirmation

The compiler, for the description, the name and the labels. `cargo xtask
metric-docs`, which the site build runs, fails on a scope that no page imports.
INV-9 holds as before, because the `Meter` still adds the prefix.

## More information

- [#3187](https://github.com/spate-etl/spate/issues/3187) — the issue that this
  record settles.
- [ADR-0008](0008-metrics-facade.md) — the facade, which stays.
- [Instrumenting connectors](../user/06-extending/instrumenting-connectors.mdx)
  — how to declare a metric.
