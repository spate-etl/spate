---
description: "Where a documentation page belongs, how it is written and linked, and how its code examples are rendered from sources that compile."
---

# Documentation

Every page under `docs/` follows these rules, so the tree stays navigable as connectors are added.
Review and the site build enforce them.

The rules follow established conventions for developer documentation: Diátaxis for the kinds of page, a connector section split by role, and one reference appendix for configuration keys.

Some pages follow only part of this one:

- The developer guide is contributor documentation, and its subject is this repository and its crates by name.
  It is written as a how-to, and its reader has the checkout, so a repository path may stand in prose and label a link.
  [Keep framework pages vendor-neutral](#keep-framework-pages-vendor-neutral) and [Keep each page to one purpose](#keep-each-page-to-one-purpose) do not reach it.
  [Spate invariants](11-invariants.md) is the one reference page in it.
  The sidebar lists its pages by the number in the file name, with no category folder, so the category-folder rule does not reach it either.
- Decision records and the site's own pages skip the rules that [Know which rules a decision record or a site page skips](#know-which-rules-a-decision-record-or-a-site-page-skips) names.

One rule reaches past `docs/`.
In the contributor Markdown at the repository root, prose must not count or enumerate a set that a later change grows.
No docs review reads those files, so a stale count there survives longest.
Nothing else on this page governs them.

## Know the reader

Write the user guide for a Rust developer who is new to Spate and knows streaming.
Assume async Rust, and the concepts the field shares: at-least-once delivery, consumer groups, backpressure and partitioning.
Assume no knowledge of anything specific to Spate.

Well-meaning edits break the rules that follow from this:

- Do not re-explain a concept the reader already has.
  A paragraph that defines backpressure in general takes the space of a paragraph that describes what a Spate source does when a queue rejects.
- Define a Spate term before you use it.
  A reader who meets an undefined term is lost, and nothing later on the page recovers them.

### Give each fact to the site or to the rustdoc

The site owns tutorials, how-tos and explanation.
The rustdoc owns the reference for each item: signatures, trait contracts, and the `Errors`, `Panics` and `Safety` sections.
A fact belongs to one of them.
Where a page needs a signature, link to the rustdoc.

**Why:** a restated signature is a claim that goes stale, and no gate checks it.

## Choose where the page goes

### Keep each page to one purpose

The `docs/user/` tree maps to Diátaxis.
Keep each page in exactly one quadrant:

| Directory | Quadrant | Contains | Does not contain |
| --- | --- | --- | --- |
| `01-getting-started/` | Tutorial | guided lessons | exhaustive options |
| `02-concepts/` | Explanation | the *why*, trade-offs | step-by-step tasks |
| `03-guides/` | How-to | goal-oriented steps | full key references |
| `05-deployment/` | How-to | running it in production | framework internals |
| `06-extending/` | How-to | writing your own components | connector tutorials |
| `04-connectors/` | Reference | what a user needs to configure and run a connector | how the connector works inside |
| `07-reference/` | Reference | neutral, exhaustive facts | teaching, opinions |

- The reason behind a setting goes in `02-concepts/`, and the reference table leaves it out.
- Reference tables do not live in tutorials or how-tos.
  Link to the appendix.
- A how-to's title is a goal ("Securing connections"), and a tutorial's title is a lesson ("Your first pipeline").
- A page that turns out to be entirely about one connector belongs under `04-connectors/`, whatever quadrant it reads as.

### Group connectors by role

Connectors live under `docs/user/04-connectors/`, grouped by role:

```text
04-connectors/
  README.mdx            hub: a table of connectors for each role
  _template.mdx         the page scaffold for a new connector (not rendered)
  _shared/              text that several connector pages import, one folder per system (not rendered)
  sources/              feed the pipeline        (README.mdx card index + one folder per source)
  sinks/                write records out        (README.mdx card index + one folder per sink)
  formats/              decode payloads          (README.mdx card index + one folder per format)
  feeds/                carry work units to a source (README.mdx card index + one folder per backend)
```

- **One connector is one folder with a `README.mdx`**, its overview page.
  Never mix flat files and folders in one role directory.
  A connector with a single page is still a folder that holds a `README.mdx`, so the tree stays uniform.
- **A crate that is both a source and a sink** gets two pages, one under `sources/` and one under `sinks/`, because the reader is looking for a role.
- **A feed backend is a connector.**
  It plugs into the feed trait, ships behind its own facade feature and carries config like any other connector.
  It is therefore documented like any other, under `feeds/`.
- **Each role directory has a `README.mdx` card index**, a table of `name · config tag · one-line summary` with one row per connector.
  Every connector in the tree appears in exactly one card index.
- **The test connectors of `spate-test` have no page here.**
  [Testing pipelines](../user/03-guides/testing-pipelines.mdx) describes them.

### Build a connector page from the template

Copy [`04-connectors/_template.mdx`](repo:docs/user/04-connectors/_template.mdx), and keep its headings in their order.
The template is normative for the contents of a connector page, and states each rule beside the section it governs.

### Write a connector page for the person who configures it

Put a detail on a connector page when one of these is true:

- The user must act on it, for example with a setting.
- It says when a record is lost or repeated.

Put any other detail in the rustdoc of the item, or in a decision record.
The rustdoc of a config field that a page renders is an exception, because the user reads it.
Put a detail about such a field in an inline comment or in the crate's README.

Assume that the reader knows the system.
Say what Spate needs from it, what Spate does differently, and what can lose or repeat a record.
For the rest, link to the vendor.

**Why:** each fix adds a true sentence about how the connector works.
After enough fixes, a reader cannot find the settings among them.

Aim for about 2,000 words on the page of a source, a sink or a feed, and about 900 on the page of a format.
A pull request that takes a page past its size says why.

### Give each connector one page

Add a second page only for a task that needs setup outside Spate, such as the tables of a ClickHouse cluster or the notifications of a bucket.
A long lookup table, such as the column types of ClickHouse, may have its own page too.
Tuning, metrics and permissions are sections of the one page.

A source link on a connector page goes to an example that the reader can run.
It never goes to a config struct.

### Keep the configuration appendix flat

[The configuration appendix](../user/07-reference/configuration.mdx) is a set of flat, exhaustive tables of every configuration key.
It is reference only.
A walkthrough goes in `03-guides/configuring-pipelines.mdx`.

- **Columns** are `Key · Type · Default · Description`.
  Keys are in backticks, and defaults use [the three forms](#write-a-default-in-one-of-three-forms).
- **Tables are grouped by config section** (`pipeline:`, `checkpoint:`, the sink pool and so on).
  Each group has one flat table under an `##` anchor.
  A group of several blocks, such as the sink pool, has one table for each block under a `###` heading.
- **Framework-owned keys live here and nowhere else.**
  These are the `pipeline`, `admin`, `checkpoint`, `backpressure` and `metrics` tables, and the `SinkPoolConfig` tables (`batch`, `inflight`, `retry`, `breaker`).
  A connector page links to `#sink-pool` and does not restate those defaults.
- **Connector-owned keys stay on the connector page.**
  The appendix indexes them from its `source:/deserializer:/sink:` mapping table, and carries a disclaimer that it is not exhaustive for them.

### Keep one copy of shared content

Content that would be identical on several pages lives once, and the other pages link or embed it.

- **Security is hub and spoke.**
  `03-guides/securing-connections.mdx` holds the generic model: secrets through `${VAR}`, what a security failure does at runtime, and the connector matrix.
  Each connector page holds its own specifics and links back.
  The hub holds pointers and leaves the settings to the connector pages.
- **Identical prose on several pages is an MDX partial.**
  A partial that connector pages share lives in `04-connectors/_shared/<system>/`, and its file is named after the section it fills.
  Docusaurus does not render a file in a directory that starts with `_` as a page.
  Import it with `import X from '…/_shared/<system>/<section>.mdx'` and render it as `<X />`.
  `04-connectors/_shared/kafka/authentication.mdx` is the worked case: the one Kafka Authentication text, imported by the Kafka source, sink and feed pages.
  A relative link inside a partial resolves from the partial's own location.
  A partial sits at the same position in every page that renders it.

## Keep framework pages vendor-neutral

Framework prose does not describe a vendor.
The docs have two layers, and prose must not cross from the first into the second:

- **Framework pages** are everything under `docs/user/` except `04-connectors/**`.
  They describe the framework, which has no vendors in it.
- **Connector pages** are `docs/user/04-connectors/**`.
  They describe one connector each.

**Why:** the code already enforces this boundary.
No connector-crate type appears in `spate-core`'s public API.
Connector metrics are namespaced through a `Meter`, so they cannot collide with the framework taxonomy.

### Name a vendor only where the rule allows it

In framework prose, a connector or vendor name may appear only:

- as a link label,
- as an entry in a `## Related` list,
- inside a [pointer block](#point-to-connector-specifics-with-one-block),
- inside a link to a file in this repository, which points at code.

Framework prose never holds vendor setting keys (`max.poll.interval.ms`), vendor tuning numbers, vendor troubleshooting or the behavior of a vendor's client library.
State the rule in framework vocabulary, and let the connector page say what to set.

**Why:** the neutral statement is usually the truer one.
"A source that stops servicing its liveness protocol loses its work assignment" holds for a consumer group and for a queue visibility timeout.
The vendor's version holds for one of them.

The rule governs prose, and leaves fenced code and YAML blocks alone.
A config example has to say `kafka:`, because no fictional tag resolves.
The prose around a code block is not exempt.

### Name one vendor on a connector page

A connector page names its own vendor and must not explain another connector.
Link to the other one instead.
An end-to-end example that necessarily spans connectors is fine, as long as it does not describe the other connector's behavior.

### Give each vendor fact one home

Every vendor fact lives on exactly one page, and everywhere else links to it.

**Why:** without this, the same paragraph regrows in several places.
That happened to the librdkafka prefetch guidance.

### Take framework terms from the glossary

The glossary is the register of framework vocabulary.
If no neutral term exists for what you need to say, add one to [the glossary](../user/07-reference/glossary.mdx), and leave the vendor's word out.

### Point to connector specifics with one block

This block is the one sanctioned way to send a reader from a framework page to a connector's detail.
It holds pointers and no explanation:

```markdown
:::note Connector specifics
How each source expresses this: [Kafka](…) · [S3](…).
:::
```

### Anchor a glossary term with a mapping line

A definition often needs a concrete anchor.
In the glossary, and only there, a term may carry one standardized trailing line:

```markdown
*Connector mapping:* [Kafka](…) — one partition queue · [S3](…) — one object or byte range in progress.
```

Write one clause per connector, always linked.
A new connector adds an entry to the line, and adds no sentence to the definition.

### Know what is exempt

Each exemption is a decision, and nothing else is exempt:

| Area | Why | Bound |
| --- | --- | --- |
| `01-getting-started/**` | A tutorial must be concrete, because a reader cannot follow an abstract pipeline. | Declares its stack in the first paragraph. |
| `06-extending/**` | Teaching someone to write a connector needs a real one to point at. | Shipped connectors appear as marked worked references (`worked reference: [spate-kafka/src/metrics.rs](repo:crates/spate-kafka/src/metrics.rs)`), never as the normative prose. |
| Index pages: `04-connectors/README.mdx`, the role card indexes, `docs/user/README.mdx`, `07-reference/README.mdx`, the appendix's component mapping table | Indexing connectors and crates by name is their entire job. | Name and one-line summary; no behavior. |
| `03-guides/securing-connections.mdx` | It is the security hub, and a hub's content *is* the per-connector matrix. | Matrix rows and the framework-wide model. The settings live on each connector page. |
| `07-reference/metrics.md` | A metrics reference lists the families each connector registers, and the values a label takes. | The connector table and example label values. The prose follows the rule. |
| `07-reference/glossary.mdx` | Definitions need anchors. | The mapping line above, nothing looser. |

`docs/adr/` sits outside `docs/user/` and outside this rule, because a decision about a connector cannot be stated in neutral vocabulary without becoming a different decision.

## Write the page

### Match the voice to the kind of page

- **Second person** in a tutorial or a how-to (`01-getting-started`, `03-guides`, `05-deployment`, `06-extending`) and in the developer guide, because the reader is doing something.
  An instruction is an imperative: "pass `HANG` to `wait_until`".
- **Impersonal** in explanation and reference (`02-concepts`, `04-connectors`, `07-reference`), because the text describes the system.
  Write "the sink retries", and leave out "you get a retry".
  On a connector page, a warning, a tuning step or a solution to an error may give an instruction and may say "you".

No rendered page uses the first-person plural: no "we recommend" and no "our design".
The framework has no voice of its own, so state the thing.

### Follow the sentence rules

Every sentence on a page follows [Write plain sentences](08-code-and-comments.md#write-plain-sentences), which also covers rustdoc and comments.

### Describe what is, and leave out what changed

A page never reads as a changelog.
Leave out "now", "recently", "as of" and "has been changed to".
If something moved, the page describes what is, and the pull request says what moved.
A decision record is exempt.

### Make one point per paragraph

A second point, an exception or an aside starts a new paragraph.
A reader who skims the first sentence of each paragraph then still meets every point.

### Open a rule's section with the rule

On a page of rules, such as this one or the pages about tests, the first sentence under a rule's heading states the rule.
The reason follows in a paragraph that opens with `**Why:**`.

**Why:** a reader who stops after the first sentence has the rule, and a reader who wants the reason knows where to find it.

### Write a heading that says what to do

On a page of rules or tasks, a heading is the instruction, in the words a reader would search for: "Wait for a signal the code publishes".
A heading such as "Signals" names a topic, and gives a reader with a failing test nothing to search for.

Headings are in sentence case, except product nouns and identifiers (`ClickHouse Native format`, `` `SinkBundle` and the readiness probe ``).

### Let a list grow without editing the prose above it

Prose must not restate what the structure beside it already carries, so that adding an item to a list is only an insertion.
The usual breach is a count.
"The framework owns four typed sections — `a`, `b`, `c`, `d`" makes the same assertion twice, and the next contributor updates only the list.
Write "the framework owns the typed sections".

A number stays when it is itself the rule or a claim:

- A number that constrains the set, such as "exactly three forms, no others", is the rule, and deleting the number deletes it.
- A number the source closes is a claim, so check it against that source.

A decision record is exempt, because nothing is added to it after its release.

### Spell an identifier as the compiler does

An identifier keeps the spelling the compiler uses, in backticks.
Write a type as `` `SinkBundle` ``, a method as `` `Sink::write` ``, a crate as `` `spate-kafka` ``, and a facade feature as `` feature `kafka` ``.
The concept has no backticks and is lowercase, so "the sink bundle" is the idea and `SinkBundle` is the type.
Do not mix the two in one sentence.

### Open with the subject

Start a page about sharding with sharding.
"This page explains how sharding works" spends the most valuable line in the document on nothing.

### Give every related link a gloss

Every entry under `## Related` carries an em-dash gloss that says why to follow it.
A bare list of links is not a Related section.

### Choose the right admonition

Admonitions are `:::note`, `:::warning` and `:::danger`, and nothing else:

- `:::note` is for the pointer block and for an aside a reader may skip.
- `:::warning` is for a mistake that costs time.
- `:::danger` is only for what costs *data*: a delivery caveat, a setting that drops records, an operation with no undo.

A title follows the marker after a space (`:::note Connector specifics`), and never in brackets.
Never stack two, and never open a section with one.

**Why:** a writer reaches for `:::info` by default, and it gives a delivery caveat and a skippable aside the same weight.
Nothing louder is then left for the case that costs data.

### Say how a figure was established

A quantitative claim carries how it was established.
The rule covers throughput and latency figures, and any number a reader sizes infrastructure from.
"Roughly 100 bytes per key" is a memory budget a reader will provision against, so it needs a source as much as a benchmark does.

A figure that justifies a decision sits in the `Evidence` section of that decision's record, with a line that says what measured it.
"Measured by a rig this repository no longer carries" counts as such a line.
Match the wording already there, and do not invent a stronger one.

**Why:** a figure that cannot be placed cannot later be checked, and the same figure worded two ways on two pages is worse than either.

### Let the header choose the layout

A table under one of these headers renders as a list:

- `Key`, `Type`, `Default`, `Description`
- `Metric`, `Type`, `Extra labels`, `Description`

In the list, the name, the type, and the default or labels are on one line.
The description is below them at full width.

Write the header word for word, because any other header renders as a table.
Prose around it says "listed", and never "the table".

**Why:** a description squeezed into the fourth column is hard to read, and a long name makes the table scroll sideways.

### Write a default in one of three forms

A Default cell takes exactly three forms, no others, on a connector page and in the appendix:

| Form | Means |
| --- | --- |
| `required` | No default; the key must be set. |
| A backticked literal (`` `5s` ``, `` `lz4` ``) | The actual default value. |
| `none` | Optional, unset by default. |

Never put prose in the cell ("framework defaults", "unset").
If the default is owned elsewhere, say so in the Description and link to [`#sink-pool`](../user/07-reference/configuration.mdx#sink-pool).

If the default of a key is an empty map or list, the cell takes the backticked literal (`` `{}` ``, `` `[]` ``), and never `none`.

**Why:** both readings are defensible.
The literal says what the deserializer produces, and `none` cannot distinguish an absent section from an empty one.

### Render an option table from its struct

A page renders an option table from the config struct that holds the keys.
Import the table by the name of the struct, and render it where the table goes:

```markdown
import SourceOptions from '../../../../_options/KafkaSourceConfig.mdx';

<SourceOptions />
```

The command `cargo xtask option-docs` finds the import and writes the file, which git ignores.
The site build runs the command first.
If you edit a field while `npm start` runs, run the command again to refresh the page.

Each field gives one row, except a field that serde skips:

- The key, the type and the default come from the field and its serde attributes.
  If the struct has `#[serde(default)]`, the default comes from its `impl Default`.
- The description is the field's rustdoc, which follows [Write the rustdoc of a rendered config field for the user](08-code-and-comments.md#write-the-rustdoc-of-a-rendered-config-field-for-the-user).

If an enum has its own parser, the Type column lists only the words that the parser names.
State any other form that it accepts in the rustdoc of the field, as `compression` does for `zstd:N` in [`config.rs`](repo:crates/spate-clickhouse/src/config.rs).

The command fails on a type, a default or an attribute that it does not read.
Add that form and its test to the file that the error names.

Write a table by hand only when it does not list the fields of a config struct, as the table of the `${VAR}` forms does.
Never mix the two forms for one struct.

**Why:** a table written by hand repeats the struct, and one of the two copies goes stale.

### Render a metric table from its declarations

A declaration holds the name, the labels and the description of a metric.
The rustdoc, the `HELP` text on `/metrics` and the row on the site come from it.

- `metric_families!` in [`names.rs`](repo:crates/spate-core/src/metrics/names.rs) declares each framework metric.
  [The metrics reference](../user/07-reference/metrics.md) imports one table for each root, such as `sink` for the `spate_sink_*` metrics.
- `metric!` declares the metrics of a connector in its own crate.
  The page of the connector imports one table for each scope, such as `json_deser` for the `spate_json_deser_*` metrics.

```markdown
import SinkMetrics from '../../_metrics/sink.mdx';

<SinkMetrics />
```

The command `cargo xtask metric-docs` writes the files, which git ignores.
The site build runs the command first.
The command fails if no page imports a root or a scope that a crate declares.

- To change a description, edit the doc comment of the declaration, by [the rules for its rustdoc](08-code-and-comments.md#write-the-rustdoc-of-a-rendered-config-field-for-the-user).
- To change the values of a label, edit its `metric_label!` declaration, or the `label` method of its type.
- To explain a metric in more than two sentences, write prose under its table.
- To use a metric of the framework on any other page, name it and link to the metrics reference.
  Add only what is specific to the page, and never write a table that describes the metric again.
- Declare a metric at the top level of its file, because the command reads no `mod` block.

**Why:** the description of a metric was written in the rustdoc and in the table, and the two disagreed.

## Add a code example

A snippet is the part of a page a reader pastes, so it is the part where an error costs most.
Prose that goes stale reads oddly.
An example that goes stale fails to compile in someone else's editor.

### Format every fence the same way

- **Every fence carries a language tag**: `rust`, `yaml`, `toml`, `sh` or `text`.
  Use `text` for output, logs and trees.
  A blank fence loses highlighting and tells the reader nothing about what they are looking at.
- **Shell blocks carry no `$` prompt.**
  The reader copies the line, and a prompt makes them edit it before it runs.
- **Names carry meaning**: `orders`, `order_id`, `clickhouse_sink`, never `foo`, `bar` or `my_thing`.
  A worked example doubles as a naming example.
- **Use `?` over `unwrap()`.**
  Example code is copied verbatim into places where a panic is not acceptable, so error handling in an example is a correctness matter.
  Where `?` needs a signature to return into, show the signature.
- **A snippet names what it needs to build**: the facade features it requires, and the runtime if it is async.
  One that compiles only under a feature the reader did not enable reads as a bug in the framework.

### Render Rust from a source that compiles

A non-trivial Rust snippet on a site page is rendered from a compiled source under `crates/`, and is never written by hand into the Markdown.

**Why:** nothing compiles a fenced block in an `.mdx` file, so a wrong one survives every gate this repository has.
`cargo clippy --workspace --all-targets` compiles everything under `crates/`, so a region breaks the build when the API moves.

Leave the fence empty, and name the source and the region on the info string:

````markdown
```rust file=crates/spate/examples/memory_pipeline.rs region=chain
```
````

Mark the region in the source with mdBook's anchor comments.
They are stripped from what renders:

```rust
// ANCHOR: chain
// ANCHOR_END: chain
```

The build fails on a file that does not exist, a region with no matching pair of markers, and a fence that carries both `file=` and hand-written content.
`cargo xtask tidy transclusions` holds the same rule without a site build.

Prefer a source under `crates/spate/examples/`, because a reader can run it.
Reach past that only for something an example cannot show, such as a connector's own wiring or a test that is itself about testing.

### Name a region for what the code is

Name a region `chain`, `encoder` or `reader`, and never `step_3`.

**Why:** pages get reorganized, and the region outlives the heading above it.

A region is one contiguous stretch.
If a page needs two stretches, write two fences, with the sentence that belongs between them.

### Say once where the code comes from

The build names a fence after its source, by the rule that [labels a `repo:` link](#link-a-repository-file-with-repo).
Write a `title="…"` only when it says more than that name.
Say once in prose where the source is and how to run it.
That sentence carries a `repo:` link, so a reader who wants the whole program can open it.

**Why:** the name tells a reader which file the lines came from, and it does not say where the file is or how to run it.

### Write a snippet by hand only where it is exempt

Transcluding these costs more than it protects:

- A fragment of two or three lines that illustrates a single call or signature.
- A type or trait definition quoted to be read, including one abridged to the members under discussion.
- A snippet that deliberately does not compile, such as one that shows what the type system rejects, or a skeleton with a part elided to expose a shape.
  Say which in the surrounding prose.
  An unannounced elision looks the same as a snippet that is wrong, and this exemption most often decays into that.
- A snippet in the developer guide that shows a rule.
  It is written by hand beside the rule it shows, so the two change in the same edit.
  Its prose links the source it is drawn from only where that source follows the rule.

An exemption is a claim that review checks.

### Render a deployment file from `examples/`

A page may also render a fence from a file under `examples/`, the tree a reader deploys from.
`file=` accepts `crates/` and `examples/`.

**Why:** dependency automation edits these files and reads no documentation page, so a copy of the lines it maintains falls behind at the next bump.
`examples/docker/Dockerfile` is the worked case, with image pins that move on a schedule the page cannot follow.

`examples/lambda-s3` is a workspace member, so clippy compiles it as it does `crates/`.
The example image job builds `examples/docker/Dockerfile`, and nothing compiles the other files there.
`cargo xtask tidy transclusions` still fails when the region moves.

### Render a config block from the example that holds it

A YAML or TOML block is rendered from an example under `crates/spate/examples/` when that example holds its text.
The example keeps the section in a constant outside `format!`, so the region shows the text a pipeline file holds.
The example splices the constant into the file it parses.
In YAML the anchor comments take `#`, as in `# ANCHOR: feed`.
`s3_sqs_backfill.rs` is the worked case.

`cargo xtask tidy transclusions` fails when the region moves.
Clippy compiles the constant without parsing it, so the text is checked only where the example runs.
An example with `test = true` parses and runs it on every pull request, and one in the container tier runs it nightly.

If no file in the repository holds a YAML, TOML or shell block, review checks the block against the config structs.

## Link, move or rename a page

### Name the destination in the link text

Never write "here", "this page" or "see this" as a link.
The words under the link say what is on the other side, so the link still works when a skimming reader meets it out of context.

A path is not a name.
`[docs/user/07-reference/metrics.md](…)` labels a link with a file location, where "Metrics" would say what the reader gets.

### Link a page by its relative path

Internal links are relative and carry the extension (`../foo/bar.mdx`).
The build fails on a stale one.

### Link a repository file with `repo:`

A repository path in prose is a link, because a reader on the site has no checkout.
Write the `repo:` form, and the build produces the URL:

```markdown
[`memory_pipeline.rs`](repo:crates/spate/examples/memory_pipeline.rs)
```

The path is relative to the repository root.
A path that does not exist fails the build, and `cargo xtask tidy transclusions` holds the same rule without one.
A directory resolves to the tree view.

- The scheme addresses a file, never lines within one.
  To show lines, [render them as a fence](#render-rust-from-a-source-that-compiles).
- The offline check reads text and builds no syntax tree, so documentation *of* the form belongs inside a fence, where the check skips both it and `file=`.

Label the link by what it names:

- An example by its file name, because the same sentence carries `cargo run -p spate --example memory_pipeline`, and the two echo each other.
- Anything else under `crates/` by its path below `crates/` (`spate-kafka/src/metrics.rs`), because many crates have a `config.rs`.
- A file outside `crates/` by its repository path (`examples/docker/Dockerfile`).

Paths inside fenced code are exempt.

### Order the sidebar with file names

The user guide's sidebar is generated from the folder structure, so do not edit `website/sidebars.ts` for one of its pages.
Order pages with a numeric `NN-` prefix, which is stripped from the URL, and with `position` in `_category_.json`.
The human label is `label` in the same file.

Every category folder has a `_category_.json`, with a `label` and with a `position` where the order is not obvious.
It also has a `README.mdx` landing page, so that no category is a dead click.

### Describe the page in its frontmatter

Every page opens with frontmatter that carries `description`, and nothing else.
The description is what a search result shows under the page's name.
It is one or two sentences of 50 to 160 characters, in the page's own vocabulary, and it opens with the subject.

The H1 is the title, so a `title:` in the frontmatter would render it twice.

`cargo xtask site-check` holds the length on every page the sitemap lists, and `cargo xtask docs` runs it after the build.
Review holds the absence of `title:`.

### Redirect the old URL of a moved page

A URL comes from the page's path, so moving or renaming a page changes it.
Add a `{from, to}` entry for every moved page to `moved` in `website/src/plugins/redirects/redirects.js`.
For a moved directory, add one entry to `directories`, and list the pages it had.

The build writes those entries to `_redirects`, and the host answers each old address with a 301.
The build fails when an old address leads to no page, or when a redirect would hide a page.
`docusaurus serve` ignores the file, and `npx wrangler@4 dev` in `website/` applies it.

### Pin the links to a section you remove

When you remove a section, a decision record in a release or a dated blog post can still cite it.
If the new page states the same fact, link to the new section.
If it does not, link to the old page at a fixed commit:

```markdown
[Kafka source](https://github.com/spate-etl/spate/blob/<sha>/docs/user/04-connectors/sources/kafka/README.mdx#how-offsets-are-committed)
```

Change only the target of the link, and leave the text of the record as it is.

**Why:** a record describes the behavior at its date, and the old page is where the reader finds that description.

The build does not check a link with a full `https://spate.kainth.dev` address.
Search the crate READMEs and the rustdoc for the section's anchor.

## Build the site before you push

Run `cargo xtask docs`, and check its exit code explicitly.
It is the correctness gate for any move or rename: a stale link or a stale `#anchor` fails the build.

**Why:** a piped `grep` or `tail` reports its own exit code, and it masked failures here before.

## Know which rules a decision record or a site page skips

### Follow the template in a decision record

[`docs/adr/_template.md`](repo:docs/adr/_template.md) is normative for a decision record.
It also names the rules that a record skips, on this page and in [Write plain sentences](08-code-and-comments.md#write-plain-sentences).

A record says why something was chosen, and a page in the user guide says how the system behaves.
Guidance on how to use a connector belongs on the connector's page.

### Write a site page or a blog post to its own rules

The homepage, the Connectors page, the benchmarks landing page, the brand page and the blog live under `website/src/pages/`, `website/src/components/` and `website/blog/`.
They belong to no Diátaxis quadrant.
Neither the vendor-neutral rule nor the impersonal voice governs them, for two reasons.
The homepage and the Connectors page name the connectors Spate ships, and the systems a recorded run or the benchmark used.
A blog post is one person writing.

[Write plain sentences](08-code-and-comments.md#write-plain-sentences), [Write the page](#write-the-page), [Add a code example](#add-a-code-example) and [Name the destination in the link text](#name-the-destination-in-the-link-text) hold for them otherwise.
Among those rules are the present tense, American English, sentence-case headings, and a figure that carries how it was established.
A Rust snippet on a site page is rendered from a compiled source through the same fences a docs page uses.

A blog post skips the sentence rules that [Write plain sentences](08-code-and-comments.md#write-plain-sentences) lifts for it.
It is dated, so it may say "now" and "recently", as a decision record may.
Its snippets are written by hand, as [`website/blog/README.md`](repo:website/blog/README.md) says.
[`handbook/blog-posts.md`](repo:handbook/blog-posts.md) says how a post is written, from its title to where it is shared.

The benchmark's own pages, rendered from the submodule under `/benchmarks`, keep the benchmark repository's conventions, including its first person.

## Related

- [Code and comments](08-code-and-comments.md) — the sentence rules, and what rustdoc and an inline comment state.
- [Adding a connector crate](06-connector-crate.md) — what a new connector carries besides its docs page.
- [Before you open a pull request](10-before-review.md) — when a change has to update the docs.
