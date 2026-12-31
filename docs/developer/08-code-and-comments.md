---
description: "What rustdoc and a comment state, the sentence rules for docs, rustdoc and comments, how code reads time, and the reuse rule for new code."
---

# Code and comments

Write a comment for a senior Rust engineer who is new to this code.
A comment carries what the code beside it cannot show: the contract a caller relies on, or the reason a maintainer needs before they change a line.

Pull requests are squash-merged into `main` with an empty body, so a reason the next editor needs goes in the code.

## Rustdoc states the contract

Open an item's rustdoc with one sentence that says what the item does.
Add more only for what a caller relies on and the signature does not say: units, ordering, blocking, cancel safety, or an invariant the item upholds.

Add `# Errors`, `# Panics` and `# Safety` sections where they apply, and `# Examples` on a public entry point.
Open a module with a header that names what the module provides and its role in the crate.

The workspace lints warn on `missing_docs`, and `cargo xtask clippy` denies warnings, so it fails on a public item with no rustdoc.
The workspace lints also warn on `clippy::missing_errors_doc`, so the gate fails on a public function that returns `Result` and has no `# Errors` section.
The lint reads only a bare `Result` return type.
If a function wraps its `Result`, write the section by hand.
Examples are a function that returns `Option<Result<…>>` or `impl Future<Output = Result<…>>`.

### Write the rustdoc of a rendered config field for the user

The site shows the rustdoc of a config field when a page [renders the option table of its struct](09-documentation.md#render-an-option-table-from-its-struct).
Write the rustdoc of such a field for the person who sets the key:

- Say what the key does and when to change it, in one paragraph.
- State a limit that a user can plausibly reach, such as the range of an interval.
- Give each link a full URL, because the site cannot resolve a rustdoc link.

Put the reason for a limit or a default in an inline comment, beside the code that applies it.

The rustdoc of a framework metric in [`names.rs`](repo:crates/spate-core/src/metrics/names.rs) follows the same rules, with two differences:

- Write one or two sentences, because `/metrics` carries the text on one line.
- Leave out links, because `/metrics` shows the text as it is written.

**Why:** the field or the metric then holds the only copy of the text, and a developer and a user read the same sentence.

## An inline comment states why

Write an inline comment where the code cannot show its reason:

- A guard on a line that looks removable, such as a deliberate re-read, an `#[inline(never)]`, or an ordering that must hold.
- A constraint the code relies on and does not show, such as a lock held or an upstream behavior.
- A `// SAFETY:` comment on every `unsafe` block, with the invariant that makes the block sound.

The workspace lints warn on the clippy lint `undocumented_unsafe_blocks`, so `cargo xtask clippy` fails on an `unsafe` block with no `// SAFETY:` comment.
[Run `unsafe` code under Miri](04-writing-a-test.md#run-unsafe-code-under-miri) says which `unsafe` blocks also need a test that Miri runs.

Leave self-evident code without a comment.
When a change removes what a comment defended, remove the comment too.

## Mark an exemption from an invariant

When code departs from a property in [Spate invariants](11-invariants.md), write an `INV-N exemption` comment on the statement that departs.
The comment says three things:

- What departs from the property.
- Why the code cannot hold it there.
- Which metric counts it, or that nothing counts it.

```rust
} else if re_enqueues >= self.parts.re_enqueue_cap {
    // INV-1 exemption: the unit is acknowledged and the object's new
    // content is not read. Without a cap, an object overwritten faster
    // than it is read is published again without end.
    // Counted in `spate_s3_source_overwrites_dropped_total`.
```

A public item that departs says so in its rustdoc, in the same words.
An API type has nothing to count, so its exemption leaves the third part out.

If the exemption can lose or repeat a record, say so on the connector's page too.

**Why:** the reason sits beside the code it excuses, so a change to that code meets it.
The page of invariants then states the properties alone.

## What never goes in a comment

Keep these out of every comment:

- History: old behavior, "now", upstream versions or advisory IDs.
- Callers: which ones, how many, how often.
- A tour of the control flow a reader can see.
- Line numbers.

The rejected alternative and how the change came about go in the pull request body.

A test's doc comment says what the test pins.
[Write the test's doc comment](04-writing-a-test.md#write-the-tests-doc-comment) gives the one line it may add.

## Write plain sentences

These rules cover documentation, rustdoc and comments.
They follow [ASD-STE100](https://asd-ste100.org/about_STE.html), Simplified Technical English, and state in our own words the parts that we use.
Its dictionary can help you choose a word.
Review does not enforce the dictionary.

Apply them to the text you add or edit, and leave the rest of the file as it is.

Decision records and blog posts skip some of them:

- [Keep it short](#keep-it-short).
- [Name what acts](#name-what-acts).
- The limit on the past and the future, in [Use the present tense](#use-the-present-tense).
- The limit on nouns in a row, in [Use one word for one meaning](#use-one-word-for-one-meaning).

A decision record also skips the rest of [Use the present tense](#use-the-present-tense).

This comment breaks several of the rules:

```rust
// In this fallback `delivered` is always 0: a mid-object stream error
// is fatal below (no ETag to pin a resumed read), so a retry never
// resumes partway, and every GET re-reads the whole object un-ranged.
```

This one gives the same reason and follows them:

```rust
// The store reports no ETag, so a resumed read could splice two versions of
// the object. A stream error after the first byte is therefore never retried,
// and every retry reads the whole object.
```

### Carry one idea

A reader follows each sentence on the first pass.
Check every sentence you add:

- It carries one idea, or one cause and its effect.
  Where one fact follows from another, join them with "because", "so" or "this means that".
  A reader left to connect two bare statements can connect them wrongly.
  Split a sentence that adds a second cause.
- The phrasing is full.
  "Then checks the result once" names what is checked, where "then looks once" leaves the reader to fill it in.
- The concrete case comes first.
  "To check that something did not happen, wait for an event that shows the code is past that point" opens on the case, and the principle follows.
- "It" and "this" point at one noun.
  Where two nouns could match, name the one you mean.
- Words are literal.
  A figure of speech such as "stands in for" or "gets no pass" makes the reader translate it first.
- The sentence before an example describes that example.
  An example placed after a sentence about what is not allowed reads as the thing not allowed.
- An exception is flagged where the rule is stated, so a reader who stops at the rule does not take it as absolute.
- A sentence opens with a capital letter.
  Reword one that would open on a lowercase identifier such as `librdkafka`.

### Keep it short

Aim for at most 20 words in an instruction and 25 in any other sentence.
Past that, look for a place to split.
Where a split would part a cause from its effect, keep the longer sentence.
Put at most six sentences in a paragraph.

### Name what acts

Write in the active voice: "the sink retries the batch".
Use the passive only where the actor is unknown or does not matter, as in "Unknown fields are rejected".

### Leave out "whose" and the "-ing" clause

Write "a sink that takes 256 ms to write", and never "a sink whose writes take 256 ms".

Write "the source reads the end and commits it", and never "reading the end, the source commits it".
A noun such as "tuning" and a heading are not clauses, so they may end in "-ing".

**Why:** both forms put a second idea into a sentence before the first one is complete.

### Use the present tense

Say what the code does in the simple present: "Unknown fields are rejected", and never "will be rejected".
A decision record is exempt, because it describes the decision as it stood.

Use the simple past or future only for an event at another time.
Write "the lease expired" where you would write "the lease has expired".

### Use one word for one meaning

Define a term once, in [the glossary](../user/07-reference/glossary.mdx), and use it consistently after.

Put at most three nouns in a row, unless they are an identifier or a glossary term.
"The timeout for a partition lease renewal" is easier to read than "the partition lease renewal timeout".

### Put the condition before the instruction

Write "If the sink is remote, raise the timeout", and never "raise the timeout if the sink is remote".

**Why:** a reader who acts on the first half of the second sentence acts wrongly.

### Write American English

Write `serialize`, `behavior` and `normalize`.
The one deliberate exception is `cancelled`, because the code and the docs already spell it that way.

**Why:** serde owns `Serializer` and `serialize`, so the API is permanently American, and British prose mismatches the identifier beside it.

### Leave out dramatic phrasing

Replacing one of these with another is no fix:

- A dramatic em-dash: "The lease expires — and the split is gone."
  The dash before the gloss of a `## Related` entry is fine.
- A colon reveal: "The cause is simple: the lease expired."
- Antithesis: "This is a guard, not a cache."
- An evaluative tail: "The lane owns its buffer, which keeps the design clean."
- An empty intensifier: "truly", "simply" or "very".

## Read time through the clock module

Read the time through [`spate_core::clock`](repo:crates/spate-core/src/clock.rs), or `spate_core::clock::tokio` in code on the tokio runtime:

- Code with behavior that depends on time takes an injected clock, so a test can move it.
- A read that must stay on real time, such as one that bounds a blocking vendor call, names `SystemClock`.
  In production code, a comment beside it says which wait it bounds.
- A duration that is only measured goes through `Stopwatch`.
- A wall-clock timestamp or an identifier comes from `wall_now`, and never feeds a deadline.

`clippy.toml` bans the direct reads, such as `Instant::now` and `SystemTime::now`, so `cargo xtask clippy` fails on one.
Test code follows the same rule and names `SystemClock`, with no comment needed.
[Tests that do not flake](05-flaky-tests.md#let-no-real-elapsed-time-decide-a-result-except-a-broker-timer) says when a test may depend on real time.

Some code cannot use the clock module, such as code in a crate that does without `spate-core`.
Keep the direct read there, under an `#[expect(clippy::disallowed_methods, reason = "…")]` that says why.

Every banned method is one lint, so an `expect` for one ban hides every other banned call in its scope.
Put it on the smallest statement that holds the call.
When the call takes a closure or a future, bind that first:

```rust
let write = async move { /* … */ };
#[expect(clippy::disallowed_methods, reason = "the set aborts the task when it drops")]
let handle = tasks.spawn(write);
```

[ADR-0136](../adr/0136-clock-reads-go-through-spate-core-clock.md) has the reasons and what the ban does not reach.

## Keep a change to one purpose

Make one logical change per commit.
Implement the smallest change that solves the problem, and leave polish to a follow-up.
Change a dependency, the formatting or unrelated code only when the task needs it.

## Reuse before you add

Before you add a function, type, constant, check, default or seam, search `crates/*/src` and `test-support/` for one that does the same job.
Search by the trait it wraps, the type it holds and the words in its name.

When new code would repeat existing logic or a similar type, share the original:

- A copy within a crate moves onto one helper in the same change.
- A copy across crates moves to where [The workspace](02-workspace.md#put-shared-code-in-spate-core-unless-its-api-names-a-connector-type) says shared code lives.

## Related

- [Documentation](09-documentation.md) — where a page belongs, and the rules for pages alone.
- [Writing a test](04-writing-a-test.md) — where a test lives, and what its doc comment says.
- [The workspace](02-workspace.md) — what belongs in `spate-core`.
- [`CONTRIBUTING.md`](repo:CONTRIBUTING.md) — commit messages, and pull request titles and bodies.
