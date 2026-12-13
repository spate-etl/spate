<!--
Delete every section that does not apply, and every comment like this one. AI
usage applies to every pull request, so it stays. The squash merge keeps only
the title, so this body is the lasting record of why the change is shaped the
way it is.

Contributions are accepted under Apache-2.0 §5. There is no CLA to sign.

docs/developer/09-before-review.md says what a review checks.
-->

## What this changes, and why

<!--
`Closes #123.` on a line of its own first, if an issue tracks this.

One sentence: why this exists. Then what it does, and where its scope stops.
Open on the problem a user hits, not the symptom in the code: "the final batch
never reaches the sink on shutdown", not "`ChunkWriter` drops the last frame".

Then the argument for the approach: why this shape and not the alternative.

Say where this delivers less, more, or something other than the issue asked
for. That comparison is the one a reviewer cannot make alone.

Deferred work goes under `Anything else`, and so does evidence that needs more
than a clause.
-->

## Invariants

<!--
Name the numbers this change touches and say how each property still holds.
Touching one is not a problem. Answer "None." if it touches none.

docs/INVARIANTS.md states each invariant in full and is the only place that
does.
-->

## Semver

<!-- Delete all but one. Pre-1.0, a breaking change is fine if it is announced. -->

- [ ] Additive — nothing existing changes
- [ ] Breaking — and a fragment under `changelog.d/` opens with `**Breaking:**`

## Checks

<!-- Tick what you ran. Nothing else belongs under this heading. -->

- [ ] `cargo xtask ci`
- [ ] `cargo xtask docs`, if this touches docs
- [ ] Title is `area: description` for one area, no AI attribution trailers
- [ ] A fragment under `changelog.d/` if this touches what a crate ships, or a
      line reading `Changelog: none` in this body. `changelog.d/README.md`
      says when

## AI usage

<!--
Answer this section on every pull request, including one made without AI.
AI_POLICY.md says why it is asked.

Read the levels from the top, keep the first one that is true, and delete the
rest. Autocomplete and a grammar check do not count as use.
-->

- [ ] Autonomous — an agent worked from the issue alone, and a person approved
      the result
- [ ] Collaborative — an agent did much of the work, and a person shaped the
      design with it
- [ ] Assisted — a person wrote the change, and a model helped with part of it
- [ ] None

<!--
If you kept None, delete the three lines below.

Models: each model that wrote code, tests or text in this pull request, as the
harness names it, with its effort setting in brackets if the harness shows one.

Harness: the tool that ran the model, such as Claude Code, Codex CLI or Cursor.

What a person did: only what the person said they did, such as the design they
chose, the files they read and what they ran. An agent filling this in writes
"Nothing yet" when the person has said nothing.
-->

Models:
Harness:
What a person did:

## Anything else

<!--
Most changes delete this section.

Keep it to point a reviewer at the lines worth their attention, to say how to
reject one part without blocking the rest, or to report something you verified
by hand that no automated test captures. A change with no runtime behavior has
nothing of that last kind to report.

A defect you found along the way and left alone belongs in its own issue rather
than here. If you measured something, say what you measured it on and how quiet
the machine was.
-->
