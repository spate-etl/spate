# AI policy

AI tools are used on this project and their use is encouraged. What a
contribution has to withstand is the same however it was produced, and this page
says what that is.

## Getting oriented

An assistant is good at entering a large Rust workspace: ask it to trace a record
from a source poll to a committed watermark, or to explain what the checkpoint
tracker is protecting.

It will not give you the intuition, and this codebase punishes its absence. The
properties the engine holds to are mostly *negative*: what must never happen, on
a path that looks fine when it does. `docs/INVARIANTS.md` states them, each
numbered `INV-N` and cited everywhere else by that number. Read them yourself, in
the source, before changing engine behavior.

## You own what you submit

Opening a pull request or an issue means vouching for it. Ideally that means you
can say what the change does, why it is correct, and how it fits the invariants
above. If a reviewer asks a question, answer it in your own words rather than
relaying a model's.

That applies whether you wrote every line, used an assistant, or anything
between. The bar is whether somebody understands the change.

## Keep conversations human

Issue threads, pull request descriptions and review discussion work best with a
person behind them. Polishing your grammar with a tool is fine. The ideas, the
judgement, and the answers to review questions should be yours.

A pull request or issue whose review questions go unanswered by a person may be
closed without further review. An account that keeps opening them may be
blocked from the organization. If you think one was closed in error, say so on
it and a maintainer will take another look.

## Quality over volume

One clear problem and one clear solution per pull request gets read and merged
faster than a large change that does several things.

In practice:

- Tie it to an issue. `CONTRIBUTING.md` says when that issue has to be assigned
  to you.
- Run `cargo xtask ci` and check it by exit code.
- Keep the diff small enough to read in one sitting. Where a change has a natural
  split, such as a helper that can land first, split it.
- Skip the drive-by cleanup. A formatting sweep bundled with a fix makes the fix
  harder to review and harder to revert.

## Delivery-correctness changes need a reproduction

At-least-once is the promise everything else is arranged around. A change to
delivery semantics, meaning anything that could commit a watermark past
unacknowledged data, is judged on evidence rather than on reasoning that reads
well. A plausible explanation of why the fix is correct is not evidence. A
failing test that passes afterwards is.

`spate-test`'s scripted source and capture sink reproduce most engine behavior
with no infrastructure at all, so that test is cheap to write. It is the most
useful thing you can attach.

The same applies to performance claims: numbers are re-measured on reference
hardware under the published protocol before they are acted on.

## Good first issues

Don't use AI tools to fix an issue labelled `good first issue`. These issues are
rarely urgent, and they are kept for a new contributor to learn the codebase by
working one through. Handing the fix to a tool spends that opportunity, whether
or not you are new here. Asking an assistant to explain the code around the
issue is fine, as [Getting oriented](#getting-oriented) describes; the change
itself should be yours.

## Agentic contributions

A pull request written by an agent is held to the bar above: understood by the
person submitting it, covered by tests, and validated against real
infrastructure where the change warrants it.

Commits and pull request bodies carry no AI attribution trailers or footers: no
`Co-Authored-By` for a model, no "generated with" line. Commit messages likewise
do not reference plans or iterations.

## Say how AI was used

Every pull request answers the AI usage section of the pull request template.
A change made without AI answers `None`. If the section could be left out, a
reviewer could not tell a change made without AI from a section somebody forgot.

The section asks for the level of AI involvement, each model that wrote part of
the change, the harness that ran it, and what a person did. AI is tooling, like
an IDE. Outside a good first issue, every level is accepted, Autonomous
included, and the bar above is the same at each.

Models and harnesses are named so that maintainers can see how each one does in
this codebase, and where the guidance given to agents is missing for one of
them.

"What a person did" holds only what a person did themselves, because a reviewer
reads it as the human check on the change. An agent that fills in the section
writes "Nothing yet" when the person has said nothing.

## Licensing

Contributions are accepted under Apache-2.0 §5, inbound under the same terms as
outbound. There is no CLA. If you reproduce code from elsewhere, whether you
found it or a model produced it, you are responsible for its license being
compatible, and for saying where it came from.

---

If something is not covered here, the principle underneath it is: be considerate
of reviewers' time, and take ownership of what you submit. Thank you for
contributing.
