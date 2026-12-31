---
description: "Install the Rust toolchain and the tools the gates call, exempt your terminal from Gatekeeper on macOS, install the commit hook, and run the gates once."
---

# Set up your clone

Do this once per clone, in the order below.
Each step names the command that needs it, so if you never run that command, you can skip the tool.

## Install the toolchain

Install the current stable Rust through [rustup](https://rustup.rs), with the `rustfmt` and `clippy` components.
CI builds and tests on the current stable release.

Run `cargo xtask ci` with cargo 1.97 or later.
Clippy and the feature matrix's build on default features deny warnings through cargo's `build.warnings` setting.
An older cargo ignores that setting, so `cargo xtask clippy` and `cargo xtask hack` stop with an error before they build anything.

The workspace's minimum supported Rust version is the `rust-version` in the root `Cargo.toml`, currently 1.96.
CI's `Check (MSRV)` job type-checks the workspace on that version, so code you write must build there.

The repository has no `rust-toolchain.toml` at its root.
The pins under `toolchains/` are for commands that need one particular release.
Install the release that `toolchains/stable/rust-toolchain.toml` names as well, because `cargo xtask ci` runs `cargo xtask public-deps` on it.
The semver check, `cargo xtask semver-checks`, runs on it too.
If the release is missing, rustup installs it when the command starts.
If you turned off rustup's automatic install, the command stops and prints the `rustup` command that installs it.

## Install the tools the gates call

The gates in `cargo xtask ci` call these tools.
If one is missing, the command fails and names the first one it cannot find:

| Tool | Called by | Version |
| --- | --- | --- |
| [cargo-nextest](https://nexte.st) | the test suite | 0.9.150 or later |
| [cargo-hack](https://github.com/taiki-e/cargo-hack) | the feature matrix | any |
| [cargo-deny](https://github.com/EmbarkStudios/cargo-deny) | licenses and advisories | any |
| [rumdl](https://github.com/rvben/rumdl) | `cargo xtask tidy markdown` | 0.3.0, as CI pins |
| [zizmor](https://github.com/zizmorcore/zizmor) | `cargo xtask tidy zizmor` | 1.28.0, as CI pins |
| [shellcheck](https://www.shellcheck.net) | `cargo xtask tidy shellcheck` | any |

Install the same rumdl and zizmor versions as CI.
**Why:** a newer rumdl can reflow pages differently, and a newer zizmor can change which audits it runs.
Your local result would then differ from CI's.

Nextest checks its own version against `.config/nextest.toml`.
A version below the required one stops the run.

These commands need more, and `cargo xtask ci` runs none of them:

| Command | Needs |
| --- | --- |
| `cargo xtask integration-test` | Docker |
| `cargo xtask docs` | Node, at the major version in `.nvmrc`, which `nvm install` reads, and the `website/benchmark` submodule: run `git submodule update --init website/benchmark` |
| `cargo xtask fuzz`, `cargo xtask miri` | A nightly toolchain; `--nightly <channel>` selects the dated one that `toolchains/nightly/` pins for CI. The fuzz commands also need cargo-fuzz, which `cargo xtask fuzz install` installs. `cargo xtask miri` also needs the `miri` and `rust-src` components: run `rustup component add --toolchain <channel> miri rust-src` |
| `cargo xtask docsrs` | A nightly toolchain. CI builds on the latest nightly, as docs.rs does, and the command runs on your `nightly` channel by default, so run `rustup update nightly` to match CI |
| `cargo xtask bench counted` | Linux, valgrind and `gungraun-runner`, at the versions [Run the counted tier](07-performance.md#run-the-counted-tier) gives |
| `cargo xtask mutants` | [cargo-mutants](https://mutants.rs) |

## Exempt your terminal from Gatekeeper on macOS

On macOS, add your terminal to *System Settings → Privacy & Security → Developer Tools*.

**Why:** Gatekeeper scans each freshly linked binary on its first run, and the binary waits for tens of seconds at 0% CPU while it does.
Across this workspace that costs about half an hour per edit-and-test cycle.

## Install the commit hook

Run this once per clone:

```sh
cargo xtask hooks install
```

It points `core.hooksPath` at `.githooks/`, and every worktree of the clone shares the setting.
The `commit-msg` hook checks each commit's subject against the rule in [`CONTRIBUTING.md`](repo:CONTRIBUTING.md).

The hook builds xtask first.
When cargo is missing or xtask does not build, it prints a warning and lets the commit through.
CI checks the pull request title either way.

The command refuses to replace a `core.hooksPath` that points somewhere else.
It also names any hook in the default hook directory that will stop running.

## Run the gates once

Run the full gate before your first change:

```sh
cargo xtask ci
```

It checks that every tool is installed, and it warms the build cache for the working loop.
[Commands and CI](03-commands.md) says what it runs and what CI adds.

## Related

- [`CONTRIBUTING.md`](repo:CONTRIBUTING.md) — how to find an issue, and how to open a pull request.
- [Commands and CI](03-commands.md) — the working loop and every gate.
- [Writing a test](04-writing-a-test.md) — where a test lives and which harness to use.
