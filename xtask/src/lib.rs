//! Repository automation for this workspace.
//!
//! `cargo xtask` is an alias for this package's binary, declared in `.cargo/config.toml`.
//! `cargo xtask --help` lists the commands.
//!
//! The library half exists for `spate-test-support`, which reads a pinned image
//! through [`container_image`] in the test's own process.

// A command-line tool writes to stdout and stderr.
#![allow(clippy::print_stdout, clippy::print_stderr)]

mod checks;
mod ci;
mod commands;
mod release;
mod run;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::Parser;

use commands::Command;

#[derive(Parser)]
#[command(
    name = "cargo xtask",
    about = "spate repository automation",
    disable_help_subcommand = true,
    subcommand_required = true,
    arg_required_else_help = true
)]
pub(crate) struct Cli {
    /// Print each child process this would run, and run none of them.
    #[arg(long, global = true)]
    explain: bool,

    #[command(subcommand)]
    command: Command,
}

/// Runs the command this process's arguments name, as the binary does.
pub fn main() -> ExitCode {
    let cli = Cli::parse();
    let root = match repo_root() {
        Ok(root) => root,
        Err(e) => {
            eprintln!("{}xtask: {e}", annotation());
            return ExitCode::FAILURE;
        }
    };
    match commands::dispatch(&root, cli.explain, cli.command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if !e.message.is_empty() {
                eprintln!("{}xtask: {}", annotation(), e.message);
            }
            let code = e.code.unwrap_or(1);
            ExitCode::from(u8::try_from(code).unwrap_or(1))
        }
    }
}

/// The lines `cargo xtask container-image` prints on stdout for `args`, joined
/// by newlines. Lines about a pull go to stderr, as they do from the command.
///
/// # Errors
///
/// The message the command would fail with, or clap's when `args` do not
/// parse.
pub fn container_image(args: &[&str]) -> Result<String, String> {
    let argv = ["cargo xtask", "container-image"].iter().chain(args);
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Command::ContainerImage(image) = cli.command else {
        return Err(format!("{args:?} names another command"));
    };
    let lines =
        commands::container_image(&repo_root()?, cli.explain, &image).map_err(|e| e.message)?;
    Ok(lines.join("\n"))
}

/// The `::error::` prefix a workflow annotation needs, empty off a runner.
fn annotation() -> &'static str {
    if std::env::var_os("GITHUB_ACTIONS").is_some() {
        "::error::"
    } else {
        ""
    }
}

fn repo_root() -> Result<PathBuf, String> {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| "xtask/ has no parent".to_string())
}

#[cfg(test)]
mod tests {
    use super::container_image;

    /// The library reads the image the command prints.
    #[test]
    fn an_image_reads_as_the_command_prints_it() {
        let tagged = container_image(&["elasticmq"]).unwrap();
        let pinned = container_image(&["--ref", "elasticmq"]).unwrap();
        assert!(
            pinned.starts_with(&format!("{tagged}@sha256:")),
            "{tagged} {pinned}"
        );
    }

    /// A bad argument is an error for the caller, and does not end the process.
    #[test]
    fn a_bad_argument_is_an_error() {
        let error = container_image(&["--no-such-flag"]).unwrap_err();
        assert!(error.contains("--no-such-flag"), "{error}");
        assert_eq!(
            container_image(&["no-such-service"]).unwrap_err(),
            "ci/no-such-service/PRIMARY is missing; every service declares a primary lane"
        );
    }

    /// Several lines come back joined, as `--explain` prints them.
    #[test]
    fn several_lines_are_joined() {
        let plan = container_image(&["--pull", "elasticmq", "--explain"]).unwrap();
        assert_eq!(plan.lines().count(), 3, "{plan}");
    }
}
