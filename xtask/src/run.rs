//! Child-process execution, and the error every command reports through.

use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStderr, Command};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

/// A command that did not succeed.
#[derive(Debug)]
pub(crate) struct Error {
    pub(crate) message: String,
    /// The child's exit status, where one was produced, so it can be
    /// propagated unchanged.
    pub(crate) code: Option<i32>,
}

impl Error {
    pub(crate) fn msg(message: impl Into<String>) -> Self {
        let message = message.into();
        debug_assert!(!message.is_empty(), "an error carries a diagnostic");
        Self {
            message,
            code: None,
        }
    }

    /// An exit status a caller has already accounted for on stderr, reported
    /// with no further diagnostic.
    pub(crate) fn status(code: i32) -> Self {
        Self {
            message: String::new(),
            code: Some(code),
        }
    }
}

impl From<String> for Error {
    fn from(message: String) -> Self {
        Self::msg(message)
    }
}

pub(crate) type Outcome = Result<(), Error>;

/// One child process: what to run, where, and with which environment.
pub(crate) struct Step<'a> {
    pub(crate) program: &'a str,
    pub(crate) args: Vec<String>,
    /// Applied to this child alone.
    pub(crate) env: Vec<(&'a str, String)>,
    /// Relative to the repository root.
    pub(crate) dir: Option<&'a str>,
}

impl<'a> Step<'a> {
    pub(crate) fn new(program: &'a str, args: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        Self {
            program,
            args: args.into_iter().map(|a| a.as_ref().to_owned()).collect(),
            env: Vec::new(),
            dir: None,
        }
    }

    pub(crate) fn arg(mut self, arg: impl AsRef<str>) -> Self {
        self.args.push(arg.as_ref().to_owned());
        self
    }

    pub(crate) fn args(mut self, args: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.args
            .extend(args.into_iter().map(|a| a.as_ref().to_owned()));
        self
    }

    pub(crate) fn env(mut self, key: &'a str, value: impl Into<String>) -> Self {
        self.env.push((key, value.into()));
        self
    }

    pub(crate) fn dir(mut self, dir: &'a str) -> Self {
        self.dir = Some(dir);
        self
    }

    /// The shell form, for `--explain` and for the failure message.
    pub(crate) fn display(&self) -> String {
        let mut s = String::new();
        for (k, v) in &self.env {
            // A credential never reaches a log or an error message.
            let v = if k.ends_with("_TOKEN") { "***" } else { v };
            s.push_str(&format!("{k}=\"{v}\" "));
        }
        s.push_str(self.program);
        for a in &self.args {
            s.push(' ');
            s.push_str(&quote(a));
        }
        if let Some(d) = self.dir {
            s = format!("(cd {d} && {s})");
        }
        s
    }
}

/// The value of a flags variable such as `RUSTFLAGS`: what the environment
/// already sets, then the command's own flags.
pub(crate) fn join_flags(inherited: &str, own: &str) -> String {
    if inherited.is_empty() || own.is_empty() {
        return format!("{inherited}{own}");
    }
    format!("{inherited} {own}")
}

/// Runs steps in order, stopping at the first failure.
pub(crate) fn steps(root: &Path, explain: bool, steps: &[Step<'_>]) -> Outcome {
    for step in steps {
        run(root, explain, step)?;
    }
    Ok(())
}

/// Runs one step with stdio inherited, so output streams as the child writes
/// it and nothing is buffered or re-encoded.
pub(crate) fn run(root: &Path, explain: bool, step: &Step<'_>) -> Outcome {
    let line = step.display();
    if explain {
        println!("{line}");
        return Ok(());
    }
    let dir = step
        .dir
        .map_or_else(|| root.to_path_buf(), |d| root.join(d));
    // `current_dir` with a relative program is platform-specific and unstable.
    let status = Command::new(program_path(root, step.program))
        .args(step.args.iter().map(OsStr::new))
        .envs(step.env.iter().map(|(k, v)| (*k, v.as_str())))
        .current_dir(&dir)
        .status()
        .map_err(|e| Error::msg(format!("{}: {e}", step.program)))?;
    if status.success() {
        return Ok(());
    }
    Err(exited(&line, describe(&status), status.code()))
}

/// Resolves a repository-relative script against the root, leaving a bare name
/// for `PATH` to find.
fn program_path(root: &Path, program: &str) -> std::path::PathBuf {
    program
        .strip_prefix("./")
        .map_or_else(|| std::path::PathBuf::from(program), |rel| root.join(rel))
}

/// Whether a bare program name resolves to an executable file on `PATH`.
pub(crate) fn on_path(program: &str) -> bool {
    let Some(path) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&path).any(|dir| executable(&dir.join(program)))
}

#[cfg(unix)]
fn executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn executable(path: &Path) -> bool {
    path.is_file()
}

/// Runs one step and returns its stdout. Its stderr is inherited, so a failing
/// child's own diagnostic reaches the terminal alongside the exit status.
pub(crate) fn capture(root: &Path, step: &Step<'_>) -> Result<String, Error> {
    let dir = step
        .dir
        .map_or_else(|| root.to_path_buf(), |d| root.join(d));
    // `output()` would pipe stderr as well, and nothing here reads it.
    let out = Command::new(program_path(root, step.program))
        .args(step.args.iter().map(OsStr::new))
        .envs(step.env.iter().map(|(k, v)| (*k, v.as_str())))
        .current_dir(&dir)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| Error::msg(format!("{}: {e}", step.program)))?
        .wait_with_output()
        .map_err(|e| Error::msg(format!("{}: {e}", step.program)))?;
    if !out.status.success() {
        return Err(exited(
            &step.display(),
            describe(&out.status),
            out.status.code(),
        ));
    }
    String::from_utf8(out.stdout)
        .map_err(|e| Error::msg(format!("{}: stdout is not UTF-8: {e}", step.program)))
}

/// Runs one step with its stdio inherited and its stdin closed, reporting
/// whether it succeeded. A child reading stdin would otherwise consume what the
/// caller's own loop is reading.
pub(crate) fn succeeded(root: &Path, step: &Step<'_>) -> Result<bool, Error> {
    let dir = step
        .dir
        .map_or_else(|| root.to_path_buf(), |d| root.join(d));
    let status = Command::new(program_path(root, step.program))
        .args(step.args.iter().map(OsStr::new))
        .envs(step.env.iter().map(|(k, v)| (*k, v.as_str())))
        .current_dir(&dir)
        .stdin(std::process::Stdio::null())
        .status()
        .map_err(|e| Error::msg(format!("{}: {e}", step.program)))?;
    Ok(status.success())
}

/// What a child's streams do while it runs.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Streams {
    /// Both inherited.
    Inherit,
    /// Both discarded.
    Discard,
    /// stdout collected, stderr discarded.
    Collect,
    /// Both collected.
    Capture,
    /// stdout inherited, stderr copied to ours line by line and collected, so
    /// a child killed at a timeout has still shown what it wrote.
    Relay,
}

/// A child that ran to completion, whatever status it reported.
pub(crate) struct Completed {
    /// The status a shell would report: the exit code, or 128 plus the signal
    /// that killed the child.
    pub(crate) code: i32,
    /// Empty unless [`Streams::Collect`] or [`Streams::Capture`] gathered it.
    pub(crate) stdout: String,
    /// Empty unless [`Streams::Capture`] or [`Streams::Relay`] gathered it.
    pub(crate) stderr: String,
}

/// Runs one step and answers how it finished, leaving a non-zero status for the
/// caller to classify.
pub(crate) fn complete(root: &Path, step: &Step<'_>, streams: Streams) -> Result<Completed, Error> {
    collect(spawn(root, step, streams)?, streams, step.program)
}

/// How a step run under a budget ended.
pub(crate) struct Bounded {
    pub(crate) completed: Completed,
    /// The budget ran out and the child was signalled before it exited.
    pub(crate) stopped: bool,
}

/// How long a child sent SIGINT at its budget has to exit before it is sent
/// SIGKILL.
const GRACE: Duration = Duration::from_secs(60);

/// Runs one step with both streams inherited, and sends the child SIGINT when
/// `budget` runs out, then SIGKILL if it is still running [`GRACE`] later.
/// Blocks until the child has exited either way.
pub(crate) fn complete_within(
    root: &Path,
    step: &Step<'_>,
    budget: Duration,
) -> Result<Bounded, Error> {
    stop_within(root, step, budget, "INT", GRACE)
}

/// [`complete_within`] with the first signal and the grace before SIGKILL as
/// arguments.
#[expect(
    clippy::disallowed_methods,
    reason = "inherited streams leave the waiter only the child's exit to wait on, which SIGKILL bounds"
)]
fn stop_within(
    root: &Path,
    step: &Step<'_>,
    budget: Duration,
    first: &str,
    grace: Duration,
) -> Result<Bounded, Error> {
    // Collected or relayed streams would make the waiter read to EOF, which a
    // grandchild holding the pipes delays past the SIGKILL.
    let streams = Streams::Inherit;
    let child = spawn(root, step, streams)?;
    let pid = child.id().to_string();
    let program = step.program.to_owned();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || drop(tx.send(collect(child, streams, &program))));
    let signal = |name: &str| {
        // A child that exited since the deadline makes `kill` fail, which
        // changes nothing: the waiter has already sent its result.
        drop(succeeded(root, &Step::new("kill", ["-s", name, &pid])));
    };
    let lost = || {
        Error::msg(format!(
            "{}: the thread waiting on it panicked",
            step.program
        ))
    };
    match rx.recv_timeout(budget) {
        Ok(done) => {
            return done.map(|completed| Bounded {
                completed,
                stopped: false,
            });
        }
        Err(RecvTimeoutError::Disconnected) => return Err(lost()),
        Err(RecvTimeoutError::Timeout) => {}
    }
    signal(first);
    let done = match rx.recv_timeout(grace) {
        Ok(done) => done,
        Err(RecvTimeoutError::Disconnected) => return Err(lost()),
        Err(RecvTimeoutError::Timeout) => {
            signal("KILL");
            rx.recv().map_err(|_| lost())?
        }
    };
    done.map(|completed| Bounded {
        completed,
        stopped: true,
    })
}

/// Starts one step with its streams set up as `streams` asks.
fn spawn(root: &Path, step: &Step<'_>, streams: Streams) -> Result<Child, Error> {
    let dir = step
        .dir
        .map_or_else(|| root.to_path_buf(), |d| root.join(d));
    let mut command = Command::new(program_path(root, step.program));
    command
        .args(step.args.iter().map(OsStr::new))
        .envs(step.env.iter().map(|(k, v)| (*k, v.as_str())))
        .current_dir(&dir);
    match streams {
        Streams::Inherit => {}
        Streams::Discard => {
            command
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null());
        }
        Streams::Collect => {
            command
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null());
        }
        Streams::Capture => {
            command
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
        }
        Streams::Relay => {
            command.stderr(std::process::Stdio::piped());
        }
    }
    command
        .spawn()
        .map_err(|e| Error::msg(format!("{}: {e}", step.program)))
}

/// Waits for a child started by [`spawn`] and gathers what `streams` asked
/// for.
fn collect(mut child: Child, streams: Streams, program: &str) -> Result<Completed, Error> {
    let relayed = child
        .stderr
        .take_if(|_| streams == Streams::Relay)
        .map(relay);
    let out = child
        .wait_with_output()
        .map_err(|e| Error::msg(format!("{program}: {e}")))?;
    Ok(Completed {
        code: shell_code(&out.status),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: relayed.unwrap_or_else(|| String::from_utf8_lossy(&out.stderr).into_owned()),
    })
}

/// Copies a child's stderr to ours as it arrives, and answers what it read.
fn relay(stream: ChildStderr) -> String {
    let mut reader = BufReader::new(stream);
    let (mut seen, mut line) = (Vec::new(), Vec::new());
    while reader.read_until(b'\n', &mut line).is_ok_and(|n| n > 0) {
        drop(std::io::stderr().write_all(&line));
        seen.append(&mut line);
    }
    String::from_utf8_lossy(&seen).into_owned()
}

/// The status `$?` carries for a finished child.
fn shell_code(status: &std::process::ExitStatus) -> i32 {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    status.code().unwrap_or(1)
}

/// Runs one step with its stdout discarded and its stderr inherited.
pub(crate) fn quiet(root: &Path, explain: bool, step: &Step<'_>) -> Outcome {
    let line = step.display();
    if explain {
        println!("{line}");
        return Ok(());
    }
    let dir = step
        .dir
        .map_or_else(|| root.to_path_buf(), |d| root.join(d));
    let status = Command::new(program_path(root, step.program))
        .args(step.args.iter().map(OsStr::new))
        .envs(step.env.iter().map(|(k, v)| (*k, v.as_str())))
        .current_dir(&dir)
        .stdout(std::process::Stdio::null())
        .status()
        .map_err(|e| Error::msg(format!("{}: {e}", step.program)))?;
    if status.success() {
        return Ok(());
    }
    Err(exited(&line, describe(&status), status.code()))
}

/// Runs `probe` quietly and, when it fails, reports that the command needs
/// `install`. Under `explain` it prints the probe instead.
pub(crate) fn require(root: &Path, explain: bool, probe: &Step<'_>, install: &str) -> Outcome {
    if explain {
        println!("{}", probe.display());
        return Ok(());
    }
    quiet(root, false, probe).map_err(|_| Error::msg(format!("needs {install}")))
}

/// The outcome of a run over `attempted` items, of which `failed` failed. A
/// run that attempted nothing fails with `empty`, because it checked nothing.
pub(crate) fn tally(attempted: usize, failed: usize, unit: &str, empty: &str) -> Outcome {
    if attempted == 0 {
        return Err(Error::msg(empty));
    }
    if failed != 0 {
        return Err(Error::msg(format!("{failed} {unit} failed")));
    }
    Ok(())
}

/// The error for a step that finished with a failing status.
pub(crate) fn exited(line: &str, status: String, code: Option<i32>) -> Error {
    Error {
        message: format!("`{line}` exited {status}"),
        code,
    }
}

fn describe(status: &std::process::ExitStatus) -> String {
    status
        .code()
        .map_or_else(|| status.to_string(), |c| c.to_string())
}

/// Wraps an argument in single quotes when it holds anything a shell would
/// split or expand, so a printed line can be pasted back into a terminal.
fn quote(arg: &str) -> String {
    if !arg.is_empty()
        && arg
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_=/.:,+@".contains(c))
    {
        return arg.to_owned();
    }
    format!("'{}'", arg.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joined_flags_keep_both_sides_and_add_no_stray_space() {
        assert_eq!(join_flags("", ""), "");
        assert_eq!(join_flags("-a", ""), "-a");
        assert_eq!(join_flags("", "-b"), "-b");
        assert_eq!(join_flags("-a", "-b"), "-a -b");
    }

    #[test]
    fn a_tally_with_nothing_attempted_fails_with_its_message() {
        let err = tally(0, 0, "crate(s)", "checked nothing").unwrap_err();
        assert_eq!(err.message, "checked nothing");
    }

    #[test]
    fn a_tally_with_a_failure_fails_and_counts_it() {
        let err = tally(3, 1, "crate(s)", "checked nothing").unwrap_err();
        assert_eq!(err.message, "1 crate(s) failed");
    }

    #[test]
    fn a_tally_with_no_failure_passes() {
        assert!(tally(3, 0, "crate(s)", "checked nothing").is_ok());
    }

    #[test]
    fn a_printed_line_quotes_what_a_shell_would_split() {
        let step = Step::new("cargo", ["run"]).arg("two words").arg("-p=x");
        assert_eq!(step.display(), "cargo run 'two words' -p=x");
    }

    #[test]
    fn a_printed_line_carries_the_environment_and_the_directory() {
        let step = Step::new("npm", ["run", "build"])
            .env("CI", "true")
            .dir("website");
        assert_eq!(step.display(), r#"(cd website && CI="true" npm run build)"#);
    }

    /// A token passed in a child's environment is masked in the printed line.
    #[test]
    fn a_printed_line_masks_a_token() {
        let step = Step::new("gh", ["workflow", "run"]).env("GH_TOKEN", "ghs_secret");
        assert_eq!(step.display(), r#"GH_TOKEN="***" gh workflow run"#);
    }

    #[test]
    fn an_embedded_single_quote_survives_the_round_trip() {
        let step = Step::new("sh", ["-c"]).arg("echo 'hi'");
        assert_eq!(step.display(), r#"sh -c 'echo '\''hi'\'''"#);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic = "an error carries a diagnostic"]
    fn an_empty_message_is_rejected() {
        drop(Error::msg(""));
    }

    /// A step's own environment reaches the child `succeeded` spawns.
    #[cfg(unix)]
    #[test]
    fn a_step_environment_reaches_the_child_succeeded_spawns() {
        let root = crate::repo_root().unwrap();
        let step = Step::new("sh", ["-c", r#"test "$SPATE_STEP_ENV" = reached"#])
            .env("SPATE_STEP_ENV", "reached");
        assert!(succeeded(&root, &step).unwrap());
    }

    /// A non-zero exit reaches the caller as data, and `Collect` carries the
    /// child's stdout with it.
    #[cfg(unix)]
    #[test]
    fn a_completed_child_reports_its_own_code() {
        let root = crate::repo_root().unwrap();
        let step = Step::new("sh", ["-c", "printf 'out'; exit 100"]);
        let done = complete(&root, &step, Streams::Collect).unwrap();
        assert_eq!(done.code, 100);
        assert_eq!(done.stdout, "out");
        let done = complete(&root, &step, Streams::Discard).unwrap();
        assert_eq!(done.code, 100);
        assert_eq!(done.stdout, "");
    }

    /// `Capture` carries both streams, and `Relay` carries stderr alone.
    #[cfg(unix)]
    #[test]
    fn capture_carries_both_streams() {
        let root = crate::repo_root().unwrap();
        let step = Step::new("sh", ["-c", "printf 'out'; printf 'err' >&2; exit 101"]);
        let done = complete(&root, &step, Streams::Capture).unwrap();
        assert_eq!(done.code, 101);
        assert_eq!(done.stdout, "out");
        assert_eq!(done.stderr, "err");
        let done = complete(&root, &step, Streams::Collect).unwrap();
        assert_eq!(done.stdout, "out");
        assert_eq!(done.stderr, "");
    }

    /// A child still running when its budget runs out is sent SIGINT and
    /// reported as stopped, with the status that signal left.
    #[cfg(unix)]
    #[test]
    fn a_child_running_past_its_budget_is_stopped() {
        let root = crate::repo_root().unwrap();
        let step = Step::new("sleep", ["1000"]);
        let got = complete_within(&root, &step, Duration::ZERO).unwrap();
        assert!(got.stopped);
        assert_eq!(got.completed.code, 128 + 2);
    }

    /// A child that outlives the first signal by its grace is sent SIGKILL, so
    /// the wait ends. SIGCONT stands in for a SIGINT the child ignores.
    #[cfg(unix)]
    #[test]
    fn a_child_that_survives_the_first_signal_is_killed() {
        let root = crate::repo_root().unwrap();
        let step = Step::new("sleep", ["1000"]);
        let got = stop_within(&root, &step, Duration::ZERO, "CONT", Duration::ZERO).unwrap();
        assert!(got.stopped);
        assert_eq!(got.completed.code, 128 + 9);
    }

    /// A child that exits within its budget is reported as finished, with its
    /// own code.
    #[cfg(unix)]
    #[test]
    fn a_child_within_its_budget_finishes_with_its_own_code() {
        let root = crate::repo_root().unwrap();
        let step = Step::new("sh", ["-c", "exit 7"]);
        let got = complete_within(&root, &step, Duration::from_secs(3600)).unwrap();
        assert!(!got.stopped);
        assert_eq!(got.completed.code, 7);
    }

    /// A child killed by a signal reports the status a shell would, so nothing
    /// reads it as a clean exit.
    #[cfg(unix)]
    #[test]
    fn a_signalled_child_reports_128_plus_the_signal() {
        let root = crate::repo_root().unwrap();
        let step = Step::new("sh", ["-c", "kill -TERM $$"]);
        assert_eq!(
            complete(&root, &step, Streams::Discard).unwrap().code,
            128 + 15
        );
    }
}
