//! Running a command in a container.

use testcontainers::core::{CmdWaitFor, ExecCommand};
use testcontainers::{Container, Image};

use crate::container_log::{container_output, container_tails};

/// Runs `command` in `container` until it exits, and gives its stdout, or an
/// error naming `what` with the exit code and both streams.
pub(crate) fn run_in<I: Image>(
    container: &Container<I>,
    what: &str,
    command: Vec<String>,
) -> Result<String, String> {
    let mut exec = container
        .exec(ExecCommand::new(command).with_cmd_ready_condition(CmdWaitFor::exit()))
        .map_err(|e| format!("{what}: {e}"))?;
    let stdout = container_output(exec.stdout_to_vec());
    let stderr = container_output(exec.stderr_to_vec());
    exec_result(what, exec.exit_code().ok().flatten(), &stdout, &stderr)
}

/// What a command `what` names gives once it ends with `code`: its stdout on
/// 0, otherwise an error with the code and both streams.
fn exec_result(
    what: &str,
    code: Option<i64>,
    stdout: &str,
    stderr: &str,
) -> Result<String, String> {
    if code == Some(0) {
        return Ok(stdout.to_owned());
    }
    let heading = code.map_or_else(
        || format!("{what}: no exit code"),
        |code| format!("{what}: exit code {code}"),
    );
    Err(format!(
        "{heading}\n{}",
        container_tails(what, stdout, stderr)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A command that exits 0 gives its stdout. Any other code, or none, is an
    /// error naming the command, the code and both streams.
    #[test]
    fn a_command_exit_decides_its_result() {
        assert_eq!(
            exec_result("move t/0 to Redpanda node 1", Some(0), "out", "err"),
            Ok("out".to_owned())
        );
        let tails = "---- last 200 lines of move t/0 to Redpanda node 1 stdout ----\nout\n\
                     ---- last 200 lines of move t/0 to Redpanda node 1 stderr ----\nerr";
        assert_eq!(
            exec_result("move t/0 to Redpanda node 1", Some(1), "out", "err"),
            Err(format!("move t/0 to Redpanda node 1: exit code 1\n{tails}"))
        );
        assert_eq!(
            exec_result("move t/0 to Redpanda node 1", None, "out", "err"),
            Err(format!(
                "move t/0 to Redpanda node 1: no exit code\n{tails}"
            ))
        );
    }
}
