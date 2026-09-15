//! Command/pipeline execution. See the crate-level doc comment in
//! `lib.rs` for the design doc pointer.

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitStatus {
    pub success: bool,
    pub code: Option<i32>,
}

#[derive(Debug, Clone, Default)]
pub struct ExecutionOptions {
    pub capture_stdout: bool,
    pub capture_stderr: bool,
}

#[derive(Debug, Clone)]
pub struct CommandOutput {
    pub status: ExitStatus,
    pub stdout: Option<Vec<u8>>,
    pub stderr: Option<Vec<u8>>,
}

use std::process::{Command, Stdio};

pub fn run_command(
    plan: &spar_command::CommandPlan,
    options: &ExecutionOptions,
) -> std::io::Result<CommandOutput> {
    let mut command = Command::new(&plan.program);
    command.args(&plan.args);
    command.stdin(Stdio::inherit());
    command.stdout(if options.capture_stdout {
        Stdio::piped()
    } else {
        Stdio::inherit()
    });
    command.stderr(if options.capture_stderr {
        Stdio::piped()
    } else {
        Stdio::inherit()
    });

    let child = command.spawn()?;
    let output = child.wait_with_output()?;

    Ok(CommandOutput {
        status: ExitStatus {
            success: output.status.success(),
            code: output.status.code(),
        },
        stdout: options.capture_stdout.then_some(output.stdout),
        stderr: options.capture_stderr.then_some(output.stderr),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bare(program: &str, args: &[&str]) -> spar_command::CommandPlan {
        spar_command::CommandPlan {
            program: program.into(),
            args: args.iter().map(|s| s.to_string()).collect(),
            env: vec![],
            cwd: None,
            stdin: None,
            stdout: None,
            stderr: None,
        }
    }

    #[test]
    fn run_command_true_succeeds() {
        let out = run_command(&bare("true", &[]), &ExecutionOptions::default()).unwrap();
        assert!(out.status.success);
        assert_eq!(out.status.code, Some(0));
    }

    #[test]
    fn run_command_false_fails() {
        let out = run_command(&bare("false", &[]), &ExecutionOptions::default()).unwrap();
        assert!(!out.status.success);
        assert_eq!(out.status.code, Some(1));
    }

    #[test]
    fn run_command_preserves_argv_boundaries() {
        let out = run_command(
            &bare(
                "sh",
                &[
                    "-c",
                    "test \"$1\" = \"my important file.txt\"",
                    "_",
                    "my important file.txt",
                ],
            ),
            &ExecutionOptions::default(),
        )
        .unwrap();
        assert!(
            out.status.success,
            "argv element with a space must stay intact"
        );
    }

    #[test]
    fn run_command_resolves_via_path() {
        let out = run_command(&bare("echo", &["hi"]), &ExecutionOptions::default()).unwrap();
        assert!(out.status.success);
    }

    #[test]
    fn run_command_explicit_path_bypasses_path_search() {
        let out = run_command(&bare("/bin/true", &[]), &ExecutionOptions::default()).unwrap();
        assert!(out.status.success);
    }

    #[test]
    fn run_command_unknown_program_is_an_error_not_a_panic() {
        let result = run_command(
            &bare("definitely-not-a-real-command-xyz", &[]),
            &ExecutionOptions::default(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn exit_status_success_and_code_are_independent_fields() {
        let s = ExitStatus {
            success: true,
            code: Some(0),
        };
        assert!(s.success);
        assert_eq!(s.code, Some(0));
    }

    #[test]
    fn exit_status_signal_killed_has_no_code() {
        let s = ExitStatus {
            success: false,
            code: None,
        };
        assert!(!s.success);
        assert_eq!(s.code, None);
    }

    #[test]
    fn execution_options_default_captures_nothing() {
        let opts = ExecutionOptions::default();
        assert!(!opts.capture_stdout);
        assert!(!opts.capture_stderr);
    }

    #[test]
    fn command_output_holds_status_and_optional_streams() {
        let out = CommandOutput {
            status: ExitStatus {
                success: true,
                code: Some(0),
            },
            stdout: Some(b"hi\n".to_vec()),
            stderr: None,
        };
        assert_eq!(out.stdout.as_deref(), Some(b"hi\n".as_slice()));
        assert!(out.stderr.is_none());
    }
}
