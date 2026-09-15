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

fn resolve_redirection(
    redirection: &Option<spar_command::Redirection>,
    capture: bool,
) -> std::io::Result<Stdio> {
    match redirection {
        Some(spar_command::Redirection::File { path, mode }) => {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(matches!(mode, spar_command::RedirectMode::Truncate))
                .append(matches!(mode, spar_command::RedirectMode::Append))
                .open(path)?;
            Ok(Stdio::from(file))
        }
        Some(spar_command::Redirection::DuplicateFd(_)) => {
            // Task 7.
            unimplemented!("DuplicateFd resolved separately — see Task 7")
        }
        None => Ok(if capture {
            Stdio::piped()
        } else {
            Stdio::inherit()
        }),
    }
}

pub fn run_command(
    plan: &spar_command::CommandPlan,
    options: &ExecutionOptions,
) -> std::io::Result<CommandOutput> {
    let mut command = Command::new(&plan.program);
    command.args(&plan.args);
    if let Some(spar_command::WorkingDirectory::Path(path)) = &plan.cwd {
        command.current_dir(path);
    }
    for spar_command::EnvironmentOverride { key, value } in &plan.env {
        command.env(key, value);
    }
    command.stdin(Stdio::inherit());
    command.stdout(resolve_redirection(&plan.stdout, options.capture_stdout)?);
    command.stderr(resolve_redirection(&plan.stderr, options.capture_stderr)?);

    let child = command.spawn()?;
    let output = child.wait_with_output()?;

    Ok(CommandOutput {
        status: ExitStatus {
            success: output.status.success(),
            code: output.status.code(),
        },
        // Capture only actually happened if `resolve_redirection` chose
        // `Stdio::piped()` for that stream — its `None` arm — i.e. no
        // explicit redirect preempted it. An explicit redirect must never
        // report a (misleadingly empty) captured buffer.
        stdout: (plan.stdout.is_none() && options.capture_stdout).then_some(output.stdout),
        stderr: (plan.stderr.is_none() && options.capture_stderr).then_some(output.stderr),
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
    fn explicit_stdout_redirect_wins_over_capture_request() {
        let path = temp_path("explicit-wins.log");
        let mut plan = bare("echo", &["to-file-not-buffer"]);
        plan.stdout = Some(spar_command::Redirection::File {
            path: path.to_string_lossy().into_owned(),
            mode: spar_command::RedirectMode::Truncate,
        });
        let mut options = ExecutionOptions::default();
        options.capture_stdout = true;
        let out = run_command(&plan, &options).unwrap();
        assert!(
            out.stdout.is_none(),
            "capture must not apply when an explicit redirect is set"
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "to-file-not-buffer\n"
        );
        let _ = std::fs::remove_file(&path);
    }

    fn temp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("spar-process-{}-{}", std::process::id(), name))
    }

    #[test]
    fn run_command_stdout_truncate_redirect_creates_and_overwrites() {
        let path = temp_path("truncate.log");
        std::fs::write(&path, b"stale content\n").unwrap();
        let mut plan = bare("echo", &["fresh"]);
        plan.stdout = Some(spar_command::Redirection::File {
            path: path.to_string_lossy().into_owned(),
            mode: spar_command::RedirectMode::Truncate,
        });
        run_command(&plan, &ExecutionOptions::default()).unwrap();
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(contents, "fresh\n");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn run_command_stdout_append_redirect_preserves_prior_content() {
        let path = temp_path("append.log");
        std::fs::write(&path, b"first\n").unwrap();
        let mut plan = bare("echo", &["second"]);
        plan.stdout = Some(spar_command::Redirection::File {
            path: path.to_string_lossy().into_owned(),
            mode: spar_command::RedirectMode::Append,
        });
        run_command(&plan, &ExecutionOptions::default()).unwrap();
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(contents, "first\nsecond\n");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn run_command_stderr_redirect_is_independent_of_stdout() {
        let path = temp_path("stderr.log");
        let mut plan = bare("sh", &["-c", "echo out; echo err 1>&2"]);
        plan.stderr = Some(spar_command::Redirection::File {
            path: path.to_string_lossy().into_owned(),
            mode: spar_command::RedirectMode::Truncate,
        });
        let mut options = ExecutionOptions::default();
        options.capture_stdout = true;
        let out = run_command(&plan, &options).unwrap();
        assert_eq!(String::from_utf8(out.stdout.unwrap()).unwrap(), "out\n");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "err\n");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn run_command_honors_cwd_override() {
        let dir = std::env::temp_dir().join(format!("spar-process-cwd-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut plan = bare("pwd", &[]);
        plan.cwd = Some(spar_command::WorkingDirectory::Path(
            dir.to_string_lossy().into_owned(),
        ));
        let mut options = ExecutionOptions::default();
        options.capture_stdout = true;
        let out = run_command(&plan, &options).unwrap();
        let printed = String::from_utf8(out.stdout.unwrap()).unwrap();
        assert_eq!(
            std::fs::canonicalize(printed.trim()).unwrap(),
            std::fs::canonicalize(&dir).unwrap()
        );
        let _ = std::fs::remove_dir(&dir);
    }

    #[test]
    fn run_command_applies_env_override_without_dropping_inherited_vars() {
        std::env::set_var("SPAR_PROCESS_TEST_INHERITED", "inherited-value");
        let mut plan = bare(
            "sh",
            &[
                "-c",
                "printf '%s|%s' \"$SPAR_PROCESS_TEST_INHERITED\" \"$SPAR_PROCESS_TEST_OVERRIDE\"",
            ],
        );
        plan.env = vec![spar_command::EnvironmentOverride {
            key: "SPAR_PROCESS_TEST_OVERRIDE".into(),
            value: "override-value".into(),
        }];
        let mut options = ExecutionOptions::default();
        options.capture_stdout = true;
        let out = run_command(&plan, &options).unwrap();
        let printed = String::from_utf8(out.stdout.unwrap()).unwrap();
        assert_eq!(printed, "inherited-value|override-value");
        std::env::remove_var("SPAR_PROCESS_TEST_INHERITED");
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
