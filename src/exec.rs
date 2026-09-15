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

#[cfg(test)]
mod tests {
    use super::*;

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
