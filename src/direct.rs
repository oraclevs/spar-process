use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub enum DirectStdin {
    Null,
    Inherit,
    Text(Vec<u8>),
    File(PathBuf),
}

#[derive(Debug, Clone)]
pub enum DirectOutput {
    Capture,
    Inherit,
    Discard,
    Tee,
    File { path: PathBuf, append: bool },
}

#[derive(Debug, Clone)]
pub struct DirectCommandOptions {
    pub program: OsString,
    pub args: Vec<OsString>,
    pub stdin: DirectStdin,
    pub stdout: DirectOutput,
    pub stderr: DirectOutput,
    pub cwd: Option<PathBuf>,
    /// A None value removes the named variable from the child environment.
    pub env: Vec<(OsString, Option<OsString>)>,
    pub clear_env: bool,
    pub timeout: Option<Duration>,
    pub cancel: Option<Arc<AtomicBool>>,
    /// Maximum bytes retained per captured stream, including tee streams.
    pub max_output_bytes: usize,
    pub check: bool,
}

impl DirectCommandOptions {
    pub fn new(program: impl Into<OsString>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            stdin: DirectStdin::Null,
            stdout: DirectOutput::Capture,
            stderr: DirectOutput::Capture,
            cwd: None,
            env: Vec::new(),
            clear_env: false,
            timeout: None,
            cancel: None,
            max_output_bytes: 8 * 1024 * 1024,
            check: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectCommandOutput {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: Option<i32>,
    pub success: bool,
    pub duration: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectErrorKind {
    ExecutableNotFound,
    PermissionDenied,
    InvalidWorkingDirectory,
    SpawnFailed,
    NonZeroExit,
    Timeout,
    Cancelled,
    OutputLimitExceeded,
    StreamError,
    InvalidConfiguration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectCommandError {
    pub kind: DirectErrorKind,
    pub message: String,
    pub output: DirectCommandOutput,
}

impl std::fmt::Display for DirectCommandError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.message)
    }
}

impl std::error::Error for DirectCommandError {}

fn error(
    kind: DirectErrorKind,
    message: impl Into<String>,
    started: Instant,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    exit_code: Option<i32>,
) -> DirectCommandError {
    DirectCommandError {
        kind,
        message: message.into(),
        output: DirectCommandOutput {
            stdout,
            stderr,
            exit_code,
            success: false,
            duration: started.elapsed(),
        },
    }
}

fn open_output(path: &PathBuf, append: bool) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .write(true)
        .append(append)
        .truncate(!append)
        .open(path)
}

fn resolve_path(path: &PathBuf, cwd: Option<&PathBuf>) -> PathBuf {
    match cwd {
        Some(cwd) if path.is_relative() => cwd.join(path),
        _ => path.clone(),
    }
}

fn configure_output(mode: &DirectOutput, cwd: Option<&PathBuf>) -> io::Result<Stdio> {
    match mode {
        DirectOutput::Capture | DirectOutput::Tee => Ok(Stdio::piped()),
        DirectOutput::Inherit => Ok(Stdio::inherit()),
        DirectOutput::Discard => Ok(Stdio::null()),
        DirectOutput::File { path, append } => {
            open_output(&resolve_path(path, cwd), *append).map(Stdio::from)
        }
    }
}

struct DrainResult {
    bytes: Vec<u8>,
    exceeded: bool,
    error: Option<io::Error>,
}

fn drain<R: Read>(
    mut reader: R,
    mode: DirectOutput,
    limit: usize,
    stop: Arc<AtomicBool>,
    is_stdout: bool,
) -> DrainResult {
    let mut bytes = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(count) => {
                if matches!(mode, DirectOutput::Tee) {
                    let result = if is_stdout {
                        let mut destination = io::stdout().lock();
                        destination
                            .write_all(&chunk[..count])
                            .and_then(|_| destination.flush())
                    } else {
                        let mut destination = io::stderr().lock();
                        destination
                            .write_all(&chunk[..count])
                            .and_then(|_| destination.flush())
                    };
                    if let Err(error) = result {
                        stop.store(true, Ordering::Release);
                        return DrainResult {
                            bytes,
                            exceeded: false,
                            error: Some(error),
                        };
                    }
                }
                let remaining = limit.saturating_sub(bytes.len());
                bytes.extend_from_slice(&chunk[..count.min(remaining)]);
                if count > remaining {
                    stop.store(true, Ordering::Release);
                    return DrainResult {
                        bytes,
                        exceeded: true,
                        error: None,
                    };
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => {
                stop.store(true, Ordering::Release);
                return DrainResult {
                    bytes,
                    exceeded: false,
                    error: Some(error),
                };
            }
        }
    }
    DrainResult {
        bytes,
        exceeded: false,
        error: None,
    }
}

fn kill_direct_group(child: &mut Child, grouped: bool) {
    #[cfg(unix)]
    if grouped {
        // The direct API does not take terminal foreground ownership.
        unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
    }
    #[cfg(not(unix))]
    let _ = grouped;
    let _ = child.kill();
}

fn stop_and_reap(child: &mut Child, grouped: bool) -> io::Result<std::process::ExitStatus> {
    kill_direct_group(child, grouped);
    child.wait()
}

/// Execute one program directly. Captured bytes are preserved exactly; consumers
/// choose their own text conversion. Noninteractive children use an isolated
/// process group so a timeout also closes pipes held by ordinary descendants.
pub fn run_direct(
    options: &DirectCommandOptions,
) -> Result<DirectCommandOutput, DirectCommandError> {
    let started = Instant::now();
    if options.program.is_empty() {
        return Err(error(
            DirectErrorKind::InvalidConfiguration,
            "program is empty",
            started,
            vec![],
            vec![],
            None,
        ));
    }
    if let Some(cwd) = &options.cwd {
        if !cwd.is_dir() {
            return Err(error(
                DirectErrorKind::InvalidWorkingDirectory,
                format!("invalid working directory: {}", cwd.display()),
                started,
                vec![],
                vec![],
                None,
            ));
        }
    }

    let mut command = Command::new(&options.program);
    command.args(&options.args);
    if let Some(cwd) = &options.cwd {
        command.current_dir(cwd);
    }
    if options.clear_env {
        command.env_clear();
    }
    for (name, value) in &options.env {
        match value {
            Some(value) => {
                command.env(name, value);
            }
            None => {
                command.env_remove(name);
            }
        }
    }

    let stdin = match &options.stdin {
        DirectStdin::Null => Ok(Stdio::null()),
        DirectStdin::Inherit => Ok(Stdio::inherit()),
        DirectStdin::Text(_) => Ok(Stdio::piped()),
        DirectStdin::File(path) => {
            File::open(resolve_path(path, options.cwd.as_ref())).map(Stdio::from)
        }
    };
    let stdin = stdin.map_err(|cause| {
        error(
            DirectErrorKind::StreamError,
            cause.to_string(),
            started,
            vec![],
            vec![],
            None,
        )
    })?;
    let stdout = configure_output(&options.stdout, options.cwd.as_ref()).map_err(|cause| {
        error(
            DirectErrorKind::StreamError,
            cause.to_string(),
            started,
            vec![],
            vec![],
            None,
        )
    })?;
    let stderr = configure_output(&options.stderr, options.cwd.as_ref()).map_err(|cause| {
        error(
            DirectErrorKind::StreamError,
            cause.to_string(),
            started,
            vec![],
            vec![],
            None,
        )
    })?;
    command.stdin(stdin).stdout(stdout).stderr(stderr);
    #[cfg(unix)]
    let grouped = !matches!(options.stdin, DirectStdin::Inherit);
    #[cfg(not(unix))]
    let grouped = false;
    #[cfg(unix)]
    if grouped {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }

    let mut child = command.spawn().map_err(|cause| {
        let kind = match cause.kind() {
            io::ErrorKind::NotFound => DirectErrorKind::ExecutableNotFound,
            io::ErrorKind::PermissionDenied => DirectErrorKind::PermissionDenied,
            io::ErrorKind::InvalidInput => DirectErrorKind::InvalidConfiguration,
            _ => DirectErrorKind::SpawnFailed,
        };
        error(kind, cause.to_string(), started, vec![], vec![], None)
    })?;

    let stop = Arc::new(AtomicBool::new(false));
    let stdout_reader = child.stdout.take().map(|pipe| {
        let stop = Arc::clone(&stop);
        let mode = options.stdout.clone();
        let limit = options.max_output_bytes;
        thread::spawn(move || drain(pipe, mode, limit, stop, true))
    });
    let stderr_reader = child.stderr.take().map(|pipe| {
        let stop = Arc::clone(&stop);
        let mode = options.stderr.clone();
        let limit = options.max_output_bytes;
        thread::spawn(move || drain(pipe, mode, limit, stop, false))
    });
    let input_writer = if let DirectStdin::Text(input) = &options.stdin {
        let input = input.clone();
        child
            .stdin
            .take()
            .map(|mut pipe| thread::spawn(move || pipe.write_all(&input)))
    } else {
        None
    };

    let mut timed_out = false;
    let mut cancelled = false;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) => {}
            Err(cause) => {
                let _ = stop_and_reap(&mut child, grouped);
                break Err(cause);
            }
        }
        if stop.load(Ordering::Acquire) {
            break stop_and_reap(&mut child, grouped);
        }
        if options
            .cancel
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            cancelled = true;
            break stop_and_reap(&mut child, grouped);
        }
        if options
            .timeout
            .is_some_and(|timeout| started.elapsed() >= timeout)
        {
            timed_out = true;
            break stop_and_reap(&mut child, grouped);
        }
        thread::sleep(Duration::from_millis(1));
    };
    // A child may exit while its descendants still hold captured pipes open.
    // Keep the deadline active until both drainers finish.
    let mut group_killed = false;
    while stdout_reader
        .as_ref()
        .is_some_and(|reader| !reader.is_finished())
        || stderr_reader
            .as_ref()
            .is_some_and(|reader| !reader.is_finished())
    {
        let should_stop = stop.load(Ordering::Acquire);
        if options
            .cancel
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            cancelled = true;
        }
        if options
            .timeout
            .is_some_and(|timeout| started.elapsed() >= timeout)
        {
            timed_out = true;
        }
        if (should_stop || cancelled || timed_out) && !group_killed {
            kill_direct_group(&mut child, grouped);
            group_killed = true;
        }
        thread::sleep(Duration::from_millis(1));
    }
    let stdout_result = stdout_reader.map(|reader| reader.join()).transpose();
    let stderr_result = stderr_reader.map(|reader| reader.join()).transpose();
    let input_result = input_writer.map(|writer| writer.join()).transpose();
    let stdout_result = match stdout_result {
        Ok(Some(result)) => result,
        Ok(None) => DrainResult {
            bytes: vec![],
            exceeded: false,
            error: None,
        },
        _ => DrainResult {
            bytes: vec![],
            exceeded: false,
            error: Some(io::Error::other("stdout reader panicked")),
        },
    };
    let stderr_result = match stderr_result {
        Ok(Some(result)) => result,
        Ok(None) => DrainResult {
            bytes: vec![],
            exceeded: false,
            error: None,
        },
        _ => DrainResult {
            bytes: vec![],
            exceeded: false,
            error: Some(io::Error::other("stderr reader panicked")),
        },
    };
    let exit_code = status
        .as_ref()
        .ok()
        .and_then(std::process::ExitStatus::code);
    let stdout = stdout_result.bytes;
    let stderr = stderr_result.bytes;

    if timed_out {
        return Err(error(
            DirectErrorKind::Timeout,
            "command timed out",
            started,
            stdout,
            stderr,
            exit_code,
        ));
    }
    if cancelled {
        return Err(error(
            DirectErrorKind::Cancelled,
            "command cancelled",
            started,
            stdout,
            stderr,
            exit_code,
        ));
    }
    if stdout_result.exceeded || stderr_result.exceeded {
        return Err(error(
            DirectErrorKind::OutputLimitExceeded,
            "captured output limit exceeded",
            started,
            stdout,
            stderr,
            exit_code,
        ));
    }
    if let Err(cause) = status {
        return Err(error(
            DirectErrorKind::StreamError,
            cause.to_string(),
            started,
            stdout,
            stderr,
            exit_code,
        ));
    }
    if let Some(cause) = stdout_result.error.or(stderr_result.error) {
        return Err(error(
            DirectErrorKind::StreamError,
            cause.to_string(),
            started,
            stdout,
            stderr,
            exit_code,
        ));
    }
    match input_result {
        Ok(Some(Err(cause))) => {
            return Err(error(
                DirectErrorKind::StreamError,
                cause.to_string(),
                started,
                stdout,
                stderr,
                exit_code,
            ))
        }
        Err(_) => {
            return Err(error(
                DirectErrorKind::StreamError,
                "stdin writer panicked",
                started,
                stdout,
                stderr,
                exit_code,
            ))
        }
        _ => {}
    }

    let output = DirectCommandOutput {
        stdout,
        stderr,
        exit_code,
        success: exit_code == Some(0),
        duration: started.elapsed(),
    };
    if options.check && !output.success {
        return Err(DirectCommandError {
            kind: DirectErrorKind::NonZeroExit,
            message: match exit_code {
                Some(code) => format!("command exited with status {code}"),
                None => "command terminated without an exit code".to_string(),
            },
            output,
        });
    }
    Ok(output)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn shell(script: &str) -> DirectCommandOptions {
        let mut options = DirectCommandOptions::new("/bin/sh");
        options.args = vec!["-c".into(), script.into()];
        options
    }

    #[test]
    fn direct_arguments_are_literal_and_output_is_untrimmed() {
        let mut options = DirectCommandOptions::new("/usr/bin/printf");
        options.args = vec!["%s\n".into(), "hello && echo world".into()];
        let output = run_direct(&options).unwrap();
        assert_eq!(output.stdout, b"hello && echo world\n");
        assert!(output.stderr.is_empty());
        assert_eq!(output.exit_code, Some(0));
        assert!(output.success);
    }

    #[test]
    fn nonzero_exit_preserves_both_streams() {
        let options = shell("printf 'out\n'; printf 'err\n' >&2; exit 7");
        let error = run_direct(&options).unwrap_err();
        assert_eq!(error.kind, DirectErrorKind::NonZeroExit);
        assert_eq!(error.output.exit_code, Some(7));
        assert_eq!(error.output.stdout, b"out\n");
        assert_eq!(error.output.stderr, b"err\n");
        let mut unchecked = options;
        unchecked.check = false;
        let output = run_direct(&unchecked).unwrap();
        assert!(!output.success);
        assert_eq!(output.exit_code, Some(7));
    }

    #[test]
    fn stdin_cwd_environment_and_file_streams_are_child_only() {
        let directory =
            std::env::temp_dir().join(format!("spar-process-direct-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let output_file = directory.join("output.txt");
        let original_env = std::env::var_os("SPAR_DIRECT_TEST");
        let mut options = shell("printf '%s:' \"$SPAR_DIRECT_TEST\"; pwd; cat");
        options.cwd = Some(directory.clone());
        options.stdin = DirectStdin::Text(b"input\n".to_vec());
        options
            .env
            .push(("SPAR_DIRECT_TEST".into(), Some("child".into())));
        options.stdout = DirectOutput::File {
            path: PathBuf::from("output.txt"),
            append: false,
        };
        let output = run_direct(&options).unwrap();
        assert!(output.stdout.is_empty());
        let written = std::fs::read(&output_file).unwrap();
        assert!(written.starts_with(format!("child:{}\n", directory.display()).as_bytes()));
        assert!(written.ends_with(b"input\n"));
        assert_eq!(std::env::var_os("SPAR_DIRECT_TEST"), original_env);
        assert_ne!(std::env::current_dir().unwrap(), directory);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn timeout_and_output_limit_reap_child() {
        let mut slow = shell("printf ready; exec sleep 2");
        slow.timeout = Some(Duration::from_millis(30));
        let error = run_direct(&slow).unwrap_err();
        assert_eq!(error.kind, DirectErrorKind::Timeout);
        assert_eq!(error.output.stdout, b"ready");
        let mut descendant = shell("printf ready; sleep 2 & wait");
        descendant.timeout = Some(Duration::from_millis(30));
        let started = Instant::now();
        assert_eq!(
            run_direct(&descendant).unwrap_err().kind,
            DirectErrorKind::Timeout
        );
        assert!(started.elapsed() < Duration::from_secs(1));
        let mut noisy = shell("printf 1234567890");
        noisy.max_output_bytes = 4;
        let error = run_direct(&noisy).unwrap_err();
        assert_eq!(error.kind, DirectErrorKind::OutputLimitExceeded);
        assert_eq!(error.output.stdout, b"1234");
    }

    #[test]
    fn invalid_utf8_is_preserved_as_bytes() {
        let output = run_direct(&shell("printf '\\377'")).unwrap();
        assert_eq!(output.stdout, [255]);
    }
    #[test]
    fn tee_and_large_independent_streams() {
        let mut options =
            shell("i=0; while [ $i -lt 2000 ]; do printf x; printf y >&2; i=$((i+1)); done");
        options.max_output_bytes = 2000;
        let output = run_direct(&options).unwrap();
        assert_eq!(output.stdout.len(), 2000);
        assert_eq!(output.stderr.len(), 2000);
        let mut tee = shell("printf tee");
        tee.stdout = DirectOutput::Tee;
        assert_eq!(run_direct(&tee).unwrap().stdout, b"tee");
    }

    #[test]
    fn missing_program_invalid_cwd_and_clean_environment_are_distinct() {
        let missing = DirectCommandOptions::new("/nonexistent/spar-process-command");
        assert_eq!(
            run_direct(&missing).unwrap_err().kind,
            DirectErrorKind::ExecutableNotFound
        );
        let mut invalid = DirectCommandOptions::new("/bin/true");
        invalid.cwd = Some(PathBuf::from("/nonexistent/spar-process-cwd"));
        assert_eq!(
            run_direct(&invalid).unwrap_err().kind,
            DirectErrorKind::InvalidWorkingDirectory
        );
        let mut clean = shell(r#"printf '%s:%s' "$HOME" "$SPAR_DIRECT_TEST""#);
        clean.clear_env = true;
        clean
            .env
            .push(("SPAR_DIRECT_TEST".into(), Some("present".into())));
        assert_eq!(run_direct(&clean).unwrap().stdout, b":present");
    }

    #[test]
    fn cancellation_reaps_child() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut options = shell("printf ready; exec sleep 2");
        options.cancel = Some(Arc::clone(&cancelled));
        let trigger = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            cancelled.store(true, Ordering::Release);
        });
        let error = run_direct(&options).unwrap_err();
        trigger.join().unwrap();
        assert_eq!(error.kind, DirectErrorKind::Cancelled);
        assert_eq!(error.output.stdout, b"ready");
    }
}
