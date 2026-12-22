//! Command/pipeline execution. See the crate-level doc comment in
//! `lib.rs` for the design doc pointer.

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitStatus {
    pub success: bool,
    pub code: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessStatus {
    pub code: i32,
    pub success: bool,
    pub signal: Option<i32>,
    pub pid: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineStatus {
    pub code: i32,
    pub success: bool,
    pub processes: Vec<ProcessStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessResult {
    pub status: PipelineStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

pub struct Job {
    spawned: crate::job::SpawnedJob,
    children: Vec<std::process::Child>,
}

impl Job {
    pub fn pid(&self) -> u32 {
        self.spawned.last_pid()
    }

    pub fn pgid(&self) -> crate::job::ProcessGroupId {
        self.spawned.pgid
    }

    pub fn wait(&mut self) -> std::io::Result<ProcessStatus> {
        if self.children.is_empty() {
            return Err(std::io::Error::other("background job already waited"));
        }
        let mut final_status = None;
        for mut child in self.children.drain(..) {
            let pid = child.id();
            final_status = Some(process_status(pid, child.wait()?));
        }
        Ok(final_status.expect("non-empty job"))
    }

    pub fn kill(&mut self) -> std::io::Result<()> {
        if self.children.is_empty() {
            return Err(std::io::Error::other("background job already completed"));
        }
        #[cfg(unix)]
        {
            crate::job::signal_process_group(self.spawned.pgid, libc::SIGKILL)
        }
        #[cfg(not(unix))]
        {
            let mut first_error = None;
            for child in &mut self.children {
                if let Err(error) = child.kill() {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
            match first_error {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }
    }
}

impl Job {
    /// Release the children without waiting: they keep running after this
    /// handle is gone (the `disown` semantics).
    pub fn detach(mut self) {
        self.children.clear();
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        if !self.children.is_empty() {
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(250);
            while std::time::Instant::now() < deadline {
                if self
                    .children
                    .iter_mut()
                    .all(|child| child.try_wait().is_ok_and(|status| status.is_some()))
                {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            if self
                .children
                .iter_mut()
                .any(|child| !child.try_wait().is_ok_and(|status| status.is_some()))
            {
                let _ = self.kill();
            }
        }
        for mut child in self.children.drain(..) {
            let _ = child.wait();
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ExecutionOptions {
    pub capture_stdout: bool,
    pub capture_stderr: bool,
    pub environment: Option<Vec<(std::ffi::OsString, std::ffi::OsString)>>,
}

#[derive(Debug, Clone)]
pub struct CommandOutput {
    pub status: ExitStatus,
    pub stdout: Option<Vec<u8>>,
    pub stderr: Option<Vec<u8>>,
    pub pipeline_status: Option<PipelineStatus>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanOutcome {
    pub success: bool,
    pub exit_code: i32,
}

pub trait StepExecutor {
    type Error;

    fn run_command(
        &mut self,
        command: &spar_command::CommandPlan,
    ) -> Result<ExitStatus, Self::Error>;

    fn run_pipeline(
        &mut self,
        pipeline: &spar_command::PipelinePlan,
    ) -> Result<ExitStatus, Self::Error>;

    fn should_stop(&self) -> bool {
        false
    }
}

pub fn run_plan<E: StepExecutor>(
    plan: &spar_command::ShellPlan,
    executor: &mut E,
) -> Result<PlanOutcome, E::Error> {
    let mut outcome = PlanOutcome {
        success: true,
        exit_code: 0,
    };

    for (join, step) in &plan.steps {
        let should_run = match join {
            spar_command::Join::Always => true,
            spar_command::Join::OnSuccess => outcome.success,
            spar_command::Join::OnFailure => !outcome.success,
        };
        if !should_run {
            continue;
        }

        let status = match step {
            spar_command::Step::Command(command) => executor.run_command(command)?,
            spar_command::Step::Pipeline(pipeline) => executor.run_pipeline(pipeline)?,
        };
        outcome = PlanOutcome {
            success: status.success,
            exit_code: status.code.unwrap_or(if status.success { 0 } else { 1 }),
        };
        if executor.should_stop() {
            break;
        }
    }

    Ok(outcome)
}

pub struct ExternalExecutor<'a> {
    options: &'a ExecutionOptions,
}

impl<'a> ExternalExecutor<'a> {
    pub fn new(options: &'a ExecutionOptions) -> Self {
        Self { options }
    }
}

impl StepExecutor for ExternalExecutor<'_> {
    type Error = std::io::Error;

    fn run_command(
        &mut self,
        command: &spar_command::CommandPlan,
    ) -> Result<ExitStatus, Self::Error> {
        run_command(command, self.options).map(|output| output.status)
    }

    fn run_pipeline(
        &mut self,
        pipeline: &spar_command::PipelinePlan,
    ) -> Result<ExitStatus, Self::Error> {
        run_pipeline(pipeline, self.options).map(|output| output.status)
    }
}

use std::process::{Command, Stdio};

#[cfg(unix)]
pub(crate) fn apply_ordered_redirections(
    command: &mut Command,
    redirections: &[spar_command::OrderedRedirection],
) -> std::io::Result<()> {
    use std::os::unix::process::CommandExt;
    let redirections = redirections.to_vec();
    for redirect in &redirections {
        if let spar_command::Redirection::File { path, .. } = &redirect.target {
            std::ffi::CString::new(path.as_bytes()).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "redirection path contains a NUL byte",
                )
            })?;
        }
    }
    unsafe {
        command.pre_exec(move || {
            for redirect in &redirections {
                let destination = i32::try_from(redirect.fd).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "fd exceeds i32")
                })?;
                match &redirect.target {
                    spar_command::Redirection::DuplicateFd(source) => {
                        let source = i32::try_from(*source).map_err(|_| {
                            std::io::Error::new(std::io::ErrorKind::InvalidInput, "fd exceeds i32")
                        })?;
                        if libc::dup2(source, destination) < 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                    }
                    spar_command::Redirection::File { path, mode } => {
                        let path = std::ffi::CString::new(path.as_bytes()).expect("validated path");
                        let flags = if redirect.fd == 0 {
                            libc::O_RDONLY
                        } else {
                            libc::O_WRONLY
                                | libc::O_CREAT
                                | match mode {
                                    spar_command::RedirectMode::Truncate => libc::O_TRUNC,
                                    spar_command::RedirectMode::Append => libc::O_APPEND,
                                }
                        };
                        let opened = libc::open(path.as_ptr(), flags, 0o666);
                        if opened < 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                        if opened != destination {
                            let duplicated = libc::dup2(opened, destination);
                            libc::close(opened);
                            if duplicated < 0 {
                                return Err(std::io::Error::last_os_error());
                            }
                        }
                    }
                }
            }
            Ok(())
        });
    }
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn apply_ordered_redirections(
    _command: &mut Command,
    redirections: &[spar_command::OrderedRedirection],
) -> std::io::Result<()> {
    if redirections.is_empty() {
        Ok(())
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "generic fd redirections require Unix",
        ))
    }
}

pub(crate) fn process_status(pid: u32, status: std::process::ExitStatus) -> ProcessStatus {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;
    let signal = {
        #[cfg(unix)]
        {
            status.signal()
        }
        #[cfg(not(unix))]
        {
            None
        }
    };
    let code = status
        .code()
        .unwrap_or_else(|| signal.map_or(1, |signal| 128 + signal));
    ProcessStatus {
        code,
        success: status.success(),
        signal,
        pid,
    }
}

/// A stream's real source when it's neither a not-yet-existing captured
/// pipe nor a `DuplicateFd` reference to the *other* stream — either an
/// open file (a `>`/`>>` redirect) or the current process's own fd 1/2
/// (inherited/terminal). Resolving to this shared representation, rather
/// than jumping straight to a `Stdio`, is what lets `DuplicateFd` on the
/// sibling stream reuse the exact same file (same offset, via
/// `try_clone`) or the exact same open-file-description (via `dup`)
/// instead of re-opening the path a second time — which for a `Truncate`
/// redirect would silently wipe out whatever the first stream had already
/// written.
enum StreamSource {
    File(std::fs::File),
    #[cfg(unix)]
    InheritFd(std::os::fd::RawFd),
}

pub(crate) type ResolvedStdioPair = (Stdio, Stdio, Option<(bool, std::fs::File)>);

fn open_source(redirection: &spar_command::Redirection) -> std::io::Result<StreamSource> {
    match redirection {
        spar_command::Redirection::File { path, mode } => {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(matches!(mode, spar_command::RedirectMode::Truncate))
                .append(matches!(mode, spar_command::RedirectMode::Append))
                .open(path)?;
            Ok(StreamSource::File(file))
        }
        spar_command::Redirection::DuplicateFd(_) => {
            unreachable!("DuplicateFd has no source of its own — callers never open() it")
        }
    }
}

#[cfg(unix)]
fn stdio_from_source(source: &StreamSource) -> std::io::Result<Stdio> {
    use std::os::fd::FromRawFd;
    match source {
        StreamSource::File(file) => Ok(Stdio::from(file.try_clone()?)),
        StreamSource::InheritFd(fd) => {
            let duped = dup_raw_fd(*fd)?;
            Ok(unsafe { Stdio::from_raw_fd(duped) })
        }
    }
}

#[cfg(unix)]
fn dup_raw_fd(fd: std::os::fd::RawFd) -> std::io::Result<std::os::fd::RawFd> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(duped)
    }
}

#[cfg(unix)]
fn unsupported_duplicate_fd(target: u32) -> std::io::Error {
    std::io::Error::other(format!(
        "unsupported DuplicateFd({target}) — only DuplicateFd(1) on stderr \
         (\"2>&1\") and DuplicateFd(2) on stdout (\"1>&2\") are supported"
    ))
}

#[cfg(not(unix))]
fn unsupported_duplicate_fd(target: u32) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        format!("DuplicateFd({target}) requires Unix"),
    )
}

/// Creates a pipe this process manages by hand (rather than
/// `Stdio::piped()`, whose read end std only wires up to
/// `Child::stdout`/`stderr` for its *own* internally-created pipes) — used
/// only when a captured stream must also be shared with its sibling via
/// `DuplicateFd` before the child exists. Returns the parent-side read
/// end and the raw write-end fd to duplicate for each of the two streams
/// that will share it.
#[cfg(unix)]
fn make_shared_pipe() -> std::io::Result<(std::fs::File, std::os::fd::RawFd)> {
    use std::os::fd::FromRawFd;
    let mut fds = [0i32; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let [read_fd, write_fd] = fds;
    let read_end = unsafe { std::fs::File::from_raw_fd(read_fd) };
    Ok((read_end, write_fd))
}

#[cfg(unix)]
fn close_raw_fd(fd: std::os::fd::RawFd) {
    unsafe {
        libc::close(fd);
    }
}

/// Resolves both streams together (see `StreamSource`'s doc comment for
/// why they can't be resolved independently). Returns the two `Stdio` to
/// hand to `Command`, plus — only when a captured stream had to be shared
/// via a hand-built pipe — `(is_stdout, read_end)` naming which of
/// `CommandOutput`'s slots the drained bytes belong to.
#[cfg(unix)]
pub(crate) fn resolve_stdio_pair(
    stdout_redir: &Option<spar_command::Redirection>,
    stderr_redir: &Option<spar_command::Redirection>,
    capture_stdout: bool,
    capture_stderr: bool,
) -> std::io::Result<ResolvedStdioPair> {
    use spar_command::Redirection;
    use std::os::fd::FromRawFd;

    // Manual-pipe cases: a captured, unredirected stream shared with its
    // sibling via DuplicateFd — `Stdio::piped()` has no fd to duplicate
    // before the child exists, so build the pipe by hand.
    if stdout_redir.is_none()
        && capture_stdout
        && matches!(stderr_redir, Some(Redirection::DuplicateFd(1)))
    {
        let (read_end, write_fd) = make_shared_pipe()?;
        let stdout_stdio = unsafe { Stdio::from_raw_fd(dup_raw_fd(write_fd)?) };
        let stderr_stdio = unsafe { Stdio::from_raw_fd(dup_raw_fd(write_fd)?) };
        close_raw_fd(write_fd);
        return Ok((stdout_stdio, stderr_stdio, Some((true, read_end))));
    }
    if stderr_redir.is_none()
        && capture_stderr
        && matches!(stdout_redir, Some(Redirection::DuplicateFd(2)))
    {
        let (read_end, write_fd) = make_shared_pipe()?;
        let stderr_stdio = unsafe { Stdio::from_raw_fd(dup_raw_fd(write_fd)?) };
        let stdout_stdio = unsafe { Stdio::from_raw_fd(dup_raw_fd(write_fd)?) };
        close_raw_fd(write_fd);
        return Ok((stdout_stdio, stderr_stdio, Some((false, read_end))));
    }

    // No manual pipe needed. Resolve whichever stream isn't a
    // `DuplicateFd` into a real `StreamSource` first, so the other one
    // (if it *is* a `DuplicateFd`) can share that exact source.
    match (stdout_redir, stderr_redir) {
        (Some(Redirection::DuplicateFd(_)), Some(Redirection::DuplicateFd(_))) => Err(
            std::io::Error::other("stdout and stderr cannot both duplicate each other"),
        ),
        (own, Some(Redirection::DuplicateFd(target))) => {
            let stdout_source = match own {
                Some(r @ Redirection::File { .. }) => open_source(r)?,
                None => {
                    use std::os::fd::AsRawFd;
                    StreamSource::InheritFd(std::io::stdout().as_raw_fd())
                }
                Some(Redirection::DuplicateFd(_)) => unreachable!("handled above"),
            };
            if *target != 1 {
                return Err(unsupported_duplicate_fd(*target));
            }
            let stdout_stdio = if capture_stdout {
                Stdio::piped()
            } else {
                stdio_from_source(&stdout_source)?
            };
            let stderr_stdio = stdio_from_source(&stdout_source)?;
            Ok((stdout_stdio, stderr_stdio, None))
        }
        (Some(Redirection::DuplicateFd(target)), own) => {
            let stderr_source = match own {
                Some(r @ Redirection::File { .. }) => open_source(r)?,
                None => {
                    use std::os::fd::AsRawFd;
                    StreamSource::InheritFd(std::io::stderr().as_raw_fd())
                }
                Some(Redirection::DuplicateFd(_)) => unreachable!("handled above"),
            };
            if *target != 2 {
                return Err(unsupported_duplicate_fd(*target));
            }
            let stderr_stdio = if capture_stderr {
                Stdio::piped()
            } else {
                stdio_from_source(&stderr_source)?
            };
            let stdout_stdio = stdio_from_source(&stderr_source)?;
            Ok((stdout_stdio, stderr_stdio, None))
        }
        (stdout_redir, stderr_redir) => {
            let stdout_stdio = resolve_redirection(stdout_redir, capture_stdout)?;
            let stderr_stdio = resolve_redirection(stderr_redir, capture_stderr)?;
            Ok((stdout_stdio, stderr_stdio, None))
        }
    }
}

#[cfg(not(unix))]
pub(crate) fn resolve_stdio_pair(
    stdout_redir: &Option<spar_command::Redirection>,
    stderr_redir: &Option<spar_command::Redirection>,
    capture_stdout: bool,
    capture_stderr: bool,
) -> std::io::Result<ResolvedStdioPair> {
    use spar_command::Redirection;

    for redirection in [stdout_redir, stderr_redir] {
        if let Some(Redirection::DuplicateFd(target)) = redirection {
            return Err(unsupported_duplicate_fd(*target));
        }
    }

    Ok((
        resolve_redirection(stdout_redir, capture_stdout)?,
        resolve_redirection(stderr_redir, capture_stderr)?,
        None,
    ))
}

fn resolve_redirection(
    redirection: &Option<spar_command::Redirection>,
    capture: bool,
) -> std::io::Result<Stdio> {
    match redirection {
        Some(r @ spar_command::Redirection::File { .. }) => {
            let StreamSource::File(file) = open_source(r)? else {
                unreachable!()
            };
            Ok(Stdio::from(file))
        }
        Some(spar_command::Redirection::DuplicateFd(target)) => {
            Err(unsupported_duplicate_fd(*target))
        }
        None => Ok(if capture {
            Stdio::piped()
        } else {
            Stdio::inherit()
        }),
    }
}

pub(crate) fn resolve_stdin(
    redirection: &Option<spar_command::Redirection>,
) -> std::io::Result<Stdio> {
    match redirection {
        Some(spar_command::Redirection::File {
            path,
            mode: spar_command::RedirectMode::Truncate,
        }) => std::fs::File::open(path).map(Stdio::from),
        Some(spar_command::Redirection::File {
            mode: spar_command::RedirectMode::Append,
            ..
        }) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "append mode is not valid for stdin redirection",
        )),
        Some(spar_command::Redirection::DuplicateFd(target)) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("unsupported stdin DuplicateFd({target})"),
        )),
        None => Ok(Stdio::inherit()),
    }
}

pub(crate) fn resolve_relative_redirection_paths(
    plan: &spar_command::CommandPlan,
) -> spar_command::CommandPlan {
    // Unquoted globs expand here, right before spawning, against the
    // directory the command will run in (an earlier `cd` already happened).
    let mut plan = plan.clone();
    if !plan.glob_args.is_empty() {
        let base = match &plan.cwd {
            Some(spar_command::WorkingDirectory::Path(path)) => std::path::PathBuf::from(path),
            None => std::env::current_dir().unwrap_or_default(),
        };
        plan.expand_globs(&base);
    }
    let plan = &plan;
    let Some(spar_command::WorkingDirectory::Path(cwd)) = &plan.cwd else {
        return plan.clone();
    };
    let cwd = std::path::Path::new(cwd);
    let resolve = |redirection: &mut spar_command::Redirection| {
        if let spar_command::Redirection::File { path, .. } = redirection {
            let candidate = std::path::Path::new(path);
            if candidate.is_relative() {
                *path = cwd.join(candidate).to_string_lossy().into_owned();
            }
        }
    };

    let mut resolved = plan.clone();
    for redirection in [
        resolved.stdin.as_mut(),
        resolved.stdout.as_mut(),
        resolved.stderr.as_mut(),
    ]
    .into_iter()
    .flatten()
    {
        resolve(redirection);
    }
    for redirection in &mut resolved.redirections {
        resolve(&mut redirection.target);
    }
    resolved
}

pub(crate) fn apply_environment(
    command: &mut Command,
    plan: &spar_command::CommandPlan,
    options: &ExecutionOptions,
) {
    if let Some(environment) = &options.environment {
        command.env_clear();
        command.envs(environment.iter().map(|(key, value)| (key, value)));
    }
    for spar_command::EnvironmentOverride { key, value } in &plan.env {
        command.env(key, value);
    }
}

/// A command to a program an embedder asked to run later, in its own context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredCommand {
    pub program: String,
    pub args: Vec<String>,
}

static DEFERRED_PROGRAMS: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());
thread_local! {
    // Per thread: a shell session evaluates on one thread, and sessions on
    // other threads must not drain each other's calls.
    static DEFERRED_QUEUE: std::cell::RefCell<Vec<DeferredCommand>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Registers program names that `run_command` queues instead of spawning.
/// An embedder (a shell) uses this for its own builtins: a script function
/// that calls one gets a successful, empty result, and the embedder runs the
/// queued call afterwards with `take_deferred_commands`.
pub fn add_deferred_programs(names: impl IntoIterator<Item = String>) {
    let mut programs = DEFERRED_PROGRAMS.write().unwrap_or_else(|e| e.into_inner());
    for name in names {
        if !programs.contains(&name) {
            programs.push(name);
        }
    }
}

/// Drains the commands this thread queued so far, in the order requested.
pub fn take_deferred_commands() -> Vec<DeferredCommand> {
    DEFERRED_QUEUE.with(|queue| std::mem::take(&mut *queue.borrow_mut()))
}

fn defer_if_registered(plan: &spar_command::CommandPlan) -> Option<CommandOutput> {
    let registered = DEFERRED_PROGRAMS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .any(|name| name == &plan.program);
    if !registered {
        return None;
    }
    DEFERRED_QUEUE.with(|queue| {
        queue.borrow_mut().push(DeferredCommand {
            program: plan.program.clone(),
            args: plan.args.clone(),
        })
    });
    Some(CommandOutput {
        status: ExitStatus {
            success: true,
            code: Some(0),
        },
        stdout: None,
        stderr: None,
        pipeline_status: Some(PipelineStatus {
            code: 0,
            success: true,
            processes: vec![],
        }),
    })
}

pub fn run_command(
    plan: &spar_command::CommandPlan,
    options: &ExecutionOptions,
) -> std::io::Result<CommandOutput> {
    if let Some(mut output) = defer_if_registered(plan) {
        output.stdout = options.capture_stdout.then(Vec::new);
        output.stderr = options.capture_stderr.then(Vec::new);
        return Ok(output);
    }
    let resolved_plan = resolve_relative_redirection_paths(plan);
    let plan = &resolved_plan;
    let mut command = Command::new(&plan.program);
    command.args(&plan.args);
    if let Some(spar_command::WorkingDirectory::Path(path)) = &plan.cwd {
        command.current_dir(path);
    }
    apply_environment(&mut command, plan, options);
    command.stdin(resolve_stdin(&plan.stdin)?);

    let (stdout_stdio, stderr_stdio, manual_capture) = resolve_stdio_pair(
        &plan.stdout,
        &plan.stderr,
        options.capture_stdout,
        options.capture_stderr,
    )?;
    command.stdout(stdout_stdio);
    command.stderr(stderr_stdio);
    apply_ordered_redirections(&mut command, &plan.redirections)?;

    let child = command.spawn()?;
    // `Command` retains ownership of the `Stdio` it was configured with —
    // including the manual-pipe write-end duplicates handed to the child
    // above — for as long as `command` itself is alive. If we don't drop
    // it now, the parent process still nominally holds those fds open
    // (even though they were already dup2'd into the child), so the pipe
    // never reaches EOF and the read below deadlocks forever. Regular
    // `Stdio::piped()` doesn't have this problem (std manages that pair
    // itself, closing its own copy of the fd it gave away as part of
    // `spawn()`), but a raw fd we constructed by hand is our own to close.
    drop(command);

    // Drain the manual pipe's read end before waiting: reading to EOF
    // naturally blocks until every write-end copy (the child's, via
    // dup2'd fds closed on exit) is gone, which only happens once the
    // child has finished producing output — reading first (rather than
    // `wait()`-then-read) avoids deadlocking if the child writes more
    // than the pipe buffer holds before the parent starts reading.
    let manual_bytes = match manual_capture {
        Some((is_stdout, mut read_end)) => {
            let mut buf = Vec::new();
            std::io::Read::read_to_end(&mut read_end, &mut buf)?;
            Some((is_stdout, buf))
        }
        None => None,
    };

    // Safe to call unconditionally: when a stream's `Stdio` was a plain
    // `Stdio::piped()` (capture with no `DuplicateFd` involved),
    // `wait_with_output` reads it as usual; when a stream went through
    // the manual-pipe path above, its `Stdio` was a raw fd rather than
    // `Stdio::piped()`, so `Child::stdout`/`stderr` are already `None`
    // and this just waits.
    let pid = child.id();
    let output = child.wait_with_output()?;

    let mut stdout = (plan.stdout.is_none() && options.capture_stdout).then_some(output.stdout);
    let mut stderr = (plan.stderr.is_none() && options.capture_stderr).then_some(output.stderr);

    match manual_bytes {
        Some((true, bytes)) => stdout = Some(bytes),
        Some((false, bytes)) => stderr = Some(bytes),
        None => {}
    }

    Ok(CommandOutput {
        status: ExitStatus {
            success: output.status.success(),
            code: output.status.code(),
        },
        stdout,
        stderr,
        pipeline_status: Some(PipelineStatus {
            code: output.status.code().unwrap_or(1),
            success: output.status.success(),
            processes: vec![process_status(pid, output.status)],
        }),
    })
}

pub fn run_pipeline(
    plan: &spar_command::PipelinePlan,
    options: &ExecutionOptions,
) -> std::io::Result<CommandOutput> {
    run_pipeline_with_input(plan, options, None)
}

/// Runs a pipeline while optionally feeding exact bytes to the first stage.
/// External stages still share ordinary OS pipes; the byte feed is used by
/// embedders such as Sparsh at in-process pipeline boundaries.
pub fn run_pipeline_with_input(
    plan: &spar_command::PipelinePlan,
    options: &ExecutionOptions,
    input: Option<Vec<u8>>,
) -> std::io::Result<CommandOutput> {
    if plan.commands.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "pipeline must contain at least one command",
        ));
    }

    let last_index = plan.commands.len() - 1;
    let mut children = Vec::with_capacity(plan.commands.len());
    let mut next_stdin = None;
    let mut final_manual_capture = None;
    let mut input = input;
    let mut input_writer = None;

    for (index, command_plan) in plan.commands.iter().enumerate() {
        let resolved_plan = resolve_relative_redirection_paths(command_plan);
        let command_plan = &resolved_plan;
        let is_last = index == last_index;
        let mut command = Command::new(&command_plan.program);
        command.args(&command_plan.args);
        if let Some(spar_command::WorkingDirectory::Path(path)) = &command_plan.cwd {
            command.current_dir(path);
        }
        apply_environment(&mut command, command_plan, options);

        let feed_input = index == 0 && input.is_some() && command_plan.stdin.is_none();
        if let Some(stdin) = next_stdin.take() {
            command.stdin(stdin);
        } else if feed_input {
            command.stdin(Stdio::piped());
        } else {
            command.stdin(resolve_stdin(&command_plan.stdin)?);
        }

        let (stdout_stdio, stderr_stdio, manual_capture) = if is_last {
            resolve_stdio_pair(
                &command_plan.stdout,
                &command_plan.stderr,
                options.capture_stdout,
                options.capture_stderr,
            )?
        } else {
            // An intermediate stage's stdout is always the pipeline feed.
            // Resolving it as a capture gives us a standard pipe normally,
            // and a shared manual pipe when stderr is `DuplicateFd(1)`.
            resolve_stdio_pair(&None, &command_plan.stderr, true, false)?
        };
        command.stdout(stdout_stdio);
        command.stderr(stderr_stdio);
        apply_ordered_redirections(&mut command, &command_plan.redirections)?;

        let mut child = command.spawn()?;
        // As in `run_command`, a manually-created pipe remains open while
        // its configured `Command` owns a copy of the write end.
        drop(command);

        if feed_input {
            let bytes = input.take().expect("feed_input requires bytes");
            let mut stdin = child.stdin.take().ok_or_else(|| {
                std::io::Error::other("pipeline input was configured as piped but unavailable")
            })?;
            input_writer = Some(std::thread::spawn(move || {
                std::io::Write::write_all(&mut stdin, &bytes)
            }));
        }

        if is_last {
            final_manual_capture = manual_capture;
        } else {
            next_stdin = match manual_capture {
                Some((true, read_end)) => Some(Stdio::from(read_end)),
                Some((false, _)) => unreachable!("an intermediate stderr is never captured"),
                None => Some(Stdio::from(child.stdout.take().ok_or_else(|| {
                    std::io::Error::other("intermediate pipeline stdout was not piped")
                })?)),
            };
        }
        children.push(child);
    }

    // Drain the final stage before waiting on upstream stages so a large
    // captured output cannot fill its pipe and stall the entire pipeline.
    let manual_bytes = match final_manual_capture {
        Some((is_stdout, mut read_end)) => {
            let mut buf = Vec::new();
            std::io::Read::read_to_end(&mut read_end, &mut buf)?;
            Some((is_stdout, buf))
        }
        None => None,
    };

    let final_child = children.pop().expect("non-empty pipeline checked above");
    let final_pid = final_child.id();
    let final_output = final_child.wait_with_output()?;
    let mut statuses = Vec::with_capacity(plan.commands.len());
    for mut child in children {
        let pid = child.id();
        statuses.push((pid, child.wait()?));
    }
    statuses.push((final_pid, final_output.status));

    let process_statuses: Vec<_> = statuses
        .into_iter()
        .map(|(pid, status)| process_status(pid, status))
        .collect();
    let success = process_statuses.iter().all(|status| status.success);
    let code = if success {
        process_statuses.last()
    } else {
        process_statuses.iter().rev().find(|status| !status.success)
    }
    .expect("non-empty pipeline has at least one status")
    .code;

    let last_plan = &plan.commands[last_index];
    let mut stdout =
        (last_plan.stdout.is_none() && options.capture_stdout).then_some(final_output.stdout);
    let mut stderr =
        (last_plan.stderr.is_none() && options.capture_stderr).then_some(final_output.stderr);
    match manual_bytes {
        Some((true, bytes)) => stdout = Some(bytes),
        Some((false, bytes)) => stderr = Some(bytes),
        None => {}
    }

    if let Some(writer) = input_writer {
        match writer.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) if error.kind() == std::io::ErrorKind::BrokenPipe => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(std::io::Error::other("pipeline input writer panicked")),
        }
    }

    Ok(CommandOutput {
        status: ExitStatus {
            success,
            code: Some(code),
        },
        stdout,
        stderr,
        pipeline_status: Some(PipelineStatus {
            code,
            success,
            processes: process_statuses,
        }),
    })
}

pub fn capture_pipeline(plan: &spar_command::PipelinePlan) -> std::io::Result<ProcessResult> {
    let output = run_pipeline(
        plan,
        &ExecutionOptions {
            capture_stdout: true,
            capture_stderr: true,
            environment: None,
        },
    )?;
    Ok(ProcessResult {
        status: output
            .pipeline_status
            .expect("run_pipeline always sets status"),
        stdout: output.stdout.unwrap_or_default(),
        stderr: output.stderr.unwrap_or_default(),
    })
}

pub fn spawn_background(plan: &spar_command::CommandPlan) -> std::io::Result<Job> {
    spawn_background_with_options(plan, &ExecutionOptions::default())
}

pub fn spawn_background_with_options(
    plan: &spar_command::CommandPlan,
    options: &ExecutionOptions,
) -> std::io::Result<Job> {
    let (spawned, children) = spawn_job_command_owned(plan, options)?;
    Ok(Job { spawned, children })
}

pub fn spawn_pipeline_background(plan: &spar_command::PipelinePlan) -> std::io::Result<Job> {
    spawn_pipeline_background_with_options(plan, &ExecutionOptions::default())
}

pub fn spawn_pipeline_background_with_options(
    plan: &spar_command::PipelinePlan,
    options: &ExecutionOptions,
) -> std::io::Result<Job> {
    let (spawned, children) = spawn_job_pipeline_owned(plan, options)?;
    Ok(Job { spawned, children })
}

pub fn spawn_job_command(
    plan: &spar_command::CommandPlan,
    options: &ExecutionOptions,
) -> std::io::Result<crate::job::SpawnedJob> {
    let (spawned, children) = spawn_job_command_owned(plan, options)?;
    drop(children);
    Ok(spawned)
}

pub fn spawn_job_pipeline(
    plan: &spar_command::PipelinePlan,
    options: &ExecutionOptions,
) -> std::io::Result<crate::job::SpawnedJob> {
    let (spawned, children) = spawn_job_pipeline_owned(plan, options)?;
    drop(children);
    Ok(spawned)
}

fn spawn_job_command_owned(
    plan: &spar_command::CommandPlan,
    options: &ExecutionOptions,
) -> std::io::Result<(crate::job::SpawnedJob, Vec<std::process::Child>)> {
    let resolved_plan = resolve_relative_redirection_paths(plan);
    let plan = &resolved_plan;
    let mut command = Command::new(&plan.program);
    command.args(&plan.args);
    if let Some(spar_command::WorkingDirectory::Path(path)) = &plan.cwd {
        command.current_dir(path);
    }
    apply_environment(&mut command, plan, options);
    command.stdin(resolve_stdin(&plan.stdin)?);
    let (stdout, stderr, _) = resolve_stdio_pair(&plan.stdout, &plan.stderr, false, false)?;
    command.stdout(stdout).stderr(stderr);
    crate::job::configure_process_group(&mut command, None);
    apply_ordered_redirections(&mut command, &plan.redirections)?;

    let child = command.spawn()?;
    let pid = child.id();
    let pgid =
        crate::job::ProcessGroupId(i32::try_from(pid).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "pid exceeds i32")
        })?);
    crate::job::confirm_process_group(pid, pgid)?;
    Ok((
        crate::job::SpawnedJob {
            pgid,
            processes: vec![crate::job::SpawnedProcess { pid }],
        },
        vec![child],
    ))
}

fn spawn_job_pipeline_owned(
    plan: &spar_command::PipelinePlan,
    options: &ExecutionOptions,
) -> std::io::Result<(crate::job::SpawnedJob, Vec<std::process::Child>)> {
    if plan.commands.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "pipeline must contain at least one command",
        ));
    }

    let last_index = plan.commands.len() - 1;
    let mut children = Vec::with_capacity(plan.commands.len());
    let mut processes = Vec::with_capacity(plan.commands.len());
    let mut next_stdin = None;
    let mut pgid = None;

    for (index, command_plan) in plan.commands.iter().enumerate() {
        let resolved_plan = resolve_relative_redirection_paths(command_plan);
        let command_plan = &resolved_plan;
        let mut command = Command::new(&command_plan.program);
        command.args(&command_plan.args);
        apply_environment(&mut command, command_plan, options);
        if let Some(spar_command::WorkingDirectory::Path(path)) = &command_plan.cwd {
            command.current_dir(path);
        }
        command.stdin(match next_stdin.take() {
            Some(stdin) => stdin,
            None => resolve_stdin(&command_plan.stdin)?,
        });
        if index == last_index {
            let (stdout, stderr, _) =
                resolve_stdio_pair(&command_plan.stdout, &command_plan.stderr, false, false)?;
            command.stdout(stdout).stderr(stderr);
        } else {
            let (stdout, stderr, manual) =
                resolve_stdio_pair(&None, &command_plan.stderr, true, false)?;
            command.stdout(stdout).stderr(stderr);
            if manual.is_some() {
                return Err(std::io::Error::other(
                    "background pipeline does not support duplicated intermediate stdout",
                ));
            }
        }
        crate::job::configure_process_group(&mut command, pgid);
        apply_ordered_redirections(&mut command, &command_plan.redirections)?;

        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                if let Some(group) = pgid {
                    #[cfg(unix)]
                    let _ = crate::job::signal_process_group(group, libc::SIGTERM);
                }
                return Err(error);
            }
        };
        let pid = child.id();
        let group = match pgid {
            Some(group) => group,
            None => crate::job::ProcessGroupId(i32::try_from(pid).map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "pid exceeds i32")
            })?),
        };
        crate::job::confirm_process_group(pid, group)?;
        pgid = Some(group);

        if index != last_index {
            next_stdin = Some(Stdio::from(child.stdout.take().ok_or_else(|| {
                std::io::Error::other("intermediate pipeline stdout was not piped")
            })?));
        }
        processes.push(crate::job::SpawnedProcess { pid });
        children.push(child);
    }

    Ok((
        crate::job::SpawnedJob {
            pgid: pgid.expect("non-empty pipeline has a process group"),
            processes,
        },
        children,
    ))
}

/// Replaces the current Unix process with `plan`. On success this never returns.
/// The returned error is the `exec(2)` failure.
#[cfg(unix)]
pub fn replace_process(
    plan: &spar_command::CommandPlan,
    options: &ExecutionOptions,
) -> std::io::Error {
    use std::os::unix::process::CommandExt;

    let resolved_plan = resolve_relative_redirection_paths(plan);
    let plan = &resolved_plan;
    let mut command = Command::new(&plan.program);
    command.args(&plan.args);
    if let Some(spar_command::WorkingDirectory::Path(path)) = &plan.cwd {
        command.current_dir(path);
    }
    apply_environment(&mut command, plan, options);
    match resolve_stdin(&plan.stdin) {
        Ok(stdin) => {
            command.stdin(stdin);
        }
        Err(error) => return error,
    }
    match resolve_stdio_pair(&plan.stdout, &plan.stderr, false, false) {
        Ok((stdout, stderr, _)) => {
            command.stdout(stdout);
            command.stderr(stderr);
        }
        Err(error) => return error,
    }
    if let Err(error) = apply_ordered_redirections(&mut command, &plan.redirections) {
        return error;
    }
    command.exec()
}

#[cfg(not(unix))]
pub fn replace_process(
    _plan: &spar_command::CommandPlan,
    _options: &ExecutionOptions,
) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "exec process replacement requires Unix",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deferred_programs_are_queued_instead_of_spawned() {
        let name = "spar-process-deferred-test-program";
        // Without registration the program does not exist.
        let error = run_command(&bare(name, &["a"]), &ExecutionOptions::default()).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);

        add_deferred_programs([name.to_string()]);
        let output = run_command(
            &bare(name, &["append", "/tmp/x"]),
            &ExecutionOptions {
                capture_stdout: true,
                capture_stderr: true,
                environment: None,
            },
        )
        .unwrap();
        assert!(output.status.success);
        assert_eq!(output.stdout.as_deref(), Some(&[][..]));
        let queued: Vec<_> = take_deferred_commands()
            .into_iter()
            .filter(|command| command.program == name)
            .collect();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].args, ["append", "/tmp/x"]);
        assert!(take_deferred_commands()
            .iter()
            .all(|command| command.program != name));
    }

    #[test]
    fn structured_pipeline_result_keeps_each_process_status_and_raw_bytes() {
        let pipeline = spar_command::PipelinePlan {
            commands: vec![bare("false", &[]), bare("printf", &["\\xff"])],
        };
        let result = capture_pipeline(&pipeline).unwrap();

        assert_eq!(result.status.processes.len(), 2);
        assert_eq!(result.status.processes[0].code, 1);
        assert_eq!(result.status.code, 1);
        assert_eq!(result.stdout, [0xff]);
    }

    #[cfg(unix)]
    #[test]
    fn pipeline_children_share_one_process_group() {
        let pipeline = spar_command::PipelinePlan {
            commands: vec![bare("sleep", &["1"]), bare("cat", &[])],
        };
        let job = spawn_job_pipeline(&pipeline, &ExecutionOptions::default()).unwrap();
        assert!(job.pgid.0 > 0);
        for process in &job.processes {
            let pgid = unsafe { libc::getpgid(process.pid as i32) };
            assert_eq!(pgid, job.pgid.0);
        }
        crate::job::signal_process_group(job.pgid, libc::SIGTERM).unwrap();
        for process in job.processes {
            let _ = crate::job::wait_pid(process.pid, false);
        }
    }

    #[test]
    fn background_job_is_owned_and_waitable() {
        let mut job = spawn_background(&bare("sh", &["-c", "exit 7"])).unwrap();
        assert!(job.pid() > 0);
        let status = job.wait().unwrap();
        assert_eq!(status.code, 7);
        assert!(!status.success);
    }

    #[test]
    fn dropping_unwaited_background_job_stops_it_promptly() {
        let start = std::time::Instant::now();
        let job = spawn_background(&bare("sleep", &["30"])).unwrap();
        drop(job);
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
    }

    fn bare(program: &str, args: &[&str]) -> spar_command::CommandPlan {
        spar_command::CommandPlan {
            program: program.into(),
            args: args.iter().map(|s| s.to_string()).collect(),
            env: vec![],
            cwd: None,
            stdin: None,
            stdout: None,
            stderr: None,
            redirections: vec![],
            background: false,
            glob_args: Vec::new(),
        }
    }

    #[test]
    fn generic_redirections_are_applied_left_to_right() {
        let path = temp_path("ordered.log");
        let mut plan = bare("sh", &["-c", "printf out; printf err >&2"]);
        plan.redirections = vec![
            spar_command::OrderedRedirection {
                fd: 2,
                target: spar_command::Redirection::DuplicateFd(1),
            },
            spar_command::OrderedRedirection {
                fd: 1,
                target: spar_command::Redirection::File {
                    path: path.to_string_lossy().into_owned(),
                    mode: spar_command::RedirectMode::Truncate,
                },
            },
        ];
        let output = run_command(
            &plan,
            &ExecutionOptions {
                capture_stdout: true,
                ..ExecutionOptions::default()
            },
        )
        .unwrap();
        assert_eq!(output.stdout.unwrap(), b"err");
        assert_eq!(std::fs::read(&path).unwrap(), b"out");
        let _ = std::fs::remove_file(path);
    }

    #[cfg(unix)]
    #[test]
    fn redirection_keeps_fd_when_open_returns_the_destination() {
        use std::os::unix::process::CommandExt;

        let path = temp_path("same-fd.log");
        let mut command = std::process::Command::new("sh");
        command.args(["-c", "printf err >&2"]);
        unsafe {
            command.pre_exec(|| {
                libc::close(3);
                Ok(())
            });
        }
        apply_ordered_redirections(
            &mut command,
            &[
                spar_command::OrderedRedirection {
                    fd: 3,
                    target: spar_command::Redirection::File {
                        path: path.to_string_lossy().into_owned(),
                        mode: spar_command::RedirectMode::Truncate,
                    },
                },
                spar_command::OrderedRedirection {
                    fd: 2,
                    target: spar_command::Redirection::DuplicateFd(3),
                },
            ],
        )
        .unwrap();
        assert!(command.status().unwrap().success());
        assert_eq!(std::fs::read(&path).unwrap(), b"err");
        let _ = std::fs::remove_file(path);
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
        let options = ExecutionOptions {
            capture_stdout: true,
            ..ExecutionOptions::default()
        };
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
        let options = ExecutionOptions {
            capture_stdout: true,
            ..ExecutionOptions::default()
        };
        let out = run_command(&plan, &options).unwrap();
        assert_eq!(String::from_utf8(out.stdout.unwrap()).unwrap(), "out\n");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "err\n");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn stderr_duplicate_fd_one_merges_into_stdout_capture() {
        let mut plan = bare("sh", &["-c", "echo out; echo err 1>&2"]);
        plan.stderr = Some(spar_command::Redirection::DuplicateFd(1));
        let options = ExecutionOptions {
            capture_stdout: true,
            ..ExecutionOptions::default()
        };
        let out = run_command(&plan, &options).unwrap();
        let combined = String::from_utf8(out.stdout.unwrap()).unwrap();
        assert!(combined.contains("out"));
        assert!(combined.contains("err"));
    }

    #[test]
    fn stderr_duplicate_fd_one_merges_into_stdout_file_redirect() {
        let path = temp_path("merged.log");
        let mut plan = bare("sh", &["-c", "echo out; echo err 1>&2"]);
        plan.stdout = Some(spar_command::Redirection::File {
            path: path.to_string_lossy().into_owned(),
            mode: spar_command::RedirectMode::Truncate,
        });
        plan.stderr = Some(spar_command::Redirection::DuplicateFd(1));
        run_command(&plan, &ExecutionOptions::default()).unwrap();
        let contents = std::fs::read_to_string(&path).unwrap();
        assert!(contents.contains("out"));
        assert!(contents.contains("err"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn unsupported_duplicate_fd_target_is_a_clear_error() {
        let mut plan = bare("true", &[]);
        plan.stderr = Some(spar_command::Redirection::DuplicateFd(99));
        let result = run_command(&plan, &ExecutionOptions::default());
        assert!(result.is_err());
    }

    #[test]
    fn run_command_honors_cwd_override() {
        let dir = std::env::temp_dir().join(format!("spar-process-cwd-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut plan = bare("pwd", &[]);
        plan.cwd = Some(spar_command::WorkingDirectory::Path(
            dir.to_string_lossy().into_owned(),
        ));
        let options = ExecutionOptions {
            capture_stdout: true,
            ..ExecutionOptions::default()
        };
        let out = run_command(&plan, &options).unwrap();
        let printed = String::from_utf8(out.stdout.unwrap()).unwrap();
        assert_eq!(
            std::fs::canonicalize(printed.trim()).unwrap(),
            std::fs::canonicalize(&dir).unwrap()
        );
        let _ = std::fs::remove_dir(&dir);
    }

    #[test]
    fn run_command_resolves_relative_redirects_against_cwd_override() {
        let dir =
            std::env::temp_dir().join(format!("spar-process-cwd-redirect-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut plan = bare("printf", &["from-cwd"]);
        plan.cwd = Some(spar_command::WorkingDirectory::Path(
            dir.to_string_lossy().into_owned(),
        ));
        plan.stdout = Some(spar_command::Redirection::File {
            path: "result.txt".into(),
            mode: spar_command::RedirectMode::Truncate,
        });

        run_command(&plan, &ExecutionOptions::default()).unwrap();
        assert_eq!(std::fs::read(dir.join("result.txt")).unwrap(), b"from-cwd");
        let _ = std::fs::remove_dir_all(&dir);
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
        let options = ExecutionOptions {
            capture_stdout: true,
            ..ExecutionOptions::default()
        };
        let out = run_command(&plan, &options).unwrap();
        let printed = String::from_utf8(out.stdout.unwrap()).unwrap();
        assert_eq!(printed, "inherited-value|override-value");
        std::env::remove_var("SPAR_PROCESS_TEST_INHERITED");
    }

    #[test]
    fn explicit_environment_replaces_parent_then_command_override_wins() {
        let mut plan = bare("/usr/bin/env", &[]);
        plan.env.push(spar_command::EnvironmentOverride {
            key: "KEEP".into(),
            value: "override".into(),
        });
        let options = ExecutionOptions {
            capture_stdout: true,
            environment: Some(vec![
                ("KEEP".into(), "base".into()),
                ("ONLY".into(), "yes".into()),
            ]),
            ..ExecutionOptions::default()
        };

        let output = run_command(&plan, &options).unwrap();
        let text = String::from_utf8(output.stdout.unwrap()).unwrap();

        assert!(text.lines().any(|line| line == "KEEP=override"));
        assert!(text.lines().any(|line| line == "ONLY=yes"));
        assert!(!text.lines().any(|line| line.starts_with("HOME=")));
    }

    #[cfg(unix)]
    #[test]
    fn background_command_uses_explicit_environment() {
        let output = temp_path("background-env.txt");
        let script = format!("printf '%s' \"$ONLY\" > '{}'", output.display());
        let plan = bare("/bin/sh", &["-c", &script]);
        let options = ExecutionOptions {
            environment: Some(vec![("ONLY".into(), "runtime-context".into())]),
            ..ExecutionOptions::default()
        };

        let mut job = spawn_background_with_options(&plan, &options).unwrap();
        let status = job.wait().unwrap();

        assert!(status.success);
        assert_eq!(std::fs::read_to_string(&output).unwrap(), "runtime-context");
        let _ = std::fs::remove_file(output);
    }

    #[test]
    fn command_reads_stdin_from_redirected_file() {
        let input = temp_path("stdin-command.txt");
        std::fs::write(&input, "from-file\n").unwrap();
        let mut plan = bare("cat", &[]);
        plan.stdin = Some(spar_command::Redirection::File {
            path: input.to_string_lossy().into_owned(),
            mode: spar_command::RedirectMode::Truncate,
        });
        let options = ExecutionOptions {
            capture_stdout: true,
            ..ExecutionOptions::default()
        };

        let output = run_command(&plan, &options).unwrap();

        assert_eq!(output.stdout.unwrap(), b"from-file\n");
        let _ = std::fs::remove_file(input);
    }

    #[test]
    fn pipeline_data_flows_through_every_stage() {
        let pipeline = spar_command::PipelinePlan {
            commands: vec![bare("printf", &["a\\nb\\nc\\n"]), bare("grep", &["b"])],
        };
        let options = ExecutionOptions {
            capture_stdout: true,
            ..ExecutionOptions::default()
        };
        let out = run_pipeline(&pipeline, &options).unwrap();
        assert_eq!(String::from_utf8(out.stdout.unwrap()).unwrap(), "b\n");
        assert!(out.status.success);
    }

    #[test]
    fn pipeline_uses_explicit_environment_for_every_stage() {
        let pipeline = spar_command::PipelinePlan {
            commands: vec![
                bare("/usr/bin/env", &[]),
                bare("/usr/bin/grep", &["^ONLY=yes$"]),
            ],
        };
        let options = ExecutionOptions {
            capture_stdout: true,
            environment: Some(vec![("ONLY".into(), "yes".into())]),
            ..ExecutionOptions::default()
        };

        let output = run_pipeline(&pipeline, &options).unwrap();

        assert!(output.status.success);
        assert_eq!(output.stdout.unwrap(), b"ONLY=yes\n");
    }

    #[test]
    fn pipeline_first_stage_reads_stdin_from_redirected_file() {
        let input = temp_path("stdin-pipeline.txt");
        std::fs::write(&input, "alpha\nbeta\n").unwrap();
        let mut first = bare("cat", &[]);
        first.stdin = Some(spar_command::Redirection::File {
            path: input.to_string_lossy().into_owned(),
            mode: spar_command::RedirectMode::Truncate,
        });
        let pipeline = spar_command::PipelinePlan {
            commands: vec![first, bare("grep", &["beta"])],
        };
        let options = ExecutionOptions {
            capture_stdout: true,
            ..ExecutionOptions::default()
        };

        let output = run_pipeline(&pipeline, &options).unwrap();

        assert!(output.status.success);
        assert_eq!(output.stdout.unwrap(), b"beta\n");
        let _ = std::fs::remove_file(input);
    }

    #[test]
    fn pipeline_status_is_pipefail_style_not_just_last_command() {
        // middle command fails; last command (cat, reading nothing) still
        // succeeds — overall pipeline status must reflect the middle failure.
        let pipeline = spar_command::PipelinePlan {
            commands: vec![bare("true", &[]), bare("false", &[]), bare("cat", &[])],
        };
        let out = run_pipeline(&pipeline, &ExecutionOptions::default()).unwrap();
        assert!(
            !out.status.success,
            "pipefail: any stage failing must fail the whole pipeline"
        );
    }

    #[test]
    fn pipeline_of_one_command_behaves_like_run_command() {
        let pipeline = spar_command::PipelinePlan {
            commands: vec![bare("true", &[])],
        };
        let out = run_pipeline(&pipeline, &ExecutionOptions::default()).unwrap();
        assert!(out.status.success);
    }

    #[test]
    fn pipeline_with_no_commands_is_a_clear_error() {
        let pipeline = spar_command::PipelinePlan { commands: vec![] };
        let result = run_pipeline(&pipeline, &ExecutionOptions::default());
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
            pipeline_status: None,
        };
        assert_eq!(out.stdout.as_deref(), Some(b"hi\n".as_slice()));
        assert!(out.stderr.is_none());
    }

    #[derive(Default)]
    struct RecordingExecutor {
        statuses: std::collections::VecDeque<ExitStatus>,
        commands: Vec<String>,
    }

    impl StepExecutor for RecordingExecutor {
        type Error = std::convert::Infallible;

        fn run_command(
            &mut self,
            command: &spar_command::CommandPlan,
        ) -> Result<ExitStatus, Self::Error> {
            self.commands.push(command.program.clone());
            Ok(self.statuses.pop_front().unwrap())
        }

        fn run_pipeline(
            &mut self,
            pipeline: &spar_command::PipelinePlan,
        ) -> Result<ExitStatus, Self::Error> {
            self.commands
                .push(format!("pipeline:{}", pipeline.commands.len()));
            Ok(self.statuses.pop_front().unwrap())
        }
    }

    fn succeeded() -> ExitStatus {
        ExitStatus {
            success: true,
            code: Some(0),
        }
    }

    fn failed(code: i32) -> ExitStatus {
        ExitStatus {
            success: false,
            code: Some(code),
        }
    }

    fn command_step(program: &str) -> spar_command::Step {
        spar_command::Step::Command(bare(program, &[]))
    }

    #[test]
    fn run_plan_honors_success_and_failure_joins() {
        use spar_command::{Join, ShellPlan};

        let plan = ShellPlan {
            steps: vec![
                (Join::Always, command_step("first")),
                (Join::OnFailure, command_step("recovery")),
                (Join::OnSuccess, command_step("last")),
            ],
        };
        let mut executor = RecordingExecutor {
            statuses: [failed(7), succeeded(), succeeded()].into(),
            ..Default::default()
        };

        let outcome = run_plan(&plan, &mut executor).unwrap();

        assert_eq!(executor.commands, ["first", "recovery", "last"]);
        assert_eq!(outcome.exit_code, 0);
        assert!(outcome.success);
    }

    #[test]
    fn run_plan_stops_unhandled_failure_before_next_success_step() {
        use spar_command::{Join, ShellPlan};

        let plan = ShellPlan {
            steps: vec![
                (Join::Always, command_step("first")),
                (Join::OnSuccess, command_step("must-not-run")),
            ],
        };
        let mut executor = RecordingExecutor {
            statuses: [failed(9)].into(),
            ..Default::default()
        };

        let outcome = run_plan(&plan, &mut executor).unwrap();

        assert_eq!(executor.commands, ["first"]);
        assert_eq!(outcome.exit_code, 9);
        assert!(!outcome.success);
    }

    struct StoppingExecutor {
        commands: Vec<String>,
        stop: bool,
    }

    impl StepExecutor for StoppingExecutor {
        type Error = std::convert::Infallible;

        fn run_command(
            &mut self,
            command: &spar_command::CommandPlan,
        ) -> Result<ExitStatus, Self::Error> {
            self.commands.push(command.program.clone());
            self.stop = command.program == "exit";
            Ok(succeeded())
        }

        fn run_pipeline(
            &mut self,
            _pipeline: &spar_command::PipelinePlan,
        ) -> Result<ExitStatus, Self::Error> {
            Ok(succeeded())
        }

        fn should_stop(&self) -> bool {
            self.stop
        }
    }

    #[test]
    fn run_plan_stops_when_executor_requests_control_flow_stop() {
        use spar_command::{Join, ShellPlan};

        let plan = ShellPlan {
            steps: vec![
                (Join::Always, command_step("exit")),
                (Join::OnSuccess, command_step("must-not-run")),
            ],
        };
        let mut executor = StoppingExecutor {
            commands: vec![],
            stop: false,
        };

        let outcome = run_plan(&plan, &mut executor).unwrap();

        assert_eq!(executor.commands, ["exit"]);
        assert!(outcome.success);
    }
}
