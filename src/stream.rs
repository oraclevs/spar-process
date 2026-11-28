//! Bounded byte-streaming process execution.
//!
//! This module intentionally exposes only process bytes and process status.
//! Spar runtime values, structured parsing, and shell presentation live in
//! higher layers.

use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use std::thread::{self, JoinHandle};

use crate::exec::{self, ExecutionOptions, PipelineStatus, ProcessResult};
use crate::job::{self, ProcessGroupId, SpawnedJob, SpawnedProcess};

pub const DEFAULT_STREAM_CHUNK_SIZE: usize = 16 * 1024;
pub const DEFAULT_STREAM_CHANNEL_CAPACITY: usize = 8;

/// Configuration for bounded process-output streaming.
///
/// `channel_capacity` is measured in chunks, not bytes. Reader threads stop
/// reading their OS pipes while the channel is full, providing natural
/// backpressure to the child process instead of accumulating unbounded output
/// in memory.
#[derive(Debug, Clone)]
pub struct StreamingOptions {
    pub environment: Option<Vec<(OsString, OsString)>>,
    pub chunk_size: usize,
    pub channel_capacity: usize,
}

impl Default for StreamingOptions {
    fn default() -> Self {
        Self {
            environment: None,
            chunk_size: DEFAULT_STREAM_CHUNK_SIZE,
            channel_capacity: DEFAULT_STREAM_CHANNEL_CAPACITY,
        }
    }
}

impl StreamingOptions {
    fn validate(&self) -> io::Result<()> {
        if self.chunk_size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "stream chunk size must be greater than zero",
            ));
        }
        if self.channel_capacity == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "stream channel capacity must be greater than zero",
            ));
        }
        Ok(())
    }

    fn execution_options(&self) -> ExecutionOptions {
        ExecutionOptions {
            capture_stdout: false,
            capture_stderr: false,
            environment: self.environment.clone(),
        }
    }
}

/// One bounded chunk from a process stream.
///
/// Stdout and stderr share one transport queue so a consumer cannot
/// accidentally deadlock a verbose stderr producer by reading only stdout.
/// The source tag keeps the byte streams logically separate for higher layers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessOutputChunk {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
}

/// Result of checking the output queue without blocking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkPoll {
    Pending,
    Chunk(ProcessOutputChunk),
    Eof,
}

impl ProcessOutputChunk {
    pub fn bytes(&self) -> &[u8] {
        match self {
            Self::Stdout(bytes) | Self::Stderr(bytes) => bytes,
        }
    }

    pub fn is_stdout(&self) -> bool {
        matches!(self, Self::Stdout(_))
    }

    pub fn is_stderr(&self) -> bool {
        matches!(self, Self::Stderr(_))
    }
}

/// Running command or pipeline whose unredirected output can be consumed a
/// bounded chunk at a time.
///
/// Callers that need all bytes can use [`ProcessStream::collect`]. Streaming
/// callers should drain [`ProcessStream::next_chunk`] while the process runs,
/// then call [`ProcessStream::wait`] for the final status.
pub struct ProcessStream {
    spawned: SpawnedJob,
    children: Vec<Child>,
    receiver: Option<Receiver<io::Result<ProcessOutputChunk>>>,
    readers: Vec<JoinHandle<()>>,
    stdin: Option<ChildStdin>,
    completed: Vec<Option<exec::ProcessStatus>>,
    status: Option<PipelineStatus>,
}

impl ProcessStream {
    pub fn pgid(&self) -> ProcessGroupId {
        self.spawned.pgid
    }

    pub fn pid(&self) -> u32 {
        self.spawned.last_pid()
    }

    pub fn pids(&self) -> impl Iterator<Item = u32> + '_ {
        self.spawned.processes.iter().map(|process| process.pid)
    }

    /// Blocks until one stdout/stderr chunk is available or every output pipe
    /// reaches EOF. Read errors are surfaced without merging stderr into
    /// stdout.
    pub fn next_chunk(&self) -> io::Result<Option<ProcessOutputChunk>> {
        let Some(receiver) = self.receiver.as_ref() else {
            return Ok(None);
        };
        match receiver.recv() {
            Ok(result) => result.map(Some),
            Err(_) => Ok(None),
        }
    }

    /// Checks for one output chunk without waiting for a process or pipe.
    pub fn poll_chunk(&self) -> io::Result<ChunkPoll> {
        let Some(receiver) = self.receiver.as_ref() else {
            return Ok(ChunkPoll::Eof);
        };
        match receiver.try_recv() {
            Ok(result) => result.map(ChunkPoll::Chunk),
            Err(TryRecvError::Empty) => Ok(ChunkPoll::Pending),
            Err(TryRecvError::Disconnected) => Ok(ChunkPoll::Eof),
        }
    }

    /// Writes bytes to a parent-owned stdin pipe created by
    /// `stream_command_with_stdin` or `stream_pipeline_with_stdin`.
    pub fn write_stdin(&mut self, bytes: &[u8]) -> io::Result<()> {
        let stdin = self.stdin.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "process stream stdin is not writable",
            )
        })?;
        stdin.write_all(bytes)
    }

    /// Closes a parent-owned stdin pipe so the child observes EOF.
    pub fn close_stdin(&mut self) -> io::Result<()> {
        self.stdin.take();
        Ok(())
    }

    /// Detaches the writable stdin handle from the process stream. This lets a
    /// caller feed stdin on one thread while another thread drains bounded
    /// stdout/stderr events, avoiding producer/consumer deadlocks.
    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.stdin.take()
    }

    /// Requests graceful cancellation of the whole process group.
    pub fn cancel(&mut self) -> io::Result<()> {
        if self.children.is_empty()
            || (self.status.is_some() && self.readers.iter().all(|reader| reader.is_finished()))
        {
            return Ok(());
        }
        terminate_group(self.spawned.pgid, &mut self.children)
    }

    /// Checks every child without blocking. Returns None while any child runs.
    /// A child blocked by output backpressure remains running until its output
    /// is consumed or `wait` discards it.
    pub fn try_wait(&mut self) -> io::Result<Option<PipelineStatus>> {
        if let Some(status) = &self.status {
            return Ok(Some(status.clone()));
        }
        for (index, child) in self.children.iter_mut().enumerate() {
            if self.completed[index].is_none() {
                if let Some(raw_status) = child.try_wait()? {
                    self.completed[index] = Some(exec::process_status(child.id(), raw_status));
                }
            }
        }
        if self.completed.iter().any(Option::is_none) {
            return Ok(None);
        }
        let statuses = self.completed.iter().flatten().cloned().collect();
        let status = summarize_statuses(statuses)?;
        self.status = Some(status.clone());
        Ok(Some(status))
    }

    /// Waits for every process and returns stable per-process status.
    /// Unread output is consumed and discarded to prevent a full bounded queue
    /// from deadlocking the child. Read with `next_chunk` first to retain it.
    pub fn wait(&mut self) -> io::Result<PipelineStatus> {
        while self.next_chunk()?.is_some() {}
        if let Some(status) = &self.status {
            return Ok(status.clone());
        }
        let mut failure = None;
        for (index, child) in self.children.iter_mut().enumerate() {
            if self.completed[index].is_none() {
                match child.wait() {
                    Ok(raw_status) => {
                        self.completed[index] = Some(exec::process_status(child.id(), raw_status));
                    }
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
        }
        if let Some(error) = failure {
            self.force_kill();
            return Err(error);
        }
        let statuses = self.completed.iter().flatten().cloned().collect();
        let status = summarize_statuses(statuses)?;
        self.status = Some(status.clone());
        Ok(status)
    }

    /// Drains stdout/stderr to memory and waits for completion.
    pub fn collect(mut self) -> io::Result<ProcessResult> {
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        while let Some(chunk) = self.next_chunk()? {
            match chunk {
                ProcessOutputChunk::Stdout(bytes) => stdout.extend_from_slice(&bytes),
                ProcessOutputChunk::Stderr(bytes) => stderr.extend_from_slice(&bytes),
            }
        }
        let status = self.wait()?;
        Ok(ProcessResult {
            status,
            stdout,
            stderr,
        })
    }

    fn force_kill(&mut self) {
        if self.children.is_empty() {
            return;
        }
        force_kill_group(self.spawned.pgid, &mut self.children);
    }

    fn join_readers(&mut self) {
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }
}

impl Drop for ProcessStream {
    fn drop(&mut self) {
        // Release the bounded receiver first so blocked reader threads can
        // leave immediately instead of holding pipe reads while cleanup waits.
        drop(self.receiver.take());
        if self.status.is_none() || self.readers.iter().any(|reader| !reader.is_finished()) {
            self.force_kill();
        }
        for mut child in self.children.drain(..) {
            let _ = child.wait();
        }
        self.join_readers();
    }
}

pub fn stream_command(
    plan: &spar_command::CommandPlan,
    options: &StreamingOptions,
) -> io::Result<ProcessStream> {
    stream_command_internal(plan, options, false)
}

/// Starts one command with a parent-owned writable stdin pipe.
///
/// This is the byte-only primitive Spar's explicit `to FORMAT | command`
/// bridge uses; it does not know about Spar runtime values or codecs.
pub fn stream_command_with_stdin(
    plan: &spar_command::CommandPlan,
    options: &StreamingOptions,
) -> io::Result<ProcessStream> {
    stream_command_internal(plan, options, true)
}

fn stream_command_internal(
    plan: &spar_command::CommandPlan,
    options: &StreamingOptions,
    pipe_stdin: bool,
) -> io::Result<ProcessStream> {
    options.validate()?;
    let resolved_plan = exec::resolve_relative_redirection_paths(plan);
    let plan = &resolved_plan;
    let execution_options = options.execution_options();

    let mut command = Command::new(&plan.program);
    command.args(&plan.args);
    if let Some(spar_command::WorkingDirectory::Path(path)) = &plan.cwd {
        command.current_dir(path);
    }
    exec::apply_environment(&mut command, plan, &execution_options);
    command.stdin(if pipe_stdin && plan.stdin.is_none() {
        Stdio::piped()
    } else {
        exec::resolve_stdin(&plan.stdin)?
    });
    let (stdout, stderr, manual_capture) =
        exec::resolve_stdio_pair(&plan.stdout, &plan.stderr, true, true)?;
    command.stdout(stdout).stderr(stderr);
    job::configure_process_group(&mut command, None);
    exec::apply_ordered_redirections(&mut command, &plan.redirections)?;

    let mut child = command.spawn()?;
    drop(command);
    let stdin = if pipe_stdin { child.stdin.take() } else { None };
    let pid = child.id();
    let pgid = match i32::try_from(pid) {
        Ok(pid) => ProcessGroupId(pid),
        Err(_) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "pid exceeds i32",
            ));
        }
    };
    if let Err(error) = job::confirm_process_group(pid, pgid) {
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }

    let (sender, receiver) = mpsc::sync_channel(options.channel_capacity);
    let mut readers = Vec::new();
    match manual_capture {
        Some((true, read_end)) => readers.push(spawn_reader(
            read_end,
            OutputSource::Stdout,
            sender.clone(),
            options.chunk_size,
        )),
        Some((false, read_end)) => readers.push(spawn_reader(
            read_end,
            OutputSource::Stderr,
            sender.clone(),
            options.chunk_size,
        )),
        None => {
            if let Some(stdout) = child.stdout.take() {
                readers.push(spawn_reader(
                    stdout,
                    OutputSource::Stdout,
                    sender.clone(),
                    options.chunk_size,
                ));
            }
            if let Some(stderr) = child.stderr.take() {
                readers.push(spawn_reader(
                    stderr,
                    OutputSource::Stderr,
                    sender.clone(),
                    options.chunk_size,
                ));
            }
        }
    }
    drop(sender);

    Ok(ProcessStream {
        spawned: SpawnedJob {
            pgid,
            processes: vec![SpawnedProcess { pid }],
        },
        children: vec![child],
        receiver: Some(receiver),
        readers,
        stdin,
        completed: vec![None],
        status: None,
    })
}

pub fn stream_pipeline(
    plan: &spar_command::PipelinePlan,
    options: &StreamingOptions,
) -> io::Result<ProcessStream> {
    stream_pipeline_internal(plan, options, false)
}

/// Starts a byte pipeline whose first process receives bytes written by the
/// parent through `ProcessStream::write_stdin`.
pub fn stream_pipeline_with_stdin(
    plan: &spar_command::PipelinePlan,
    options: &StreamingOptions,
) -> io::Result<ProcessStream> {
    stream_pipeline_internal(plan, options, true)
}

fn stream_pipeline_internal(
    plan: &spar_command::PipelinePlan,
    options: &StreamingOptions,
    pipe_stdin: bool,
) -> io::Result<ProcessStream> {
    options.validate()?;
    if plan.commands.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pipeline must contain at least one command",
        ));
    }

    let execution_options = options.execution_options();
    let (sender, receiver) = mpsc::sync_channel(options.channel_capacity);
    let mut readers = Vec::new();
    let mut guard = SpawnGuard::default();
    guard.armed = true;
    let mut next_stdin = None;
    let mut parent_stdin = None;
    let last_index = plan.commands.len() - 1;

    for (index, command_plan) in plan.commands.iter().enumerate() {
        let resolved_plan = exec::resolve_relative_redirection_paths(command_plan);
        let command_plan = &resolved_plan;
        let is_last = index == last_index;
        let mut command = Command::new(&command_plan.program);
        command.args(&command_plan.args);
        if let Some(spar_command::WorkingDirectory::Path(path)) = &command_plan.cwd {
            command.current_dir(path);
        }
        exec::apply_environment(&mut command, command_plan, &execution_options);
        command.stdin(match next_stdin.take() {
            Some(stdin) => stdin,
            None if pipe_stdin && index == 0 && command_plan.stdin.is_none() => Stdio::piped(),
            None => exec::resolve_stdin(&command_plan.stdin)?,
        });

        let (stdout, stderr, manual_capture) = if is_last {
            exec::resolve_stdio_pair(&command_plan.stdout, &command_plan.stderr, true, true)?
        } else {
            // Intermediate stdout is the next stage's stdin. Stderr remains a
            // separately tagged byte stream unless Unix redirection explicitly
            // merges it into stdout.
            exec::resolve_stdio_pair(&None, &command_plan.stderr, true, true)?
        };
        command.stdout(stdout).stderr(stderr);
        job::configure_process_group(&mut command, guard.pgid);
        exec::apply_ordered_redirections(&mut command, &command_plan.redirections)?;

        let mut child = command.spawn()?;
        drop(command);
        if pipe_stdin && index == 0 {
            parent_stdin = child.stdin.take();
        }
        let pid = child.id();
        let pgid = match guard.pgid {
            Some(pgid) => pgid,
            None => match i32::try_from(pid) {
                Ok(pid) => ProcessGroupId(pid),
                Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "pid exceeds i32",
                    ));
                }
            },
        };
        if let Err(error) = job::confirm_process_group(pid, pgid) {
            let _ = child.kill();
            let _ = child.wait();
            return Err(error);
        }
        guard.pgid = Some(pgid);

        if is_last {
            match manual_capture {
                Some((true, read_end)) => readers.push(spawn_reader(
                    read_end,
                    OutputSource::Stdout,
                    sender.clone(),
                    options.chunk_size,
                )),
                Some((false, read_end)) => readers.push(spawn_reader(
                    read_end,
                    OutputSource::Stderr,
                    sender.clone(),
                    options.chunk_size,
                )),
                None => {
                    if let Some(stdout) = child.stdout.take() {
                        readers.push(spawn_reader(
                            stdout,
                            OutputSource::Stdout,
                            sender.clone(),
                            options.chunk_size,
                        ));
                    }
                    if let Some(stderr) = child.stderr.take() {
                        readers.push(spawn_reader(
                            stderr,
                            OutputSource::Stderr,
                            sender.clone(),
                            options.chunk_size,
                        ));
                    }
                }
            }
        } else {
            next_stdin = match manual_capture {
                Some((true, read_end)) => Some(Stdio::from(read_end)),
                Some((false, _)) => {
                    return Err(io::Error::other(
                        "intermediate pipeline stdout unexpectedly resolved through stderr",
                    ));
                }
                None => Some(Stdio::from(child.stdout.take().ok_or_else(|| {
                    io::Error::other("intermediate pipeline stdout was not piped")
                })?)),
            };
            if let Some(stderr) = child.stderr.take() {
                readers.push(spawn_reader(
                    stderr,
                    OutputSource::Stderr,
                    sender.clone(),
                    options.chunk_size,
                ));
            }
        }

        guard.processes.push(SpawnedProcess { pid });
        guard.children.push(child);
    }

    drop(sender);
    let (pgid, processes, children) = guard.disarm();
    Ok(ProcessStream {
        spawned: SpawnedJob { pgid, processes },
        children,
        receiver: Some(receiver),
        readers,
        stdin: parent_stdin,
        completed: vec![None; last_index + 1],
        status: None,
    })
}

#[derive(Clone, Copy)]
enum OutputSource {
    Stdout,
    Stderr,
}

fn spawn_reader<R>(
    mut reader: R,
    source: OutputSource,
    sender: SyncSender<io::Result<ProcessOutputChunk>>,
    chunk_size: usize,
) -> JoinHandle<()>
where
    R: Read + Send + 'static,
{
    thread::spawn(move || {
        let mut buffer = vec![0; chunk_size];
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => {
                    let bytes = buffer[..count].to_vec();
                    let chunk = match source {
                        OutputSource::Stdout => ProcessOutputChunk::Stdout(bytes),
                        OutputSource::Stderr => ProcessOutputChunk::Stderr(bytes),
                    };
                    if sender.send(Ok(chunk)).is_err() {
                        break;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    let _ = sender.send(Err(error));
                    break;
                }
            }
        }
    })
}

fn summarize_statuses(statuses: Vec<crate::exec::ProcessStatus>) -> io::Result<PipelineStatus> {
    if statuses.is_empty() {
        return Err(io::Error::other("process stream has no child statuses"));
    }
    let success = statuses.iter().all(|status| status.success);
    let code = if success {
        statuses.last()
    } else {
        statuses.iter().rev().find(|status| !status.success)
    }
    .expect("non-empty status list has a selected status")
    .code;
    Ok(PipelineStatus {
        code,
        success,
        processes: statuses,
    })
}

fn terminate_group(pgid: ProcessGroupId, children: &mut [Child]) -> io::Result<()> {
    #[cfg(unix)]
    {
        let _ = children;
        match job::terminate_process_group(pgid) {
            Ok(()) => Ok(()),
            Err(error) if error.raw_os_error() == Some(libc::ESRCH) => Ok(()),
            Err(error) => Err(error),
        }
    }
    #[cfg(not(unix))]
    {
        let mut first_error = None;
        for child in children {
            if let Err(error) = child.kill() {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

fn force_kill_group(pgid: ProcessGroupId, children: &mut [Child]) {
    #[cfg(unix)]
    {
        if job::signal_process_group(pgid, libc::SIGKILL).is_ok() {
            return;
        }
    }
    for child in children {
        let _ = child.kill();
    }
}

#[derive(Default)]
struct SpawnGuard {
    pgid: Option<ProcessGroupId>,
    processes: Vec<SpawnedProcess>,
    children: Vec<Child>,
    armed: bool,
}

impl SpawnGuard {
    fn disarm(&mut self) -> (ProcessGroupId, Vec<SpawnedProcess>, Vec<Child>) {
        self.armed = false;
        let pgid = self
            .pgid
            .expect("successful non-empty pipeline has a process group");
        let processes = std::mem::take(&mut self.processes);
        let children = std::mem::take(&mut self.children);
        (pgid, processes, children)
    }
}

impl Drop for SpawnGuard {
    fn drop(&mut self) {
        if !self.armed || self.children.is_empty() {
            return;
        }
        if let Some(pgid) = self.pgid {
            force_kill_group(pgid, &mut self.children);
        } else {
            for child in &mut self.children {
                let _ = child.kill();
            }
        }
        for child in &mut self.children {
            let _ = child.wait();
        }
    }
}
