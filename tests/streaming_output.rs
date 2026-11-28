#![cfg(unix)]

use std::time::{Duration, Instant};

use spar_process::{
    stream_command, stream_command_with_stdin, stream_pipeline, stream_pipeline_with_stdin,
    ChunkPoll, ProcessOutputChunk, StreamingOptions,
};

fn bare(program: &str, args: &[&str]) -> spar_command::CommandPlan {
    spar_command::CommandPlan {
        program: program.into(),
        args: args.iter().map(|value| (*value).to_string()).collect(),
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
fn command_stream_yields_stdout_before_process_exit() {
    let plan = bare("sh", &["-c", "printf ready; sleep 2; printf done"]);
    let mut stream = stream_command(&plan, &StreamingOptions::default()).unwrap();

    let started = Instant::now();
    let first = stream.next_chunk().unwrap().expect("stdout chunk");
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "first output must be observable before the process exits"
    );
    assert_eq!(first, ProcessOutputChunk::Stdout(b"ready".to_vec()));

    stream.cancel().unwrap();
    let status = stream.wait().unwrap();
    assert!(!status.success);
}

#[test]
fn command_stream_keeps_stdout_and_stderr_separate() {
    let plan = bare("sh", &["-c", "printf out; printf err >&2"]);
    let result = stream_command(&plan, &StreamingOptions::default())
        .unwrap()
        .collect()
        .unwrap();

    assert_eq!(result.stdout, b"out");
    assert_eq!(result.stderr, b"err");
    assert!(result.status.success);
}

#[test]
fn pipeline_streams_final_stdout_and_all_unredirected_stderr() {
    let pipeline = spar_command::PipelinePlan {
        commands: vec![
            bare("sh", &["-c", "printf payload; printf upstream-err >&2"]),
            bare("cat", &[]),
        ],
    };

    let result = stream_pipeline(&pipeline, &StreamingOptions::default())
        .unwrap()
        .collect()
        .unwrap();

    assert_eq!(result.stdout, b"payload");
    assert_eq!(result.stderr, b"upstream-err");
    assert_eq!(result.status.processes.len(), 2);
    assert!(result.status.success);
}

#[test]
fn cancelling_pipeline_signals_the_whole_process_group() {
    let pipeline = spar_command::PipelinePlan {
        commands: vec![bare("sleep", &["30"]), bare("cat", &[])],
    };
    let mut stream = stream_pipeline(&pipeline, &StreamingOptions::default()).unwrap();
    let pgid = stream.pgid();
    assert!(pgid.0 > 0);

    stream.cancel().unwrap();
    let status = stream.wait().unwrap();

    assert!(!status.success);
    assert_eq!(status.processes.len(), 2);
    assert!(status
        .processes
        .iter()
        .any(|process| process.signal.is_some()));
}

#[test]
fn streaming_options_reject_zero_sized_buffers_before_spawning() {
    let plan = bare("printf", &["ignored"]);

    let error = stream_command(
        &plan,
        &StreamingOptions {
            chunk_size: 0,
            ..StreamingOptions::default()
        },
    )
    .err()
    .expect("zero chunk size must be rejected");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);

    let error = stream_command(
        &plan,
        &StreamingOptions {
            channel_capacity: 0,
            ..StreamingOptions::default()
        },
    )
    .err()
    .expect("zero channel capacity must be rejected");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn stream_wait_preserves_each_pipeline_process_status() {
    let pipeline = spar_command::PipelinePlan {
        commands: vec![bare("false", &[]), bare("cat", &[])],
    };

    let result = stream_pipeline(&pipeline, &StreamingOptions::default())
        .unwrap()
        .collect()
        .unwrap();

    assert_eq!(result.status.processes.len(), 2);
    assert_eq!(result.status.processes[0].code, 1);
    assert!(!result.status.success);
    assert_eq!(result.status.code, 1);
}

#[test]
fn chunk_size_bounds_each_delivered_chunk_without_changing_bytes() {
    let plan = bare("printf", &["123456789"]);
    let options = StreamingOptions {
        chunk_size: 3,
        ..StreamingOptions::default()
    };
    let mut stream = stream_command(&plan, &options).unwrap();
    let mut stdout = Vec::new();
    while let Some(chunk) = stream.next_chunk().unwrap() {
        match chunk {
            ProcessOutputChunk::Stdout(bytes) => {
                assert!(bytes.len() <= 3);
                stdout.extend_from_slice(&bytes);
            }
            ProcessOutputChunk::Stderr(bytes) => {
                panic!("unexpected stderr: {bytes:?}");
            }
        }
    }
    assert_eq!(stdout, b"123456789");
    assert!(stream.wait().unwrap().success);
}

#[test]
fn explicit_stdout_redirection_is_not_duplicated_into_the_stream() {
    let path = std::env::temp_dir().join(format!(
        "spar-process-stream-redirection-{}-{}.txt",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut plan = bare("printf", &["to-file"]);
    plan.stdout = Some(spar_command::Redirection::File {
        path: path.to_string_lossy().into_owned(),
        mode: spar_command::RedirectMode::Truncate,
    });

    let result = stream_command(&plan, &StreamingOptions::default())
        .unwrap()
        .collect()
        .unwrap();
    assert!(result.stdout.is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), b"to-file");
    let _ = std::fs::remove_file(path);
}

#[test]
fn explicit_stderr_to_stdout_merge_is_preserved() {
    let mut plan = bare("sh", &["-c", "printf out; printf err >&2"]);
    plan.stderr = Some(spar_command::Redirection::DuplicateFd(1));

    let result = stream_command(&plan, &StreamingOptions::default())
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(result.stdout, b"outerr");
    assert!(result.stderr.is_empty());
}

#[test]
fn dropping_a_live_stream_kills_and_reaps_the_child() {
    let plan = bare("sleep", &["30"]);
    let stream = stream_command(&plan, &StreamingOptions::default()).unwrap();
    let pid = stream.pid();
    drop(stream);

    let result = unsafe { libc::kill(pid as i32, 0) };
    assert_eq!(result, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
}

#[test]
fn writable_stdin_streams_bytes_without_a_shell() {
    let plan = bare("cat", &[]);
    let mut stream = stream_command_with_stdin(&plan, &StreamingOptions::default()).unwrap();
    stream.write_stdin(b"hello structured bridge\n").unwrap();
    stream.close_stdin().unwrap();

    let result = stream.collect().unwrap();
    assert!(result.status.success);
    assert_eq!(result.stdout, b"hello structured bridge\n");
    assert!(result.stderr.is_empty());
}

#[test]
fn writable_stdin_feeds_the_first_process_in_a_pipeline() {
    let pipeline = spar_command::PipelinePlan {
        commands: vec![bare("cat", &[]), bare("tr", &["a-z", "A-Z"])],
    };
    let mut stream = stream_pipeline_with_stdin(&pipeline, &StreamingOptions::default()).unwrap();
    stream.write_stdin(b"spar\n").unwrap();
    stream.close_stdin().unwrap();

    let result = stream.collect().unwrap();
    assert!(result.status.success);
    assert_eq!(result.stdout, b"SPAR\n");
}

#[test]
fn poll_chunk_and_try_wait_are_nonblocking_and_keep_final_status() {
    let plan = bare("sh", &["-c", "sleep 0.2; printf ready"]);
    let mut stream = stream_command(&plan, &StreamingOptions::default()).unwrap();
    assert_eq!(stream.poll_chunk().unwrap(), ChunkPoll::Pending);
    assert!(stream.try_wait().unwrap().is_none());
    assert_eq!(
        stream.next_chunk().unwrap(),
        Some(ProcessOutputChunk::Stdout(b"ready".to_vec()))
    );
    assert_eq!(stream.next_chunk().unwrap(), None);
    assert_eq!(stream.poll_chunk().unwrap(), ChunkPoll::Eof);
    let first = stream.wait().unwrap();
    assert_eq!(stream.try_wait().unwrap(), Some(first.clone()));
    assert_eq!(stream.wait().unwrap(), first);
}

#[test]
fn wait_drains_a_full_bounded_queue_without_deadlock() {
    let plan = bare("sh", &["-c", "yes x | head -c 200000"]);
    let mut stream = stream_command(
        &plan,
        &StreamingOptions {
            chunk_size: 32,
            channel_capacity: 1,
            ..StreamingOptions::default()
        },
    )
    .unwrap();
    let start = Instant::now();
    assert!(stream.wait().unwrap().success);
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn dropping_reaped_child_closes_descendant_output_pipe() {
    let plan = bare("sh", &["-c", "sleep 30 & printf ready"]);
    let mut stream = stream_command(&plan, &StreamingOptions::default()).unwrap();
    assert_eq!(
        stream.next_chunk().unwrap(),
        Some(ProcessOutputChunk::Stdout(b"ready".to_vec()))
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    while stream.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(stream.try_wait().unwrap().is_some());
    let started = Instant::now();
    drop(stream);
    assert!(started.elapsed() < Duration::from_secs(2));
}
