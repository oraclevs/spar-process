use std::io;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ProcessGroupId(pub i32);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WaitState {
    Continued { pid: u32 },
    Stopped { pid: u32, signal: i32 },
    Exited { pid: u32, code: i32 },
    Signaled { pid: u32, signal: i32 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpawnedProcess {
    pub pid: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpawnedJob {
    pub pgid: ProcessGroupId,
    pub processes: Vec<SpawnedProcess>,
}

impl SpawnedJob {
    pub fn leader_pid(&self) -> u32 {
        self.processes.first().map_or(0, |process| process.pid)
    }

    pub fn last_pid(&self) -> u32 {
        self.processes.last().map_or(0, |process| process.pid)
    }
}

#[cfg(unix)]
pub fn wait_pid(pid: u32, nonblocking: bool) -> io::Result<Option<WaitState>> {
    let pid = i32::try_from(pid)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "pid exceeds i32"))?;
    let mut status = 0;
    let mut flags = libc::WUNTRACED | libc::WCONTINUED;
    if nonblocking {
        flags |= libc::WNOHANG;
    }

    loop {
        let result = unsafe { libc::waitpid(pid, &mut status, flags) };
        if result == 0 {
            return Ok(None);
        }
        if result < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            if error.raw_os_error() == Some(libc::ECHILD) {
                return Ok(None);
            }
            return Err(error);
        }

        let observed = u32::try_from(result)
            .map_err(|_| io::Error::other("waitpid returned a negative pid"))?;
        if libc::WIFEXITED(status) {
            return Ok(Some(WaitState::Exited {
                pid: observed,
                code: libc::WEXITSTATUS(status),
            }));
        }
        if libc::WIFSIGNALED(status) {
            return Ok(Some(WaitState::Signaled {
                pid: observed,
                signal: libc::WTERMSIG(status),
            }));
        }
        if libc::WIFSTOPPED(status) {
            return Ok(Some(WaitState::Stopped {
                pid: observed,
                signal: libc::WSTOPSIG(status),
            }));
        }
        if libc::WIFCONTINUED(status) {
            return Ok(Some(WaitState::Continued { pid: observed }));
        }
    }
}

#[cfg(not(unix))]
pub fn wait_pid(_pid: u32, _nonblocking: bool) -> io::Result<Option<WaitState>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "process wait states are only supported on Unix",
    ))
}

#[cfg(unix)]
pub fn current_process_group_id() -> io::Result<ProcessGroupId> {
    let pgid = unsafe { libc::getpgrp() };
    if pgid > 0 {
        Ok(ProcessGroupId(pgid))
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(unix))]
pub fn current_process_group_id() -> io::Result<ProcessGroupId> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "process groups are only supported on Unix",
    ))
}

#[cfg(unix)]
pub fn signal_process(pid: u32, signal: i32) -> io::Result<()> {
    let pid = i32::try_from(pid)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "pid exceeds i32"))?;
    loop {
        let result = unsafe { libc::kill(pid, signal) };
        if result == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(not(unix))]
pub fn signal_process(_pid: u32, _signal: i32) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "process signals are only supported on Unix",
    ))
}

#[cfg(unix)]
pub fn signal_number(name: &str) -> Option<i32> {
    if let Ok(number) = name.parse::<i32>() {
        return (number > 0).then_some(number);
    }
    match name.trim_start_matches("SIG").to_ascii_uppercase().as_str() {
        "HUP" => Some(libc::SIGHUP),
        "INT" => Some(libc::SIGINT),
        "QUIT" => Some(libc::SIGQUIT),
        "KILL" => Some(libc::SIGKILL),
        "TERM" => Some(libc::SIGTERM),
        "STOP" => Some(libc::SIGSTOP),
        "TSTP" => Some(libc::SIGTSTP),
        "CONT" => Some(libc::SIGCONT),
        "USR1" => Some(libc::SIGUSR1),
        "USR2" => Some(libc::SIGUSR2),
        "CHLD" => Some(libc::SIGCHLD),
        _ => None,
    }
}

#[cfg(not(unix))]
pub fn signal_number(name: &str) -> Option<i32> {
    if let Ok(number) = name.parse::<i32>() {
        return (number > 0).then_some(number);
    }
    match name.trim_start_matches("SIG").to_ascii_uppercase().as_str() {
        "HUP" => Some(1),
        "INT" => Some(2),
        "KILL" => Some(9),
        "TERM" => Some(15),
        "STOP" | "TSTP" => Some(20),
        "CONT" => Some(18),
        _ => None,
    }
}

#[cfg(unix)]
pub fn continue_process_group(pgid: ProcessGroupId) -> io::Result<()> {
    signal_process_group(pgid, libc::SIGCONT)
}

#[cfg(not(unix))]
pub fn continue_process_group(pgid: ProcessGroupId) -> io::Result<()> {
    signal_process_group(pgid, 18)
}

#[cfg(unix)]
pub fn terminate_process_group(pgid: ProcessGroupId) -> io::Result<()> {
    signal_process_group(pgid, libc::SIGTERM)
}

#[cfg(not(unix))]
pub fn terminate_process_group(pgid: ProcessGroupId) -> io::Result<()> {
    signal_process_group(pgid, 15)
}

#[cfg(unix)]
pub fn interrupt_process_group(pgid: ProcessGroupId) -> io::Result<()> {
    signal_process_group(pgid, libc::SIGINT)
}

#[cfg(not(unix))]
pub fn interrupt_process_group(pgid: ProcessGroupId) -> io::Result<()> {
    signal_process_group(pgid, 2)
}

#[cfg(unix)]
pub fn stop_process_group(pgid: ProcessGroupId) -> io::Result<()> {
    signal_process_group(pgid, libc::SIGTSTP)
}

#[cfg(not(unix))]
pub fn stop_process_group(pgid: ProcessGroupId) -> io::Result<()> {
    signal_process_group(pgid, 20)
}

#[cfg(unix)]
pub fn signal_process_group(pgid: ProcessGroupId, signal: i32) -> io::Result<()> {
    if pgid.0 <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "process group id must be positive",
        ));
    }
    loop {
        let result = unsafe { libc::kill(-pgid.0, signal) };
        if result == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(not(unix))]
pub fn signal_process_group(_pgid: ProcessGroupId, _signal: i32) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "process-group signals are only supported on Unix",
    ))
}

#[cfg(unix)]
pub(crate) fn configure_process_group(
    command: &mut std::process::Command,
    pgid: Option<ProcessGroupId>,
) {
    use std::os::unix::process::CommandExt;

    let target = pgid.map_or(0, |group| group.0);
    unsafe {
        command.pre_exec(move || {
            if libc::setpgid(0, target) == 0 {
                Ok(())
            } else {
                Err(io::Error::last_os_error())
            }
        });
    }
}

#[cfg(not(unix))]
pub(crate) fn configure_process_group(
    _command: &mut std::process::Command,
    _pgid: Option<ProcessGroupId>,
) {
}

#[cfg(unix)]
pub(crate) fn confirm_process_group(pid: u32, pgid: ProcessGroupId) -> io::Result<()> {
    let pid = i32::try_from(pid)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "pid exceeds i32"))?;
    loop {
        if unsafe { libc::setpgid(pid, pgid.0) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        match error.raw_os_error() {
            Some(libc::EACCES) => {
                let actual = unsafe { libc::getpgid(pid) };
                if actual == pgid.0 {
                    return Ok(());
                }
                return Err(error);
            }
            // A very short-lived child can exit after its child-side setpgid
            // and before the parent confirmation. Its recorded pid is still
            // waitable by the shell.
            Some(libc::ESRCH) => return Ok(()),
            _ => return Err(error),
        }
    }
}

#[cfg(not(unix))]
pub(crate) fn confirm_process_group(_pid: u32, _pgid: ProcessGroupId) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "process groups are only supported on Unix",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn parses_common_signal_names() {
        assert_eq!(signal_number("TERM"), Some(libc::SIGTERM));
        assert_eq!(signal_number("SIGINT"), Some(libc::SIGINT));
        assert_eq!(signal_number("9"), Some(9));
        assert_eq!(signal_number("NOPE"), None);
    }

    #[cfg(unix)]
    #[test]
    fn current_process_group_matches_libc() {
        assert_eq!(current_process_group_id().unwrap().0, unsafe {
            libc::getpgrp()
        });
    }

    #[cfg(unix)]
    #[test]
    fn signal_process_can_interrupt_one_child() {
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        signal_process(child.id(), libc::SIGTERM).unwrap();
        let state = loop {
            if let Some(state) = wait_pid(child.id(), false).unwrap() {
                if matches!(
                    &state,
                    WaitState::Exited { .. } | WaitState::Signaled { .. }
                ) {
                    break state;
                }
            }
        };
        assert!(matches!(
            state,
            WaitState::Signaled {
                signal: libc::SIGTERM,
                ..
            }
        ));
        let _ = child.try_wait();
    }

    #[cfg(unix)]
    #[test]
    fn wait_pid_reports_stop_continue_and_exit() {
        let mut child = std::process::Command::new("sh")
            .args(["-c", "kill -STOP $$; exit 7"])
            .spawn()
            .unwrap();
        let pid = child.id();
        assert!(matches!(
            wait_pid(pid, false).unwrap(),
            Some(WaitState::Stopped { .. })
        ));
        unsafe {
            libc::kill(pid as i32, libc::SIGCONT);
        }
        let terminal = loop {
            if let Some(state) = wait_pid(pid, false).unwrap() {
                if matches!(
                    &state,
                    WaitState::Exited { .. } | WaitState::Signaled { .. }
                ) {
                    break state;
                }
            }
        };
        assert_eq!(terminal, WaitState::Exited { pid, code: 7 });
        let _ = child.try_wait();
    }
}
