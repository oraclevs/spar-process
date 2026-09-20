use std::io;

use crate::ProcessGroupId;

#[cfg(unix)]
#[derive(Clone)]
pub struct TerminalState {
    termios: libc::termios,
}

#[cfg(not(unix))]
#[derive(Clone)]
pub struct TerminalState;

#[cfg(unix)]
pub fn stdin_is_tty() -> bool {
    unsafe { libc::isatty(libc::STDIN_FILENO) == 1 }
}

#[cfg(not(unix))]
pub fn stdin_is_tty() -> bool {
    false
}

#[cfg(unix)]
pub fn terminal_foreground_pgid(fd: i32) -> io::Result<ProcessGroupId> {
    loop {
        let result = unsafe { libc::tcgetpgrp(fd) };
        if result >= 0 {
            return Ok(ProcessGroupId(result));
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(not(unix))]
pub fn terminal_foreground_pgid(_fd: i32) -> io::Result<ProcessGroupId> {
    Err(unsupported())
}

#[cfg(unix)]
pub fn set_terminal_foreground_pgid(fd: i32, pgid: ProcessGroupId) -> io::Result<()> {
    let mut blocked = unsafe { std::mem::zeroed::<libc::sigset_t>() };
    let mut previous = unsafe { std::mem::zeroed::<libc::sigset_t>() };
    unsafe {
        libc::sigemptyset(&mut blocked);
        libc::sigaddset(&mut blocked, libc::SIGTTOU);
    }
    let mask_result = unsafe {
        libc::pthread_sigmask(libc::SIG_BLOCK, &blocked, &mut previous)
    };
    if mask_result != 0 {
        return Err(io::Error::from_raw_os_error(mask_result));
    }

    let result = loop {
        let result = unsafe { libc::tcsetpgrp(fd, pgid.0) };
        if result == 0 {
            break Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            break Err(error);
        }
    };

    let restore_result = unsafe {
        libc::pthread_sigmask(libc::SIG_SETMASK, &previous, std::ptr::null_mut())
    };
    if let Err(error) = result {
        return Err(error);
    }
    if restore_result != 0 {
        return Err(io::Error::from_raw_os_error(restore_result));
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn set_terminal_foreground_pgid(_fd: i32, _pgid: ProcessGroupId) -> io::Result<()> {
    Err(unsupported())
}

#[cfg(unix)]
pub fn capture_terminal_state(fd: i32) -> io::Result<TerminalState> {
    let mut termios = std::mem::MaybeUninit::<libc::termios>::uninit();
    loop {
        let result = unsafe { libc::tcgetattr(fd, termios.as_mut_ptr()) };
        if result == 0 {
            return Ok(TerminalState {
                termios: unsafe { termios.assume_init() },
            });
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(not(unix))]
pub fn capture_terminal_state(_fd: i32) -> io::Result<TerminalState> {
    Err(unsupported())
}

#[cfg(unix)]
pub fn restore_terminal_state(fd: i32, state: &TerminalState) -> io::Result<()> {
    loop {
        let result = unsafe { libc::tcsetattr(fd, libc::TCSADRAIN, &state.termios) };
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
pub fn restore_terminal_state(_fd: i32, _state: &TerminalState) -> io::Result<()> {
    Err(unsupported())
}

#[cfg(not(unix))]
fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "terminal ownership is only supported on Unix",
    )
}
