#[cfg(unix)]
pub fn current_umask() -> u32 {
    unsafe {
        let previous = libc::umask(0);
        libc::umask(previous);
        previous as u32
    }
}

#[cfg(unix)]
pub fn set_umask(mask: u32) -> u32 {
    unsafe { libc::umask(mask as libc::mode_t) as u32 }
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitResource {
    NoFile,
    Core,
    Stack,
    NProc,
}

#[cfg(unix)]
fn resource_id(resource: LimitResource) -> libc::__rlimit_resource_t {
    match resource {
        LimitResource::NoFile => libc::RLIMIT_NOFILE,
        LimitResource::Core => libc::RLIMIT_CORE,
        LimitResource::Stack => libc::RLIMIT_STACK,
        LimitResource::NProc => libc::RLIMIT_NPROC,
    }
}

#[cfg(unix)]
pub fn get_limit(resource: LimitResource) -> std::io::Result<(u64, u64)> {
    let mut value = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(resource_id(resource), &mut value) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // `rlim_t` is narrower than u64 on some targets.
    #[allow(clippy::unnecessary_cast)]
    Ok((value.rlim_cur as u64, value.rlim_max as u64))
}

#[cfg(unix)]
#[allow(clippy::unnecessary_cast)] // `rlim_t` is narrower than u64 on some targets
pub fn set_soft_limit(resource: LimitResource, soft: u64) -> std::io::Result<()> {
    let (_, hard) = get_limit(resource)?;
    if soft > hard && hard != libc::RLIM_INFINITY as u64 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "requested soft limit exceeds hard limit",
        ));
    }
    let value = libc::rlimit {
        rlim_cur: soft as libc::rlim_t,
        rlim_max: hard as libc::rlim_t,
    };
    if unsafe { libc::setrlimit(resource_id(resource), &value) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn current_umask() -> u32 {
    0
}
