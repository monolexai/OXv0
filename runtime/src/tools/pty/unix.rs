use super::super::{process_group::ToolProcess, sandbox};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::Path;
use std::process::Stdio;
use tokio::io::unix::AsyncFd;

pub(super) type Child = ToolProcess;

pub(super) struct Terminal {
    master: AsyncFd<OwnedFd>,
}

fn owned(raw: libc::c_int) -> io::Result<OwnedFd> {
    if raw < 0 { return Err(io::Error::last_os_error()); }
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn open_pair() -> io::Result<(OwnedFd, OwnedFd)> {
    let master = owned(unsafe {
        libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC | libc::O_NONBLOCK)
    })?;
    if unsafe { libc::grantpt(master.as_raw_fd()) } != 0
        || unsafe { libc::unlockpt(master.as_raw_fd()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let mut name = [0 as libc::c_char; 128];
    #[cfg(target_os = "macos")]
    if unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCPTYGNAME as libc::c_ulong, name.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    {
        let error = unsafe { libc::ptsname_r(master.as_raw_fd(), name.as_mut_ptr(), name.len()) };
        if error != 0 { return Err(io::Error::from_raw_os_error(error)); }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "android", target_os = "freebsd")))]
    return Err(io::Error::new(io::ErrorKind::Unsupported, "native model-tool PTY backend unavailable"));

    if !name.contains(&0) { return Err(io::Error::other("PTY slave name is not terminated")); }
    let slave = owned(unsafe { libc::open(name.as_ptr(), libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) })?;
    Ok((master, slave))
}

pub(super) fn spawn(
    command: String,
    cwd: &Path,
    session_id: &str,
    policy: sandbox::Policy,
    rows: u16,
    cols: u16,
) -> crate::Result<(Terminal, Child)> {
    let (master, slave) = open_pair()?;
    let terminal = Terminal { master: AsyncFd::new(master)? };
    terminal.resize(rows, cols)?;
    let mut command_builder = sandbox::command(Path::new("/bin/bash"), cwd, policy)?;
    command_builder.arg("-c").arg(command).current_dir(cwd)
        .env("TERM", "xterm-256color")
        .env("OX_SESSION_ID", session_id)
        .env_remove("NIIA_SESSION_ID")
        .stdin(Stdio::from(slave.try_clone()?))
        .stdout(Stdio::from(slave.try_clone()?))
        .stderr(Stdio::from(slave));
    unsafe {
        command_builder.pre_exec(|| {
            if libc::setsid() < 0 { return Err(io::Error::last_os_error()); }
            if libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = ToolProcess::spawn_session(&mut command_builder)?;
    Ok((terminal, child))
}

impl Terminal {
    pub(super) async fn read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            let mut ready = self.master.readable().await?;
            match ready.try_io(|fd| {
                let count = unsafe { libc::read(fd.get_ref().as_raw_fd(), buffer.as_mut_ptr().cast(), buffer.len()) };
                if count >= 0 { return Ok(count as usize); }
                let error = io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::EIO) { return Ok(0); }
                Err(error)
            }) {
                Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => continue,
                Ok(result) => return result,
                Err(_) => continue,
            }
        }
    }

    pub(super) async fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        loop {
            let mut ready = self.master.writable().await?;
            match ready.try_io(|fd| {
                let count = unsafe { libc::write(fd.get_ref().as_raw_fd(), bytes.as_ptr().cast(), bytes.len()) };
                if count < 0 { Err(io::Error::last_os_error()) } else { Ok(count as usize) }
            }) {
                Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => continue,
                Ok(result) => return result,
                Err(_) => continue,
            }
        }
    }

    pub(super) fn resize(&self, rows: u16, cols: u16) -> io::Result<()> {
        let size = libc::winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 };
        if unsafe { libc::ioctl(self.master.get_ref().as_raw_fd(), libc::TIOCSWINSZ as libc::c_ulong, &size) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}
