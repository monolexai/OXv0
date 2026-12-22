use std::{fs::File, io};

#[cfg(windows)]
const LEASE_OFFSET: u64 = i64::MAX as u64 - 1;
#[cfg(windows)]
const MAX_JOURNAL_BYTES: u64 = LEASE_OFFSET - u32::MAX as u64;

#[cfg(windows)]
pub(super) fn check_len(length: u64) -> io::Result<()> {
    if length > MAX_JOURNAL_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "journal exceeds the writer lease data range"));
    }
    Ok(())
}

#[cfg(not(windows))]
const FORK_WINDOW_ATTEMPTS: u32 = 50;
#[cfg(not(windows))]
const FORK_WINDOW_STEP: std::time::Duration = std::time::Duration::from_millis(10);

fn live_writer() -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock,
        format!("{}; no second writer was started", ox_protocol::session::LIVE_WRITER_REFUSAL))
}

#[cfg(not(windows))]
pub(crate) fn try_lock(file: &File) -> io::Result<()> {
    for _ in 1..FORK_WINDOW_ATTEMPTS {
        match file.try_lock() {
            Err(std::fs::TryLockError::WouldBlock) => std::thread::sleep(FORK_WINDOW_STEP),
            Ok(()) => return Ok(()),
            Err(std::fs::TryLockError::Error(error)) => return Err(error),
        }
    }
    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => live_writer(),
        std::fs::TryLockError::Error(error) => error,
    })
}

#[cfg(windows)]
pub(crate) fn try_lock(file: &File) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::{Storage::FileSystem::{LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY},
        System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0}};
    check_len(file.metadata()?.len())?;
    let mut overlapped = OVERLAPPED {
        Anonymous: OVERLAPPED_0 { Anonymous: OVERLAPPED_0_0 {
            Offset: LEASE_OFFSET as u32, OffsetHigh: (LEASE_OFFSET >> 32) as u32,
        } },
        ..Default::default()
    };
    let acquired = unsafe { LockFileEx(file.as_raw_handle(),
        LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &mut overlapped) };
    if acquired == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION as i32) {
            return Err(live_writer());
        }
        return Err(error);
    }
    Ok(())
}

