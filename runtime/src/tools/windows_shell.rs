use crate::Result;
use std::path::PathBuf;

pub(super) fn resume(child: &tokio::process::Child) -> std::io::Result<()> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::{Foundation::INVALID_HANDLE_VALUE, System::{Diagnostics::ToolHelp::*, Threading::*}};
    let pid = child.id().ok_or_else(|| std::io::Error::other("missing child PID"))?;
    let raw = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if raw == INVALID_HANDLE_VALUE { return Err(std::io::Error::last_os_error()); }
    let snapshot = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut entry: THREADENTRY32 = unsafe { std::mem::zeroed() };
    entry.dwSize = std::mem::size_of_val(&entry) as u32;
    let mut found = None;
    let mut present = unsafe { Thread32First(snapshot.as_raw_handle(), &mut entry) };
    while present != 0 {
        if entry.th32OwnerProcessID == pid {
            if found.is_some() { return Err(std::io::Error::other("ambiguous suspended child threads")); }
            let raw = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
            if raw.is_null() { return Err(std::io::Error::last_os_error()); }
            found = Some(unsafe { OwnedHandle::from_raw_handle(raw) });
        }
        present = unsafe { Thread32Next(snapshot.as_raw_handle(), &mut entry) };
    }
    let thread = found.ok_or_else(|| std::io::Error::other("suspended child thread not found"))?;
    match unsafe { ResumeThread(thread.as_raw_handle()) } {
        1 => Ok(()),
        u32::MAX => Err(std::io::Error::last_os_error()),
        _ => Err(std::io::Error::other("unexpected child suspend count")),
    }
}

pub fn program() -> Result<PathBuf> {
    if let Some(path) = std::env::var_os("OXV0_BASH_BIN").filter(|path| !path.is_empty()) {
        return Ok(PathBuf::from(path));
    }
    for variable in ["ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"] {
        if let Some(root) = std::env::var_os(variable) {
            for relative in ["Git/bin/bash.exe", "Programs/Git/bin/bash.exe"] {
                let path = PathBuf::from(&root).join(relative);
                if path.is_file() { return Ok(path); }
            }
        }
    }
    Err("Git Bash not found; install Git for Windows or set OXV0_BASH_BIN".into())
}
