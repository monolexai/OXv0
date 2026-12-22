use std::io;
use std::process::ExitStatus;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;
use tokio::process::{Child, Command};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) const REAP_TIMEOUT: Duration = Duration::from_millis(250);
const REAP_POLL: Duration = Duration::from_millis(10);
const TOOL_PROCESS_LIMIT: usize = Semaphore::MAX_PERMITS;

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct TerminationReceipt {
    pub pid: Option<u32>,
    pub signal_requested: bool,
    pub signal_sent: bool,
    pub group_signal_sent: bool,
    pub reaped: bool,
    pub custody_uncertain: bool,
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_signal_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signal_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reap_error: Option<String>,
}

impl std::fmt::Display for TerminationReceipt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "termination={}", serde_json::to_string(self).map_err(|_| std::fmt::Error)?)
    }
}

struct ChildCustody {
    child: Child,
    group: Option<ProcessGroup>,
    _slot: OwnedSemaphorePermit,
    receipt: TerminationReceipt,
    signal_allowed: bool,
    #[cfg(target_os = "macos")]
    group_proof_pending: bool,
}

impl ChildCustody {
    fn request_termination(&mut self) {
        if self.receipt.signal_requested {
            return;
        }
        self.receipt.signal_requested = true;
        if let Some(group) = &mut self.group {
            if !self.signal_allowed {
                #[cfg(unix)]
                { group.id = None; }
            } else {
                match group.request_termination() {
                    Ok(sent) => self.receipt.group_signal_sent = sent,
                    Err(error) => {
                        #[cfg(target_os = "macos")]
                        { self.group_proof_pending = error.raw_os_error() == Some(libc::EPERM); }
                        self.receipt.group_signal_error = Some(error.to_string());
                    }
                }
            }
        }
        self.receipt.signal_sent = self.receipt.group_signal_sent;
        if self.signal_allowed && self.child.id().is_some() {
            match self.child.start_kill() {
                Ok(()) => self.receipt.signal_sent = true,
                Err(error) => {
                    self.receipt.signal_error = Some(error.to_string());
                }
            }
        }
        self.child.stdin.take();
        self.child.stdout.take();
        self.child.stderr.take();
    }

    fn try_reap(&mut self) -> io::Result<Option<ExitStatus>> {
        #[cfg(target_os = "macos")]
        if self.group_proof_pending {
            let pid = self.child.id().ok_or_else(|| io::Error::other("group proof lost its unreaped leader"))?;
            match macos_group_is_only_exited_leader(pid as libc::pid_t) {
                Ok(true) => {
                    self.group_proof_pending = false;
                    self.receipt.group_signal_error = None;
                }
                Ok(false) => return Ok(None),
                Err(error) => {
                    self.receipt.reap_error = Some(error.to_string());
                    return Err(error);
                }
            }
        }
        match self.child.try_wait() {
            Ok(Some(status)) => {
                self.receipt.reaped = true;
                self.receipt.custody_uncertain = self.receipt.group_signal_error.is_some();
                self.receipt.exit_code = status.code();
                Ok(Some(status))
            }
            Err(error) => {
                self.receipt.reap_error = Some(error.to_string());
                Err(error)
            }
            Ok(None) => Ok(None),
        }
    }

    #[cfg(unix)]
    fn exited_without_reaping(&mut self) -> io::Result<bool> {
        let pid = self.child.id().ok_or_else(|| io::Error::other("tool child was already reaped outside its owner"))?;
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let result = unsafe {
            libc::waitid(libc::P_PID, pid as libc::id_t, &mut info, libc::WEXITED | libc::WNOHANG | libc::WNOWAIT)
        };
        if result == 0 {
            return Ok(unsafe { info.si_pid() } == pid as libc::pid_t);
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            return Ok(false);
        }
        self.signal_allowed = false;
        if let Some(group) = &mut self.group { group.id = None; }
        self.receipt.group_signal_error = Some(format!("child identity could not be verified: {error}"));
        self.receipt.reap_error = Some(error.to_string());
        self.receipt.custody_uncertain = true;
        Err(error)
    }
}

struct CleanupOwner {
    slots: Arc<Semaphore>,
    pending: Mutex<Vec<ChildCustody>>,
    wake: Condvar,
}

impl CleanupOwner {
    fn new(capacity: usize) -> Self {
        Self { slots: Arc::new(Semaphore::new(capacity)), pending: Mutex::new(Vec::new()), wake: Condvar::new() }
    }

    fn retain(&self, child: ChildCustody) {
        self.pending.lock().unwrap_or_else(|error| error.into_inner()).push(child);
        self.wake.notify_one();
    }

    fn reap_pending(pending: &mut Vec<ChildCustody>) {
        pending.retain_mut(|child| !matches!(child.try_reap(), Ok(Some(_))));
    }

    fn run(&self) {
        let mut pending = self.pending.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            Self::reap_pending(&mut pending);
            pending = if pending.is_empty() {
                self.wake.wait(pending).unwrap_or_else(|error| error.into_inner())
            } else {
                self.wake.wait_timeout(pending, REAP_POLL).unwrap_or_else(|error| error.into_inner()).0
            };
        }
    }
}

static CLEANUP: OnceLock<Arc<CleanupOwner>> = OnceLock::new();
static CLEANUP_START: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn cleanup_owner() -> io::Result<Arc<CleanupOwner>> {
    if let Some(owner) = CLEANUP.get() { return Ok(owner.clone()); }
    let _start = CLEANUP_START.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(owner) = CLEANUP.get() { return Ok(owner.clone()); }
    let owner = Arc::new(CleanupOwner::new(TOOL_PROCESS_LIMIT));
    let reaper = owner.clone();
    std::thread::Builder::new().name("ox-tool-reaper".into()).spawn(move || reaper.run())?;
    Ok(CLEANUP.get_or_init(|| owner).clone())
}

#[cfg(windows)]
pub(crate) fn reserve_native_process_slot() -> io::Result<OwnedSemaphorePermit> {
    cleanup_owner()?.slots.clone().try_acquire_owned().map_err(|_| {
        io::Error::new(io::ErrorKind::WouldBlock, "native tool process capacity is full; prior child custody may still be pending")
    })
}

pub(crate) fn custody_pending() -> usize {
    match CLEANUP.get() {
        Some(owner) => TOOL_PROCESS_LIMIT - owner.slots.available_permits(),
        _ => 0,
    }
}

pub(crate) async fn wait_for_custody(limit: Duration) -> usize {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let pending = custody_pending();
        if pending == 0 || tokio::time::Instant::now() >= deadline {
            return pending;
        }
        tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + REAP_POLL)).await;
    }
}

pub(crate) struct ToolProcess {
    state: Option<ChildCustody>,
    cleanup: Arc<CleanupOwner>,
}

impl ToolProcess {
    pub fn spawn(command: &mut Command) -> io::Result<Self> {
        Self::spawn_with_owner(command, cleanup_owner()?)
    }

    #[cfg(unix)]
    pub(crate) fn spawn_session(command: &mut Command) -> io::Result<Self> {
        Self::spawn_configured(command, cleanup_owner()?, false)
    }

    fn spawn_with_owner(command: &mut Command, cleanup: Arc<CleanupOwner>) -> io::Result<Self> {
        Self::spawn_configured(command, cleanup, true)
    }

    fn spawn_configured(command: &mut Command, cleanup: Arc<CleanupOwner>, configure_group: bool) -> io::Result<Self> {
        let slot = cleanup.slots.clone().try_acquire_owned().map_err(|_| {
            io::Error::new(io::ErrorKind::WouldBlock, "native tool process capacity is full; prior child custody may still be pending")
        })?;
        if configure_group { ProcessGroup::configure(command); }
        let child = command.kill_on_drop(true).spawn()?;
        let receipt = TerminationReceipt { pid: child.id(), ..TerminationReceipt::default() };
        let mut process = Self { state: Some(ChildCustody {
            child, group: None, _slot: slot, receipt, signal_allowed: true,
            #[cfg(target_os = "macos")]
            group_proof_pending: false,
        }), cleanup };
        let group = ProcessGroup::new(process.child_mut())?;
        process.state.as_mut().unwrap().group = Some(group);
        Ok(process)
    }

    fn child_mut(&mut self) -> &mut Child {
        &mut self.state.as_mut().expect("owned tool child").child
    }

    pub fn take_stdin(&mut self) -> Option<tokio::process::ChildStdin> { self.child_mut().stdin.take() }
    pub fn take_stdout(&mut self) -> Option<tokio::process::ChildStdout> { self.child_mut().stdout.take() }
    pub fn take_stderr(&mut self) -> Option<tokio::process::ChildStderr> { self.child_mut().stderr.take() }

    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        #[cfg(unix)]
        while !self.state.as_mut().unwrap().exited_without_reaping()? {
            tokio::time::sleep(REAP_POLL).await;
        }
        #[cfg(not(unix))]
        self.child_mut().wait().await?;
        self.state.as_mut().unwrap().request_termination();
        loop {
            let state = self.state.as_mut().unwrap();
            if let Some(status) = state.try_reap()? {
                if state.receipt.custody_uncertain {
                    return Err(io::Error::other(format!("tool process cleanup unresolved; {}", state.receipt)));
                }
                return Ok(status);
            }
            tokio::time::sleep(REAP_POLL).await;
        }
    }

    pub async fn terminate(self) -> TerminationReceipt {
        self.terminate_with_timeout(REAP_TIMEOUT).await
    }

    async fn terminate_with_timeout(mut self, limit: Duration) -> TerminationReceipt {
        self.state.as_mut().unwrap().request_termination();
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            let state = self.state.as_mut().unwrap();
            match state.try_reap() {
                Ok(Some(_)) if !state.receipt.custody_uncertain => return self.state.take().unwrap().receipt,
                Ok(Some(_)) => break,
                Err(_) => break,
                Ok(None) if tokio::time::Instant::now() >= deadline => break,
                Ok(None) => {}
            }
            tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + REAP_POLL)).await;
        }
        let state = self.state.as_mut().unwrap();
        state.receipt.custody_uncertain = true;
        let receipt = state.receipt.clone();
        drop(self);
        receipt
    }
}

impl Drop for ToolProcess {
    fn drop(&mut self) {
        if let Some(mut state) = self.state.take() {
            state.request_termination();
            if !matches!(state.try_reap(), Ok(Some(_))) {
                state.receipt.custody_uncertain = true;
                self.cleanup.retain(state);
            }
        }
    }
}

pub struct ProcessGroup {
    #[cfg(unix)]
    id: Option<libc::pid_t>,
    #[cfg(windows)]
    job: Option<std::os::windows::io::OwnedHandle>,
}

impl ProcessGroup {
    pub fn configure(command: &mut tokio::process::Command) {
        #[cfg(unix)]
        command.process_group(0);
        #[cfg(windows)]
        command.creation_flags(windows_sys::Win32::System::Threading::CREATE_SUSPENDED | windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
        #[cfg(not(any(unix, windows)))]
        let _ = command;
    }

    pub fn new(child: &tokio::process::Child) -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            let pid = child.id().ok_or_else(|| std::io::Error::other("missing child PID"))?;
            Ok(Self {
                id: Some(pid.try_into().expect("spawned pid fits pid_t")),
            })
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
            use windows_sys::Win32::System::JobObjects::*;
            let raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
            if raw.is_null() { return Err(std::io::Error::last_os_error()); }
            let job = unsafe { OwnedHandle::from_raw_handle(raw) };
            let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let configured = unsafe { SetInformationJobObject(job.as_raw_handle(), JobObjectExtendedLimitInformation,
                &limits as *const _ as *const _, std::mem::size_of_val(&limits) as u32) };
            if configured == 0 { return Err(std::io::Error::last_os_error()); }
            let process = child.raw_handle().ok_or_else(|| std::io::Error::other("missing child handle"))?;
            if unsafe { AssignProcessToJobObject(job.as_raw_handle(), process) } == 0 {
                return Err(std::io::Error::last_os_error());
            }
            super::windows_shell::resume(child)?;
            Ok(Self { job:Some(job) })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = child;
            Ok(Self {})
        }
    }

    pub fn terminate(&mut self) {
        let _ = self.request_termination();
    }

    fn request_termination(&mut self) -> io::Result<bool> {
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            if let Some(job) = &self.job {
                if unsafe { windows_sys::Win32::System::JobObjects::TerminateJobObject(job.as_raw_handle(), 1) } == 0 {
                    return Err(io::Error::last_os_error());
                }
                return Ok(true);
            }
        }
        #[cfg(unix)]
        if let Some(id) = self.id.take() {
            if unsafe { libc::kill(-id, libc::SIGKILL) } == 0 {
                return Ok(true);
            }
            let error = io::Error::last_os_error();
            #[cfg(target_os = "macos")]
            if error.raw_os_error() == Some(libc::EPERM) && macos_group_is_only_exited_leader(id)? {
                return Ok(false);
            }
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(error);
            }
        }
        Ok(false)
    }
}

#[cfg(target_os = "macos")]
fn macos_group_is_only_exited_leader(id: libc::pid_t) -> io::Result<bool> {
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    if unsafe { libc::waitid(libc::P_PID, id as libc::id_t, &mut info, libc::WEXITED | libc::WNOHANG | libc::WNOWAIT) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { info.si_pid() } != id { return Ok(false); }
    const PROC_PGRP_ONLY: u32 = 2;
    let mut pids = [0 as libc::pid_t; 2];
    let capacity = std::mem::size_of_val(&pids);
    let bytes = unsafe { libc::proc_listpids(PROC_PGRP_ONLY, id as u32, pids.as_mut_ptr().cast(), capacity as i32) };
    if bytes <= 0 { return Err(io::Error::last_os_error()); }
    Ok(bytes as usize == std::mem::size_of::<libc::pid_t>() && pids[0] == id)
}

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.terminate();
    }
}

