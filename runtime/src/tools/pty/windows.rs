use super::super::{process_group, sandbox, windows_shell};
use process_group::TerminationReceipt;
use std::collections::VecDeque;
use std::ffi::{c_void, OsStr};
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::ExitStatusExt;
use std::path::Path;
use std::process::ExitStatus;
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, Notify, OwnedSemaphorePermit};
use windows_sys::Win32::{
    Foundation::{
        ERROR_BROKEN_PIPE, ERROR_IO_INCOMPLETE, ERROR_IO_PENDING, ERROR_NO_DATA,
        ERROR_OPERATION_ABORTED, ERROR_PIPE_CONNECTED, GENERIC_READ, GENERIC_WRITE, HANDLE,
        INVALID_HANDLE_VALUE, WAIT_FAILED, WAIT_OBJECT_0,
    },
    Globalization::CompareStringOrdinal,
    Storage::FileSystem::{
        CreateFileW, ReadFile, WriteFile, FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED,
        OPEN_EXISTING, PIPE_ACCESS_INBOUND, PIPE_ACCESS_OUTBOUND,
    },
    System::{
        Console::{ClosePseudoConsole, CreatePseudoConsole, ResizePseudoConsole, COORD, HPCON},
        IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED},
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
            JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
            TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        },
        Pipes::{ConnectNamedPipe, CreateNamedPipeW, PIPE_REJECT_REMOTE_CLIENTS},
        Threading::{
            CreateEventW, CreateProcessW, DeleteProcThreadAttributeList, GetExitCodeProcess,
            InitializeProcThreadAttributeList, ResumeThread, SetEvent, TerminateProcess,
            UpdateProcThreadAttribute, WaitForMultipleObjects, WaitForSingleObject, CREATE_SUSPENDED, INFINITE,
            CREATE_UNICODE_ENVIRONMENT, EXTENDED_STARTUPINFO_PRESENT, LPPROC_THREAD_ATTRIBUTE_LIST,
            PROCESS_INFORMATION, PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, STARTF_USESTDHANDLES, STARTUPINFOEXW,
        },
    },
};

const IO_CHUNK: usize = 16 * 1024;
const OUTPUT_CAPACITY: usize = 64 * 1024;
const DRAIN_TIMEOUT: Duration = Duration::from_millis(100);
const CLEANUP_RETRY: Duration = Duration::from_millis(100);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "model-tool ConPTY is closed")
}

fn coord(rows: u16, cols: u16) -> io::Result<COORD> {
    if rows == 0 || cols == 0 || rows > i16::MAX as u16 || cols > i16::MAX as u16 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "ConPTY dimensions must be 1..32767"));
    }
    Ok(COORD { X: cols as i16, Y: rows as i16 })
}

fn hresult(result: i32, operation: &str) -> io::Result<()> {
    if result >= 0 { Ok(()) }
    else { Err(io::Error::other(format!("{operation} failed: HRESULT 0x{:08x}", result as u32))) }
}

fn handle(raw: HANDLE) -> io::Result<OwnedHandle> {
    if raw.is_null() || raw == INVALID_HANDLE_VALUE { return Err(io::Error::last_os_error()); }
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

#[derive(Default)]
struct State {
    output: VecDeque<u8>,
    output_error: Option<io::Error>,
    eof: bool,
    status: Option<ExitStatus>,
    receipt: TerminationReceipt,
    finished: bool,
}

struct Shared {
    state: Mutex<State>,
    console: Mutex<Option<HPCON>>,
    stopping: AtomicBool,
    resizing: AtomicBool,
    output_ready: Notify,
    process_ready: Notify,
    wake_event: OwnedHandle,
}

impl Shared {
    fn new() -> io::Result<Self> {
        let wake_event = handle(unsafe { CreateEventW(null(), 0, 0, null()) })?;
        Ok(Self {
            state: Mutex::new(State::default()), console: Mutex::new(None),
            stopping: AtomicBool::new(false), resizing: AtomicBool::new(false), output_ready: Notify::new(),
            process_ready: Notify::new(), wake_event,
        })
    }

    fn wake(&self) {
        unsafe { SetEvent(self.wake_event.as_raw_handle()); }
    }

    fn stop(&self) {
        if !self.stopping.swap(true, Ordering::AcqRel) { self.wake(); }
    }

    fn output_end(&self, error: Option<io::Error>) {
        let mut state = lock(&self.state);
        if state.output_error.is_none() { state.output_error = error; }
        state.eof = true;
        drop(state);
        self.output_ready.notify_one();
    }
}

struct WriteRequest {
    bytes: Vec<u8>,
    reply: oneshot::Sender<io::Result<usize>>,
    cancelled: Arc<AtomicBool>,
}

struct WriteCancellation { shared: Arc<Shared>, cancelled: Arc<AtomicBool> }
impl Drop for WriteCancellation {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.shared.wake();
    }
}

pub(super) struct Terminal {
    shared: Arc<Shared>,
    writes: mpsc::SyncSender<WriteRequest>,
}

impl Terminal {
    pub(super) async fn read(&self, bytes: &mut [u8]) -> io::Result<usize> {
        if bytes.is_empty() { return Ok(0); }
        loop {
            let ready = self.shared.output_ready.notified();
            {
                let mut state = lock(&self.shared.state);
                let count = bytes.len().min(state.output.len());
                if count != 0 {
                    for byte in &mut bytes[..count] { *byte = state.output.pop_front().unwrap(); }
                    drop(state);
                    self.shared.wake();
                    return Ok(count);
                }
                if let Some(error) = state.output_error.take() { return Err(error); }
                if state.eof { return Ok(0); }
            }
            ready.await;
        }
    }

    pub(super) async fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() { return Ok(0); }
        if self.shared.stopping.load(Ordering::Acquire) { return Err(closed()); }
        let (reply, completion) = oneshot::channel();
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancellation = WriteCancellation { shared: self.shared.clone(), cancelled: cancelled.clone() };
        let request = WriteRequest { bytes: bytes[..bytes.len().min(IO_CHUNK)].to_vec(), reply, cancelled };
        self.writes.send(request).map_err(|_| closed())?;
        self.shared.wake();
        completion.await.map_err(|_| closed())?
    }

    pub(super) fn resize(&self, rows: u16, cols: u16) -> io::Result<()> {
        let size = coord(rows, cols)?;
        if self.shared.stopping.load(Ordering::Acquire) { return Err(closed()); }
        if self.shared.resizing.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_err() {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "ConPTY resize is already pending"));
        }
        let shared = self.shared.clone();
        let (reply, completion) = mpsc::sync_channel(1);
        let worker = std::thread::Builder::new().name("ox-conpty-resize".into()).spawn(move || {
            let result = {
                let console = lock(&shared.console);
                if shared.stopping.load(Ordering::Acquire) { Err(closed()) }
                else {
                    console.as_ref().ok_or_else(closed).and_then(|console| {
                        hresult(unsafe { ResizePseudoConsole(*console, size) }, "ResizePseudoConsole")
                    })
                }
            };
            shared.resizing.store(false, Ordering::Release);
            shared.wake();
            let _ = reply.send(result);
        });
        if let Err(error) = worker {
            self.shared.resizing.store(false, Ordering::Release);
            return Err(error);
        }
        match completion.recv_timeout(process_group::REAP_TIMEOUT) {
            Ok(result) => result,
            Err(error) => {
                self.shared.stop();
                Err(io::Error::new(io::ErrorKind::TimedOut, format!("ConPTY resize did not settle; session closing: {error}")))
            }
        }
    }
}

impl Drop for Terminal {
    fn drop(&mut self) { self.shared.stop(); }
}

pub(super) struct Child { shared: Arc<Shared> }

impl Child {
    pub(super) async fn wait(&mut self) -> io::Result<ExitStatus> {
        loop {
            let ready = self.shared.process_ready.notified();
            {
                let state = lock(&self.shared.state);
                if state.finished {
                    return state.status.ok_or_else(|| io::Error::other("ConPTY owner finished without child status"));
                }
            }
            ready.await;
        }
    }

    pub(super) async fn terminate(self) -> TerminationReceipt {
        self.shared.stop();
        let deadline = tokio::time::Instant::now() + process_group::REAP_TIMEOUT;
        loop {
            let ready = self.shared.process_ready.notified();
            {
                let state = lock(&self.shared.state);
                if state.finished { return state.receipt.clone(); }
            }
            if tokio::time::timeout_at(deadline, ready).await.is_err() {
                let mut receipt = lock(&self.shared.state).receipt.clone();
                receipt.custody_uncertain = true;
                return receipt;
            }
        }
    }
}

impl Drop for Child {
    fn drop(&mut self) { self.shared.stop(); }
}

pub(super) fn spawn(
    command: String, cwd: &Path, session_id: &str, policy: sandbox::Policy, rows: u16, cols: u16,
) -> crate::Result<(Terminal, Child)> {
    if policy != sandbox::Policy::Off {
        return Err("required OX sandbox backend is unavailable on Windows".into());
    }
    let size = coord(rows, cols)?;
    let program = windows_shell::program()?;
    let application = wide(program.as_os_str())?;
    let mut command_line = Vec::new();
    for argument in [program.as_os_str(), OsStr::new("-c"), OsStr::new(&command)] {
        if !command_line.is_empty() { command_line.push(b' ' as u16); }
        quote_argument(argument, &mut command_line)?;
    }
    command_line.push(0);
    if command_line.len() > 32767 {
        return Err("ConPTY command exceeds the Windows command-line limit".into());
    }
    let directory = wide(cwd.as_os_str())?;
    let environment = environment(session_id)?;
    let slot = process_group::reserve_native_process_slot()?;
    let shared = Arc::new(Shared::new()?);
    let (writes, input) = mpsc::sync_channel(1);
    let (started, startup) = mpsc::sync_channel(1);
    let owner = shared.clone();
    std::thread::Builder::new().name("ox-conpty-owner".into()).spawn(move || {
        let mut native = Native::new(owner.clone(), slot);
        let result = native.initialize(size, &application, &mut command_line, &directory, &environment);
        if result.is_err() { owner.stop(); }
        if started.send(result).is_err() { owner.stop(); }
        native.run(input);
    })?;
    startup.recv().map_err(|_| io::Error::other("ConPTY owner ended during startup"))??;
    Ok((Terminal { shared: shared.clone(), writes }, Child { shared }))
}

fn wide(value: &OsStr) -> io::Result<Vec<u16>> {
    let mut encoded: Vec<u16> = value.encode_wide().collect();
    if encoded.contains(&0) { return Err(io::Error::new(io::ErrorKind::InvalidInput, "Windows argument contains NUL")); }
    encoded.push(0);
    Ok(encoded)
}

fn quote_argument(value: &OsStr, output: &mut Vec<u16>) -> io::Result<()> {
    let encoded = wide(value)?;
    output.push(b'"' as u16);
    let mut slashes = 0;
    for &unit in &encoded[..encoded.len() - 1] {
        if unit == b'\\' as u16 { slashes += 1; continue; }
        output.extend(std::iter::repeat_n(b'\\' as u16, slashes * if unit == b'"' as u16 { 2 } else { 1 }));
        slashes = 0;
        if unit == b'"' as u16 { output.push(b'\\' as u16); }
        output.push(unit);
    }
    output.extend(std::iter::repeat_n(b'\\' as u16, slashes * 2));
    output.push(b'"' as u16);
    Ok(())
}

fn environment(session_id: &str) -> io::Result<Vec<u16>> {
    let mut entries = Vec::new();
    for (name, value) in std::env::vars_os() {
        let name_text = name.to_string_lossy();
        if ["OX_SESSION_ID", "NIIA_SESSION_ID", "TERM"].iter().any(|key| name_text.eq_ignore_ascii_case(key)) { continue; }
        entries.push((wide(&name)?, wide(&value)?));
    }
    entries.push((wide(OsStr::new("OX_SESSION_ID"))?, wide(OsStr::new(session_id))?));
    entries.push((wide(OsStr::new("TERM"))?, wide(OsStr::new("xterm-256color"))?));
    entries.sort_by(|(left, _), (right, _)| {
        let order = unsafe { CompareStringOrdinal(left.as_ptr(), -1, right.as_ptr(), -1, 1) };
        order.cmp(&2)
    });
    let mut block = Vec::new();
    for (name, value) in entries {
        block.extend_from_slice(&name[..name.len() - 1]);
        block.push(b'=' as u16);
        block.extend(value);
    }
    block.push(0);
    Ok(block)
}

struct Attributes { memory: Vec<usize> }

impl Attributes {
    fn new(console: HPCON) -> io::Result<Self> {
        let mut bytes = 0;
        unsafe { InitializeProcThreadAttributeList(null_mut(), 1, 0, &mut bytes); }
        if bytes == 0 { return Err(io::Error::last_os_error()); }
        let mut memory = vec![0usize; bytes.div_ceil(std::mem::size_of::<usize>())];
        let raw = memory.as_mut_ptr().cast();
        if unsafe { InitializeProcThreadAttributeList(raw, 1, 0, &mut bytes) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let attributes = Self { memory };
        if unsafe { UpdateProcThreadAttribute(attributes.raw(), 0,
            PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE as usize, console as *const c_void,
            std::mem::size_of::<HPCON>(), null_mut(), null()) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(attributes)
    }

    fn raw(&self) -> LPPROC_THREAD_ATTRIBUTE_LIST { self.memory.as_ptr() as LPPROC_THREAD_ATTRIBUTE_LIST }
}

impl Drop for Attributes {
    fn drop(&mut self) {
        unsafe { DeleteProcThreadAttributeList(self.raw()); }
    }
}

struct Operation {
    pipe: Arc<OwnedHandle>,
    overlapped: Box<OVERLAPPED>,
    _event: OwnedHandle,
    bytes: Vec<u8>,
    pending: bool,
    cancelled: bool,
    immediate: Option<io::Result<usize>>,
}

impl Operation {
    fn new(pipe: Arc<OwnedHandle>, bytes: Vec<u8>) -> io::Result<Self> {
        let event = handle(unsafe { CreateEventW(null(), 1, 0, null()) })?;
        let mut overlapped = Box::new(OVERLAPPED::default());
        overlapped.hEvent = event.as_raw_handle();
        Ok(Self { pipe, overlapped, _event: event, bytes, pending: false, cancelled: false, immediate: None })
    }

    fn issue(&mut self, write: bool) {
        let result = unsafe {
            if write { WriteFile(self.pipe.as_raw_handle(), self.bytes.as_ptr(), self.bytes.len() as u32, null_mut(), &mut *self.overlapped) }
            else { ReadFile(self.pipe.as_raw_handle(), self.bytes.as_mut_ptr(), self.bytes.len() as u32, null_mut(), &mut *self.overlapped) }
        };
        if result != 0 { self.pending = true; }
        else {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_IO_PENDING as i32) { self.pending = true; }
            else { self.immediate = Some(Err(error)); }
        }
    }

    fn poll(&mut self) -> Option<io::Result<usize>> {
        if let Some(result) = self.immediate.take() { return Some(result); }
        let mut count = 0;
        let result = unsafe { GetOverlappedResult(self.pipe.as_raw_handle(), &*self.overlapped, &mut count, 0) };
        if result != 0 { self.pending = false; return Some(Ok(count as usize)); }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_IO_INCOMPLETE as i32) { return None; }
        self.pending = false;
        Some(Err(error))
    }

    fn cancel(&mut self) {
        if self.pending && !self.cancelled {
            unsafe { CancelIoEx(self.pipe.as_raw_handle(), &*self.overlapped); }
            self.cancelled = true;
        }
    }
}

impl Drop for Operation {
    fn drop(&mut self) {
        if self.pending {
            self.cancel();
            let mut count = 0;
            unsafe { GetOverlappedResult(self.pipe.as_raw_handle(), &*self.overlapped, &mut count, 1); }
        }
    }
}

fn pipe_pair(host_reads: bool) -> io::Result<(Arc<OwnedHandle>, OwnedHandle)> {
    let name = wide(OsStr::new(&format!(r"\\.\pipe\ox-model-conpty-{}", uuid::Uuid::new_v4())))?;
    let access = if host_reads { PIPE_ACCESS_INBOUND } else { PIPE_ACCESS_OUTBOUND };
    let host = Arc::new(handle(unsafe { CreateNamedPipeW(name.as_ptr(),
        access | FILE_FLAG_OVERLAPPED | FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_REJECT_REMOTE_CLIENTS,
        1, OUTPUT_CAPACITY as u32, OUTPUT_CAPACITY as u32, 0, null()) })?);
    let client = handle(unsafe { CreateFileW(name.as_ptr(), if host_reads { GENERIC_WRITE } else { GENERIC_READ },
        0, null(), OPEN_EXISTING, 0, null_mut()) })?;
    let mut connect = Operation::new(host.clone(), Vec::new())?;
    let result = unsafe { ConnectNamedPipe(host.as_raw_handle(), &mut *connect.overlapped) };
    if result == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_PIPE_CONNECTED as i32) {
            if error.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
                connect.pending = true;
                connect.cancel();
            }
            return Err(error);
        }
    }
    Ok((host, client))
}

struct Native {
    shared: Arc<Shared>,
    slot: Option<OwnedSemaphorePermit>,
    job: Option<OwnedHandle>,
    process: Option<OwnedHandle>,
    main_thread: Option<OwnedHandle>,
    assigned: bool,
    input: Option<Arc<OwnedHandle>>,
    output: Option<Arc<OwnedHandle>>,
    input_client: Option<OwnedHandle>,
    output_client: Option<OwnedHandle>,
}

impl Native {
    fn new(shared: Arc<Shared>, slot: OwnedSemaphorePermit) -> Self {
        Self { shared, slot: Some(slot), job: None, process: None, main_thread: None,
            assigned: false, input: None, output: None, input_client: None, output_client: None }
    }

    fn initialize(&mut self, size: COORD, application: &[u16], command_line: &mut [u16],
        directory: &[u16], environment: &[u16]) -> io::Result<()> {
        self.job = Some(handle(unsafe { CreateJobObjectW(null(), null()) })?);
        let job = self.job.as_ref().unwrap().as_raw_handle();
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if unsafe { SetInformationJobObject(job, JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(), std::mem::size_of_val(&limits) as u32) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let (input, input_client) = pipe_pair(false)?;
        self.input = Some(input);
        self.input_client = Some(input_client);
        let (output, output_client) = pipe_pair(true)?;
        self.output = Some(output);
        self.output_client = Some(output_client);
        let mut console = 0;
        hresult(unsafe { CreatePseudoConsole(size, self.input_client.as_ref().unwrap().as_raw_handle(),
            self.output_client.as_ref().unwrap().as_raw_handle(), 0, &mut console) }, "CreatePseudoConsole")?;
        *lock(&self.shared.console) = Some(console);
        let attributes = Attributes::new(console)?;
        let mut startup = STARTUPINFOEXW::default();
        startup.StartupInfo.cb = std::mem::size_of::<STARTUPINFOEXW>() as u32;
        startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        startup.lpAttributeList = attributes.raw();
        let mut process = PROCESS_INFORMATION::default();
        if unsafe { CreateProcessW(application.as_ptr(), command_line.as_mut_ptr(), null(), null(), 0,
            CREATE_SUSPENDED | CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT,
            environment.as_ptr().cast(), directory.as_ptr(), &startup.StartupInfo, &mut process) } == 0 {
            return Err(io::Error::last_os_error());
        }
        self.process = Some(handle(process.hProcess)?);
        self.main_thread = Some(handle(process.hThread)?);
        lock(&self.shared.state).receipt.pid = Some(process.dwProcessId);
        self.input_client.take();
        self.output_client.take();
        if unsafe { AssignProcessToJobObject(job, self.process.as_ref().unwrap().as_raw_handle()) } == 0 {
            return Err(io::Error::last_os_error());
        }
        self.assigned = true;
        match unsafe { ResumeThread(self.main_thread.as_ref().unwrap().as_raw_handle()) } {
            1 => { self.main_thread.take(); Ok(()) }
            u32::MAX => Err(io::Error::last_os_error()),
            _ => Err(io::Error::other("unexpected suspended ConPTY child thread count")),
        }
    }

    fn observe_process(&self) {
        let Some(process) = &self.process else { return; };
        let mut state = lock(&self.shared.state);
        if state.status.is_some() { return; }
        match unsafe { WaitForSingleObject(process.as_raw_handle(), 0) } {
            WAIT_OBJECT_0 => {
                let mut code = 0;
                if unsafe { GetExitCodeProcess(process.as_raw_handle(), &mut code) } != 0 {
                    state.status = Some(ExitStatus::from_raw(code));
                    state.receipt.reaped = true;
                    state.receipt.exit_code = state.status.and_then(|status| status.code());
                    state.receipt.reap_error = None;
                    drop(state);
                    self.shared.stop();
                } else { state.receipt.reap_error = Some(io::Error::last_os_error().to_string()); self.shared.stop(); }
            }
            WAIT_FAILED => { state.receipt.reap_error = Some(io::Error::last_os_error().to_string()); self.shared.stop(); }
            _ => {}
        }
    }

    fn terminate_processes(&self) -> bool {
        let mut state = lock(&self.shared.state);
        state.receipt.signal_requested = true;
        if let Some(job) = &self.job {
            if !state.receipt.group_signal_sent {
                if unsafe { TerminateJobObject(job.as_raw_handle(), 1) } != 0 {
                    state.receipt.group_signal_sent = true;
                    state.receipt.group_signal_error = None;
                } else { state.receipt.group_signal_error = Some(io::Error::last_os_error().to_string()); }
            }
        }
        state.receipt.signal_sent |= state.receipt.group_signal_sent;
        if !state.receipt.reaped && (!self.assigned || !state.receipt.group_signal_sent) {
            if let Some(process) = &self.process {
                if unsafe { TerminateProcess(process.as_raw_handle(), 1) } != 0 {
                    state.receipt.signal_sent = true;
                    state.receipt.signal_error = None;
                } else { state.receipt.signal_error = Some(io::Error::last_os_error().to_string()); }
            }
        }
        let group_empty = if let Some(job) = &self.job {
            let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
            if unsafe { QueryInformationJobObject(job.as_raw_handle(), JobObjectBasicAccountingInformation,
                (&mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                std::mem::size_of_val(&accounting) as u32, null_mut()) } != 0 {
                if state.receipt.group_signal_sent { state.receipt.group_signal_error = None; }
                accounting.ActiveProcesses == 0
            } else {
                state.receipt.group_signal_error = Some(io::Error::last_os_error().to_string());
                false
            }
        } else { true };
        group_empty && (self.process.is_none() || state.receipt.reaped)
    }

    fn wait_ready(&self, read: Option<&Operation>, write: Option<&Operation>, stopped_at: Option<Instant>) -> io::Result<()> {
        if read.is_some_and(|operation| operation.immediate.is_some())
            || write.is_some_and(|operation| operation.immediate.is_some()) { return Ok(()); }
        let mut handles = [null_mut(); 4];
        handles[0] = self.shared.wake_event.as_raw_handle();
        let mut count = 1;
        for operation in [read, write].into_iter().flatten() {
            if operation.pending {
                handles[count] = operation.overlapped.hEvent;
                count += 1;
            }
        }
        if stopped_at.is_none() {
            if let Some(process) = &self.process {
                if !lock(&self.shared.state).receipt.reaped {
                    handles[count] = process.as_raw_handle();
                    count += 1;
                }
            }
        }
        let timeout = match stopped_at {
            None => INFINITE,
            Some(start) => {
                let drain = DRAIN_TIMEOUT.saturating_sub(start.elapsed());
                let bound = if drain.is_zero() { CLEANUP_RETRY } else { drain.min(CLEANUP_RETRY) };
                bound.as_millis().saturating_add(u128::from(bound.subsec_nanos() % 1_000_000 != 0)).min(u32::MAX as u128 - 1) as u32
            }
        };
        if unsafe { WaitForMultipleObjects(count as u32, handles.as_ptr(), 0, timeout) } == WAIT_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn run(mut self, writes: mpsc::Receiver<WriteRequest>) {
        self.input_client.take();
        self.output_client.take();
        let mut read: Option<Operation> = None;
        let mut write: Option<(Operation, oneshot::Sender<io::Result<usize>>, Arc<AtomicBool>)> = None;
        let mut stopped_at: Option<Instant> = None;
        let mut console_to_close = None;
        let mut console_taken = false;
        let mut closing: Option<mpsc::Receiver<()>> = None;
        let mut close_fallback = false;
        let mut console_closed = false;
        let mut output_done = self.output.is_none();
        loop {
            self.observe_process();
            let stopping = self.shared.stopping.load(Ordering::Acquire);
            if stopping {
                stopped_at.get_or_insert_with(Instant::now);
                if !console_taken {
                    match self.shared.console.try_lock() {
                        Ok(mut console) => { console_to_close = console.take(); console_taken = true; }
                        Err(TryLockError::Poisoned(error)) => { console_to_close = error.into_inner().take(); console_taken = true; }
                        Err(TryLockError::WouldBlock) => {}
                    }
                }
                while let Ok(request) = writes.try_recv() { let _ = request.reply.send(Err(closed())); }
                if let Some((operation, _, _)) = &mut write { operation.cancel(); }
            }
            if let Some((operation, reply, cancelled)) = &mut write {
                if reply.is_closed() || cancelled.load(Ordering::Acquire) { operation.cancel(); }
                if let Some(result) = operation.poll() {
                    let (_, reply, _) = write.take().unwrap();
                    let _ = reply.send(result);
                }
            }
            if !stopping && write.is_none() {
                if let Ok(request) = writes.try_recv() {
                    if !request.reply.is_closed() && !request.cancelled.load(Ordering::Acquire) {
                        match self.input.as_ref().ok_or_else(closed).and_then(|input| Operation::new(input.clone(), request.bytes)) {
                            Ok(mut operation) => { operation.issue(true); write = Some((operation, request.reply, request.cancelled)); }
                            Err(error) => { let _ = request.reply.send(Err(error)); }
                        }
                    }
                }
            }
            let drain_expired = stopped_at.is_some_and(|start| start.elapsed() >= DRAIN_TIMEOUT);
            if drain_expired && !output_done {
                let mut state = lock(&self.shared.state);
                if state.output_error.is_none() {
                    state.output_error = Some(io::Error::new(io::ErrorKind::TimedOut,
                        "ConPTY final output did not drain within 100 ms; remaining output was closed"));
                }
                drop(state);
                if let Some(operation) = &mut read { operation.cancel(); }
                else { output_done = true; }
            }
            if let Some(operation) = &mut read {
                if let Some(result) = operation.poll() {
                    let operation = read.take().unwrap();
                    match result {
                        Ok(0) => { output_done = true; self.shared.stop(); }
                        Ok(count) => {
                            lock(&self.shared.state).output.extend(&operation.bytes[..count]);
                            self.shared.output_ready.notify_one();
                        }
                        Err(error) => {
                            let code = error.raw_os_error();
                            let expected = code == Some(ERROR_BROKEN_PIPE as i32) || code == Some(ERROR_NO_DATA as i32)
                                || (stopping && code == Some(ERROR_OPERATION_ABORTED as i32));
                            self.shared.output_end(if expected { None } else { Some(error) });
                            output_done = true;
                            self.shared.stop();
                        }
                    }
                }
            }
            if !output_done && read.is_none() && !drain_expired {
                let available = OUTPUT_CAPACITY - lock(&self.shared.state).output.len();
                if available != 0 {
                    match self.output.as_ref().ok_or_else(closed).and_then(|output| Operation::new(output.clone(), vec![0; IO_CHUNK.min(available)])) {
                        Ok(mut operation) => { operation.issue(false); read = Some(operation); }
                        Err(error) => { self.shared.output_end(Some(error)); output_done = true; self.shared.stop(); }
                    }
                }
            }
            let processes_done = stopping && self.terminate_processes();
            if processes_done && console_taken && closing.is_none() && !console_closed && !close_fallback {
                if let Some(console) = console_to_close {
                    let (closed, completion) = mpsc::sync_channel(1);
                    let wake = self.shared.clone();
                    match std::thread::Builder::new().name("ox-conpty-close".into()).spawn(move || {
                        unsafe { ClosePseudoConsole(console); }
                        let _ = closed.send(());
                        wake.wake();
                    }) {
                        Ok(_) => { console_to_close = None; closing = Some(completion); }
                        Err(_) => { close_fallback = true; }
                    }
                } else { console_closed = true; }
            }
            if let Some(completion) = &closing {
                match completion.try_recv() {
                    Ok(()) => { console_closed = true; closing = None; }
                    Err(mpsc::TryRecvError::Empty) => {}
                    Err(mpsc::TryRecvError::Disconnected) => {
                        lock(&self.shared.state).receipt.reap_error = Some("ConPTY close owner ended without acknowledgement".into());
                    }
                }
            }
            if stopping && output_done && read.is_none() && write.is_none() {
                self.input.take();
                self.output.take();
                if close_fallback {
                    if let Some(console) = console_to_close.take() { unsafe { ClosePseudoConsole(console); } }
                    console_closed = true;
                }
            }
            if processes_done && console_closed && output_done && read.is_none() && write.is_none() {
                self.main_thread.take();
                self.process.take();
                self.job.take();
                self.slot.take();
                let mut state = lock(&self.shared.state);
                state.eof = true;
                state.finished = true;
                state.receipt.custody_uncertain = false;
                drop(state);
                self.shared.output_ready.notify_one();
                self.shared.process_ready.notify_one();
                return;
            }
            if let Err(error) = self.wait_ready(read.as_ref(), write.as_ref().map(|(operation, _, _)| operation), stopped_at) {
                lock(&self.shared.state).receipt.reap_error = Some(format!("ConPTY readiness wait failed: {error}"));
                self.shared.stop();
                std::thread::sleep(CLEANUP_RETRY);
            }
        }
    }
}

