use crate::Result;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Sample {
    pub pid: u32,
    pub start_id: String,
    pub running: bool,
    pub rss_bytes: Option<u64>,
}

#[cfg(target_os = "macos")]
pub fn sample(pid: u32) -> Result<Option<Sample>> {
    if pid == 0 || pid > i32::MAX as u32 { return Err("invalid PID".into()); }
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info) as i32;
    let count = unsafe { libc::proc_pidinfo(pid as i32, libc::PROC_PIDTBSDINFO, 0,
        &mut info as *mut _ as *mut libc::c_void, size) };
    if count != size {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) { return Ok(None); }
        return Err(format!("process start identity unavailable: {error}").into());
    }
    let mut task: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let task_size = std::mem::size_of_val(&task) as i32;
    let count = unsafe { libc::proc_pidinfo(pid as i32, libc::PROC_PIDTASKINFO, 0,
        &mut task as *mut _ as *mut libc::c_void, task_size) };
    Ok(Some(Sample { pid, start_id:format!("{}:{}",info.pbi_start_tvsec,info.pbi_start_tvusec),
        running:info.pbi_status != 5,
        rss_bytes:(count == task_size).then_some(task.pti_resident_size) }))
}

#[cfg(target_os = "linux")]
pub fn sample(pid: u32) -> Result<Option<Sample>> {
    if pid == 0 || pid > i32::MAX as u32 { return Err("invalid PID".into()); }
    let path = std::path::PathBuf::from(format!("/proc/{pid}/stat"));
    let text = match std::fs::read_to_string(path) {
        Ok(text) if text.len() <= 16384 => text,
        Ok(_) => return Err("process stat exceeds bound".into()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let (_, fields) = text.rsplit_once(") ").ok_or("malformed process stat")?;
    let fields: Vec<_> = fields.split_whitespace().collect();
    let start = fields.get(19).ok_or("missing process start identity")?;
    let pages: u64 = fields.get(21).ok_or("missing process RSS")?.parse()?;
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Ok(Some(Sample { pid, start_id:(*start).into(), running:fields.first() != Some(&"Z"),
        rss_bytes:(page_size > 0).then(|| pages.saturating_mul(page_size as u64)) }))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn sample(_pid: u32) -> Result<Option<Sample>> {
    Err("native control process observation is supported on macOS and Linux".into())
}

pub fn exited(original: &Sample) -> Result<bool> {
    Ok(match sample(original.pid)? {
        None => true,
        Some(now) => now.start_id != original.start_id || !now.running,
    })
}
