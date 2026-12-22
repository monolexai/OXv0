use super::{client, process};
use crate::Result;
use serde_json::{json, Value};
use std::{path::PathBuf, time::{Duration, Instant}};

fn quantile(values: &[u64], percentile: usize) -> Option<u64> {
    if values.is_empty() { return None; }
    Some(values[((values.len() - 1) * percentile).div_ceil(100)])
}

pub async fn run(samples: usize, sockets: Vec<PathBuf>) -> Result<Value> {
    if samples == 0 || sockets.is_empty() {
        return Err("measure requires samples and exact sockets".into());
    }
    let mut roots = Vec::new();
    let mut sum_rss = 0u64;
    let mut all_rss = true;
    for socket in sockets {
        let initial = client::probe(&socket).await?;
        let artifact_sha256 = super::storage::hash_file(&initial.executable)?;
        let mut timings = Vec::with_capacity(samples);
        let mut errors = Vec::new();
        let total = Instant::now();
        for _ in 0..samples {
            if total.elapsed() > Duration::from_secs(30) {
                errors.push("per-root measurement deadline".to_owned());
                break;
            }
            let began = Instant::now();
            match client::probe(&socket).await {
                Ok(root) if root.target == initial.target && root.process.start_id == initial.process.start_id => {
                    timings.push(began.elapsed().as_micros().min(u64::MAX as u128) as u64);
                }
                Ok(_) => { errors.push("root identity changed".into()); break; }
                Err(error) => errors.push(error.to_string()),
            }
        }
        timings.sort_unstable();
        let after = process::sample(initial.process.pid)?.filter(|value|value.start_id == initial.process.start_id);
        match after.as_ref().and_then(|value|value.rss_bytes) {
            Some(rss) => sum_rss = sum_rss.saturating_add(rss),
            None => all_rss = false,
        }
        roots.push(json!({"root":initial,"artifactSha256":artifact_sha256,"processAfter":after,
            "requestedSamples":samples,"successfulSamples":timings.len(),"errorCount":errors.len(),
            "errors":errors,"probeMicroseconds":{"p50":quantile(&timings,50),
                "p95":quantile(&timings,95),"p99":quantile(&timings,99)}}));
    }
    Ok(json!({"schema":"ox.runtime.measurement.v1","atMs":chrono::Utc::now().timestamp_millis(),
        "os":std::env::consts::OS,"architecture":std::env::consts::ARCH,
        "observer":process::sample(std::process::id())?,"roots":roots,
        "rssSumBytes":if all_rss {Some(sum_rss)} else {None},
        "rssAccounting":"sum of resident sets; shared pages may be counted more than once",
        "metric":"exact root connect, hello validation, OS identity read, probe write",
        "providerRequests":0,"rawCommandsReplayed":0,
        "scope":"root metadata latency and RSS; not token latency or shared execution daemon throughput"}))
}
