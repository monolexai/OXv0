use serde_json::Value;
use std::path::{Path, PathBuf};

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub agent_dir: PathBuf,
    pub session_id: String,
    pub session_generation: u64,
}

type Completed = std::sync::Arc<tokio::sync::Mutex<Option<(String, std::time::Instant, Value)>>>;

fn slot(agent_dir: &Path) -> Completed {
    static ACTIVE: std::sync::Mutex<std::collections::BTreeMap<PathBuf, Completed>> =
        std::sync::Mutex::new(std::collections::BTreeMap::new());
    ACTIVE.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(agent_dir.to_owned()).or_default().clone()
}

pub async fn automatic(agent_dir: PathBuf) -> Value {
    let directory = agent_dir.clone();
    let asked = tokio::task::spawn_blocking(move || -> Result<(String, Vec<String>), String> {
        let providers = ox_ai::model_store::refresh::signed_in();
        let mut owners = Vec::new();
        for provider in &providers {
            let observation = ox_auth::probe_auth_observation(provider);
            let failed = observation.is_err();
            owners.push((provider, failed, observation.ok().flatten()
                .map(|owner| (owner.owner_scope, owner.account_ref, owner.revision))));
        }
        Ok((serde_json::to_string(&(directory, owners)).map_err(|error| error.to_string())?, providers))
    }).await;
    let (key, providers) = match asked {
        Ok(Ok(asked)) => asked,
        _ => return serde_json::json!({"status":"failed","providers":[],"error":"Model discovery identity could not be read"}),
    };
    let slot = slot(&agent_dir);
    let mut active = slot.lock().await;
    if let Some((previous, completed, report)) = active.as_ref() {
        if previous == &key && completed.elapsed() < std::time::Duration::from_secs(2) {
            return report.clone();
        }
    }
    let mut asking = tokio::task::JoinSet::new();
    for provider in providers {
        let agent_dir = agent_dir.clone();
        asking.spawn(async move { refresh_bounded(&provider, &agent_dir).await });
    }
    let outcomes = asking.join_all().await;
    let failed = outcomes.iter().any(|result| result["status"] == "failed");
    let report = serde_json::json!({"status":if failed {"failed"} else {"ready"},"providers":outcomes});
    *active = Some((key, std::time::Instant::now(), report.clone()));
    report
}

async fn refresh_bounded(provider: &str, agent_dir: &Path) -> Value {
    tokio::time::timeout(std::time::Duration::from_secs(15), refresh_if_due(provider, agent_dir)).await
        .unwrap_or_else(|_| serde_json::json!({"provider":provider,"status":"failed","error":"Model discovery timed out"}))
}

async fn refresh_if_due(provider: &str, agent_dir: &Path) -> Value {
    let (asked, directory) = (provider.to_owned(), agent_dir.to_owned());
    let due = tokio::task::spawn_blocking(move || ox_ai::model_store::refresh::due(&asked, &directory, 60_000)).await;
    let result = match due {
        Ok(Ok(false)) => return serde_json::json!({"provider":provider,"status":"cached"}),
        Ok(Ok(true)) => fetch_in(provider, agent_dir).await,
        Ok(Err(error)) => Err(error),
        Err(_) => Err("Model discovery worker failed".into()),
    };
    match result {
        Ok(count) => serde_json::json!({"provider":provider,"status":"refreshed","models":count}),
        Err(error) => serde_json::json!({"provider":provider,"status":"failed","error":error}),
    }
}

async fn fetch_in(provider: &str, agent_dir: &Path) -> Result<usize, String> {
    let (provider, agent_dir) = (provider.to_owned(), agent_dir.to_owned());
    tokio::task::spawn_blocking(move || ox_ai::model_store::refresh::fetch(&provider, &agent_dir)).await
        .map_err(|_| "model catalog authentication worker failed")?
}

pub async fn refresh(provider: &str) -> Result<usize, String> {
    let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
    fetch_in(provider, &crate::resources::Config::from_env(&cwd)?.agent_dir).await
}

