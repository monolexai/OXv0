#[cfg(unix)]
pub mod client;
pub mod manifest;
#[cfg(unix)]
pub mod measure;
pub mod process;
pub mod storage;
#[cfg(unix)]
pub mod supervisor;
pub mod update;

use crate::Result;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

pub fn capabilities() -> Value {
    json!({"controlVersion":1,"drain":true,"compatibility":manifest::Compatibility::current()})
}

pub async fn run(args: Vec<String>) -> Result<()> {
    let mut args = args.into_iter();
    let command = args.next().unwrap_or_else(||"help".into());
    let output = match command.as_str() {
        "identity" if args.len() == 0 => manifest::identity(),
        "manifest" if args.len() == 1 => {
            let runtime = std::fs::canonicalize(args.next().expect("one argument"))?;
            let identity = manifest::executable_identity(&runtime).await?;
            let source = identity["runtimeIdentity"]["build"]["id"].as_str().ok_or("source build identity missing")?;
            let (revision,hash) = source.split_once(':').ok_or("source build identity malformed")?;
            json!({"schema":"ox.runtime.manifest.v1","runtime":runtime,"sha256":storage::hash_file(&runtime)?,
                "sourceRevision":revision,"sourceSha256":hash,
                "dependencyLockSha256":identity["dependencyLockSha256"],
                "compatibility":identity["compatibility"],"requireSignature":false})
        }
        "stage" if args.len() == 1 => update::stage(&storage::root()?,Path::new(&args.next().expect("one argument"))).await?,
        "select" if args.len() == 1 => update::select(&storage::root()?,&args.next().expect("one argument"))?,
        "check" if args.len() == 2 => {
            args.next();
            let mut journal = storage::regular(Path::new(&args.next().expect("journal")),256 * 1024 * 1024)?;
            manifest::check_journal(&mut journal)?
        }
        #[cfg(unix)]
        "replace" | "rollback" if args.len() == 1 => {
            let request:update::ReplaceRequest = storage::read_json(Path::new(&args.next().expect("one argument")))?;
            update::replace(&storage::root()?,&request).await?
        }
        #[cfg(unix)]
        "start" if args.len() == 1 => {
            let store = storage::root()?;
            let selected:Value = storage::read_json(&store.join("selection.json"))?;
            let manifest = update::retained(&store,selected["version"].as_str().ok_or("selected version missing")?)?;
            let session = std::fs::canonicalize(args.next().expect("one argument"))?;
            update::start(&manifest,&session,&std::env::current_dir()?).await?
        }
        #[cfg(unix)]
        "inventory" if args.len() == 0 => supervisor::inventory_at(&supervisor::sockets()?).await?,
        #[cfg(unix)]
        "supervisor" if args.len() == 0 => supervisor::run(&storage::root()?,false).await?,
        #[cfg(unix)]
        "supervisor" if args.len() == 1 && args.next().as_deref() == Some("--once") => supervisor::run(&storage::root()?,true).await?,
        #[cfg(unix)]
        "supervisor-status" if args.len() == 0 => supervisor::status(&storage::root()?).await?,
        #[cfg(unix)]
        "measure" if args.len() >= 2 => {
            let samples = args.next().expect("samples").parse()?;
            measure::run(samples,args.map(PathBuf::from).collect()).await?
        }
        "help" | "--help" if args.len() == 0 => {
            println!("ox-runtime control identity\n  manifest ABS_RUNTIME\n  stage MANIFEST.json\n  select ARTIFACT_SHA256\n  start SESSION.jsonl\n  check MANIFEST.json SESSION.jsonl\n  replace REQUEST.json\n  rollback REQUEST.json\n  inventory\n  supervisor [--once]\n  supervisor-status\n  measure SAMPLES ABS_SOCKET...\n\nSelection affects control start only. Replacement requires an exact boot/session target, retained previous artifact and explicit drain policy. Supervisor owns metadata only. No raw input replay or automatic restart.");
            return Ok(());
        }
        _ => return Err("invalid control command or arguments; run control --help".into()),
    };
    println!("{}",serde_json::to_string_pretty(&output)?);
    Ok(())
}
