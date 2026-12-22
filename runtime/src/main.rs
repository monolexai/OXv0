use ox_runtime::{agent, ai, session, tui_bridge, Result};
use tokio::sync::mpsc;
mod auth_cli;
mod service;

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let first = args.next();
    let answer = match first.as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("read-conversation") => Some(session::markdown::conversation(args)),
        Some("export-markdown") => Some(session::markdown::export(args)),
        _ => None,
    };
    match answer {
        Some(Ok(text)) => {
            std::io::Write::write_all(&mut std::io::stdout(), text.as_bytes())?;
            return Ok(());
        }
        Some(Err(error)) => {
            eprintln!("{error}");
            std::process::exit(1);
        }
        None => {}
    }
    auth_cli::prepare_process()?;
    if std::env::args().nth(1).as_deref() == Some("service") {
        return service::run(std::env::args().skip(2).collect());
    }
    #[cfg(unix)]
    session::fresh::prepare_process()?;
    #[cfg(unix)]
    detach_root_rpc();
    let mut builder=if matches!(std::env::args().nth(1).as_deref(), Some("tool-worker" | "control")) || std::env::var_os("OX_CHILD_LIMITS").is_some() {
        tokio::runtime::Builder::new_current_thread()
    }else{tokio::runtime::Builder::new_multi_thread()};
    let runtime = builder.enable_all().build()?;
    let result = runtime.block_on(run());
    runtime.shutdown_timeout(std::time::Duration::from_secs(1));
    ai::speed::finish_writes();
    result
}

fn root_detach_requested() -> bool {
    std::env::var_os("OX_CHILD_LIMITS").is_none()
        && std::env::var_os("OX_ROOT_DETACH").is_some_and(|value| !value.is_empty())
}

#[cfg(unix)]
fn detach_root_rpc() {
    let mut args = std::env::args();
    let _exe = args.next();
    if args.next().as_deref() != Some("rpc") {
        return;
    }
    if !root_detach_requested() {
        return;
    }
    tui_bridge::listen::detach_from_terminal();
}

async fn run() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("control") => return ox_runtime::control::run(args.collect()).await,
        #[cfg(unix)]
        Some("send") => return tui_bridge::prompt_client::run(args.collect()).await,
        Some("tool-worker") => {
            if args.next().is_some(){return Err("tool-worker takes a bounded request on stdin".into());}
            return ox_runtime::tools::worker::serve().await;
        }
        Some("rpc") => {}
        Some("import-session") => {
            let source=args.next().ok_or("import-session requires a source JSONL path")?;
            if args.next().is_some(){return Err("import-session accepts one path".into());}
            let imported=session::selection::import(std::path::Path::new(&source),None)?;
            println!("{}",imported.path.display());
            return Ok(());
        }
        Some("models-refresh") => {
            let provider = args.next().unwrap_or_else(|| "openai-codex".into());
            if args.next().is_some() { return Err("models-refresh accepts one provider".into()); }
            let count = ai::model_refresh::refresh(&provider).await?;
            println!("Refreshed {count} {provider} models");
            return Ok(());
        }
        Some("models") => {
            let json = match (args.next().as_deref(), args.next()) {
                (None, None) => false,
                (Some("--json"), None) => true,
                _ => return Err("models accepts only optional --json".into()),
            };
            let cwd = std::env::current_dir()?;
            let config = ox_runtime::resources::Config::from_env(&cwd)?;
            if json {
                println!("{}", ai::model_registry::passive_snapshot_in(&config)?);
            } else {
                let registry = ai::model_registry::snapshot_in(&config);
                let (available, refused) = ox_ai::model_store::available::available(&registry.models);
                for diagnostic in registry.diagnostics.into_iter().chain(refused).chain(ox_ai::model_store::available::stale(&available)) {
                    eprintln!("{diagnostic}");
                }
                for model in available {
                    println!("{}/{}", model.provider, model.id);
                }
            }
            return Ok(());
        }
        Some("model-catalog") => {
            let action = args.next().ok_or("model-catalog requires check, validate, update or apply")?;
            let result = match action.as_str() {
                "check" if args.next().is_none() => ai::model_dataset::check()?,
                "validate" => {
                    let path = args.next().ok_or("model-catalog validate requires a catalog JSON path")?;
                    if args.next().is_some() { return Err("model-catalog validate accepts one path".into()); }
                    ai::model_dataset::validate_file(std::path::Path::new(&path))?
                }
                "update" if args.next().is_none() => ai::model_dataset::update()?,
                "apply" if args.next().is_none() => ai::model_dataset::apply()?,
                _ => return Err("model-catalog usage: check | validate CATALOG.json | update | apply".into()),
            };
            println!("{}", serde_json::to_string_pretty(&result)?);
            return Ok(());
        }
        Some("models-try") => {
            let (Some(provider), Some(model)) = (args.next(), args.next()) else { return Err("models-try takes a company and a model".into()) };
            let outcome = tokio::task::spawn_blocking(move || ox_ai::model_store::trial::attempt(&provider, &model)).await?;
            println!("{outcome}");
            return Ok(());
        }
        Some(command @ ("login" | "logout" | "providers" | "logged-in")) => {
            let arguments: Vec<String> = args.collect();
            let refresh = (command == "login" && arguments.len() < 3).then(|| match arguments.first().map(String::as_str) {
                Some(id) if id.starts_with("openai-codex") => "openai-codex",
                Some(id) => id,
                None => "xai",
            }.to_owned()).filter(|provider| ox_ai::model_store::cache::endpoint(provider).is_ok());
            if let Err(error) = auth_cli::run(command, arguments.into_iter()) {
                eprintln!("{error}");
                std::process::exit(ox_auth::exit_code(&error));
            }
            if let Some(provider) = refresh {
                if let Err(error) = ai::model_refresh::refresh(&provider).await {
                    eprintln!("Login succeeded; model refresh failed, retaining previous catalog: {error}");
                }
            }
            return Ok(());
        }
        Some("--notice") => {
            print!(
                "{}\n{}\n{}",
                include_str!("../../NOTICE"),
                include_str!("../../NOTICE.image-webp"),
                include_str!("../../LICENSE")
            );
            return Ok(());
        }
        Some("--version") => {
            println!("ox-runtime {}", env!("OPENCLIS_CARD_VERSION"));
            return Ok(());
        }
        None | Some("--help") => {
            println!("{}", include_str!("initiate/initiate.md"));
            return Ok(());
        }
        Some(command) => return Err(format!("unsupported runtime command: {command}").into()),
    }
    let cwd = std::env::current_dir()?;
    let sandbox=ox_runtime::tools::sandbox::Policy::from_env()?;
    agent::execution::validate_configuration()?;
    if sandbox!=ox_runtime::tools::sandbox::Policy::Off && !cfg!(target_os="macos") {return Err("required OX sandbox unavailable on this platform".into());}
    let child_limits = match std::env::var("OX_CHILD_LIMITS") {
        Ok(value) => {
            let limits: ox_protocol::canonical::agents::Limits = serde_json::from_str(&value)?;
            Some(limits)
        }
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => return Err("OX_CHILD_LIMITS must be UTF-8".into()),
    };
    let root_client = if child_limits.is_none() {
        #[cfg(unix)]
        let client=if session::fresh::descriptor().is_some(){session::fresh::configured_client()?}else{ai::client::configured_interactive()?};
        #[cfg(not(unix))]
        let client=ai::client::configured_interactive()?;
        Some(client)
    } else { None };
    #[cfg(unix)]
    let session = if session::fresh::descriptor().is_some() {
        match session::fresh::open().await? {Some(session)=>session,None=>return Ok(())}
    } else {session::startup::open(args, &cwd)?};
    #[cfg(not(unix))]
    let session = session::startup::open(args, &cwd)?;
    if session.header["agentParent"].is_string() && child_limits.is_none() {
        return Err("native child journal requires explicit inherited limits and scope".into());
    }
    let (mut state, client) = if let Some(limits) = child_limits {
        let scope = agent::agent_config::Scope::from_child_env()?.ok_or("native child scope missing")?;
        agent::child_bootstrap::bootstrap_child(session, &limits, scope, agent::agent_config::Executor::Subprocess)?
    } else {
        let mut client = root_client.expect("root client prepared before session open");
        ai::catalog::restore(&mut client, &session);
        let mut state = agent::state::AgentState::new(session);
        state.provider_model = client.model();
        if std::env::var_os("OX_TOOL_POLICY").is_some() {
            let policy=std::env::var("OX_TOOL_POLICY").map_err(|_|"OX_TOOL_POLICY must be UTF-8")?;
            state.tool_policy=serde_json::from_value(serde_json::json!(policy))?;
        }
        state.canonical_output = true;
        state.resources = Some(ox_runtime::resources::Config::from_env(&cwd)?);
        state.saved_defaults = ox_runtime::preferences::visible(&ox_runtime::preferences::load(state.resources.as_ref().unwrap()));
        agent::defaults::restore(&mut state)?;
        let settings=ox_runtime::preferences::load(state.resources.as_ref().expect("root resources"));
        let root_session=state.session.header["id"].as_str().unwrap_or("").to_owned();
        let scope = match agent::agent_config::Config::load(&settings) {
            Ok(config)=>agent::agent_config::Scope::root(root_session,config),
            Err(error)=>{
                eprintln!("Agent configuration unavailable; new delegation is disabled and the conversation remains available: {error}");
                state.subagents.configuration_unavailable(root_session,error)
            }
        };
        state.session.record_execution("agent_configuration",serde_json::to_value(&scope)?)?;
        state.subagents.scope=scope;
        (state, client)
    };
    #[cfg(unix)]
    session::fresh::bind_state(&mut state)?;
    let child = state.child_limits.is_some();
    let session_id = state.session.header["id"].as_str().unwrap_or_default().to_owned();
    #[cfg(not(unix))]
    let session_file = state.session.path.to_string_lossy().into_owned();
    let cwd = state.cwd.to_string_lossy().into_owned();
    let observation = state.observations();
    let (commands, input) = mpsc::channel(agent::r#loop::CAPACITY);
    let (output, events) = mpsc::channel(agent::r#loop::CAPACITY);
    let engine = tokio::spawn(agent::r#loop::run(
        state,
        client,
        input,
        output,
    ));
    let result = if !child {
        #[cfg(unix)]
        {
            if root_detach_requested() {
                tui_bridge::listen::run_root(commands, events, observation).await
            } else {
                tui_bridge::framing::serve(tokio::io::stdin(), tokio::io::stdout(), commands, events, session_id, cwd).await
            }
        }
        #[cfg(not(unix))]
        {
            if root_detach_requested() {
                tui_bridge::listen_tcp::run_root(commands, events, observation).await
            } else {
                tui_bridge::framing::serve_with_history(
                    tokio::io::stdin(), tokio::io::stdout(), commands, events, session_id, cwd,
                    ox_protocol::ui::History::JournalFile { path: session_file },
                ).await
            }
        }
    } else {
        tui_bridge::framing::serve(tokio::io::stdin(), tokio::io::stdout(), commands, events, session_id, cwd).await
    };
    engine.await?;
    result
}
