use ox_auth::{Error, login, login_kind, logout, logout_provider};

pub fn prepare_process() -> ox_runtime::Result<()> {
    let verb = std::env::args().nth(1).unwrap_or_default();
    if !matches!(verb.as_str(), "login" | "logout" | "logged-in" | "providers" | "service") {
        return Ok(());
    }
    if std::env::var("OX_AUTH_INVOCATION").ok().as_deref() != Some("selected") {
        return Ok(());
    }

    let context = std::env::var("OX_AUTH_TARGET_CONTEXT").ok()
        .and_then(|encoded| serde_json::from_str::<serde_json::Value>(&encoded).ok())
        .and_then(|envelope| serde_json::from_value(envelope["context"].clone()).ok());
    if let Some(context) = context {
        bind_context(context);
        return Ok(());
    }
    #[cfg(unix)]
    if let Some(socket) = std::env::var_os("OX_AUTH_TARGET_SOCKET").filter(|_| verb != "providers") {
        bind_context(socket_context(std::path::Path::new(&socket))?);
    }
    Ok(())
}

#[cfg(unix)]
fn socket_context(socket: &std::path::Path) -> ox_runtime::Result<ox_auth::AuthStoreContext> {
    use ox_runtime::control::client;
    use std::time::Duration;

    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let fetch = || async {
            tokio::time::timeout(Duration::from_secs(5), async {
                let (mut stream, root) = client::connect(socket).await?;
                let request = serde_json::json!({
                    "type": "auth_context",
                    "id": uuid::Uuid::new_v4().to_string(),
                    "sessionId": root.target.session_id,
                });
                client::write(&mut stream, &request).await?;
                let response = client::read(&mut stream).await?;
                Ok(serde_json::from_value(response["data"].clone())?)
            }).await?
        };
        let first: ox_runtime::Result<_> = fetch().await;
        match first {
            Ok(context) => Ok(context),
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(250)).await;
                fetch().await.map_err(|error| {
                    format!("Could not read the selected runtime's authentication store: {error}").into()
                })
            }
        }
    })
}

fn bind_context(context: ox_auth::AuthStoreContext) {
    if let Some(directory) = std::path::Path::new(&context.auth_path).parent() {
        std::env::set_var("OX_AUTH_DIR", directory);
    }
    std::env::set_var("OX_AUTH_BACKEND", match context.backend { ox_auth::AuthStoreBackend::File => "file", ox_auth::AuthStoreBackend::Keyring => "keyring" });
}

pub fn run(command: &str, args: impl Iterator<Item = String>) -> Result<(), Error> {
    let args: Vec<String> = args.collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match (command, args.as_slice()) {
        ("login", []) => login("xai"),
        ("login", [provider]) if *provider != "server" && ox_auth::local(provider).is_none() && ox_auth::server(provider).is_none() => login(provider),
        ("login", [provider, "--api-key"]) if ox_auth::server(provider).is_none() => login_kind(provider, true),
        ("login", [provider, options @ ..]) => {
            let after = |name: &str| options.iter().position(|option| *option == name).and_then(|at| options.get(at + 1).copied());
            let asked = ox_ai::model_store::server::SignIn { id: Some(provider), address: after("--address"), name: after("--name"),
                variable: after("--variable"), asks_key: options.contains(&"--api-key") };
            println!("{}", ox_ai::model_store::server::sign_in(asked, &agent_dir()?)?);
            Ok(())
        }
        ("logout", []) => logout(),
        ("logout", [provider]) => logout_provider(provider),
        ("logout", [provider, "--kind", kind]) => logout_kind(provider, kind, None),
        ("logout", [provider, "--kind", kind, "--org", organization]) => logout_kind(provider, kind, Some(organization)),
        ("providers", []) => {
            for mut row in ox_ai::model_store::companies::login_rows() {
                if row.id == "typesafe" {
                    row.name.push_str(" [Jev activity service]");
                } else if row.address.is_empty() && !ox_runtime::ai::catalog::supports_provider(&row.id) {
                    row.name.push_str(" [credential storage only; request adapter unavailable]");
                }
                println!("{}", row.line());
            }
            Ok(())
        }
        ("providers", ["--more"]) => {
            for row in ox_ai::model_store::companies::more_rows(&agent_dir()?)? { println!("{}", row.line()); }
            Ok(())
        }
        ("logged-in", []) => {
            for row in ox_auth::list_stored()? {
                println!("{}", row.line());
            }
            Ok(())
        }
        _ => Err(Error::Usage("login [provider] [--api-key] | login server|<id> --address URL [--name N] [--variable V] [--api-key] | logout [provider [--kind oauth|api_key [--org reference]]] | providers [--more] | logged-in".into())),
    }
}

fn agent_dir() -> Result<std::path::PathBuf, Error> {
    ox_runtime::resources::Config::from_env(&std::env::current_dir()?).map(|config| config.agent_dir).map_err(Error::Usage)
}

fn logout_kind(provider: &str, kind: &str, organization: Option<&str>) -> Result<(), Error> {
    let kind = match kind {
        "api_key" => ox_auth::CredentialKind::ApiKey,
        "oauth" => ox_auth::CredentialKind::OAuth,
        _ => return Err(Error::Usage("logout --kind requires api_key or oauth".into())),
    };
    let removed = ox_auth::logout_provider_kind(provider, kind, organization)?;
    eprintln!("{}", if removed { "ok removed selected stored credential kind" } else { "ok selected stored credential kind already absent" });
    Ok(())
}
