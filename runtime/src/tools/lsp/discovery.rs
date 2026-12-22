use super::ServerConfig;
use std::{collections::BTreeMap, path::{Path, PathBuf}};

pub enum Discovery {
    Unsupported,
    Missing { language: &'static str },
    Found(ServerConfig),
}

pub fn discover(path: &Path, agent_directory: Option<&Path>) -> Result<Discovery, String> {
    let Some(extension) = path.extension().and_then(|extension| extension.to_str()) else { return Ok(Discovery::Unsupported); };
    if let Some(directory) = agent_directory {
        let mut configured = super::configured(directory)?.into_iter().filter(|server|
            server.extensions.iter().any(|candidate| candidate.eq_ignore_ascii_case(extension)));
        if let Some(server) = configured.next() {
            if configured.next().is_some() { return Err("configured language-server selection is ambiguous".into()); }
            return Ok(Discovery::Found(server));
        }
    }
    let (id, language, program, args, extensions): (_, _, _, &[&str], &[&str]) = match extension {
        "rs" => ("discovered-rust", "rust", "rust-analyzer", &[], &["rs"]),
        "ts" | "tsx" | "mts" | "cts" | "js" | "jsx" | "mjs" | "cjs" => (
            "discovered-typescript", "typescript", "typescript-language-server", &["--stdio"],
            &["ts", "tsx", "mts", "cts", "js", "jsx", "mjs", "cjs"]),
        "go" => ("discovered-go", "go", "gopls", &[], &["go"]),
        "py" | "pyi" => ("discovered-python", "python", "pyright-langserver", &["--stdio"], &["py", "pyi"]),
        _ => return Ok(Discovery::Unsupported),
    };
    let Some(program) = executable(program)? else { return Ok(Discovery::Missing { language }); };
    let config = ServerConfig { id:id.into(), program:program.to_string_lossy().into(),
        args:args.iter().map(|argument| (*argument).into()).collect(), language_id:language.into(),
        extensions:extensions.iter().map(|extension| (*extension).into()).collect(), environment:BTreeMap::new() };
    config.validate()?;
    Ok(Discovery::Found(config))
}

fn executable(program: &str) -> Result<Option<PathBuf>, String> {
    let Some(path) = std::env::var_os("PATH") else { return Ok(None); };
    executable_in(program, &path)
}

fn executable_in(program: &str, path: &std::ffi::OsStr) -> Result<Option<PathBuf>, String> {
    for directory in std::env::split_paths(&path) {
        if !directory.is_absolute() { continue; }
        #[cfg(windows)]
        let candidate = directory.join(format!("{program}.exe"));
        #[cfg(not(windows))]
        let candidate = directory.join(program);
        let Ok(metadata) = std::fs::metadata(&candidate) else { continue; };
        if !metadata.is_file() { continue; }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o111 == 0 { continue; }
        }
        return candidate.canonicalize().map(Some).map_err(|_| "discovered language-server path changed".into());
    }
    Ok(None)
}

pub(super) fn document_language(config: &ServerConfig, extension: &str) -> String {
    if config.id != "discovered-typescript" { return config.language_id.clone(); }
    match extension {
        "tsx" => "typescriptreact", "jsx" => "javascriptreact",
        "js" | "mjs" | "cjs" => "javascript", _ => "typescript",
    }.into()
}

