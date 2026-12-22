#![forbid(unsafe_code)]

use std::env;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{self, Command};

fn painter(launcher: &Path) -> PathBuf {
    if let Some(selected) = env::var_os("OXV0_PAINTER_BIN")
        .filter(|path| !path.is_empty())
        .and_then(|path| std::path::absolute(path).ok())
    {
        if selected != launcher && !selected.canonicalize().is_ok_and(|path| path == launcher) {
            return selected;
        }
    }
    let name = format!("ox-tui{}", env::consts::EXE_SUFFIX);
    let beside = launcher.with_file_name(&name);
    if let Some(directory) = launcher.parent().filter(|dir| dir.ends_with("files/ox") || dir.ends_with("build-files/ox")) {
        if !beside.is_file() {
            return directory.with_file_name("v1").join(name);
        }
    }
    beside
}

fn launch() -> io::Result<i32> {
    let launcher = env::current_exe()?;
    let executable = painter(&launcher);
    let mut command = Command::new(&executable);
    command.arg("--oxv0").args(env::args_os().skip(1)).env("OX_BIN_PATH", launcher);
    #[cfg(unix)]
    let result = {
        use std::os::unix::process::CommandExt;
        Err(command.exec())
    };
    #[cfg(not(unix))]
    let result = command.status().map(|status| status.code().unwrap_or(1));
    result.map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", executable.display())))
}

fn main() {
    let code = launch().unwrap_or_else(|error| {
        eprintln!("ox: {error}");
        1
    });
    process::exit(code);
}
