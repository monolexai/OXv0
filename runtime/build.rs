use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Command;

fn git(root: &Path, args: &[&str]) -> Option<Vec<u8>> {
    let output = Command::new("git").arg("-C").arg(root).args(args).output().ok()?;
    output.status.success().then_some(output.stdout)
}

fn source_files(dir: &Path, files: &mut Vec<PathBuf>) {
    println!("cargo:rerun-if-changed={}", dir.display());
    for entry in std::fs::read_dir(dir).expect("read runtime source directory") {
        let path = entry.expect("read source entry").path();
        if path.is_dir() {
            source_files(&path, files);
        } else if path.is_file() {
            files.push(path);
        }
    }
}

fn main() {
    let card = serde_json::from_str::<serde_json::Value>(include_str!("openclis.json")).unwrap_or_default();
    let version = card["version"].as_str().unwrap_or(env!("CARGO_PKG_VERSION"));
    println!("cargo:rustc-env=OPENCLIS_CARD_VERSION={version}");

    let manifest = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").expect("manifest directory"));
    let root = manifest.parent().expect("workspace directory");
    let revision = git(root, &["rev-parse", "HEAD"])
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .map(|value| value.trim().to_owned())
        .unwrap_or_else(|| "unknown".to_owned());
    for name in ["HEAD", "index"] {
        if let Some(path) = git(root, &["rev-parse", "--git-path", name])
            .and_then(|bytes| String::from_utf8(bytes).ok())
        {
            let path = PathBuf::from(path.trim());
            let path = if path.is_absolute() { path } else { root.join(path) };
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
    if let Some(reference) = git(root, &["symbolic-ref", "-q", "HEAD"])
        .and_then(|bytes| String::from_utf8(bytes).ok())
    {
        if let Some(path) = git(root, &["rev-parse", "--git-path", reference.trim()])
            .and_then(|bytes| String::from_utf8(bytes).ok())
        {
            let path = PathBuf::from(path.trim());
            println!("cargo:rerun-if-changed={}", if path.is_absolute() { path } else { root.join(path) }.display());
        }
    }
    let mut files = vec![
        manifest.join("Cargo.toml"),
        manifest.join("build.rs"),
        manifest.join("openclis.json"),
        root.join("Cargo.toml"),
        root.join("Cargo.lock"),
    ];
    source_files(&manifest.join("src"), &mut files);
    source_files(&root.join("vendor/codex/stream-parser"), &mut files);
    files.sort();
    let mut digest = Sha256::new();
    for path in files {
        println!("cargo:rerun-if-changed={}", path.display());
        let relative = path.strip_prefix(root).expect("workspace source").to_string_lossy();
        let bytes = std::fs::read(&path).expect("read build identity source");
        digest.update((relative.len() as u64).to_le_bytes());
        digest.update(relative.as_bytes());
        digest.update((bytes.len() as u64).to_le_bytes());
        digest.update(bytes);
    }
    let source_digest = format!("{:x}", digest.finalize());
    let dirty = git(root, &["status", "--porcelain", "--untracked-files=normal", "--", "runtime", "vendor/codex/stream-parser", "Cargo.toml", "Cargo.lock"])
        .map_or_else(|| "unknown".to_owned(), |bytes| (!bytes.is_empty()).to_string());
    println!("cargo:rustc-env=OX_RUNTIME_BUILD_REVISION={revision}");
    println!("cargo:rustc-env=OX_RUNTIME_BUILD_DIRTY={dirty}");
    println!("cargo:rustc-env=OX_RUNTIME_BUILD_ID={revision}:{source_digest}");
}
