import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


def build(directory, options, name):
    output = subprocess.check_output(
        ["cargo", "build", "--locked", "--message-format=json-render-diagnostics", *options],
        cwd=directory, text=True,
    )
    for line in output.splitlines():
        item = json.loads(line)
        if item.get("executable") and item["target"]["name"] == name:
            return Path(item["executable"])
    raise RuntimeError(f"Cargo did not emit {name}")


def main():
    parser = argparse.ArgumentParser(description="Build the standalone OX product")
    parser.add_argument("--release", action="store_true")
    options = ["--release"] if parser.parse_args().release else []
    root = Path(__file__).resolve().parent.parent
    launcher = build(root, [*options, "--workspace"], "ox")
    painter = os.environ.get("OXV0_PAINTER_BIN")
    if painter:
        source = Path(painter)
    else:
        metadata = json.loads(subprocess.check_output(
            ["cargo", "metadata", "--locked", "--format-version", "1"], cwd=root,
        ))
        wire = next(package for package in metadata["packages"] if package["name"] == "ox-wire")
        osox = Path(wire["manifest_path"]).parent.parent
        target = Path(metadata["target_directory"]) / "osox"
        source = build(osox, [*options, "--target-dir", str(target), "-p", "ox-tui", "--bin", "ox"], "ox")
    destination = launcher.with_name("ox-tui" + launcher.suffix)
    with tempfile.TemporaryDirectory(dir=launcher.parent) as stage:
        staged = Path(stage) / destination.name
        shutil.copy2(source, staged)
        os.replace(staged, destination)
    print(launcher.parent)


if __name__ == "__main__":
    main()
