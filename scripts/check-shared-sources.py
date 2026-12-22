#!/usr/bin/env python3
"""Reject mixed shared Rust sources from Cargo's resolved, locked graph.

No release number is specified here. The lockfile supplies the revision; all
packages from each shared repository must resolve to that same source identity.
"""
import argparse
import json
from pathlib import Path
import subprocess
import sys
from urllib.parse import urlsplit

SHARED = {"github.com/monolexai/osox"}


def check(metadata):
    sources = {repo: {} for repo in SHARED}
    for package in metadata["packages"]:
        source = package.get("source") or ""
        if not source.startswith("git+"):
            continue
        url = urlsplit(source[4:])
        repo = (url.netloc + url.path.removesuffix(".git")).lower()
        if repo in sources:
            sources[repo].setdefault(source, []).append(package["name"])
    errors = []
    for repo, identities in sorted(sources.items()):
        if len(identities) != 1:
            errors.append({"repository": repo, "sources": identities})
    if errors:
        raise ValueError("shared dependencies must use one locked source per repository: " + json.dumps(errors, sort_keys=True))
    return {repo: next(iter(values)) for repo, values in sorted(sources.items())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metadata", type=Path, help="already captured cargo metadata JSON")
    parser.add_argument("--manifest-path", type=Path, default=Path(__file__).resolve().parent.parent / "Cargo.toml")
    args = parser.parse_args()
    if args.metadata:
        metadata = json.loads(args.metadata.read_text())
    else:
        reply = subprocess.run(["cargo", "metadata", "--locked", "--offline", "--format-version", "1",
            "--manifest-path", str(args.manifest_path)], check=True, capture_output=True, text=True)
        metadata = json.loads(reply.stdout)
    print(json.dumps({"status": "consistent", "sources": check(metadata)}, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
