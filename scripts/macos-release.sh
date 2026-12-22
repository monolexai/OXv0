#!/usr/bin/env bash

set -euo pipefail
umask 077

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
REPO_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd -P)

SIGNING_IDENTITY=${OX_SIGNING_IDENTITY:-}
NOTARY_PROFILE=${OX_NOTARY_PROFILE:-${MONOLEX_NOTARY_PROFILE:-monolex-notarytool}}
KEYCHAIN=${OX_KEYCHAIN:-$HOME/Library/Keychains/login.keychain-db}

usage() {
    cat <<'EOF'
Usage: scripts/macos-release.sh [check]
       scripts/macos-release.sh release <absolute-binary-directory>
       scripts/macos-release.sh prepare <absolute-binary-directory>
       scripts/macos-release.sh submit <absolute-prepared-artifact-directory>

Commands:
  release  Prepare, sign, submit, and wait for Apple's Accepted result in one run.
  check    Verify local macOS tools and the configured Developer ID identity.
           This is the default command and does not contact Apple's notary service.
  prepare  Copy ox, ox-tui, ox-runtime, and license notices into a unique artifact directory,
           sign the Mach-O binaries, record metadata, and create a ZIP.
  submit   Match the prepared files and ZIP to their hashes, submit the ZIP for
           notarization, and save an Accepted JSON receipt. It does not publish
           or install anything.

  Checks of the produced binaries (Mach-O type, matching architectures,
  signature re-verification, --version for METADATA.txt) run only with
  OPENCLIS_VERIFY=1.

Configuration:
  OX_SIGNING_IDENTITY  Developer ID Application identity. Optional when the
                       selected Keychain has one eligible certificate name.
  OX_NOTARY_PROFILE    notarytool Keychain profile.
  MONOLEX_NOTARY_PROFILE
                       Fallback notarytool profile when OX_NOTARY_PROFILE is unset.
  OX_KEYCHAIN          Keychain containing the signing identity.

ZIP archives and bare command-line executables are not stapled by this script.
EOF
}

die() {
    printf 'error: %s\n' "$*" >&2
    exit 1
}

require_command() {
    command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

require_absolute_directory() {
    local label=$1
    local candidate=$2
    [[ "$candidate" == /* ]] || die "$label must be an absolute path: $candidate"
    [[ -d "$candidate" ]] || die "$label is not a directory: $candidate"
}

resolved_directory() {
    (CDPATH= cd -- "$1" && pwd -P)
}

check_tools() {
    [[ $(uname -s) == Darwin ]] || die "macOS is required"
    require_command codesign
    require_command security
    require_command xcrun
    require_command ditto
    require_command shasum
    require_command file
    require_command lipo
    require_command git
    require_command python3
    xcrun --find notarytool >/dev/null
}

check_identity() {
    local identities
    [[ -f "$KEYCHAIN" ]] || die "configured keychain does not exist: $KEYCHAIN"
    identities=$(security find-identity -v -p codesigning "$KEYCHAIN" 2>/dev/null)
    if [[ -z "$SIGNING_IDENTITY" ]]; then
        SIGNING_IDENTITY=$(printf '%s\n' "$identities" |
            sed -n 's/^[^"]*"\(Developer ID Application: [^"]*\)".*$/\1/p' | LC_ALL=C sort -u)
    fi
    [[ -n "$SIGNING_IDENTITY" && "$SIGNING_IDENTITY" != *$'\n'* && "$identities" == *"\"$SIGNING_IDENTITY\""* ]] \
        || die "select an available Developer ID Application identity with OX_SIGNING_IDENTITY"
}

check() {
    check_tools
    check_identity
    printf 'macOS release prerequisites are available.\n'
    printf 'Signing identity: %s\n' "$SIGNING_IDENTITY"
    printf 'Keychain: %s\n' "$KEYCHAIN"
    printf 'Notary profile name: %s\n' "$NOTARY_PROFILE"
    printf 'No notarization request was sent.\n'
}

validate_binary() {
    local binary=$1
    local description
    [[ -f "$binary" ]] || die "binary is not a regular file: $binary"
    [[ ! -L "$binary" ]] || die "binary must not be a symbolic link: $binary"
    [[ -x "$binary" ]] || die "binary is not executable: $binary"
    if [[ "${OPENCLIS_VERIFY:-0}" == 1 ]]; then
        description=$(file "$binary")
        [[ "$description" == *Mach-O* ]] || die "binary is not Mach-O: $binary"
    fi
}

assert_payload_shape() {
    local payload=$1
    local listing
    listing=$(find "$payload" -mindepth 1 -maxdepth 1 -print | LC_ALL=C sort)
    local -a binaries=("$payload/ox" "$payload/ox-runtime")
    if [[ -e "$payload/ox-tui" ]]; then binaries+=("$payload/ox-tui"); fi
    local expected
    expected=$(printf '%s\n' \
        "$payload/NOTICE" \
        "$payload/LICENSE.codex" \
        "$payload/NOTICE.codex" \
        "$payload/NOTICE.image-webp" \
        "${binaries[@]}" | LC_ALL=C sort)
    [[ "$listing" == "$expected" ]] || die "unexpected files in the prepared payload"
}

prepare() {
    [[ $# -eq 1 ]] || die "prepare requires one absolute binary directory"
    require_absolute_directory "binary directory" "$1"
    check_tools
    check_identity

    if [[ "${OPENCLIS_VERIFY:-0}" == 1 ]]; then
        python3 "$SCRIPT_DIR/check-shared-sources.py" --manifest-path "$REPO_ROOT/Cargo.toml"
    fi

    local binary_dir
    binary_dir=$(resolved_directory "$1")
    local ox_source=$binary_dir/ox
    local painter_source=$binary_dir/ox-tui
    local runtime_source=$binary_dir/ox-runtime
    validate_binary "$ox_source"
    validate_binary "$painter_source"
    validate_binary "$runtime_source"
    [[ -f "$REPO_ROOT/NOTICE" && ! -L "$REPO_ROOT/NOTICE" ]] \
        || die "repository NOTICE is missing or is not a regular file"
    [[ -f "$REPO_ROOT/NOTICE.image-webp" && ! -L "$REPO_ROOT/NOTICE.image-webp" ]] \
        || die "repository NOTICE.image-webp is missing or is not a regular file"

    local ox_arches runtime_arches painter_arches platform source_commit source_dirty
    ox_arches=$(lipo -archs "$ox_source")
    if [[ "${OPENCLIS_VERIFY:-0}" == 1 ]]; then
        runtime_arches=$(lipo -archs "$runtime_source")
        painter_arches=$(lipo -archs "$painter_source")
        [[ "$ox_arches" == "$runtime_arches" && "$ox_arches" == "$painter_arches" ]] \
            || die "launcher, painter and runtime architectures differ"
    fi
    platform=macos-$(printf '%s' "$ox_arches" | tr ' ' '+')
    source_commit=$(git -C "$REPO_ROOT" rev-parse HEAD)
    if [[ -n $(git -C "$REPO_ROOT" status --porcelain --untracked-files=normal) ]]; then
        source_dirty=true
    else
        source_dirty=false
    fi

    local artifacts_root artifact_dir payload archive
    artifacts_root=$REPO_ROOT/artifacts/macos
    artifact_dir=$artifacts_root/$source_commit-$platform
    payload=$artifact_dir/OX
    archive=$artifact_dir/OX-$platform.zip
    mkdir -p "$artifacts_root"
    [[ ! -e "$artifact_dir" ]] || die "artifact directory already exists; refusing overwrite: $artifact_dir"
    mkdir "$artifact_dir"
    mkdir "$payload"

    cp "$ox_source" "$payload/ox"
    cp "$painter_source" "$payload/ox-tui"
    cp "$runtime_source" "$payload/ox-runtime"
    cp "$REPO_ROOT/NOTICE" "$payload/NOTICE"
    cp "$REPO_ROOT/vendor/codex/LICENSE" "$payload/LICENSE.codex"
    cp "$REPO_ROOT/vendor/codex/NOTICE" "$payload/NOTICE.codex"
    cp "$REPO_ROOT/NOTICE.image-webp" "$payload/NOTICE.image-webp"
    chmod 755 "$payload/ox" "$payload/ox-tui" "$payload/ox-runtime"
    assert_payload_shape "$payload"

    local binary
    for binary in ox ox-tui ox-runtime; do
        codesign --force --sign "$SIGNING_IDENTITY" \
            --identifier "ai.monolex.$binary" --options runtime --timestamp \
            --keychain "$KEYCHAIN" "$payload/$binary"
    done

    local ox_version=not-read painter_version=not-read runtime_version=not-read created_at
    if [[ "${OPENCLIS_VERIFY:-0}" == 1 ]]; then
        codesign --verify --strict --verbose=2 "$payload/ox"
        codesign --verify --strict --verbose=2 "$payload/ox-tui"
        codesign --verify --strict --verbose=2 "$payload/ox-runtime"
        ox_version=$("$payload/ox" --version)
        painter_version=$("$payload/ox-tui" --version)
        runtime_version=$("$payload/ox-runtime" --version)
    fi
    created_at=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
    {
        printf 'workspace_commit=%s\n' "$source_commit"
        printf 'workspace_dirty=%s\n' "$source_dirty"
        printf 'platform=%s\n' "$platform"
        printf 'architectures=%s\n' "$ox_arches"
        printf 'created_at=%s\n' "$created_at"
        printf 'ox_version=%s\n' "$ox_version"
        printf 'ox_tui_version=%s\n' "$painter_version"
        printf 'ox_runtime_version=%s\n' "$runtime_version"
        printf 'signing_identity=%s\n' "$SIGNING_IDENTITY"
    } > "$artifact_dir/METADATA.txt"
    (
        cd "$payload"
        shasum -a 256 ox ox-tui ox-runtime NOTICE LICENSE.codex NOTICE.codex NOTICE.image-webp > "$artifact_dir/SHA256SUMS"
    )
    ditto -c -k --keepParent "$payload" "$archive"
    (
        cd "$artifact_dir"
        shasum -a 256 "$(basename "$archive")" > ARCHIVE.SHA256
    )

    PREPARED_ARTIFACT=$artifact_dir
    printf 'Prepared artifact: %s\n' "$artifact_dir"
    printf 'Notarization has not been submitted.\n'
}

submit() {
    [[ $# -eq 1 ]] || die "submit requires one absolute prepared artifact directory"
    require_absolute_directory "artifact directory" "$1"
    check_tools

    local artifact_dir payload archive receipt
    artifact_dir=$(resolved_directory "$1")
    [[ "$artifact_dir" == "$REPO_ROOT/artifacts/macos/"* ]] \
        || die "artifact directory must be below $REPO_ROOT/artifacts/macos"
    payload=$artifact_dir/OX
    require_absolute_directory "prepared payload" "$payload"
    assert_payload_shape "$payload"
    validate_binary "$payload/ox"
    if [[ -e "$payload/ox-tui" ]]; then validate_binary "$payload/ox-tui"; fi
    validate_binary "$payload/ox-runtime"
    [[ -f "$payload/NOTICE" && ! -L "$payload/NOTICE" ]] \
        || die "prepared NOTICE is missing or is not a regular file"
    [[ -f "$artifact_dir/SHA256SUMS" ]] || die "SHA256SUMS is missing"
    [[ -f "$artifact_dir/ARCHIVE.SHA256" ]] || die "ARCHIVE.SHA256 is missing"
    [[ -f "$artifact_dir/METADATA.txt" ]] || die "METADATA.txt is missing"

    local archive_count
    archive_count=$(find "$artifact_dir" -mindepth 1 -maxdepth 1 -type f -name 'OX-macos-*.zip' | wc -l | tr -d ' ')
    [[ "$archive_count" == 1 ]] || die "expected exactly one OX macOS ZIP in: $artifact_dir"
    archive=$(find "$artifact_dir" -mindepth 1 -maxdepth 1 -type f -name 'OX-macos-*.zip' -print)
    receipt=$artifact_dir/notarytool-receipt.json
    [[ ! -e "$receipt" ]] || die "notary receipt already exists; refusing resubmission: $receipt"

    (
        cd "$payload"
        shasum -a 256 -c "$artifact_dir/SHA256SUMS"
    )
    (
        cd "$artifact_dir"
        shasum -a 256 -c ARCHIVE.SHA256
    )
    if [[ "${OPENCLIS_VERIFY:-0}" == 1 ]]; then
        codesign --verify --strict --verbose=2 "$payload/ox"
        if [[ -e "$payload/ox-tui" ]]; then codesign --verify --strict --verbose=2 "$payload/ox-tui"; fi
        codesign --verify --strict --verbose=2 "$payload/ox-runtime"
    fi

    xcrun notarytool submit "$archive" \
        --keychain-profile "$NOTARY_PROFILE" \
        --wait \
        --output-format json > "$receipt"
    python3 - "$receipt" <<'PY'
import json
import sys

receipt_path = sys.argv[1]
with open(receipt_path, encoding="utf-8") as handle:
    receipt = json.load(handle)
status = receipt.get("status")
if status != "Accepted":
    raise SystemExit(f"notarization status is not Accepted: {status!r}")
PY
    (
        cd "$artifact_dir"
        shasum -a 256 -c ARCHIVE.SHA256
    )

    printf 'Notarization accepted. Receipt: %s\n' "$receipt"
    printf 'The ZIP and bare command-line binaries were not stapled.\n'
    printf 'No artifact was published or installed.\n'
}

command_name=${1:-check}
if [[ $# -gt 0 ]]; then
    shift
fi

case "$command_name" in
    check)
        [[ $# -eq 0 ]] || die "check does not accept arguments"
        check
        ;;
    prepare)
        prepare "$@"
        ;;
    release)
        prepare "$@"
        submit "$PREPARED_ARTIFACT"
        ;;
    submit)
        submit "$@"
        ;;
    help|-h|--help)
        [[ $# -eq 0 ]] || die "help does not accept arguments"
        usage
        ;;
    *)
        usage >&2
        die "unknown command: $command_name"
        ;;
esac
