#!/usr/bin/env bash
set -euo pipefail
if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: $0 OUTPUT_DIRECTORY [LOCAL_CODEX_REPOSITORY]" >&2
  exit 2
fi
platform="$(uname -s)"
case "$platform" in
  Darwin) package=codex-sandboxing; crate=sandboxing ;;
  Linux) package=codex-linux-sandbox; crate=linux-sandbox ;;
  *) echo "Shell policy helper builds require macOS or Linux" >&2; exit 2 ;;
esac

commit=a956835d020762cb2b570053af06f643a11c0ecc
here="$(cd "$(dirname "$0")" && pwd -P)"
mkdir -p "$1"
output="$(cd "$1" && pwd -P)"
source_repo=https://github.com/openai/codex.git
if [[ $# -eq 2 ]]; then
  local_source="$(git -C "$2" rev-parse --show-toplevel)"
  if git -C "$local_source" cat-file -e "$commit^{commit}" 2>/dev/null; then
    source_repo="$local_source"
  fi
fi
build_root="$(mktemp -d)"
trap 'rm -rf "$build_root"' EXIT
git init -q "$build_root/source"
git -C "$build_root/source" fetch -q --depth=1 --no-tags "$source_repo" "$commit"
git -C "$build_root/source" checkout -q --detach FETCH_HEAD
[[ "$(git -C "$build_root/source" rev-parse HEAD)" == "$commit" ]]
cd "$build_root/source/codex-rs"
# The upstream tag stamps its workspace manifest, but ships the original 0.0.0
# workspace-package entries in Cargo.lock. Align only that stamp and build locked.
python3 - <<'PY'
from pathlib import Path
import hashlib
manifest = Path("Cargo.toml")
stamp = '\nversion = "0.160.0"\n'
source = manifest.read_text()
if source.count(stamp) != 1 or hashlib.sha256(Path("Cargo.lock").read_bytes()).hexdigest() != "5553f06583159ed64666b6eb4beea3154e06b612e6312528131bdc226a6a860c":
    raise SystemExit("Unexpected upstream manifest or Cargo.lock")
manifest.write_text(source.replace(stamp, '\nversion = "0.0.0"\n'))
PY
mkdir -p "$crate/src/bin"
cp "$here/project-shell-sandbox/policy.rs" "$crate/src/bin/bamboo-shell-policy.rs"
export BAMBOO_CODEX_COMMIT="$commit"
if [[ "$platform" == Linux ]]; then
  # Share intermediate compiler work when requested. Each installation reads
  # its finished bwrap and helper from a private final-output directory.
  if [[ -n "${CARGO_TARGET_DIR:-}" ]]; then
    export CARGO_BUILD_BUILD_DIR="${CARGO_BUILD_BUILD_DIR:-$CARGO_TARGET_DIR}"
  fi
  export CARGO_TARGET_DIR="$build_root/target"
else
  export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$build_root/target}"
fi
profile="${BAMBOO_POLICY_BUILD_PROFILE:-release}"
case "$profile" in
  release) artifact=release ;;
  dev) artifact=debug ;;
  *) echo "Unsupported build profile: $profile" >&2; exit 2 ;;
esac
if ! rustup run 1.95.0 rustc --version >/dev/null 2>&1; then
  rustup toolchain install 1.95.0 --profile minimal
fi
if [[ "$platform" == Linux ]]; then
  cargo +1.95.0 build --locked --profile "$profile" -p codex-bwrap --bin bwrap
  bwrap="$CARGO_TARGET_DIR/$artifact/bwrap"
  CODEX_BWRAP_SHA256="$(sha256sum "$bwrap" | cut -d ' ' -f 1)"
  export CODEX_BWRAP_SHA256
fi
cargo +1.95.0 build --locked --profile "$profile" -p "$package" --bin bamboo-shell-policy
# Rename the complete binary atomically. Existing processes can keep the prior inode.
staging="$(mktemp -d "$output/.bamboo-policy.XXXXXXXX")"
trap 'rm -rf "$build_root" "$staging"' EXIT
install -m 755 "$CARGO_TARGET_DIR/$artifact/bamboo-shell-policy" "$staging/bamboo-shell-policy"
for notice in LICENSE NOTICE; do
  install -m 644 "../$notice" "$staging/bamboo-shell-policy.$notice"
done
if [[ "$platform" == Linux ]]; then
  # Publish the complete pair through one symlink. A running helper re-execs
  # its canonical bundle path, which remains available across later installs.
  mkdir "$staging/codex-resources"
  install -m 755 "$bwrap" "$staging/codex-resources/bwrap"
  install -m 644 vendor/bubblewrap/COPYING "$staging/codex-resources/bwrap.LICENSE"
  chmod 755 "$staging"
  trap 'rm -rf "$build_root"' EXIT
  python3 - "$staging" "$output" <<'PY'
from pathlib import Path
import os
import sys

bundle, output = map(Path, sys.argv[1:])
link = bundle / "next"
link.symlink_to(Path(bundle.name) / "bamboo-shell-policy")
os.replace(link, output / "bamboo-shell-policy")
PY
  sha256sum "$staging/bamboo-shell-policy" "$staging/codex-resources/bwrap"
else
  for notice in LICENSE NOTICE; do
    mv -f "$staging/bamboo-shell-policy.$notice" "$output/bamboo-shell-policy.$notice"
  done
  mv -f "$staging/bamboo-shell-policy" "$output/bamboo-shell-policy"
  shasum -a 256 "$output/bamboo-shell-policy"
fi
