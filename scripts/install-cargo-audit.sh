#!/usr/bin/env bash
set -euo pipefail

: "${GITHUB_ENV:?}" "${RUNNER_TEMP:?}"

readonly version=0.22.2
readonly asset="cargo-audit-x86_64-unknown-linux-musl-v${version}"
# RustSec release cargo-audit/v0.22.2, Linux x86_64 musl archive.
readonly archive_sha256=7fb9497f8594b389e5fce5ef9b92db08432996895b2e0c5a0167a69ed445c428

# Cargo can prefer subcommands in CARGO_HOME/bin. Give the audit its own
# executable and advisory database so neither can come from a runner cache.
CARGO_HOME="$(mktemp -d "${RUNNER_TEMP}/bamboo-cargo-audit.XXXXXXXX")"
export CARGO_HOME

matches_version() {
  local actual
  actual="$("$1" --version)" && [[ "$actual" == "cargo-audit $version" ]]
}

install_prebuilt() {
  local archive="$CARGO_HOME/$asset.tgz"
  local candidate="$CARGO_HOME/cargo-audit"
  local url="https://github.com/rustsec/rustsec/releases/download/cargo-audit/v$version/$asset.tgz"

  curl --disable --fail --silent --show-error --location \
    --proto '=https' --proto-redir '=https' --connect-timeout 10 --max-time 30 \
    --output "$archive" "$url" &&
    printf '%s  %s\n' "$archive_sha256" "$archive" | sha256sum -c - &&
    tar -xOzf "$archive" "$asset/cargo-audit" > "$candidate" &&
    chmod +x "$candidate" &&
    matches_version "$candidate" &&
    mkdir "$CARGO_HOME/bin" &&
    mv "$candidate" "$CARGO_HOME/bin/cargo-audit"
}

if [[ "$(uname -sm)" == "Linux x86_64" ]] && install_prebuilt; then
  printf 'Installed verified RustSec cargo-audit %s release\n' "$version"
else
  printf 'Verified cargo-audit release unavailable. Building cargo-audit %s from locked source.\n' "$version"
  cargo install cargo-audit --version "$version" --locked --root "$CARGO_HOME"
  if ! matches_version "$CARGO_HOME/bin/cargo-audit"; then
    printf 'Source installation did not provide cargo-audit %s\n' "$version" >&2
    exit 1
  fi
fi

printf 'CARGO_HOME=%s\n' "$CARGO_HOME" >> "$GITHUB_ENV"
