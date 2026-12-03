#!/usr/bin/env bash
# Reuse the CLI built by the owning Linux feature job.
set -euo pipefail
if [[ "$(uname -s)" != Linux || $# -lt 2 || $# -gt 3 ]]; then
  echo "Usage on Linux: $0 BAMBOO_PATH LOG_DIRECTORY [CARGO_TARGET]" >&2
  exit 2
fi
binary="$1"
logs="$2"
test -x "$binary"
targets=()
if [[ $# == 3 ]]; then
  targets=(--target "$3")
fi
mkdir -p "$logs"
capture="$(cd "$logs" && pwd -P)"
{
  uname -smr
  git rev-parse HEAD
  sha256sum "$binary"
} > "$capture/bamboo-linux-shell-source.log"
helper="$(mktemp -d)"
cleanup() {
  rm -rf "$helper"
}
trap cleanup EXIT
if ! pkg-config --exists libcap || [[ ! -x /usr/bin/nc ]]; then
  if [[ "${GITHUB_ACTIONS:-}" != true ]]; then
    echo "Install libcap development files, pkg-config and netcat before Linux shell verification" >&2
    exit 2
  fi
  sudo apt-get update
  sudo apt-get install -y --no-install-recommends libcap-dev netcat-openbsd
fi
CARGO_TARGET_DIR="$helper/target" CARGO_PROFILE_DEV_DEBUG=0 BAMBOO_POLICY_BUILD_PROFILE=dev \
  scripts/build-shell-policy.sh "$helper/install" \
  | tee "$capture/bamboo-linux-shell-helper.log"
rm -rf "$helper/target"
export BAMBOO_TEST_SHELL_POLICY_HELPER="$helper/install/bamboo-shell-policy"
case_name=project_shell_uses_real_policy_and_owned_processes
cargo test --locked "${targets[@]}" -p bamboo-tools --test project_shell -- --ignored --exact "$case_name" \
  | tee "$capture/bamboo-linux-shell-native.log"
grep -Fx "test $case_name ... ok" "$capture/bamboo-linux-shell-native.log"
python3 scripts/project-shell-sandbox/verify-server.py "$binary" "$BAMBOO_TEST_SHELL_POLICY_HELPER" \
  | tee "$capture/bamboo-linux-shell-host.json"
