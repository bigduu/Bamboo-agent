#!/usr/bin/env bash
set -euo pipefail
if [[ "$(uname -s)" != Darwin || $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage on macOS: $0 OUTPUT_DIRECTORY [LOCAL_CODEX_REPOSITORY]" >&2
  exit 2
fi
here="$(cd "$(dirname "$0")" && pwd -P)"
exec "$here/build-shell-policy.sh" "$@"
