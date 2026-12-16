#!/usr/bin/env bash
set -euo pipefail

# Write a build-only copy. Let Docker verify the same digest on either registry.
dockerfile="$1"
IFS= read -r base < "$dockerfile"
if [[ ! "$base" =~ ^FROM\ (alpine|rust):[0-9a-z.-]+@sha256:[0-9a-f]{64}$ ]]; then
  echo "Expected a digest-pinned Alpine or Rust base in $dockerfile" >&2
  exit 1
fi

mirror="mirror.gcr.io/library/${base#FROM }"
# Some daemons report a pull error for a digest already present locally.
# A cached image alone does not establish reachability for a --pull build.
if docker pull --quiet "$mirror" >&2 || {
  docker image inspect "$mirror" >/dev/null 2>&1 &&
    docker buildx imagetools inspect --raw "$mirror" >/dev/null
}; then
  sed '1s|^FROM |FROM mirror.gcr.io/library/|' "$dockerfile"
else
  echo "Mirror unavailable, using the original pinned base" >&2
  cat "$dockerfile"
fi
