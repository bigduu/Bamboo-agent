#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/npm-registry.sh"

mode="$1"
archive="$2"
receipt_sha256="$3"
[[ "$mode" == stage || "$mode" == publish || "$mode" == publish-staged ]]
[[ "$receipt_sha256" =~ ^[0-9a-f]{64}$ ]]
targets="$(dirname "${BASH_SOURCE[0]}")/../npm/targets.json"
launcher='@bigduu/bamboo-agent'
expected="$(jq -c --arg launcher "$launcher" \
  '[(keys[] | ($launcher + "-" + .), ("@bigduu/bamboo-browser-runtime-" + .)), $launcher]' "$targets")"

cd "$archive"
printf '%s  receipt.json\n' "$receipt_sha256" | sha256sum -c -
jq -e --argjson expected "$expected" '
  .version as $version |
  ($version | test("^[1-9][0-9]*\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)$")) and
  (.sourceRevision | test("^[0-9a-f]{40}$")) and (.manifestSha256 | test("^[0-9a-f]{64}$")) and
  ([.packages[].name] == $expected) and
  all(.packages[];
    .filename == ((.name | ltrimstr("@") | sub("/"; "-")) + "-" + $version + ".tgz") and
    (.sha256 | test("^[0-9a-f]{64}$")) and (.integrity | test("^sha512-[A-Za-z0-9+/]{86}==$")))
' receipt.json > /dev/null
jq -r '.packages[] | "\(.sha256)  \(.filename)"' receipt.json | sha256sum -c -
release_version="$(jq -er .version receipt.json)"

# Detect an immutable launcher conflict before creating any platform versions.
IFS=$'\t' read -r launcher_tarball launcher_integrity < <(jq -r '.packages[-1] | [.filename, .integrity] | @tsv' receipt.json)
publish_package preflight "$release_version" "$launcher" "$launcher_tarball" "$launcher_integrity"

run_platform_phase() {
  local action="$1" workers="$2"
  jq -j '.packages[:-1][] | [.name, .filename, .integrity] | join("\u0000") + "\u0000"' receipt.json |
    xargs -0 -n 3 -P "$workers" bash -euo pipefail -c 'publish_package "$@"' _ "$action" "$release_version"
}

if [[ "$mode" == publish ]]; then
  export -f registry_status verify_response check_registry wait_for_registry publish_package
  # An uploaded package's registry propagation must not occupy an upload slot.
  # The receipt fixes the set at ten platform archives. Poll them concurrently
  # and gate the launcher on every matching readback, including uncertain uploads.
  phase_started="$SECONDS"
  run_platform_phase upload 4 || exit 1
  echo "Platform npm uploads finished in $((SECONDS - phase_started))s"
  phase_started="$SECONDS"
  run_platform_phase verify 10 || exit 1
  echo "Platform npm readback finished in $((SECONDS - phase_started))s"
else
  while IFS=$'\t' read -r package tarball integrity; do
    publish_package "$mode" "$release_version" "$package" "$tarball" "$integrity"
  done < <(jq -r '.packages[:-1][] | [.name, .filename, .integrity] | @tsv' receipt.json)
fi

if [[ "$mode" != stage ]]; then
  publish_package publish "$release_version" "$launcher" "$launcher_tarball" "$launcher_integrity"
fi
