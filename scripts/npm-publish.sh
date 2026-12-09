#!/usr/bin/env bash
set -euo pipefail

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

registry_status() {
  curl -q --silent --show-error --max-time 10 --header 'Cache-Control: no-cache' \
    --output "$response" --write-out '%{http_code}' "$registry_url"
}

verify_response() {
  if ! jq -e --arg package "$package" --arg version "$version" --arg integrity "$integrity" \
    '.name == $package and .version == $version and .dist.integrity == $integrity' "$response" > /dev/null; then
    echo "::error::Registry metadata for $package_version does not match the prepared package and integrity"
    return 1
  fi
  echo "Verified $package_version on npm"
}

check_registry() {
  status="$(registry_status)" || status=unavailable
  case "$status" in
    200) verify_response ;;
    404) ;;
    *)
      echo "::error::Could not check whether $package_version is already published (registry status: $status)"
      return 1
      ;;
  esac
}

wait_for_registry() {
  local deadline=$((SECONDS + 30 * 60)) status remaining
  echo "Waiting up to 30 minutes for $package_version on npm"
  while :; do
    status="$(registry_status)" || status=unavailable
    if [[ "$status" == 200 ]]; then
      verify_response
      return
    fi
    remaining=$((deadline - SECONDS))
    if (( remaining <= 0 )); then
      echo "::error::npm did not confirm $package_version within 30 minutes (last registry status: $status)"
      return 1
    fi
    sleep "$((remaining < 15 ? remaining : 15))"
  done
}

publish_package() (
  local action="$1" version="$2" package="$3" tarball="$4" integrity="$5"
  local package_version="$package@$version"
  local registry_url="https://registry.npmjs.org/@bigduu%2f${package#@bigduu/}/$version"
  local response status
  response="$(mktemp)"
  trap 'rm -f "$response"' EXIT

  if [[ "$action" == verify ]]; then
    wait_for_registry
    return
  fi

  check_registry
  if [[ "$action" == preflight ]]; then
    return 0
  fi
  if [[ "$status" == 200 ]]; then
    echo "Skipping upload for existing $package_version"
    return 0
  fi
  if [[ "$action" == stage ]]; then
    npm stage publish "./$tarball" --access public --tag latest --ignore-scripts --fetch-retries=0 --json
    return
  fi
  if [[ "$action" == publish || "$action" == upload ]]; then
    echo "Publishing $package_version to npm"
    if ! npm publish "./$tarball" --access public --tag latest --provenance --ignore-scripts --fetch-retries=0; then
      echo "Checking $package_version on npm after the publish error"
    fi
    if [[ "$action" == upload ]]; then
      return 0
    fi
  else
    echo "Approve the staged $package_version on npm to continue"
  fi
  wait_for_registry
)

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
