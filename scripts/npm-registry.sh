# Shared immutable-version checks, staging and Trusted Publishing.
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
