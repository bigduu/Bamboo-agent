#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/npm-registry.sh"

mode="$1"
plugin="$2"
archive="$3"
receipt_sha256="$4"
[[ "$mode" == stage || "$mode" == publish || "$mode" == verify ]] || exit 1
[[ "$receipt_sha256" =~ ^[0-9a-f]{64}$ ]] || exit 1
case "$plugin" in
  nova) version=0.3.1 ;;
  jiandu) version=0.8.0 ;;
  *) exit 1 ;;
esac
package="@bigduu/$plugin-plugin"
filename="bigduu-$plugin-plugin-$version.tgz"
cd "$archive"
printf '%s  receipt.json\n' "$receipt_sha256" | sha256sum -c -
integrity="$(jq -er --arg name "$package" --arg version "$version" --arg filename "$filename" '
  select(.name == $name and .version == $version and .filename == $filename) |
  .integrity | select(test("^sha512-[A-Za-z0-9+/]{86}==$"))
' receipt.json)"
[[ "sha512-$(openssl dgst -sha512 -binary "$filename" | openssl base64 -A)" == "$integrity" ]] || exit 1
publish_package "$mode" "$version" "$package" "$filename" "$integrity"
