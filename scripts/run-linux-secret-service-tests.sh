#!/usr/bin/env bash
set -euo pipefail

if [[ $# == 2 ]]; then
  binary=$(realpath "$1")
  mkdir -p "$2"
  evidence=$(realpath "$2")
  "$0" gnome "$binary" "$evidence"
  xvfb-run -a "$0" kde "$binary" "$evidence"
  exit
fi

provider=$1
binary=$2
evidence=$3
[[ $provider == gnome || $provider == kde ]]
test -x "$binary"

fixture=$(mktemp -d /tmp/bamboo-secret-service.XXXXXX)
export BAMBOO_SECRET_SERVICE_FIXTURE=$fixture
export XDG_DATA_HOME="$fixture/data" XDG_CONFIG_HOME="$fixture/config"
export XDG_CACHE_HOME="$fixture/cache" XDG_RUNTIME_DIR="$fixture/runtime"
export DBUS_SESSION_BUS_ADDRESS="unix:path=$fixture/session-bus"
export LC_ALL=C.UTF-8
unset DBUS_SESSION_BUS_PID GNOME_KEYRING_CONTROL BAMBOO_CONFIG_ENCRYPTION_KEY WAYLAND_DISPLAY
if [[ $provider == gnome ]]; then
  unset DISPLAY
else
  export QT_SCALE_FACTOR=1 QT_STYLE_OVERRIDE=Fusion
fi
mkdir -m 700 "$XDG_DATA_HOME" "$XDG_CONFIG_HOME" "$XDG_CACHE_HOME" "$XDG_RUNTIME_DIR"

bus_pid= provider_pid= monitor_pid= setup_pid=
cleanup() {
  for pid in "$monitor_pid" "$setup_pid" "$provider_pid" "$bus_pid"; do
    if [[ -n $pid ]]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -r -- "$fixture"
}
trap cleanup EXIT

service=org.freedesktop.secrets
service_path=/org/freedesktop/secrets
call_service() {
  gdbus call --session --timeout 4 --dest "$service" --object-path "$service_path" \
    --method "org.freedesktop.Secret.Service.$1" "${@:2}"
}
bus_call() {
  gdbus call --session --timeout 3 --dest org.freedesktop.DBus \
    --object-path /org/freedesktop/DBus --method "org.freedesktop.DBus.$1" "${@:2}"
}
wait_for() {
  local attempt
  for attempt in {1..100}; do
    if "$@"; then return; fi
    sleep 0.1
  done
  echo "Timed out waiting for: $*" >&2
  return 1
}
has_provider() { [[ $(bus_call NameHasOwner "$service") == '(true,)' ]]; }
is_absent() { [[ $(bus_call NameHasOwner "$service" 2>/dev/null) == '(false,)' ]]; }

write_policy() {
  cat > "$fixture/bus.conf" <<EOF
<!DOCTYPE busconfig PUBLIC "-//freedesktop//DTD D-Bus Bus Configuration 1.0//EN"
  "https://www.freedesktop.org/standards/dbus/1.0/busconfig.dtd">
<busconfig>
  <type>session</type>
  <listen>unix:path=$fixture/session-bus</listen>
  <auth>EXTERNAL</auth>
  <policy context="default">
    <allow send_destination="*" eavesdrop="true"/>
    <allow eavesdrop="true"/>
    <allow own="*"/>
    $1
  </policy>
</busconfig>
EOF
}

phase() {
  BAMBOO_SECRET_SERVICE_PHASE=$1 timeout 35 "$binary" --ignored --exact \
    master_key::linux_secret_service::tests::native_secret_service --nocapture --color never
}
passphrase=bamboo-native-synthetic-passphrase
probe_get_secret() {
  gdbus call --session --timeout 3 --dest "$service" +    --object-path "$service_path/collection/bamboo_probe/missing" +    --method org.freedesktop.Secret.Item.GetSecret "objectpath '/'"
}
denied_secret_call() {
  local reply
  reply=$(probe_get_secret 2>&1 || true)
  [[ $reply == *org.freedesktop.DBus.Error.AccessDenied* ]]
}
permitted_secret_call() {
  local reply
  reply=$(probe_get_secret 2>&1 || true)
  [[ $reply == *org.freedesktop.DBus.Error.Unknown* ]]
}

provider_program() {
  if [[ $provider == gnome ]]; then
    command -v gnome-keyring-daemon
  elif command -v ksecretd >/dev/null; then
    command -v ksecretd
  else
    command -v kwalletd6
  fi
}
start_provider() {
  local program owner
  program=$(provider_program)
  if [[ $provider == gnome && $1 == unlocked ]]; then
    "$program" --foreground --unlock --components=secrets \
      < <(printf '%s' "$passphrase") > "$fixture/provider.log" 2>&1 &
  elif [[ $provider == gnome ]]; then
    "$program" --foreground --components=secrets > "$fixture/provider.log" 2>&1 &
  else
    "$program" > "$fixture/provider.log" 2>&1 &
  fi
  provider_pid=$!
  if ! wait_for has_provider; then cat "$fixture/provider.log" >&2; return 1; fi
  owner=$(bus_call GetConnectionUnixProcessID "$service")
  [[ $owner == "(uint32 $provider_pid,)" ]]
  printf '%s owns the private Secret Service (pid %s)\n' "$program" "$provider_pid"
}
stop_provider() {
  kill "$provider_pid"
  wait "$provider_pid" || true
  provider_pid=
  wait_for is_absent
}

wallet_dialog() {
  local window
  while read -r window; do
    if [[ $window != "$1" && $(xdotool getwindowname "$window") == "KDE Wallet Service"* ]]; then
      printf '%s\n' "$window"
      return
    fi
  done < <(xdotool search --onlyvisible --name '.*' 2>/dev/null)
  return 1
}
setup_wallet() {
  local action=$1 label=$2 dialog replaced=
  BAMBOO_SECRET_SERVICE_COLLECTION_LABEL=$label phase "$action" > "$fixture/setup.log" 2>&1 &
  setup_pid=$!
  if [[ $action == create-collection ]]; then
    dialog=$(wait_for wallet_dialog "") || { cat "$fixture/setup.log" "$fixture/provider.log" >&2; return 1; }
    # Select the classic password-protected format in the fixture's
    # C.UTF-8 Fusion wizard before entering the synthetic passphrase.
    xdotool windowfocus --sync "$dialog" mousemove --window "$dialog" 120 142 click 1 key Return
    replaced=$dialog
  fi
  dialog=$(wait_for wallet_dialog "$replaced") || { cat "$fixture/setup.log" "$fixture/provider.log" >&2; return 1; }
  xdotool windowfocus --sync "$dialog" type "$passphrase"
  if [[ $action == create-collection ]]; then
    xdotool key Tab
    xdotool type "$passphrase"
  fi
  xdotool key Return
  wait "$setup_pid" || { cat "$fixture/setup.log" >&2; return 1; }
  setup_pid=
}

audit_read() {
  local name=$1 trace="$evidence/$provider-$1.bus" expected_locks=0
  stdbuf -oL dbus-monitor --session --profile \
    "type='method_call',interface='org.freedesktop.Secret.Service'" \
    "type='method_call',interface='org.freedesktop.Secret.Collection'" \
    "type='method_call',interface='org.freedesktop.Secret.Item'" \
    "type='method_call',interface='org.freedesktop.Secret.Prompt'" \
    "type='method_call',interface='org.freedesktop.DBus.Properties',member='Set'" \
    "type='signal',interface='org.bamboo.NativeSecretService',member='ReadFinished'" \
    > "$trace" 2> "$fixture/monitor.log" &
  monitor_pid=$!
  wait_for grep -Fq NameAcquired "$trace"
  if [[ $name == missing-bus ]]; then
    DBUS_SESSION_BUS_ADDRESS="unix:path=$fixture/missing-bus" phase "$name"
  else
    phase "$name"
  fi
  if ! kill -0 "$monitor_pid"; then cat "$fixture/monitor.log" >&2; return 1; fi
  gdbus emit --session --object-path /org/bamboo/NativeSecretService \
    --signal org.bamboo.NativeSecretService.ReadFinished
  wait_for grep -Fq ReadFinished "$trace"
  if [[ $name != missing-provider && $name != missing-bus ]]; then
    grep -Eq '[[:space:]]OpenSession([[:space:]]|$)' "$trace"
  elif grep -Eq '[[:space:]]OpenSession([[:space:]]|$)' "$trace"; then
    echo "$provider $name attempted to open an unavailable Secret Service" >&2
    return 1
  fi
  if [[ $name == read || $name == reopen || $name == lock || $name == denied ]]; then
    grep -Eq '[[:space:]]GetSecret([[:space:]]|$)' "$trace"
  fi
  kill "$monitor_pid"
  wait "$monitor_pid" || true
  monitor_pid=
  if [[ $name == lock ]]; then expected_locks=1; fi
  if ! awk -v expected_locks="$expected_locks" '
    $1 != "mc" { next }
    $7 == "org.freedesktop.Secret.Service" && $8 ~ /^(OpenSession|ReadAlias)$/ { next }
    $7 == "org.freedesktop.Secret.Collection" && $8 == "SearchItems" { next }
    $7 == "org.freedesktop.Secret.Item" && $8 == "GetSecret" { next }
    $7 == "org.freedesktop.Secret.Service" && $8 == "Lock" { locks++; next }
    { print; unexpected = 1 }
    END { exit (unexpected || locks + 0 != expected_locks) }
  ' "$trace"; then
    echo "$provider $name issued unexpected Secret Service calls" >&2
    return 1
  fi
  printf '%s %s: no unlock, prompt, write, create or global search calls\n' "$provider" "$name"
}

exec > >(tee "$evidence/$provider.log") 2>&1
write_policy ''
dbus-daemon --config-file="$fixture/bus.conf" --nofork > "$fixture/bus.log" 2>&1 &
bus_pid=$!
wait_for is_absent
{
  audit_read missing-provider
  audit_read missing-bus
  DBUS_SESSION_BUS_ADDRESS="unix:path=$fixture/missing-bus" "$binary" --exact \
    master_key::tests::environment_resolver_retains_the_verified_key_and_reopen_checks_it --color never

  start_provider initial
  [[ $(call_service ReadAlias default) == "(objectpath '/',)" ]]
  audit_read missing-default
  if [[ $provider == gnome ]]; then
    stop_provider
    start_provider unlocked
    export BAMBOO_SECRET_SERVICE_SELECTED="$service_path/collection/login"
    export BAMBOO_SECRET_SERVICE_OTHER="$service_path/collection/session"
  else
    setup_wallet create-collection BambooSelected
    setup_wallet create-collection BambooOther
    export BAMBOO_SECRET_SERVICE_SELECTED
    BAMBOO_SECRET_SERVICE_SELECTED=$(cat "$fixture/BambooSelected")
    export BAMBOO_SECRET_SERVICE_OTHER
    BAMBOO_SECRET_SERVICE_OTHER=$(cat "$fixture/BambooOther")
  fi
  call_service SetAlias default "$BAMBOO_SECRET_SERVICE_OTHER"
  [[ $(call_service ReadAlias default) == "(objectpath '$BAMBOO_SECRET_SERVICE_OTHER',)" ]]
  phase seed
  audit_read read

  # The private bus enforces a real AccessDenied response while the user's
  # desktop bus and the provider's synthetic data stay outside the rule.
  write_policy '<deny send_interface="org.freedesktop.Secret.Item" send_member="GetSecret"/>'
  kill -HUP "$bus_pid"
  wait_for denied_secret_call
  audit_read denied
  write_policy ''
  kill -HUP "$bus_pid"
  wait_for permitted_secret_call

  audit_read lock
  stop_provider
  start_provider unlocked
  if [[ $provider == kde ]]; then setup_wallet unlock-collection BambooSelected; fi
  audit_read reopen
}
