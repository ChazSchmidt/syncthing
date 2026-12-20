#!/usr/bin/env bash
# Install the Ratspeak build of Syncthing as a second, independent instance
# for the current user:
#
#   binary   ~/.local/bin/syncthing-ratspeak
#   home     ~/.config/syncthing-ratspeak        (config, keys, database)
#   unit     ~/.config/systemd/user/syncthing-ratspeak.service
#   GUI      127.0.0.1:8385
#
# An existing Syncthing install (binary, ~/.config/syncthing,
# ~/.local/state/syncthing, syncthing.service) is never read or modified.
#
# Usage: contrib/ratspeak/install.sh [options]
#   --binary PATH      install this prebuilt binary instead of building
#   --core-unit NAME   systemd user unit that runs ratspeakd
#                      (default: ratspeakd.service)
#   --gui-address ADDR GUI listen address (default: 127.0.0.1:8385)
#   --owner ADDRESS    turn on the owner lock with this Ratspeak address as
#                      the owner (32 hex characters; see RUNBOOK.md)
#   --no-seed          do not pre-set Ratspeak mode in a newly created config
#   --no-start         install and enable the unit, but do not start it
#   -h, --help         show this help
#
# Needs a stock Ratspeak Core on this machine with its shared Reticulum
# instance turned on. If ratspeakd is not run by a user unit named
# ratspeakd.service, pass --core-unit. The dependency is Wants=, so a missing
# Core unit does not block startup.
set -euo pipefail

NAME="syncthing-ratspeak"
UNIT="$NAME.service"
CONFIG_ROOT="${XDG_CONFIG_HOME:-$HOME/.config}"
BIN_DIR="$HOME/.local/bin"
BIN_PATH="$BIN_DIR/$NAME"
ST_HOME="$CONFIG_ROOT/$NAME"
UNIT_DIR="$CONFIG_ROOT/systemd/user"
UNIT_PATH="$UNIT_DIR/$UNIT"

binary=""
core_unit="ratspeakd.service"
gui_address="127.0.0.1:8385"
owner=""
seed=1
start=1

usage() { sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; }
die() { echo "install.sh: $*" >&2; exit 1; }
info() { echo "==> $*"; }

while [ $# -gt 0 ]; do
  case "$1" in
    --binary) binary="${2:?--binary needs a path}"; shift 2 ;;
    --core-unit) core_unit="${2:?--core-unit needs a unit name}"; shift 2 ;;
    --gui-address) gui_address="${2:?--gui-address needs an address}"; shift 2 ;;
    --owner) owner="${2:?--owner needs a Ratspeak address}"; shift 2 ;;
    --no-seed) seed=0; shift ;;
    --no-start) start=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

case "$core_unit" in
  *.service) ;;
  *) core_unit="$core_unit.service" ;;
esac
case "$core_unit$gui_address" in
  *[[:space:]\"\'\\]*) die "unit name and GUI address must not contain spaces, quotes or backslashes" ;;
esac

if [ -n "$owner" ]; then
  owner="$(printf '%s' "$owner" | tr 'A-F' 'a-f')"
  printf '%s' "$owner" | grep -Eq '^[0-9a-f]{32}$' || die "--owner needs a Ratspeak address of 32 hex characters"
  [ "$start" = 1 ] || die "--owner cannot be combined with --no-start"
  [ "$seed" = 1 ] || [ -e "$ST_HOME/config.xml" ] || die "--owner requires Ratspeak mode on a new installation"
  systemctl --user show-environment >/dev/null 2>&1 || die "--owner requires a systemd user session"
  command -v curl >/dev/null || die "curl not found (needed for --owner)"
  command -v jq >/dev/null || die "jq not found (needed for --owner)"
fi

# Paths written by this script must not be stock Syncthing's.
for p in "$ST_HOME" "$BIN_PATH" "$UNIT_PATH"; do
  case "$p" in
    "$CONFIG_ROOT/syncthing"|"$CONFIG_ROOT/syncthing/"*|\
    "$HOME/.local/state/syncthing"|"$HOME/.local/state/syncthing/"*|\
    */syncthing|"$UNIT_DIR/syncthing.service"|"$UNIT_DIR/syncthing@.service")
      die "refusing to write to a stock Syncthing path: $p" ;;
  esac
done
for p in "$ST_HOME" "$CONFIG_ROOT" "$UNIT_DIR" "$BIN_DIR"; do
  case "$p" in
    *[[:space:]\"\'\\%]*) die "paths with spaces, quotes, backslashes or % are not supported: $p" ;;
  esac
done

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT

# 1. Binary
if [ -n "$binary" ]; then
  [ -f "$binary" ] && [ -x "$binary" ] || die "not an executable file: $binary"
  src="$binary"
else
  command -v go >/dev/null || die "go not found; install the Go version in go.mod or pass --binary"
  info "Building ./cmd/syncthing in $repo_root"
  # Generate the embedded GUI before compiling a fresh checkout.
  (cd "$repo_root" && go run -mod=readonly build.go assets &&
    go build -mod=readonly -o "$workdir/syncthing" ./cmd/syncthing)
  src="$workdir/syncthing"
fi
"$src" --version >/dev/null 2>&1 || die "$src does not run (--version failed)"

if systemctl --user is-active --quiet "$UNIT" 2>/dev/null; then
  info "Stopping running $UNIT for the upgrade"
  systemctl --user stop "$UNIT"
fi

mkdir -p "$BIN_DIR"
install -m 0755 "$src" "$BIN_PATH.new"
mv -f "$BIN_PATH.new" "$BIN_PATH"
info "Installed $BIN_PATH ($("$BIN_PATH" --version | head -n 1))"

# 2. Config. Only a config created here is seeded; an existing one is left as is.
if [ ! -e "$ST_HOME/config.xml" ]; then
  info "Generating keys and config in $ST_HOME"
  mkdir -p "$ST_HOME"
  chmod 0700 "$ST_HOME"
  "$BIN_PATH" --home="$ST_HOME" generate >/dev/null
  [ -f "$ST_HOME/config.xml" ] || die "generate did not create $ST_HOME/config.xml"

  if [ "$seed" = 1 ]; then
    # Turn Ratspeak mode on before the first start, so the new instance never
    # contacts global discovery, relays or STUN. This is what
    # lib/ratspeak/mode Enable does; the state file lets the GUI turn the
    # mode off again and restore these values.
    cfg="$ST_HOME/config.xml"
    prev() { grep -q "<$1>true</$1>" "$cfg" && echo true || echo false; }
    g="$(prev globalAnnounceEnabled)" l="$(prev localAnnounceEnabled)"
    r="$(prev relaysEnabled)" n="$(prev natEnabled)"
    added=true
    grep -q '<listenAddress>rat://local</listenAddress>' "$cfg" && added=false

    for key in globalAnnounceEnabled localAnnounceEnabled relaysEnabled natEnabled; do
      sed -i "s|<$key>true</$key>|<$key>false</$key>|" "$cfg"
      grep -q "<$key>false</$key>" "$cfg" || die "could not set $key in $cfg"
    done
    if [ "$added" = true ]; then
      # Insert after the last <listenAddress> element, same indentation.
      last="$(grep -n '<listenAddress>' "$cfg" | tail -n 1 | cut -d: -f1)"
      [ -n "$last" ] || die "no <listenAddress> in $cfg"
      awk -v last="$last" '{ print } NR == last { sub(/<listenAddress>.*/, ""); print $0 "<listenAddress>rat://local</listenAddress>" }' \
        "$cfg" >"$workdir/config.xml"
      cat "$workdir/config.xml" >"$cfg" # keeps the file's 0600 mode
      grep -q '<listenAddress>rat://local</listenAddress>' "$cfg" || die "could not add rat://local to $cfg"
    fi

    (umask 077 && cat >"$ST_HOME/ratspeak-mode.json") <<EOF
{
  "version": 1,
  "enabled": true,
  "changedAt": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "previous": {
    "globalAnnounceEnabled": $g,
    "localAnnounceEnabled": $l,
    "relaysEnabled": $r,
    "natEnabled": $n,
    "listenAddressAdded": $added
  }
}
EOF
    info "Ratspeak mode pre-set in $cfg"
  fi
else
  info "Keeping existing config in $ST_HOME"
fi

# 3. systemd user unit
mkdir -p "$UNIT_DIR"
cat >"$UNIT_PATH.new" <<EOF
# Installed by syncthing contrib/ratspeak/install.sh
[Unit]
Description=Syncthing (Ratspeak build, second instance)
Documentation=man:syncthing(1)
After=$core_unit
Wants=$core_unit
StartLimitIntervalSec=60
StartLimitBurst=4

[Service]
Environment="STLOGFORMATTIMESTAMP="
Environment="STLOGFORMATLEVELSTRING=false"
Environment="STLOGFORMATLEVELSYSLOG=true"
# --no-upgrade: an upgrade would replace this build with stock Syncthing.
ExecStart=$BIN_PATH --home=$ST_HOME serve --gui-address=$gui_address --no-browser --no-restart --no-upgrade
Restart=on-failure
RestartSec=5
SuccessExitStatus=3 4
RestartForceExitStatus=3 4

SystemCallArchitectures=native
MemoryDenyWriteExecute=true
NoNewPrivileges=true

[Install]
WantedBy=default.target
EOF
mv -f "$UNIT_PATH.new" "$UNIT_PATH"
info "Wrote $UNIT_PATH (After=/Wants=$core_unit)"

if ! command -v systemctl >/dev/null || ! systemctl --user show-environment >/dev/null 2>&1; then
  [ -z "$owner" ] || die "systemd user session unavailable; owner lock was not configured"
  echo "systemd user manager not available; start manually:"
  echo "  $BIN_PATH --home=$ST_HOME serve --gui-address=$gui_address --no-browser --no-upgrade"
  exit 0
fi

systemctl --user daemon-reload
if command -v systemd-analyze >/dev/null; then
  systemd-analyze --user verify "$UNIT_PATH" || echo "warning: systemd-analyze reported problems in $UNIT_PATH" >&2
fi
if ! systemctl --user cat "$core_unit" >/dev/null 2>&1; then
  echo "note: no user unit $core_unit found; make sure Ratspeak Core is running (see RUNBOOK.md)" >&2
fi

# api METHOD PATH [BODY]: call this instance's REST API with its own key.
api() {
  local key
  key="$(sed -n 's|.*<apikey>\([^<]*\)</apikey>.*|\1|p' "$ST_HOME/config.xml" | head -n 1)"
  [ -n "$key" ] || return 1
  local -a args=()
  if [ "$#" -eq 3 ]; then
    args=(-H 'Content-Type: application/json' --data "$3")
  fi
  curl -fsS -m 10 -X "$1" -H "X-API-Key: $key" "${args[@]}" \
    "http://$gui_address/rest/ratspeak/$2"
}

systemctl --user enable "$UNIT" >/dev/null
if [ "$start" = 1 ]; then
  systemctl --user start "$UNIT"
  info "Started $UNIT. GUI: http://$gui_address/"
else
  info "Enabled $UNIT (not started)"
fi

if [ -n "$owner" ]; then
  info "Waiting for the Ratspeak node (needs Ratspeak Core's shared instance)"
  up=0
  for _ in $(seq 1 60); do
    if api GET status 2>/dev/null | jq -e '
      .enabled == true and .sharedInstanceReachable == true and
      ((.syncAddress // "") | test("^[0-9a-f]{32}$"))
    ' >/dev/null; then
      up=1
      break
    fi
    sleep 2
  done
  [ "$up" = 1 ] || die "the Ratspeak node did not come up, so the owner lock was not turned on; check Core, then run this script again with --owner"
  api POST owner "$(jq -cn --arg address "$owner" '{enabled:true,owner:$address}')" |
    jq -e --arg address "$owner" '.owner.enabled == true and .owner.address == $address' >/dev/null ||
    die "could not confirm the owner lock; check the Ratspeak page in the GUI"
  info "Owner lock on. Owner: $owner"
fi
echo "To keep it running without an open session: loginctl enable-linger \"\$USER\""
