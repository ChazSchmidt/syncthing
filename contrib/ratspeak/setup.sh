#!/usr/bin/env bash
# One-command setup of Syncthing over Ratspeak on a Linux node, for the
# current user: builds stock Ratspeak Core and this Syncthing fork, runs Core
# as a user service with its own profile, turns on Core's shared Reticulum
# instance, connects Core to a public Ratspeak transport node, and installs
# syncthing-ratspeak with Ratspeak mode on.
#
# Run from a clone of this fork:
#   contrib/ratspeak/setup.sh --name node-p
#
# If Ratspeak Core already runs on this machine with its shared instance on,
# skip the Core part:
#   contrib/ratspeak/setup.sh --existing-core
#
# Usage: contrib/ratspeak/setup.sh [options]
#   --name NAME        display name of the Ratspeak identity created for the
#                      new Core profile (default: node-<hostname>)
#   --server ID        public transport node: ratspeak-ruby, ratspeak-emerald
#                      or ratspeak-diamond (default: ratspeak-diamond)
#   --src DIR          where Ratspeak Core and its sibling repos (rsReticulum,
#                      rsLXMF, rsLXST, lrgp-rs) are cloned
#                      (default: the directory containing this clone)
#   --core-bin DIR     use ratspeakd and ratspeakctl from DIR instead of
#                      building Core
#   --existing-core    use the Ratspeak Core that is already running; do not
#                      build, configure or start one
#   --data-dir DIR     Core profile for this setup
#                      (default: ~/.local/share/ratspeak-sync)
#   --owner ADDRESS    turn on the owner lock with this Ratspeak address as
#                      the owner (see RUNBOOK.md)
#   --linger           keep services running after logout (for an always-on device)
#   -h, --help         show this help
#
# It never changes an existing Syncthing install or Ratspeak profile. Without
# --existing-core it stops if another ratspeakd is running or Core's
# shared-instance ports are taken. Syncthing uses its own random Ratspeak
# identity; it does not use, read or need the identity or PIN of any Core
# profile.
#
# Safe to run again: existing clones are fast-forwarded, an existing identity
# in the profile is kept.

set -euo pipefail

name=""
server="ratspeak-diamond"
src=""
core_bin=""
existing_core=0
owner=""
data_dir="${XDG_DATA_HOME:-$HOME/.local/share}/ratspeak-sync"
linger=0

CORE_REPO="https://github.com/ratspeak/ratspeak-core"
DEPS_BASE="https://github.com/ratspeak"
CORE_UNIT="ratspeakd-sync.service"
ST_UNIT="syncthing-ratspeak.service"
GUI="127.0.0.1:8385"

usage() { sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; }
die() { echo "setup.sh: $*" >&2; exit 1; }
info() { echo "==> $*"; }

while [ $# -gt 0 ]; do
  case "$1" in
    --name) name="${2:?--name needs a value}"; shift 2 ;;
    --server) server="${2:?--server needs an id}"; shift 2 ;;
    --src) src="${2:?--src needs a directory}"; shift 2 ;;
    --core-bin) core_bin="${2:?--core-bin needs a directory}"; shift 2 ;;
    --existing-core) existing_core=1; shift ;;
    --data-dir) data_dir="${2:?--data-dir needs a directory}"; shift 2 ;;
    --owner) owner="${2:?--owner needs a Ratspeak address}"; shift 2 ;;
    --linger) linger=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
[ -f "$repo_root/go.mod" ] && [ -f "$repo_root/contrib/ratspeak/install.sh" ] ||
  die "run this from a clone of the Syncthing fork"
src="${src:-$(dirname "$repo_root")}"
name="${name:-node-$(hostname -s)}"
bin_dir="$HOME/.local/bin"
unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"

case "$server" in
  ratspeak-ruby|ratspeak-emerald|ratspeak-diamond) ;;
  *) die "unknown server id: $server" ;;
esac
case "$name$data_dir$src" in
  *[\"\'\\%]*) die "names and paths must not contain quotes, backslashes or %" ;;
esac
case "$data_dir" in
  *[[:space:]]*) die "--data-dir must not contain spaces" ;;
esac

# 0. Checks
[ "$(uname -s)" = Linux ] || die "Linux only"
for tool in git ss systemctl; do
  command -v "$tool" >/dev/null || die "$tool not found"
done
systemctl --user show-environment >/dev/null 2>&1 || die "systemd user manager not available"
command -v go >/dev/null || die "go not found (Go 1.21 or newer; it fetches the version in go.mod)"
if [ -n "$owner" ]; then
  printf '%s' "$owner" | grep -Eiq '^[0-9a-f]{32}$' || die "--owner needs a Ratspeak address of 32 hex characters"
  command -v curl >/dev/null || die "curl not found (needed for --owner)"
  command -v jq >/dev/null || die "jq not found (needed for --owner)"
fi
if [ "$existing_core" = 1 ]; then
  ss -ltnH '( sport = :37430 )' | grep -q . ||
    die "no shared Reticulum instance on 127.0.0.1:37430; in Ratspeak Core turn on Developer Mode and share the Reticulum instance, then run this again"
else
  command -v jq >/dev/null || die "jq not found"
  if [ -z "$core_bin" ]; then
    command -v cargo >/dev/null || die "cargo not found; install Rust, or pass --core-bin or --existing-core"
  fi
  if pgrep -x ratspeakd >/dev/null && ! systemctl --user is-active --quiet "$CORE_UNIT"; then
    die "another ratspeakd is running; pass --existing-core to use it, or stop it first"
  fi
  if ! systemctl --user is-active --quiet "$CORE_UNIT" &&
    ss -ltnH '( sport = :37430 or sport = :37431 )' | grep -q .; then
    die "ports 37430/37431 are in use; Core's shared instance needs them"
  fi
fi

ctl() { RATSPEAK_DATA_DIR="$data_dir" "$bin_dir/ratspeakctl" "$@"; }

# 1. Ratspeak Core
mkdir -p "$bin_dir"
if [ "$existing_core" = 1 ]; then
  info "Using the Ratspeak Core that is already running"
elif [ -n "$core_bin" ]; then
  for b in ratspeakd ratspeakctl; do
    [ -x "$core_bin/$b" ] || die "$core_bin/$b not found"
    install -m 0755 "$core_bin/$b" "$bin_dir/$b"
  done
  info "Installed ratspeakd and ratspeakctl from $core_bin"
else
  clone() { # url dir
    if [ -d "$2/.git" ]; then
      git -C "$2" pull --ff-only --quiet
    else
      git clone --quiet "$1" "$2"
    fi
  }
  # Core builds against sibling checkouts of these repos, at the revisions
  # pinned in its CI workflow (RATSPEAK_<NAME>_REF).
  pinned() { # dir url ref-variable
    local ref
    ref="$(sed -n "s/^ *$3: *\([0-9a-f]\{40\}\) *\$/\1/p" "$src/ratspeak-core/.github/workflows/ci.yml")"
    [ -n "$ref" ] || die "no $3 in ratspeak-core/.github/workflows/ci.yml"
    [ -d "$1/.git" ] || git clone --quiet "$2" "$1"
    git -C "$1" cat-file -e "$ref^{commit}" 2>/dev/null || git -C "$1" fetch --quiet origin
    git -C "$1" -c advice.detachedHead=false checkout --quiet "$ref"
  }
  info "Fetching Ratspeak Core and its sibling repos into $src"
  clone "$CORE_REPO" "$src/ratspeak-core"
  pinned "$src/rsReticulum" "$DEPS_BASE/rsReticulum" RATSPEAK_RSRETICULUM_REF
  pinned "$src/rsLXMF" "$DEPS_BASE/rsLXMF" RATSPEAK_RSLXMF_REF
  pinned "$src/rsLXST" "$DEPS_BASE/rsLXST" RATSPEAK_RSLXST_REF
  pinned "$src/lrgp-rs" "$DEPS_BASE/lrgp-rs" RATSPEAK_LRGP_REF
  info "Building ratspeakd and ratspeakctl (first build takes a while)"
  (cd "$src/ratspeak-core" &&
    cargo build --release -p ratspeak-host --bin ratspeakd --bin ratspeakctl)
  for b in ratspeakd ratspeakctl; do
    install -m 0755 "$src/ratspeak-core/target/release/$b" "$bin_dir/$b"
  done
fi

if [ "$existing_core" = 0 ]; then
  mkdir -p "$data_dir" "$unit_dir"
  chmod 0700 "$data_dir"
  cat >"$unit_dir/$CORE_UNIT" <<EOF
# Installed by syncthing contrib/ratspeak/setup.sh
[Unit]
Description=Ratspeak Core host (Ratspeak mode profile)

[Service]
Environment=RATSPEAK_DATA_DIR=$data_dir
ExecStart=$bin_dir/ratspeakd --supervised
ExecStop=$bin_dir/ratspeakctl stop
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
EOF
  systemctl --user daemon-reload
  systemctl --user enable --now "$CORE_UNIT" >/dev/null
  info "Waiting for Core"
  for _ in $(seq 1 30); do
    ctl host_info >/dev/null 2>&1 && break
    sleep 1
  done
  ctl host_info >/dev/null 2>&1 || die "Core did not answer; see: journalctl --user -u $CORE_UNIT"

  if [ "$(ctl api_identity | jq -r '.exists // false')" != true ]; then
    info "Creating identity $name"
    ctl api_setup_create "$(jq -cn --arg n "$name" '{displayName: $n}')" >/dev/null
    ctl api_setup_restart >/dev/null
    sleep 3
  else
    info "Keeping the existing identity in $data_dir"
  fi

  info "Turning on Core's shared Reticulum instance"
  ctl set_developer_mode '{"enabled":true}' >/dev/null
  ctl set_network_ownership '{"args":{"mode":"managed","share":true}}' >/dev/null
  for _ in $(seq 1 30); do
    [ "$(ctl api_network_ownership 2>/dev/null | jq -r '.status // empty')" = ready ] && break
    sleep 1
  done
  [ "$(ctl api_network_ownership | jq -r '.share // false')" = true ] ||
    die "shared instance not on; check: ratspeakctl api_network_ownership"

  info "Connecting to $server"
  ctl join_official_server "$(jq -cn --arg id "$server" '{id: $id, acceptLimits: true}')" >/dev/null ||
    echo "warning: could not join $server; add a connection in Ratspeak Core by hand" >&2
fi

# 2. Syncthing fork
info "Building the Syncthing fork"
mkdir -p "$repo_root/bin"
(cd "$repo_root" && go run -mod=readonly build.go assets &&
  go build -mod=readonly -o "$repo_root/bin/syncthing-ratspeak" ./cmd/syncthing)
install_args=(--binary "$repo_root/bin/syncthing-ratspeak")
[ "$existing_core" = 1 ] || install_args+=(--core-unit "$CORE_UNIT")
[ -z "$owner" ] || install_args+=(--owner "$owner")
"$repo_root/contrib/ratspeak/install.sh" "${install_args[@]}"

if [ "$linger" = 1 ]; then
  loginctl enable-linger "$USER"
fi

cat <<EOF

Done.

  Syncthing GUI:  http://$GUI/   (set a GUI password on first visit)

Next, in the GUI (Actions -> Ratspeak):
  1. Copy this device's Ratspeak ID.
  2. On the other device, add it under "Add Device". For one-step pairing,
     press "Show a Pairing Code" here first and enter that code there too.
  3. Share a folder as usual.

To remove Syncthing's part: contrib/ratspeak/uninstall.sh
EOF
if [ "$existing_core" = 0 ]; then
  cat <<EOF
The Core started by this script uses the profile $data_dir and the user
unit $CORE_UNIT. To remove it, disable that unit and delete its file in
$unit_dir.
EOF
fi
