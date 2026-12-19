#!/usr/bin/env bash
# One-command setup of Ratspeak mode on a Linux node, for the current user:
# builds Ratspeak Core and this Syncthing fork, runs Core as a user service
# with its own profile, connects it to a public Ratspeak transport node, and
# installs syncthing-ratspeak with Ratspeak mode on.
#
# Run from a clone of this fork (branch ratspeak-sync/transport):
#   contrib/ratspeak/setup.sh --name node-p
#
# Usage: contrib/ratspeak/setup.sh [options]
#   --name NAME        display name of this node's new Ratspeak identity
#                      (default: node-<hostname>)
#   --server ID        public transport node: ratspeak-ruby, ratspeak-emerald
#                      or ratspeak-diamond (default: ratspeak-diamond)
#   --src DIR          where Ratspeak Core and its sibling repos (rsReticulum,
#                      rsLXMF, rsLXST, lrgp-rs) are cloned
#                      (default: the directory containing this clone)
#   --core-bin DIR     use ratspeakd and ratspeakctl from DIR instead of
#                      building Core (no derived sync identity without the
#                      ratspeak-sync/derive-child-key branch)
#   --data-dir DIR     Core profile for this setup
#                      (default: ~/.local/share/ratspeak-sync)
#   --linger           keep services running after logout (for an always-on peer)
#   -h, --help         show this help
#
# It never changes an existing Syncthing install or Ratspeak profile. It stops
# if another ratspeakd is running or Core's shared-instance ports are taken.
# The PIN (if any) and pairing codes are entered by you on the Ratspeak page.
#
# Safe to run again: existing clones are fast-forwarded, an existing identity
# in the profile is kept.

set -euo pipefail

name=""
server="ratspeak-diamond"
src=""
core_bin=""
data_dir="${XDG_DATA_HOME:-$HOME/.local/share}/ratspeak-sync"
linger=0

CORE_REPO="https://github.com/ChazSchmidt/ratspeak-core"
CORE_BRANCH="ratspeak-sync/derive-child-key"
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
    --data-dir) data_dir="${2:?--data-dir needs a directory}"; shift 2 ;;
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
for tool in git jq ss systemctl; do
  command -v "$tool" >/dev/null || die "$tool not found"
done
systemctl --user show-environment >/dev/null 2>&1 || die "systemd user manager not available"
command -v go >/dev/null || die "go not found (Go 1.21 or newer; it fetches the version in go.mod)"
if [ -z "$core_bin" ]; then
  command -v cargo >/dev/null || die "cargo not found; install Rust or pass --core-bin"
fi
if pgrep -x ratspeakd >/dev/null && ! systemctl --user is-active --quiet "$CORE_UNIT"; then
  die "another ratspeakd is running; stop it first (this setup uses its own profile)"
fi
if ! systemctl --user is-active --quiet "$CORE_UNIT" &&
  ss -ltnH '( sport = :37430 or sport = :37431 )' | grep -q .; then
  die "ports 37430/37431 are in use; Core's shared instance needs them"
fi

ctl() { RATSPEAK_DATA_DIR="$data_dir" "$bin_dir/ratspeakctl" "$@"; }

# 1. Ratspeak Core
mkdir -p "$bin_dir"
if [ -n "$core_bin" ]; then
  for b in ratspeakd ratspeakctl; do
    [ -x "$core_bin/$b" ] || die "$core_bin/$b not found"
    install -m 0755 "$core_bin/$b" "$bin_dir/$b"
  done
  info "Installed ratspeakd and ratspeakctl from $core_bin"
else
  clone() { # url dir [branch]
    if [ -d "$2/.git" ]; then
      git -C "$2" pull --ff-only --quiet
    else
      git clone --quiet ${3:+-b "$3"} "$1" "$2"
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
  clone "$CORE_REPO" "$src/ratspeak-core" "$CORE_BRANCH"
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
  echo "warning: could not join $server; add a TCP connection by hand (RUNBOOK.md section 1)" >&2

# 2. Syncthing fork
info "Building the Syncthing fork"
mkdir -p "$repo_root/bin"
(cd "$repo_root" && go mod tidy && go run build.go assets &&
  go build -o "$repo_root/bin/syncthing-ratspeak" ./cmd/syncthing)
"$repo_root/contrib/ratspeak/install.sh" \
  --binary "$repo_root/bin/syncthing-ratspeak" --core-unit "$CORE_UNIT" --no-start

# Point Syncthing at the same Core profile.
mkdir -p "$unit_dir/$ST_UNIT.d"
cat >"$unit_dir/$ST_UNIT.d/ratspeak-core.conf" <<EOF
[Service]
Environment=RATSPEAK_DATA_DIR=$data_dir
EOF
systemctl --user daemon-reload
systemctl --user restart "$ST_UNIT"

if [ "$linger" = 1 ]; then
  loginctl enable-linger "$USER"
fi

primary="$(ctl api_identity | jq -r '.lxmf_destination // "unknown"')"
cat <<EOF

Done.

  Ratspeak address of this node:  $primary
  Syncthing GUI:                   http://$GUI/   (set a GUI password on first visit)
  Core profile:                    $data_dir

Next, in the GUI (Actions -> Ratspeak):
  1. If it asks for a PIN, enter this identity's PIN there.
  2. To pair, add the other node by its Ratspeak address. On the other node,
     read the six-character code in a Ratspeak messenger on that identity, or:
       ratspeakctl api_search_messages '{"q":"ratspeak-sync:v1"}' | jq -r '.[].content'
     (with RATSPEAK_DATA_DIR set to that node's Core profile)
     and enter it on that node's Ratspeak page.
  3. Share a folder as usual.

For Core commands on this profile, set RATSPEAK_DATA_DIR=$data_dir.
To remove: contrib/ratspeak/uninstall.sh, then
  systemctl --user disable --now $CORE_UNIT && rm $unit_dir/$CORE_UNIT
EOF
