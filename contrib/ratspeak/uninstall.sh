#!/usr/bin/env bash
# Remove what contrib/ratspeak/install.sh installed:
#
#   ~/.config/systemd/user/syncthing-ratspeak.service  (stopped, disabled, removed)
#   ~/.local/bin/syncthing-ratspeak                    (removed)
#   ~/.config/syncthing-ratspeak                       (kept unless --purge)
#
# An existing stock Syncthing install is not touched.
#
# Usage: contrib/ratspeak/uninstall.sh [--purge]
#   --purge   also delete ~/.config/syncthing-ratspeak (device keys, config,
#             database, pairing state). Synced folders are not deleted.
set -euo pipefail

NAME="syncthing-ratspeak"
UNIT="$NAME.service"
CONFIG_ROOT="${XDG_CONFIG_HOME:-$HOME/.config}"
BIN_PATH="$HOME/.local/bin/$NAME"
ST_HOME="$CONFIG_ROOT/$NAME"
UNIT_PATH="$CONFIG_ROOT/systemd/user/$UNIT"

purge=0
case "${1:-}" in
  "") ;;
  --purge) purge=1 ;;
  -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
  *) echo "uninstall.sh: unknown option: $1" >&2; exit 1 ;;
esac

have_systemd() {
  command -v systemctl >/dev/null && systemctl --user show-environment >/dev/null 2>&1
}

if have_systemd; then
  systemctl --user disable --now "$UNIT" 2>/dev/null || true
fi

if [ -f "$UNIT_PATH" ]; then
  if grep -q '^# Installed by syncthing contrib/ratspeak/install.sh' "$UNIT_PATH"; then
    rm -f "$UNIT_PATH"
    echo "Removed $UNIT_PATH"
  else
    echo "uninstall.sh: $UNIT_PATH was not written by install.sh; leaving it" >&2
  fi
fi
if have_systemd; then
  systemctl --user daemon-reload
  systemctl --user reset-failed "$UNIT" 2>/dev/null || true
fi

if [ -e "$BIN_PATH" ]; then
  rm -f "$BIN_PATH"
  echo "Removed $BIN_PATH"
fi

if [ -d "$ST_HOME" ]; then
  if [ "$purge" = 1 ]; then
    rm -rf -- "$ST_HOME"
    echo "Removed $ST_HOME"
  else
    echo "Kept $ST_HOME (device keys and config). Use --purge to delete it."
  fi
fi
