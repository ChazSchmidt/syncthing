# Ratspeak mode: three-node test runbook (Linux)

Tests the first milestone in `SPEC.md` on three Linux nodes:

| Role | Name used below | Notes |
|---|---|---|
| Client | A | Edits the shared folder. |
| Client | B | Edits the shared folder. Never needs to be online at the same time as A. |
| Always-on peer | P | Keeps a full copy of the folder. |

Each node runs its own Ratspeak Core (`ratspeakd`) with its own primary
identity. All links are TCP through a public Reticulum transport node. A and B
pair only with P, so every change goes A -> P -> B (and back).

Parts of this runbook depend on code from other work streams (the `rat`
transport, the Core client, pairing, the Ratspeak page). Steps marked
**(depends)** use names from `SPEC.md` and must be checked against the
implementation.

## 0. Prerequisites (every node)

- Linux with systemd user sessions, `ss` (iproute2), `tcpdump`, `jq`, `curl`.
- The Go version in `go.mod`, or a prebuilt `syncthing` binary from this fork.
- Ratspeak Core's headless host: `ratspeakd` and `ratspeakctl` from the
  `ratspeakd-<version>-<target>.tar.gz` release archive, or built with
  `cargo build --release -p ratspeak-host --bin ratspeakd --bin ratspeakctl`,
  with rsReticulum, rsLXMF, rsLXST and lrgp-rs checked out next to it at the
  revisions pinned in its `.github/workflows/ci.yml` (`setup.sh` does this).
  Put both in `~/.local/bin`.
- Ratspeak Core and Syncthing run as the **same OS user** (Core's host socket
  is mode 0600).
- Node clocks in sync (NTP). Pairing requests expire after 24 hours.

## 1. Ratspeak Core (every node)

Ratspeak Core does not ship a systemd unit. Example user unit,
`~/.config/systemd/user/ratspeakd.service`:

```ini
[Unit]
Description=Ratspeak Core host

[Service]
ExecStart=%h/.local/bin/ratspeakd --supervised
ExecStop=%h/.local/bin/ratspeakctl stop
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

`install.sh` orders Syncthing after `ratspeakd.service`. If Core runs under
another unit name, pass `--core-unit NAME` to `install.sh`. If Core uses a
non-default profile (`--data-dir`), Syncthing needs the same
`RATSPEAK_DATA_DIR` (add it with `systemctl --user edit syncthing-ratspeak`)
**(depends)**.

```bash
systemctl --user daemon-reload
systemctl --user enable --now ratspeakd.service
loginctl enable-linger "$USER"        # keep user services running after logout (P at least)
```

Create a distinct primary identity on each node. Do not copy a Core profile
between nodes.

```bash
ratspeakctl api_setup_create '{"displayName":"node-a"}'   # node-b, node-p on the others
ratspeakctl api_setup_restart
ratspeakctl api_identity | jq -r .lxmf_destination        # primary address; note it per node
```

Managed network mode with the shared Reticulum instance on. Changing network
ownership requires Developer Mode:

```bash
ratspeakctl set_developer_mode '{"enabled":true}'
ratspeakctl set_network_ownership '{"args":{"mode":"managed","share":true}}'
ratspeakctl api_network_ownership | jq '{mode, share, status, endpoint}'
# expect: mode "managed", share true, status "ready",
#         endpoint {"carrier":"tcp","packet_port":37430,"control_port":37431}
ss -ltn '( sport = :37430 or sport = :37431 )'   # both listening on 127.0.0.1
```

TCP connection to a public Reticulum transport node. Ratspeak's own public
nodes are listed in ratspeak-core (`OFFICIAL_SERVERS` in
`crates/ratspeak-host/src/commands/interfaces.rs`, and the Connect sheet in
`dashboard/static/js/modals.js`):

| Name | Host | Port |
|---|---|---|
| Ruby | `1.ratspeak.org` | 4141 |
| Emerald | `2.ratspeak.org` | 4242 |
| Diamond | `3.ratspeak.org` | 4343 |

This runbook uses Diamond. Its documented limits: a ban for 50 remote peers
connected through one client, or more than 20 connections from one IP address.
Three test nodes are well inside both.

```bash
ratspeakctl join_official_server '{"id":"ratspeak-diamond","acceptLimits":true}'
ratspeakctl api_network_status | jq '{connected, reach_count, ways}'
ss -tnp 'dport = :4343'                          # one ESTABLISHED connection from ratspeakd
```

Any other public node works with
`ratspeakctl add_tcp_connection '{"args":{"host":"HOST","port":PORT,"name":"NAME"}}'`.
All three nodes must reach each other through it.

## 2. Install the fork (every node)

```bash
git clone <this fork> syncthing && cd syncthing
git checkout <branch under test>
contrib/ratspeak/install.sh                     # or: --binary /path/to/syncthing
```

The script:

- installs `~/.local/bin/syncthing-ratspeak`;
- generates keys and config in `~/.config/syncthing-ratspeak` (only if absent);
- pre-sets Ratspeak mode in a new config, so the first start never contacts
  discovery, relay or STUN servers (`--no-seed` to skip);
- writes and starts `syncthing-ratspeak.service` with
  `--home ~/.config/syncthing-ratspeak --gui-address 127.0.0.1:8385
  --no-browser --no-upgrade`, `After=`/`Wants=` on the Core unit.

It does not read or change an existing Syncthing install. If a stock Syncthing
already uses port 22000, the new config gets the next free port.

GUI: `http://127.0.0.1:8385/`. For a headless P, use an SSH tunnel:
`ssh -L 8385:127.0.0.1:8385 P`. Set a GUI user and password on first visit.

Shell helper for the REST calls below:

```bash
ST_KEY=$(sed -n 's:.*<apikey>\(.*\)</apikey>.*:\1:p' ~/.config/syncthing-ratspeak/config.xml)
st() { curl -fsS -H "X-API-Key: $ST_KEY" "http://127.0.0.1:8385/rest/$1" "${@:2}"; }
```

Remove with `contrib/ratspeak/uninstall.sh` (add `--purge` to delete keys and
config).

## 3. Ratspeak mode (every node)

1. Open the Ratspeak page. Mode should already be on (seeded by `install.sh`);
   if not, turn it on **(depends)**:
   `st ratspeak/mode -X POST -d '{"enabled":true}'`
   If the primary identity has a PIN, the page asks for it once. Use the page
   rather than the command line, so the PIN does not end up in shell history.
   Wrong PINs count toward Core's limit; ten in a row erase the identity.
2. Check the options:

   ```bash
   st config/options | jq '{globalAnnounceEnabled, localAnnounceEnabled, relaysEnabled, natEnabled, listenAddresses}'
   # expect four false values and "rat://local" in listenAddresses
   st system/status | jq 'has("discoveryEnabled"), .connectionServiceStatus'
   # expect false (key absent when both discovery types are off), and a "rat://local" listener without error
   ```

3. Check the status card **(depends)**: `st ratspeak/status | jq`. Expect Core
   reachable, shared instance reachable, a primary address equal to the one
   from step 1, a sync address, and identity source `derived` (or `fallback`
   on a Core without `derive_child_identity`).
4. Optional, to remove all remaining Syncthing-run endpoints: Settings ->
   General -> Anonymous Usage Reporting off, Settings -> Advanced -> Options ->
   `crashReportingEnabled` off.

## 4. Pairing (A with P, then B with P)

Follows the pairing flow in `SPEC.md`. Run once for A-P and once for B-P. A
and B do not pair with each other.

1. On A, Ratspeak page -> Add device: P's **primary** address and a name
   **(depends)**: `st ratspeak/pair -X POST -d '{"address":"<P primary>","name":"P"}'`
2. On P, the pairing message appears in any Ratspeak messenger on P's
   identity, with a six-character code. The request shows on P's Ratspeak page
   under pending (`st ratspeak/pending`).
3. On P, enter the code: `st ratspeak/approve -X POST -d '{"id":"<req_id>","code":"<CODE>"}'`
4. Both sides list the other under paired devices (`st ratspeak/paired`).
   Syncthing's device list shows the peer with one address, `rat://<32 hex>`.
5. No sync address was typed or pasted at any step.

## 5. Shared folder

1. On A: Add Folder, label `notes`, path `~/rs-notes`, Sharing tab: P. Put in
   a few `.txt` files and a KeePass vault `vault.kdbx`.
2. On P: accept the folder offer. Type Send & Receive, no ignore patterns, so P
   keeps a full copy. Optional: staggered file versioning on P.
3. On P: Edit folder `notes` -> Sharing -> add B.
4. On B: accept the folder offer.

## 6. Test checklist

Record pass/fail and timings for each item.

| # | Milestone item | Test | Pass when |
|---|---|---|---|
| T1 | Three nodes; always-on peer keeps a full copy | After step 5, compare `find ~/rs-notes -type f -exec sha256sum {} + \| sort` on A, P, B. | Identical on all three. P shows the folder Up to Date. |
| T2 | Clients need not be online together | Stop `syncthing-ratspeak` on B. On A, edit a note and add an entry to the vault (KeePassXC). Wait until P is Up to Date, then stop A. Start B. | B receives both changes from P while A is offline. `keepassxc-cli ls ~/rs-notes/vault.kdbx` on B shows the new entry. Repeat B -> P -> A. |
| T3 | TCP only, through a public transport node | On each node: `ss -tnp state established` and `st system/connections \| jq '.connections[] \| {address, type}'`. | Only `ratspeakd` holds a connection to the transport node. Peer addresses are `rat://...`. No TCP/QUIC connection between the nodes' IP addresses. |
| T4 | Discovery, relays, local discovery off; sync works | Step 3 checks, plus section 7 capture during T1/T2. | All four options false; no discovery, relay, STUN or LAN-announce traffic; T1 and T2 pass. |
| T5 | Pairing uses the real flow | Section 4. Negative checks: a wrong code three times cancels the request; reusing a code fails; a request from an address other than the one asked is rejected. | Matches the pairing rules in `SPEC.md`. |
| T6 | Reconnect and resume after a link drop | Section 8. | Syncthing reconnects without a restart and the transfer resumes; the file hash matches at the end. |

## 7. Confirm no Syncthing discovery or relay server is contacted

Stop any stock Syncthing on the node first, or its traffic will show up too.
Run the captures while doing T1 and T2, and through a restart of
`syncthing-ratspeak`.

Connections owned by the fork (the process name is truncated to
`syncthing-ratsp`):

```bash
watch -n 2 "ss -tunp | grep syncthing-ratsp"
# expect only 127.0.0.1 peers (Core's shared instance, port 37430)
```

DNS lookups:

```bash
sudo resolvectl monitor | grep -Ei 'syncthing\.net'          # systemd-resolved
# or
sudo tcpdump -lni any 'port 53' | grep -Ei 'syncthing\.net'
```

Expect no queries for `discovery-lookup.syncthing.net`,
`discovery-announce-v4.syncthing.net`, `discovery-announce-v6.syncthing.net`,
`relays.syncthing.net`, `_stun._udp.syncthing.net`, `upgrades.syncthing.net`.
`crash.syncthing.net` and `data.syncthing.net` appear only if crash or usage
reporting is on.

Syncthing's well-known ports:

```bash
sudo tcpdump -ni any 'udp port 21027 or tcp port 22067 or tcp port 22070 or udp port 3478'
```

Expect no packets (21027: local discovery, 22067/22070: relays, 3478: STUN).

From the API:

```bash
st system/discovery        # expect {}
st system/status | jq '.discoveryStatus // "off"'
```

## 8. Link drop and resume

1. On A, create a test file large enough to take a few minutes through the
   transport node, e.g. `head -c 20M /dev/urandom > ~/rs-notes/blob.bin`.
2. While P is pulling it (P's GUI shows Syncing), cut A's link. Either:

   ```bash
   # Core-level: pause the interface
   ratspeakctl pause_interface '{"args":{"name":"Diamond"}}'
   # or network-level: drop traffic to the transport node
   IP=$(getent ahostsv4 3.ratspeak.org | awk 'NR==1{print $1}')
   sudo nft add table inet rstest
   sudo nft add chain inet rstest out '{ type filter hook output priority 0; }'
   sudo nft add rule inet rstest out ip daddr "$IP" tcp dport 4343 drop
   ```

3. Watch P: `st system/connections | jq '.connections'` shows A disconnected.
   Record how long detection takes.
4. Restore the link: `ratspeakctl resume_interface '{"args":{"name":"Diamond"}}'`
   or `sudo nft delete table inet rstest`.
5. Watch P reconnect on its own (Syncthing redials every
   `reconnectionIntervalS`, 20 s by default) and finish the transfer. Record
   time to reconnect.
6. Check that the transfer resumed rather than restarted: P's
   `~/rs-notes/.syncthing.blob.bin.tmp` keeps its size across the drop, and
   P's log shows the pull continuing. Compare `sha256sum blob.bin` on A and P.

Holding a link open across a carrier switch is out of scope; a reconnect is
the expected behavior.

## 9. Troubleshooting

**Core not running or not reachable**

- `systemctl --user status ratspeakd`, `journalctl --user -u ratspeakd -e`.
- `ratspeakctl host_info` must answer. Exit code 1 means the host refused or
  could not be reached.
- Syncthing and Core must run as the same user and use the same profile
  (`RATSPEAK_DATA_DIR` or `--data-dir`).
- `<profile>/.ratspeak-host.off` means Core was turned off; turn it on from
  the Core app, or remove the file only if that is intended.
- `<profile>/.ratspeak-host.failure` holds the reason a host could not open
  the profile.

**Shared instance unreachable**

- `ratspeakctl api_network_ownership | jq` must show `mode: managed`,
  `share: true`, `status: ready`. `error` holds the reason otherwise.
- Developer Mode must be on to change ownership, and the active identity must
  be unlocked.
- `ss -ltnp '( sport = :37430 or sport = :37431 )'`: if another process holds
  these ports, stop it or move it.
- Restart order: `systemctl --user restart ratspeakd syncthing-ratspeak`.

**No path to a peer**

- Both nodes connected to the transport node:
  `ratspeakctl api_network_status | jq '{connected, ways}'` and
  `ss -tnp 'dport = :4343'`.
- The peer's sync destination announces on start and every 30 minutes.
  Restart `syncthing-ratspeak` on the peer to announce at once.
- The device address in Syncthing (`rat://<hash>`) must equal the peer's sync
  address on its status card. A mismatch means pairing stored a stale address;
  remove the device and pair again.
- A ban from the transport node shows as a refused or reset TCP connection to
  it. Check the documented limits above or switch to another public node.
- Pairing message never arrives: check the peer's messenger for the text. If
  it is missing, LXMF has no path to the peer's primary address yet; wait for
  its announce or trigger one with `ratspeakctl trigger_announce` on the peer.

**Port conflicts with a stock Syncthing**

- GUI: `127.0.0.1:8385` in use -> rerun `install.sh --gui-address 127.0.0.1:PORT`.
- Sync port: set by port probing when the config is generated. With Ratspeak
  mode on, peers connect over `rat://`, so a failed TCP/QUIC listener is only
  a log warning.
