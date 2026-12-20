# Syncthing over Ratspeak: runbook (Linux)

How to install the fork, connect devices, use a pairing code and the owner
lock, and check the result. Design and protocol details are in `SPEC.md`.

The fork installs as a second, independent Syncthing instance
(`syncthing-ratspeak`, GUI on `127.0.0.1:8385`). An existing Syncthing install
is not read or changed.

## Quick start

On each device, from a clone of this fork:

```bash
contrib/ratspeak/setup.sh --name my-device          # builds and runs Core too
# or, when Ratspeak Core already runs with its shared instance on:
contrib/ratspeak/setup.sh --existing-core
```

Then open `http://127.0.0.1:8385/`, set a GUI password, and go to
Actions > Ratspeak. Sections 3 to 5 cover the rest.

## 1. Prerequisites

- Linux with systemd user sessions, `git`, `ss` (iproute2), `curl`.
- Go 1.21 or newer (it fetches the version named in `go.mod`), or a prebuilt
  binary of this fork.
- Ratspeak Core on the same machine. Building Core requires Rust, `jq` and
  the native development packages used by Core.
- Install `jq` for `--owner` and for the status checks below.

## 2. Ratspeak Core

Syncthing needs one thing from Core: its shared Reticulum instance, a local
port (`127.0.0.1:37430`) through which other programs use Core's interfaces.
`setup.sh` turns it on. By hand:

```bash
ratspeakctl set_developer_mode '{"enabled":true}'
ratspeakctl set_network_ownership '{"args":{"mode":"managed","share":true}}'
ratspeakctl api_network_ownership | jq '{mode, share, status, endpoint}'
# expect: mode "managed", share true, status "ready"
ss -ltn '( sport = :37430 )'                      # listening on 127.0.0.1
```

Core must also have a way to reach the other devices: a shared public
transport node, Bluetooth, LoRa, or a local network. Ratspeak's public nodes:

| Name | Id | Host | Port |
|---|---|---|---|
| Ruby | `ratspeak-ruby` | `1.ratspeak.org` | 4141 |
| Emerald | `ratspeak-emerald` | `2.ratspeak.org` | 4242 |
| Diamond | `ratspeak-diamond` | `3.ratspeak.org` | 4343 |

```bash
ratspeakctl join_official_server '{"id":"ratspeak-diamond","acceptLimits":true}'
```

The public nodes have connection limits; see Ratspeak's documentation.

If Core does not run as a systemd user unit named `ratspeakd.service`, pass
`--core-unit NAME` to `install.sh`. The dependency is optional, so a missing
unit only means Syncthing may start before Core and retry.

## 3. Install

`setup.sh` does all of this. To install only the Syncthing part:

```bash
go run -mod=readonly build.go assets
go build -mod=readonly -o bin/syncthing-ratspeak ./cmd/syncthing
contrib/ratspeak/install.sh --binary bin/syncthing-ratspeak
```

A new install starts with Ratspeak mode on, so it never contacts Syncthing's
discovery or relay servers. Check on the Ratspeak page, or:

```bash
st() { curl -fsS -H "X-API-Key: $(sed -n 's|.*<apikey>\(.*\)</apikey>.*|\1|p' \
  ~/.config/syncthing-ratspeak/config.xml)" "http://127.0.0.1:8385/rest/$1"; }
st ratspeak/status | jq '{enabled, sharedInstanceReachable, id}'
```

`id` is this device's Ratspeak ID.

To remove: `contrib/ratspeak/uninstall.sh` (add `--purge` to delete its keys
and configuration too).

## 4. Connect two devices

Pick one.

**With a pairing code** (one step, both devices add each other):

1. On device A: Ratspeak page > Show a Pairing Code.
2. On device B: Ratspeak page > Add Device. Enter A's Ratspeak ID and the
   code.

The code works once, for ten minutes, and closes after three wrong tries.
The optional name on device B is a local label for device A. Leave it blank
to use an existing label or the peer's advertised name.

**Without a code:**

1. On device B: Add Device with A's Ratspeak ID.
2. On device A: add B the same way, or accept B when Syncthing shows it as a
   new device.

**The stock way:** add the device ID in Syncthing's own dialog and set the
address to `rat://<sync address>`. An introducer passes these addresses on, so
adding one always-on device as introducer connects the rest.

Then share folders as usual.

## 5. Owner lock (optional)

With the lock on, a newly added device cannot connect until the owner approves
it from their own Ratspeak app, for example the messenger on their phone.

Turn it on, either:

- At install: `contrib/ratspeak/setup.sh --owner <owner's Ratspeak address>`
  (also accepted by `install.sh`).
- On the Ratspeak page: Owner Lock > Turn On Owner Lock, with the owner's
  address.
- On the Ratspeak page without an address. The page then shows a code and the
  device's message address. Send the code to that address from the Ratspeak
  app that should own the device.

From then on:

| The owner sends | The device does |
|---|---|
| the code from a request | approves that device |
| `/status` | reports the lock state |
| `/devices` | lists approved and waiting devices |
| `/revoke <name or ID>` | removes that device |
| `/unlock` | turns the lock off |

The first connection attempt triggers a request with the device name, short
ID and approval code. Check the ID before replying. The installer verifies
the owner address through the local REST API. Send `/status` from the owner
app to confirm two-way messaging.

Notes:

- The device only answers its owner.
- The lock cannot be turned off from the device once it has an owner. If the
  owner's identity is lost, stop Syncthing and delete `ratspeak-owner.json`
  from its configuration directory.
- Each locked device asks its owner on its own. With the lock on three
  devices, adding a fourth produces up to three requests.
- Installers and agents can set the owner address. They should not be given,
  or asked to relay, pairing or claim codes: the code is how a person shows
  they are at the device.

## 6. Checks

Files arrive: create a file in a shared folder and compare
`sha256sum` on both devices.

Peers are reached over Ratspeak:

```bash
st system/connections | jq '.connections[] | select(.connected) | {address, type}'
# expect addresses that are 32 hex characters and type "rat-client" or "rat-server"
```

Nothing else is contacted (stop any stock Syncthing first):

```bash
ss -tunp | grep syncthing-ratsp
# expect only 127.0.0.1 peers (Core's shared instance, port 37430)
sudo tcpdump -ni any 'udp port 21027 or tcp port 22067 or tcp port 22070 or udp port 3478'
# expect no packets (local discovery, relays, STUN)
st system/discovery            # expect {}
```

After a link drop Syncthing reconnects on its own and continues the transfer.
A link is not kept open across a change of carrier; a reconnect is expected.

## 7. Troubleshooting

**The Ratspeak page shows an error, or no Ratspeak ID**

- Core is not running, or its shared instance is off. Run the checks in
  section 2, then wait: Syncthing retries on its own.
- `ss -ltnp '( sport = :37430 )'`: if another program holds the port, stop it.
- `journalctl --user -u syncthing-ratspeak -e` shows the reason.

**No path to a device**

- Both devices need a common route: the same public node, the same local
  network, or radios in range.
- A device announces its sync address on start and every 30 minutes. Restart
  `syncthing-ratspeak` on the other device to announce at once.
- The address stored for the device (`rat://...`) must match the sync address
  in its Ratspeak ID. If the device lost its identity file it has a new
  address; add it again.

**Pairing fails**

- If pairing closed or the code expired, show a new code. This also announces
  the pairing address again if a route was missing.
- If the device IDs differ, copy the ID from the device displaying the code.
- If confirmation is lost, check both device lists. The remote device may have
  saved its entry. Add any missing entry by Ratspeak ID or use a fresh code.
- If either device reports a save failure, check free space and write access
  to its configuration directory before retrying.

**The owner gets no request, or the device does not answer**

- Check that the devices have a route and have received each other's
  announces. Restarting `syncthing-ratspeak` sends a fresh announce.
- The Ratspeak page shows when a request has been submitted locally.
  Failed sends retry after one minute. The network stores no copy.
- Unanswered requests get up to three reminders, with delays of five
  minutes, one hour and six hours after successive sends. Use `/devices`
  to retrieve pending codes at any time during the 24-hour request window.
- If the owner state cannot be saved, the previous policy remains active.
  Check `owner.error` in `st ratspeak/status`, restore write access and
  resend the command. For an unclaimed lock, use the current claim code.

**A device stays disconnected with the lock on**

- Check `journalctl --user -u syncthing-ratspeak` for pending approval,
  an unclaimed lock or a revoked device.

**Port conflict with another Syncthing**

- GUI: rerun `install.sh --gui-address 127.0.0.1:PORT`.
- Sync port: with Ratspeak mode on, peers connect over `rat://`, so a failed
  TCP or QUIC listener is only a log warning.
