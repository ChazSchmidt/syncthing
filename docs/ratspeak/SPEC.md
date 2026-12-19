# Syncthing over Ratspeak

Status: draft.

## Summary

This fork adds an optional Ratspeak mode to Syncthing. When enabled, Syncthing
stops using global discovery, relays and local discovery, and reaches peers over
Reticulum through a Ratspeak Core instance running on the same machine.

Syncthing already identifies devices by key (the device ID). It uses public
servers only to learn where a device is. Ratspeak mode replaces that lookup with
Reticulum's identity-based routing, so no IP address is published and no
third-party server sees which devices sync with each other.

## Goals

- One modified Syncthing binary with a Ratspeak settings page.
- No bundled network stack. Syncthing uses the Ratspeak Core already running on
  the machine, so several Ratspeak apps can share one Core.
- Minimal changes to Syncthing. Its device IDs, TLS and sync protocol are
  unchanged.

## First milestone

- Three Linux nodes: two clients and one always-on peer that keeps a full copy
  of the shared folder.
- TCP links only, through a public Reticulum transport node.
- Global discovery, relays and local discovery disabled; sync still works.
- Pairing uses the flow below.
- After a link drop, Syncthing reconnects and resumes from the last good block.

Bluetooth, LoRa, Android and key rotation come later.

## Design

### Components

```
Syncthing fork                                Ratspeak Core (ratspeakd)
  lib/connections/rat_{dial,listen}.go  ┐       host socket (client kind: cli)
  lib/ratspeak/node      (Reticulum-Go) ├─ shared Reticulum instance
  lib/ratspeak/coreclient ──────────────┼─ host socket
  lib/ratspeak/pairing                  │       interfaces: TCP, BLE, LoRa, ...
  lib/api + GUI: Ratspeak page ─────────┘
```

- **Traffic.** Core's host API carries messages, not streams. Syncthing embeds
  Reticulum-Go and attaches to Core's shared Reticulum instance (enabled in
  Core's managed network mode), so it uses Core's interfaces. Syncthing wraps
  each connection in its own TLS, so the Reticulum link only needs to be a
  reliable byte stream.
- **Control.** Syncthing connects to Core's host socket as a `cli` client (same
  OS user) to read the active identity, derive the sync identity, and send and
  receive pairing messages.
- **Addresses.** New URL scheme `rat`. Device address `rat://<32 hex
  destination hash>`; listen address `rat://local` (`rat://` does not survive URL parsing).

### Identity

- Each device has a primary Ratspeak identity in Core and a separate **sync
  identity** used only for Syncthing traffic. Only the sync identity announces.
- The sync identity is derived by Core from the primary identity
  (`derive_child_identity`, below), so nothing extra needs backing up. If Core
  lacks the command, or the primary identity is a hardware identity, Syncthing
  creates a random identity in its config directory.
- The key is stored as `ratspeak-sync.identity` (mode 0600) in the config
  directory, next to `ratspeak-sync.identity.source` for a derived key. Once
  the file exists it is used as is, so the sync address does not change.
- The Syncthing device ID is untouched. The link between a device ID and its
  sync address is exchanged in signed messages during pairing.
- The sync destination (app `ratspeak`, aspects `sync`, `syncthing`) announces
  on start and every 30 minutes.

### Core addition: `derive_child_identity`

Additive command for Core's 1.x API, intended for upstream.

- Input `{ "label", "passcode"?, "confirmed"? }`; reply `{ "label",
  "private_key_base64", "identity_hash" }`.
- Like Core's key exports, it needs the identity's passcode when the identity
  has one, otherwise `confirmed: true`. Syncthing asks for the passcode once,
  when Ratspeak mode is turned on, and stores the derived key; it never stores
  the passcode.
- Turning the mode on is the confirmation, so Syncthing always sends
  `confirmed: true`, plus the passcode when the user gave one. A missing or
  wrong passcode returns `unauthorized` (with `tries_left` when few remain);
  Syncthing passes this to the GUI and never retries on its own, since Core
  erases the identity after ten wrong passcodes in a row.
- Label: 1–128 bytes of printable ASCII. Syncthing uses
  `syncthing/<device-id>`.
- `child = HKDF-SHA256(ikm = active identity's 64-byte private key,
  salt = "ratspeak/child-identity/v1", info = label, L = 64)`, in the same
  layout as a Reticulum private key (X25519 || Ed25519 seed). Deterministic per
  primary and label.
- Returns key material, so it is limited to `cli` and `network_app` clients.

### Pairing

Users only handle primary Ratspeak addresses. Sync addresses are exchanged in
the background.

1. On device A, the user enters device B's primary Ratspeak address and a name.
2. A sends an LXMF message from its primary identity to B's: readable text with
   a six-character code, plus a payload `{v:1, type:"pair_req", req_id,
   device_id, sync_addr, device_name, code}`. The payload goes in an LXMF custom
   field if Core supports it, otherwise as a final text line
   `ratspeak-sync:v1:<base64url(json)>`.
3. B's Syncthing sees the message through Core's `lxmf_message` events and lists
   it as pending. The stock Ratspeak messenger shows the text, so no messenger
   change is needed.
4. The user enters the code on B's Ratspeak page. B adds device A and replies
   with `{v:1, type:"pair_ack", req_id, device_id, sync_addr, device_name}`.
5. A checks that the ack matches its request and came from the address it asked,
   then adds device B.
6. Folders are shared through Syncthing's normal UI.

Rules: accept pairing messages only with a valid sender signature (if Core does
not report signature validity, show a warning). Requests expire after 24 hours,
codes are single use, and three wrong codes cancel a request.

Core only delivers `lxmf_message` events that arrive after a client
subscribes. So that requests sent while Syncthing was stopped are not lost,
Syncthing reads recent pairing messages with `api_search_messages` after it
subscribes. A request keeps the expiry of its original message, and a request
that was approved, denied or cancelled is not added again.

### Ratspeak mode

Turning it on sets `globalAnnounceEnabled`, `localAnnounceEnabled`,
`relaysEnabled` and `natEnabled` to false and adds `rat://local` to the listen
addresses. Turning it off restores the previous values.

Turning it on first sets up the sync identity. If Core needs the identity's
PIN, the mode stays off and the Ratspeak page shows a one-time PIN field.
If the mode is already on at startup (for example set by `install.sh`) and
the PIN is needed, the status reports `pinRequired` and the page shows the
same field.

While the mode is on, Syncthing starts in this order: Core connection, sync
identity, Reticulum node, `rat://` connections, pairing. Turning it off stops
them in reverse order. When the Core connection drops, pairing restarts on a
new connection; the node keeps running.

### REST and GUI

REST under `/rest/ratspeak/`, using Syncthing's API auth: `GET status`,
`POST mode`, `POST pair`, `GET pending`, `POST approve`, `POST deny`,
`GET paired`.

`POST mode` takes `{"enabled": bool, "passcode"?: string}`. When Core needs
the PIN or refuses it, the reply is a 400 with
`{"error", "pinRequired": true, "wrongPIN"?, "triesLeft"?}`.

The Ratspeak page shows Core and shared-instance status, the device's primary
address with a QR code, an Add device form, pending requests with a code field,
and paired devices.

### Go interfaces

```go
// lib/ratspeak
type ChildDeriver interface {
    DeriveChildIdentity(ctx context.Context, label string) ([]byte, error)
}

// lib/ratspeak/node
type NodeConfig struct {
    SharedInstance   string // empty: auto-detect from Core's config
    IdentityPath     string // fallback identity file
    IdentityLabel    string
    Deriver          ChildDeriver
    AnnounceInterval time.Duration
}
type Node interface {
    SyncAddress() string
    Dial(ctx context.Context, destHash string) (net.Conn, error)
    Listen() (net.Listener, error)
    Announce() error
    Close() error
}
func Start(ctx context.Context, cfg NodeConfig) (Node, error)

// lib/ratspeak/coreclient
type Client interface {
    ActiveIdentity(ctx context.Context) (lxmfAddress, displayName string, err error)
    DeriveChildIdentity(ctx context.Context, label string) ([]byte, error)
    SendMessage(ctx context.Context, to, text string, payload []byte) error
    Messages(ctx context.Context) (<-chan InboundMessage, error)
    Close() error
}
type InboundMessage struct {
    From, Text, Hash string
    Payload          []byte
    SignatureValid   *bool // nil if Core does not report it
    Received         time.Time
}
// *Conn also has:
//   Identity(ctx) (Identity, error) // address, display name, hardware flag
//   DeriveChildIdentityWithAuth(ctx, label string, passcode []byte, confirmed bool) ([]byte, error)
//   RecentPayloadMessages(ctx) ([]InboundMessage, error) // startup catch-up

// lib/ratspeak/pairing
type Service interface {
    Status() Status
    RequestPair(ctx context.Context, peerAddress, peerName string) (Request, error)
    Pending() []Request
    Approve(ctx context.Context, reqID, code string) error
    Deny(reqID string) error
    Paired() []PairedDevice
}

// lib/ratspeak/service: the supervisor service and the API backend.
func New(cfg config.Wrapper, apiSvc BackendSetter, appVersion string) *Service
```

## Install

Quick start on a Linux node, from a clone of this branch:

```bash
contrib/ratspeak/setup.sh --name node-p
```

It builds Ratspeak Core and this fork, runs Core with its own profile,
connects to a public Ratspeak transport node and installs Syncthing with
Ratspeak mode on. Pairing and any PIN are done in the GUI.

`contrib/ratspeak/install.sh` builds the fork, installs it as
`syncthing-ratspeak` with its own config directory and GUI port, and adds a
systemd user unit that starts after ratspeakd. It does not touch an existing
Syncthing install. See `RUNBOOK.md` for a three-node test, and `AGENT.md`
to have a coding agent do the setup.

## Privacy

Compared with stock Syncthing:

- No device ID is published with an IP address.
- No discovery or relay server learns which devices sync together.
- Sync identities are separate from primary identities, so announces do not
  reveal the owner's primary address.

Limits: a transport node can see connection timing and volume, and Reticulum
announces show that a sync destination exists.

## Future work

- **Key rotation.** A device can rotate its sync identity and send the new
  address to paired devices without re-pairing. Stock Syncthing device IDs are
  long-lived.
- Per-share identities, so different peers can't link shares to one owner.
- Bluetooth and LoRa links through Core's interfaces.
- Android.
- A scoped Core capability that lets an app own one address and send and
  receive on it without key access, so Syncthing needs neither `cli` access nor
  the shared instance.
- An approve button in the messenger instead of typed codes.

## Open questions

- Core's shared-instance endpoint on Linux (TCP vs abstract socket) and
  Reticulum-Go compatibility.
- Whether `send_lxmf_message` supports custom fields and whether
  `lxmf_message` events report signature validity.
- Startup catch-up relies on `api_search_messages`, which returns at most 50
  matches and only messages still in Core's history.
- Throughput through a public transport node.
