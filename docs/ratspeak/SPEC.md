# Syncthing over Ratspeak

Status: draft. Linux only so far.

## Summary

This fork lets Syncthing reach its peers over Ratspeak (Reticulum) instead of
the internet-facing discovery and relay servers. It changes how devices find
and reach each other, and adds two optional ways to control which devices get
in. Device IDs, TLS, folders, sharing and the sync protocol are stock
Syncthing.

Syncthing already identifies a device by its key. It uses public servers only
to learn where that device is. Over Ratspeak the network routes to the key
itself, so no IP address is published and no third-party server learns which
devices sync with each other.

## Levels

Everything beyond level 0 is opt-in.

| Level | What it adds | State |
|---|---|---|
| 0 | Syncthing over Ratspeak. Devices are added the stock way, or with a six-character pairing code. | Built |
| 1 | Owner lock: a newly added device cannot connect until the owner approves it from their own Ratspeak app. | Built |
| 2 | Key rotation. | Planned |
| 3 | Emergency stop anchored outside the devices. | Planned |

## Requirements

A stock Ratspeak Core on the same machine with its shared Reticulum instance
turned on. Nothing else is needed from Core: no Core changes, no access to its
control channel, and no use of any Core identity or PIN.

## Components

```
Syncthing fork                               Ratspeak Core
  lib/connections/rat_{dial,listen}.go ┐
  lib/connections/gate.go              │
  lib/ratspeak/node   (Reticulum-Go) ──┼── shared Reticulum instance ── TCP, BLE, LoRa, ...
  lib/ratspeak/pairing                 │     (127.0.0.1:37430)
  lib/ratspeak/owner                   │
  lib/ratspeak/service, lib/api, GUI ──┘
```

Syncthing embeds a Reticulum node (Reticulum-Go) that opens no interfaces of
its own. It attaches to Core's shared instance and uses whatever interfaces
Core has. If the shared instance is not reachable, the node does not start.

## Identity and addresses

On first use Syncthing creates a random Ratspeak identity and stores it next
to `config.xml` (`ratspeak-sync.identity`, mode 0600). It is used for nothing
but this Syncthing instance and is not linked to any other Ratspeak identity.
Back it up with the Syncthing configuration; a device that loses it gets a new
address.

One identity, three destinations:

| Destination | Name | Used for | Announced |
|---|---|---|---|
| Sync | `ratspeak.sync.syncthing` | Syncthing connections | Always, every 30 minutes |
| Pairing | `ratspeak.sync.pair` | Code pairing | Only when a pairing code is shown |
| Messages | `lxmf.delivery` | Owner lock | Only while the owner lock is on |

- Device address in Syncthing: `rat://<32 hex sync address>`.
- Listen address: `rat://local`.
- **Ratspeak ID**: `<device ID>@<sync address>`. One string, shown as text and
  QR code, that holds everything another device needs to add this one.

Each `rat://` connection is a Reticulum link wrapped in Syncthing's own TLS,
exactly like a TCP connection. The device ID check is Syncthing's.

## Ratspeak mode

Turning the mode on sets:

| Option | Value |
|---|---|
| Global discovery | off |
| Local discovery | off |
| Relays | off |
| NAT traversal | off |
| Listen addresses | `rat://local` added |

The previous values are saved in `ratspeak-mode.json` and restored when the
mode is turned off.

## Adding a device

Three ways, all ending in an ordinary Syncthing device entry:

1. **Stock.** Add the device ID in Syncthing's own dialog and set its address
   to `rat://<sync address>`. An introducer works as usual and passes `rat://`
   addresses along.
2. **By Ratspeak ID.** Enter the other device's Ratspeak ID on the Ratspeak
   page. This fills in the device ID and address. The other device still has
   to add or accept this one, as in stock Syncthing.
3. **With a pairing code.** As 2, plus the code the other device is showing.
   Both devices add each other in one step.

New devices added on the Ratspeak page have introducer and auto-accept off.
An explicit local name takes priority. With the name left blank, an existing
label is preserved. A new paired device uses the name its peer advertises.

## Code pairing

The device to be added opens pairing and shows a random six-character code.
The other device connects to its pairing destination and both run SPAKE2
(RFC 9382, P-256) over the link, keyed by the code.

- The code never crosses the network. An attacker gets one online guess per
  attempt and nothing to test guesses against offline.
- A code is valid for one pairing, ten minutes, and three failed attempts.
  Pairing is closed unless someone opened it.
- The exchange is bound to the responder's sync address, so a code relayed to
  another device does not work.
- The initiator checks that the device that knows the code has the device ID
  from the Ratspeak ID it was given. If not, neither side adds the other.

Wire format on the link: an 8-byte preface, then frames of a 2-byte length,
a 1-byte type and a payload.

```
initiator                          responder
preface, share A  ───────────────▶
                  ◀───────────────  share B
confirm A         ───────────────▶
                  ◀───────────────  confirm B + sealed {device ID, name, sync address}
sealed {device ID, name, sync address} ─▶
                  ◀───────────────  done
```

The responder sends `done` (type 4, empty payload) after saving the device.
A failed save returns type 19. A missing acknowledgement leaves the remote
outcome uncertain. The initiator waits for `done` before saving locally and
reports success only after the local save also succeeds.

Confirmations are HMAC-SHA256 over the session key. Device details are sealed
with AES-256-GCM under keys derived from it.

The alphabet is `123456789ABCDEFGHJKMNPQRSTUVWXYZ` (no I, L, O or 0), the same
as Ratspeak Agent.

## Owner lock

With the lock on, the device has one owner: a Ratspeak address, typically the
messenger identity on the owner's phone. A device in the configuration that
the owner has not approved cannot connect, whatever way it was added and over
whatever transport. The connection service receives its gate at construction,
before any listener or dialer starts. The same gate remains active while the
Reticulum node restarts.

### Turning it on

- **With an address.** The owner's address is given when the lock is turned
  on (GUI, REST, or `--owner` in the install scripts).
- **By claim.** The lock is turned on without an owner. The device shows a
  code that changes every minute; whoever sends that code to the device's
  message address becomes the owner. Until then the device answers nothing:
  any message that is not the current code is dropped silently.

Devices already in the configuration when the lock is turned on stay approved.

### Approving a device

1. A device is added (any of the three ways) and tries to connect. The
   connection is closed after the hello exchange.
2. The locked device sends the owner the peer name, short device ID and
   approval code over LXMF.
3. The owner replies with the code. The device is approved and connects on its
   next attempt.

The code only says which request is meant. The approval counts because the
reply is a signed message from the owner's key. The signed reply is stored
with the approval.

### Owner commands

Sent as Ratspeak messages to the device's message address.

| Command | Effect |
|---|---|
| `/status` | Lock state and counts |
| `/devices` | Approved and waiting devices |
| `/revoke <name or ID>` | Remove the approval and the device from the configuration |
| `/unlock` | Turn the lock off |

### Rules

- Only messages with a valid signature from the owner's address are acted on.
  The owner's public key is recorded on first contact and must not change.
- Messages from anyone else get no answer.
- Once the lock has an owner it cannot be turned off, re-pointed, or bypassed
  by turning Ratspeak mode off from the local GUI or REST API. Only `/unlock`
  from the owner does that.
- A message is acted on once; its ID is remembered.
- Limits: three wrong claim codes block a sender for ten minutes; ten wrong
  claim codes from any senders pause claiming for ten minutes; at most 8
  requests wait at a time; a request is valid for 24 hours; a revoked device
  is not asked about again for 24 hours; outgoing messages are paced.
- If the lock's state file cannot be read, all connections are held.
- Claims, approvals, revocations and unlocks take effect after the owner
  state is saved. A failed write keeps the prior policy and sets
  `owner.error`. Removal from Syncthing follows a saved revocation.

### Request delivery

The device sends single-packet LXMF requests without network storage.
A failed submission is retried after one minute. The `sent` flag records
local submission. Delivery to the owner's app remains unconfirmed until
the owner responds.

A pending request gets up to three reminders with the same code. The
delays after successive successful submissions are five minutes, one hour
and six hours. The schedule survives restarts. Approval, revocation, unlock
or the original 24-hour expiry ends reminders.

### What it does not cover

- Someone who can write files on the device can delete the lock's state. The
  lock protects against the network, introducers and casual local approval,
  not against a compromised device.
- Each locked device asks its owner separately, and `/revoke` applies to the
  device it is sent to. Sharing one approval across devices is not built yet.
- One owner per device.

## REST API

All under `/rest/ratspeak/`, with Syncthing's usual authentication.

| Method | Path | Body | Result |
|---|---|---|---|
| GET | `status` | | Mode, addresses, Ratspeak ID, pairing and owner lock state |
| POST | `mode` | `{"enabled": bool}` | Status |
| POST | `device` | `{"id": "<Ratspeak ID>", "name": "...", "code": "..."}` | The stored name and address. `paired` requires both saves to succeed |
| POST | `pairing` | `{"open": bool}` | Pairing state with the code |
| POST | `owner` | `{"enabled": bool, "owner": "<address>"}` | Status |

Errors: 400 for bad input or a wrong code, 403 when only the owner may do it,
503 when the requested operation needs an unavailable node, and 500 for a
failed configuration write or missing pairing confirmation.

## Files

Next to `config.xml`:

| File | Content |
|---|---|
| `ratspeak-sync.identity` | The device's Ratspeak identity |
| `ratspeak-mode.json` | Options to restore when the mode is turned off |
| `ratspeak-owner.json` | Owner lock state; absent while the lock is off |

## Changes to stock Syncthing

- `lib/connections`: the `rat://` dialer and listener, and one hook that asks
  an optional gate whether a configured device may connect.
- `lib/api`: the `/rest/ratspeak/` routes.
- `lib/syncthing`: starts the Ratspeak service.
- GUI: a Ratspeak page under Actions, and `rat` as a connection type.

## Privacy

- With Ratspeak mode on, Syncthing contacts no discovery, relay or STUN
  server. Usage reporting, crash reporting and upgrade checks are separate
  options.
- Core's shared instance is a local TCP port without authentication. Any
  program on the machine can use Core's interfaces through it. This is how
  Core's sharing works and is why Core keeps it behind Developer Mode.
- The sync address is announced on the Ratspeak network. It is not linked to
  an IP address or to another Ratspeak identity.

## Testing

- The `rat://` transport has been run between three Linux devices over
  Bluetooth and TCP.
- Local integration checks use two Linux Syncthing processes, Python Reticulum
  and signed messages generated with rsLXMF. They cover pairing, claim,
  approval, a file transfer, revocation and unlock.
- End-to-end testing with the Android app and stock Core remains pending.

## Not built yet

- Android.
- Sharing one owner approval across all of the owner's devices.
- Key rotation and an emergency stop (levels 2 and 3).
- Store-and-forward delivery of owner messages.
