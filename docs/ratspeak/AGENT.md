# Install and test Ratspeak mode with a coding agent

This file is written for a coding agent (Claude Code, Codex and similar) running
on a Linux machine. To use it, tell your agent:

> Follow docs/ratspeak/AGENT.md in https://github.com/ChazSchmidt/syncthing
> (branch ratspeak-sync/transport) to set up this machine as node P.

Use role `P` for the always-on peer and `A` or `B` for clients. The test needs
at least two machines (P and one client); the full test uses three.

Status: experimental. Expect to fix build issues on first run.

## Rules for the agent

- Report to the user after each section and stop when a step needs them.
- Do not change an existing Syncthing install or its config. This fork installs
  separately as `syncthing-ratspeak` with its own config directory and GUI port.
- Do not change an existing Ratspeak Core profile. If Ratspeak Core is already
  installed or running, ask the user before continuing: the test needs a
  separate identity, and two Cores conflict on ports 37430/37431.
- Never type, store or guess a Ratspeak PIN, and never approve a pairing code.
  The user does both in the browser. Ten wrong PINs in a row erase an identity.
- Keep any code changes on a local branch and summarize them. Push or open a
  pull request only if the user asks.

A person without an agent can run `contrib/ratspeak/setup.sh` instead; it
performs sections 1 to 5 in one go.

## 1. Get the code

In a working directory, for example `~/src`:

```bash
git clone -b ratspeak-sync/transport https://github.com/ChazSchmidt/syncthing
git clone -b ratspeak-sync/derive-child-key https://github.com/ChazSchmidt/ratspeak-core
for r in rsReticulum rsLXMF rsLXST lrgp-rs; do git clone https://github.com/ratspeak/$r; done
```

Core builds against these sibling checkouts. Check each out at the revision
pinned in `ratspeak-core/.github/workflows/ci.yml` (`RATSPEAK_RSRETICULUM_REF`,
`RATSPEAK_RSLXMF_REF`, `RATSPEAK_RSLXST_REF`, `RATSPEAK_LRGP_REF`).

Read `syncthing/docs/ratspeak/SPEC.md` and `syncthing/docs/ratspeak/RUNBOOK.md`.
The runbook is the reference for every step below.

## 2. Build Ratspeak Core

```bash
cd ratspeak-core
cargo build --release -p ratspeak-host --bin ratspeakd --bin ratspeakctl
cargo test -p ratspeak-host derive_child
install -m 755 target/release/ratspeakd target/release/ratspeakctl ~/.local/bin/
```

If the build cannot be fixed quickly, ask the user whether to use the official
`ratspeakd` release instead. Sync still works; Syncthing then uses a random sync
identity instead of one derived by Core.

## 3. Build the Syncthing fork

Use the Go version named in `go.mod`.

```bash
cd syncthing
go mod tidy
go run build.go assets   # generates the embedded GUI (lib/api/auto)
go build ./cmd/syncthing
go test ./lib/ratspeak/... ./lib/api/ ./lib/connections/ ./lib/syncthing/
```

## 4. Set up Core

Follow RUNBOOK.md section 1:

- user unit `ratspeakd.service`;
- a new primary identity named `node-<role>`;
- managed network mode with the shared instance on;
- a TCP connection to a public Ratspeak transport node.

Report this node's primary address to the user. They need it to pair nodes.

## 5. Install and enable Ratspeak mode

```bash
contrib/ratspeak/install.sh --binary ./syncthing
```

Then follow RUNBOOK.md sections 2 and 3. If the Ratspeak page asks for a PIN,
hand over to the user.

## 6. Pair and share

Follow RUNBOOK.md sections 4 and 5. Clients pair with P only.

- On a client: send the pairing request to P's primary address (from the user).
- On P: tell the user a request is pending. The user reads the code in their
  Ratspeak messenger and enters it on P's Ratspeak page.
- Share a test folder of text files and a KeePass vault, as in section 5.

## 7. Test and report

Run the RUNBOOK.md section 6 checklist items that apply to this node, plus
sections 7 and 8. Report:

- pass or fail for each item, with timings;
- build fixes made, if any;
- anything that did not match SPEC.md or RUNBOOK.md.
