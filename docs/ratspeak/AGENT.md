# Install Syncthing over Ratspeak with a coding agent

This file is written for a coding agent (Claude Code, Codex and similar)
running on a Linux machine. To use it, tell your agent:

> Follow docs/ratspeak/AGENT.md in https://github.com/ChazSchmidt/syncthing
> (branch ratspeak-owner-lock) to set up this machine.

A person without an agent can run `contrib/ratspeak/setup.sh` instead.

Status: experimental. Expect to fix build issues on first run.

## Rules for the agent

- Report to the user after each section and stop when a step needs them.
- Do not change an existing Syncthing install or its configuration. This fork
  installs separately as `syncthing-ratspeak` with its own configuration
  directory and GUI port.
- Do not change an existing Ratspeak Core profile. If Ratspeak Core is already
  running, ask the user whether to use it (`--existing-core`). Two Cores
  conflict on ports 37430 and 37431.
- Syncthing uses its own Ratspeak identity. Never ask for, type or store the
  PIN of any Ratspeak identity; nothing here needs one.
- Do not handle codes. A pairing code or a claim code shows that a person is
  at the device. Do not read one out of the API to pass it on, and do not
  enter one for the user. Tell the user where the code is shown and let them
  use it.
- You may set the owner address the user gives you (`--owner`). After that the
  device takes approvals only from that address, and you cannot turn the lock
  off. Tell the user so before you set it.
- Keep code changes on a local branch and summarize them. Push or open a pull
  request only if the user asks.

## 1. Get the code and read the docs

```bash
git clone -b ratspeak-owner-lock https://github.com/ChazSchmidt/syncthing
cd syncthing
```

Read `docs/ratspeak/SPEC.md` and `docs/ratspeak/RUNBOOK.md`. The runbook is
the reference for every step below.

## 2. Build and test

Use the Go version named in `go.mod`.

```bash
go mod tidy
go run build.go assets   # generates the embedded GUI (lib/api/auto)
go build -o bin/syncthing-ratspeak ./cmd/syncthing
go test ./lib/ratspeak/... ./lib/api/ ./lib/connections/ ./lib/syncthing/
```

If `go.mod` or `go.sum` changed, say so in your report. Fix build or test
failures on a local branch and list them.

## 3. Install

Ask the user:

- Is Ratspeak Core already running on this machine? If so, use
  `--existing-core`.
- Should this device have an owner lock, and what is the owner's Ratspeak
  address? If so, pass `--owner`.

```bash
contrib/ratspeak/setup.sh --name <device name> [--existing-core] [--owner <address>]
```

Check the result with the status command in RUNBOOK.md section 3 and report
the device's Ratspeak ID to the user. The ID is not a secret.

## 4. Connect devices

Follow RUNBOOK.md section 4. You can add a device by its Ratspeak ID through
the REST API:

```bash
curl -fsS -X POST -H "X-API-Key: $KEY" -d '{"id":"<Ratspeak ID>","name":"<name>"}' \
  http://127.0.0.1:8385/rest/ratspeak/device
```

Adding without a code needs the same on the other device. If the user wants
one-step pairing, they show the code on one device and type it on the other
themselves.

With an owner lock, tell the user that a request is on its way to the owner's
Ratspeak app and that the device connects after they reply to it.

## 5. Test and report

Run the checks in RUNBOOK.md section 6. Report:

- pass or fail for each check;
- build fixes made, if any;
- anything that did not match SPEC.md or RUNBOOK.md.
