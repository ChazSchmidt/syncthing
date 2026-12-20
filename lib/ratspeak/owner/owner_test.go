// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package owner

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/ratspeak/code"
)

const (
	ownerAddr    = "00112233445566778899aabbccddeeff"
	strangerAddr = "ffeeddccbbaa99887766554433221100"
	devOld       = "OLDOLDO-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA"
	devNew       = "NEWNEWN-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB"
)

var (
	ownerKey    = []byte("owner public key")
	strangerKey = []byte("stranger public key")
)

type env struct {
	t    *testing.T
	l    *Lock
	path string

	mu      sync.Mutex
	now     time.Time
	sent    []outgoing
	sendErr error
	devices []Device
	removed []string
	msgs    int
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{
		t:    t,
		path: filepath.Join(t.TempDir(), "owner.json"),
		// UTC, so that times read back from the state file compare equal
		// to the ones in memory in any local time zone.
		now:     time.Unix(1_800_000_000, 0).UTC(),
		devices: []Device{{ID: devOld, Name: "Server"}},
	}
	e.open()
	return e
}

func (e *env) open() {
	e.t.Helper()
	l, err := Open(Config{
		Path: e.path,
		Send: func(_ context.Context, to, text string) error {
			e.mu.Lock()
			defer e.mu.Unlock()
			if e.sendErr != nil {
				return e.sendErr
			}
			e.sent = append(e.sent, outgoing{to, text})
			return nil
		},
		DeviceName: func() string { return "Laptop" },
		Devices: func() []Device {
			e.mu.Lock()
			defer e.mu.Unlock()
			return append([]Device(nil), e.devices...)
		},
		RemoveDevice: func(id string) error {
			e.mu.Lock()
			defer e.mu.Unlock()
			e.removed = append(e.removed, id)
			return nil
		},
		Now: func() time.Time {
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.now
		},
		Rand: rand.Reader,
	})
	if err != nil {
		e.t.Fatal(err)
	}
	e.l = l
}

func (e *env) advance(d time.Duration) {
	e.mu.Lock()
	e.now = e.now.Add(d)
	e.mu.Unlock()
}

// say delivers a verified message and returns what was sent in answer.
func (e *env) say(from string, key []byte, text string) []string {
	e.t.Helper()
	e.mu.Lock()
	e.msgs++
	id := fmt.Sprintf("msg-%d", e.msgs)
	e.mu.Unlock()
	e.l.Handle(Message{ID: id, From: from, FromKey: key, Verified: true, Text: text, Packed: []byte("packed " + id)})
	return e.flush()
}

func (e *env) flush() []string {
	e.l.flush(context.Background())
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for _, o := range e.sent {
		if o.to != ownerAddr {
			e.t.Fatalf("message sent to %s", o.to)
		}
		out = append(out, o.text)
	}
	e.sent = nil
	return out
}

func (e *env) claimCode() string {
	return e.l.Status().ClaimCode
}

func TestOffByDefault(t *testing.T) {
	e := newEnv(t)
	if err := e.l.Allow(devNew, "Phone"); err != nil {
		t.Fatal(err)
	}
	if got := e.say(ownerAddr, ownerKey, "/status"); got != nil {
		t.Fatalf("answered while off: %q", got)
	}
	if st := e.l.Status(); st.Enabled || st.ClaimCode != "" {
		t.Fatalf("%+v", st)
	}
}

func TestClaimWithCode(t *testing.T) {
	e := newEnv(t)
	if err := e.l.Enable(""); err != nil {
		t.Fatal(err)
	}
	// Existing devices stay; new ones wait, and nobody can be asked yet.
	if err := e.l.Allow(devOld, "Server"); err != nil {
		t.Fatal(err)
	}
	if err := e.l.Allow(devNew, "Phone"); !errors.Is(err, ErrNoOwner) {
		t.Fatalf("got %v", err)
	}
	c := e.claimCode()
	if len(c) != code.Len {
		t.Fatalf("claim code %q", c)
	}
	// Anything that is not the code gets no answer.
	for _, text := range []string{"hello", "/status", "my code is " + c, ""} {
		if got := e.say(strangerAddr, strangerKey, text); got != nil {
			t.Fatalf("%q answered: %q", text, got)
		}
	}
	// An unverified message with the right code does nothing.
	e.l.Handle(Message{ID: "u1", From: ownerAddr, FromKey: ownerKey, Text: c})
	e.l.Handle(Message{ID: "u2", From: ownerAddr, Verified: true, Text: c})
	if e.l.Status().Owner != "" {
		t.Fatal("claimed by an unverified message")
	}

	got := e.say(ownerAddr, ownerKey, strings.ToLower(code.Format(c)))
	if len(got) != 1 || !strings.HasPrefix(got[0], "You now own Laptop.") || len(got[0]) > MaxText {
		t.Fatalf("got %q", got)
	}
	st := e.l.Status()
	if st.Owner != ownerAddr || !st.OwnerVerified || st.ClaimCode != "" {
		t.Fatalf("%+v", st)
	}
	// The same code does not make someone else the owner.
	if got := e.say(strangerAddr, strangerKey, c); got != nil || e.l.Status().Owner != ownerAddr {
		t.Fatal("claimed twice")
	}
	// It survives a restart.
	e.open()
	if st := e.l.Status(); st.Owner != ownerAddr || !st.OwnerVerified || st.Approved != 1 {
		t.Fatalf("after reload: %+v", st)
	}
	if fi, err := os.Stat(e.path); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("state file: %v %v", fi, err)
	}
}

func TestClaimLimits(t *testing.T) {
	e := newEnv(t)
	_ = e.l.Enable("")
	wrong := "111111"
	if e.claimCode() == wrong {
		wrong = "222222"
	}
	for i := 0; i < code.Tries; i++ {
		e.say(strangerAddr, strangerKey, wrong)
	}
	// Blocked: even the right code is ignored now.
	if e.say(strangerAddr, strangerKey, e.claimCode()); e.l.Status().Owner != "" {
		t.Fatal("blocked sender claimed")
	}
	// Other senders are not blocked by it.
	if got := e.say(ownerAddr, ownerKey, e.claimCode()); len(got) != 1 {
		t.Fatalf("got %q", got)
	}

	// Many senders together pause claiming.
	e = newEnv(t)
	_ = e.l.Enable("")
	for i := 0; i < claimMisses; i++ {
		e.say(fmt.Sprintf("%032x", i+1), strangerKey, wrong)
	}
	if e.say(ownerAddr, ownerKey, e.claimCode()); e.l.Status().Owner != "" {
		t.Fatal("claimed during the pause")
	}
	e.advance(claimPause)
	if e.say(ownerAddr, ownerKey, e.claimCode()); e.l.Status().Owner != ownerAddr {
		t.Fatal("not claimed after the pause")
	}
}

func TestApproval(t *testing.T) {
	e := newEnv(t)
	if err := e.l.Enable(strings.ToUpper(ownerAddr)); err != nil {
		t.Fatal(err)
	}
	if st := e.l.Status(); st.Owner != ownerAddr || st.OwnerVerified || st.ClaimCode != "" {
		t.Fatalf("%+v", st)
	}
	if err := e.l.Allow(devNew, "Phone\x07"); !errors.Is(err, ErrWaiting) {
		t.Fatalf("got %v", err)
	}
	// Asking again does not send again.
	_ = e.l.Allow(devNew, "Phone")
	got := e.flush()
	st := e.l.Status()
	if len(st.Waiting) != 1 || !st.Waiting[0].Sent {
		t.Fatalf("%+v", st.Waiting)
	}
	c := st.Waiting[0].Code
	want := "Laptop wants to add Phone (NEWNEWN). Reply " + code.Format(c) + " to approve."
	if len(got) != 1 || got[0] != want {
		t.Fatalf("got %q", got)
	}

	// A stranger with the code, or the owner's address with another key,
	// changes nothing.
	if got := e.say(strangerAddr, strangerKey, c); got != nil {
		t.Fatalf("stranger answered: %q", got)
	}
	e.l.Handle(Message{ID: "x", From: ownerAddr, FromKey: ownerKey, Text: c})
	if err := e.l.Allow(devNew, "Phone"); !errors.Is(err, ErrWaiting) {
		t.Fatalf("got %v", err)
	}

	wrong := "111111"
	if c == wrong {
		wrong = "222222"
	}
	if got := e.say(ownerAddr, ownerKey, wrong); len(got) != 1 || got[0] != "No request is waiting for that code." {
		t.Fatalf("got %q", got)
	}
	if !e.l.Status().OwnerVerified {
		t.Fatal("owner key not recorded")
	}
	if got := e.say(ownerAddr, strangerKey, c); got != nil {
		t.Fatalf("wrong key answered: %q", got)
	}

	if got := e.say(ownerAddr, ownerKey, c); len(got) != 1 || got[0] != "Approved Phone (NEWNEWN) on Laptop." {
		t.Fatalf("got %q", got)
	}
	if err := e.l.Allow(devNew, "Phone"); err != nil {
		t.Fatal(err)
	}
	if a := e.l.st.Approved[devNew]; a.How != "owner" || !strings.HasPrefix(string(a.Proof), "packed msg-") {
		t.Fatalf("%+v", a)
	}
	e.open()
	if err := e.l.Allow(devNew, "Phone"); err != nil {
		t.Fatalf("after reload: %v", err)
	}
}

func TestReplayIgnored(t *testing.T) {
	e := newEnv(t)
	_ = e.l.Enable(ownerAddr)
	_ = e.l.Allow(devNew, "Phone")
	e.flush()
	c := e.l.Status().Waiting[0].Code
	msg := Message{ID: "approve-1", From: ownerAddr, FromKey: ownerKey, Verified: true, Text: c}
	e.l.Handle(msg)
	e.flush()
	e.say(ownerAddr, ownerKey, "/revoke NEWNEWN")
	e.advance(RevokedQuiet)
	_ = e.l.Allow(devNew, "Phone")
	// Same code or not, the old message is not acted on again.
	e.l.st.Requests[devNew].Code = c
	e.open()
	e.l.Handle(msg)
	if got := e.flush(); len(got) != 1 || !strings.Contains(got[0], "wants to add") {
		t.Fatalf("got %q", got)
	}
	if err := e.l.Allow(devNew, "Phone"); !errors.Is(err, ErrWaiting) {
		t.Fatalf("replay approved the device: %v", err)
	}
}

func TestCommands(t *testing.T) {
	e := newEnv(t)
	_ = e.l.Enable(ownerAddr)
	_ = e.l.Allow(devNew, "Phone")
	e.flush()
	c := e.l.Status().Waiting[0].Code

	if got := e.say(ownerAddr, ownerKey, "/status"); len(got) != 1 || got[0] != "Laptop is locked to you. 1 approved, 1 waiting." {
		t.Fatalf("got %q", got)
	}
	want := "Approved: Server (OLDOLDO)\nWaiting: Phone (NEWNEWN), code " + code.Format(c)
	if got := e.say(ownerAddr, ownerKey, "/devices"); len(got) != 1 || got[0] != want {
		t.Fatalf("got %q", got)
	}
	if got := e.say(ownerAddr, ownerKey, "what"); len(got) != 1 || got[0] != helpText {
		t.Fatalf("got %q", got)
	}
	if got := e.say(ownerAddr, ownerKey, "/nope"); len(got) != 1 || got[0] != helpText {
		t.Fatalf("got %q", got)
	}
	e.advance(time.Minute) // replies are paced
	if got := e.say(ownerAddr, ownerKey, "/revoke"); len(got) != 1 || !strings.HasPrefix(got[0], "Usage:") {
		t.Fatalf("got %q", got)
	}
	if got := e.say(ownerAddr, ownerKey, "/revoke tablet"); len(got) != 1 || !strings.HasPrefix(got[0], `No device matches "tablet"`) {
		t.Fatalf("got %q", got)
	}

	// Revoke by name: the device is removed and is not asked about again
	// for a while.
	if got := e.say(ownerAddr, ownerKey, "/revoke server"); len(got) != 1 || got[0] != "Revoked Server (OLDOLDO) on Laptop." {
		t.Fatalf("got %q", got)
	}
	if len(e.removed) != 1 || e.removed[0] != devOld {
		t.Fatalf("removed %v", e.removed)
	}
	if err := e.l.Allow(devOld, "Server"); !errors.Is(err, ErrRevoked) {
		t.Fatalf("got %v", err)
	}
	if got := e.flush(); got != nil {
		t.Fatalf("asked about a revoked device: %q", got)
	}
	e.advance(RevokedQuiet)
	if err := e.l.Allow(devOld, "Server"); !errors.Is(err, ErrWaiting) {
		t.Fatalf("got %v", err)
	}

	// Local unlock is refused; the owner's works.
	if err := e.l.Disable(); !errors.Is(err, ErrOwnerOnly) {
		t.Fatalf("got %v", err)
	}
	if err := e.l.Enable(strangerAddr); !errors.Is(err, ErrOwnerOnly) {
		t.Fatalf("got %v", err)
	}
	e.flush()
	if got := e.say(ownerAddr, ownerKey, "/unlock"); len(got) != 1 || got[0] != "Owner lock is off on Laptop." {
		t.Fatalf("got %q", got)
	}
	if e.l.Status().Enabled {
		t.Fatal("still locked")
	}
	if _, err := os.Stat(e.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state file left behind: %v", err)
	}
	if err := e.l.Allow(devNew, "Phone"); err != nil {
		t.Fatal(err)
	}
}

func TestRevokeAmbiguous(t *testing.T) {
	e := newEnv(t)
	e.devices = append(e.devices, Device{ID: devNew, Name: "server"})
	_ = e.l.Enable(ownerAddr)
	if got := e.say(ownerAddr, ownerKey, "/revoke Server"); len(got) != 1 || !strings.HasPrefix(got[0], "More than one device") {
		t.Fatalf("got %q", got)
	}
	if got := e.say(ownerAddr, ownerKey, "/revoke newn"); len(got) != 1 || got[0] != "Revoked server (NEWNEWN) on Laptop." {
		t.Fatalf("got %q", got)
	}
}

func TestDisableBeforeClaim(t *testing.T) {
	e := newEnv(t)
	_ = e.l.Enable("")
	if err := e.l.Disable(); err != nil {
		t.Fatal(err)
	}
	if e.l.Status().Enabled {
		t.Fatal("still on")
	}
	if err := e.l.Enable("not an address"); err == nil {
		t.Fatal("accepted a bad address")
	}
}

func TestRequestLimitsAndRetry(t *testing.T) {
	e := newEnv(t)
	_ = e.l.Enable(ownerAddr)
	e.sendErr = errors.New("no path")
	for i := 0; i < MaxWaiting; i++ {
		if err := e.l.Allow(fmt.Sprintf("DEVICE%d-X", i), "d"); !errors.Is(err, ErrWaiting) {
			t.Fatalf("got %v", err)
		}
	}
	if err := e.l.Allow(devNew, "Phone"); !errors.Is(err, ErrFull) {
		t.Fatalf("got %v", err)
	}
	// Sending failed: nothing is marked sent, and pacing stops the burst.
	if got := e.flush(); got != nil {
		t.Fatalf("got %q", got)
	}
	for _, r := range e.l.Status().Waiting {
		if r.Sent {
			t.Fatal("marked sent after a failure")
		}
	}
	e.sendErr = nil
	if got := e.flush(); got != nil {
		t.Fatalf("sent with no allowance left: %q", got)
	}
	// Later the requests go out, a few at a time.
	e.advance(retryEvery)
	first := len(e.flush())
	if first == 0 || first > sendBurst {
		t.Fatalf("sent %d", first)
	}
	e.advance(retryEvery)
	if got := len(e.flush()); first+got != MaxWaiting {
		t.Fatalf("sent %d in total", first+got)
	}
	// Requests expire.
	e.advance(RequestLife)
	if st := e.l.Status(); len(st.Waiting) != 0 {
		t.Fatalf("%d still waiting", len(st.Waiting))
	}
}

func TestLongDeviceList(t *testing.T) {
	e := newEnv(t)
	for i := 0; i < 60; i++ {
		e.devices = append(e.devices, Device{ID: fmt.Sprintf("DEV%04d-X", i), Name: fmt.Sprintf("Device number %d", i)})
	}
	_ = e.l.Enable(ownerAddr)
	got := e.say(ownerAddr, ownerKey, "/devices")
	if len(got) != maxParts || !strings.HasPrefix(got[maxParts-1], "...and ") {
		t.Fatalf("%d parts, last %q", len(got), got[len(got)-1])
	}
	for _, p := range got {
		if len(p) > MaxText {
			t.Fatalf("part of %d bytes", len(p))
		}
	}
}

func TestBadStateFile(t *testing.T) {
	e := newEnv(t)
	if err := os.WriteFile(e.path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(e.l.cfg); err == nil {
		t.Fatal("opened a broken state file")
	}
	if err := os.WriteFile(e.path, []byte(`{"enabled":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(e.l.cfg); err == nil {
		t.Fatal("opened an incomplete state file")
	}
}

func TestRun(t *testing.T) {
	e := newEnv(t)
	_ = e.l.Enable(ownerAddr)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.l.Run(ctx) }()
	_ = e.l.Allow(devNew, "Phone")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		e.mu.Lock()
		n := len(e.sent)
		e.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if len(e.sent) != 1 {
		t.Fatalf("sent %d", len(e.sent))
	}
}

func TestClip(t *testing.T) {
	if got := clip("héllo wörld", 8); len(got) > 8 || !strings.HasSuffix(got, "...") {
		t.Fatalf("%q", got)
	}
	if clip("short", 8) != "short" {
		t.Fatal("clipped a short string")
	}
}

func TestOwnerWriteFailures(t *testing.T) {
	for _, action := range []string{"enable", "assign", "claim", "disable", "request", "approve", "revoke", "unlock"} {
		t.Run(action, func(t *testing.T) {
			e := newEnv(t)
			addr := ownerAddr
			if action == "assign" || action == "claim" || action == "disable" {
				addr = ""
			}
			if action != "enable" {
				if err := e.l.Enable(addr); err != nil {
					t.Fatal(err)
				}
			}
			if action == "approve" {
				if err := e.l.Allow(devNew, "Phone"); !errors.Is(err, ErrWaiting) {
					t.Fatal(err)
				}
				e.flush()
			}
			before := e.l.Status()
			// A regular file in the parent path forces both creation and removal to fail.
			blocked := filepath.Join(t.TempDir(), "blocked")
			if err := os.WriteFile(blocked, nil, 0600); err != nil {
				t.Fatal(err)
			}
			e.l.cfg.Path = filepath.Join(blocked, "owner.json")
			var replies []string
			switch action {
			case "enable", "assign":
				if err := e.l.Enable(ownerAddr); err == nil {
					t.Fatal("owner change succeeded")
				}
			case "disable":
				if err := e.l.Disable(); err == nil {
					t.Fatal("disable succeeded")
				}
			case "claim":
				replies = e.say(ownerAddr, ownerKey, before.ClaimCode)
			case "request":
				if err := e.l.Allow(devNew, "Phone"); err == nil || errors.Is(err, ErrWaiting) {
					t.Fatal("request accepted")
				}
				replies = e.flush()
			case "approve":
				replies = e.say(ownerAddr, ownerKey, before.Waiting[0].Code)
			case "revoke":
				replies = e.say(ownerAddr, ownerKey, "/revoke Server")
			case "unlock":
				replies = e.say(ownerAddr, ownerKey, "/unlock")
			}
			if len(e.removed) != 0 {
				t.Fatal("removed device on failed commit")
			}
			for _, reply := range replies {
				if !strings.Contains(reply, "Could not save") {
					t.Fatalf("unexpected reply %q", reply)
				}
			}
			after := e.l.Status()
			if after.Error == "" {
				t.Fatal("missing write error")
			}
			after.Error = ""
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("state changed: before %+v after %+v", before, after)
			}
			e.open()
			if !reflect.DeepEqual(before, e.l.Status()) {
				t.Fatal("state changed after restart")
			}
		})
	}
}

func TestRequestReminders(t *testing.T) {
	e := newEnv(t)
	if err := e.l.Enable(ownerAddr); err != nil {
		t.Fatal(err)
	}
	if err := e.l.Allow(devNew, "Phone"); !errors.Is(err, ErrWaiting) {
		t.Fatal(err)
	}
	initial := e.flush()
	if len(initial) != 1 {
		t.Fatal(initial)
	}
	for _, delay := range reminderDelays {
		e.open()
		e.advance(delay - time.Second)
		if got := e.flush(); len(got) != 0 {
			t.Fatalf("early reminder %v", got)
		}
		e.advance(time.Second)
		if got := e.flush(); !slices.Equal(got, initial) {
			t.Fatalf("reminder %v", got)
		}
	}
	e.open()
	e.advance(7 * time.Hour)
	if got := e.flush(); len(got) != 0 {
		t.Fatalf("too many reminders %v", got)
	}
}

func TestRemindersStopAfterApproval(t *testing.T) {
	e := newEnv(t)
	_ = e.l.Enable(ownerAddr)
	_ = e.l.Allow(devNew, "Phone")
	e.flush()
	e.say(ownerAddr, ownerKey, e.l.Status().Waiting[0].Code)
	e.advance(time.Hour)
	if got := e.flush(); len(got) != 0 {
		t.Fatalf("sent after approval %v", got)
	}
}
