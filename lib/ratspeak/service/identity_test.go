// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/syncthing/syncthing/lib/api"
	"github.com/syncthing/syncthing/lib/ratspeak/coreclient"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
)

// fakeIdentityCore answers like Core's derive_child_identity.
type fakeIdentityCore struct {
	pin         string // identity PIN; empty means none
	hardware    bool
	unsupported bool
	erased      bool
	triesLeft   *int
	identityErr error

	calls     int
	passcodes []string
	confirmed []bool
}

func (f *fakeIdentityCore) Identity(context.Context) (coreclient.Identity, error) {
	if f.identityErr != nil {
		return coreclient.Identity{}, f.identityErr
	}
	return coreclient.Identity{LXMFAddress: "cd", DisplayName: "Node A", Hardware: f.hardware}, nil
}

func (f *fakeIdentityCore) DeriveChildIdentityWithAuth(_ context.Context, _ string, passcode []byte, confirmed bool) ([]byte, error) {
	f.calls++
	f.passcodes = append(f.passcodes, string(passcode))
	f.confirmed = append(f.confirmed, confirmed)
	switch {
	case f.unsupported:
		return nil, coreclient.ErrUnsupported
	case f.erased:
		return nil, &coreclient.RemoteError{Code: coreclient.CodeIdentityErased, Message: "Too many wrong PINs, so this identity was erased."}
	case f.pin != "" && len(passcode) == 0:
		return nil, &coreclient.RemoteError{Code: coreclient.CodeUnauthorized, Message: "Enter this identity's PIN"}
	case f.pin != "" && string(passcode) != f.pin:
		return nil, &coreclient.RemoteError{Code: coreclient.CodeUnauthorized, Message: "Incorrect PIN", TriesLeft: f.triesLeft}
	case f.pin == "" && !confirmed:
		return nil, &coreclient.RemoteError{Code: "bad_request", Message: "Confirm before showing or exporting this identity's key"}
	}
	return bytes.Repeat([]byte{7}, 64), nil
}

func keyPathIn(t *testing.T) string {
	return filepath.Join(t.TempDir(), IdentityFileName)
}

func TestPrepareIdentityDerived(t *testing.T) {
	path := keyPathIn(t)
	c := &fakeIdentityCore{}
	src, err := prepareIdentity(context.Background(), c, "syncthing/X", nil, path)
	if err != nil || src != node.IdentityDerived {
		t.Fatalf("got %q, %v", src, err)
	}
	if c.calls != 1 || c.passcodes[0] != "" || !c.confirmed[0] {
		t.Fatalf("derive calls: %d %q %v", c.calls, c.passcodes, c.confirmed)
	}
	key, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(key, bytes.Repeat([]byte{7}, 64)) {
		t.Fatalf("key file: %v", err)
	}
	for _, p := range []string{path, path + sourceSuffix} {
		fi, err := os.Stat(p)
		if err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v %v", p, fi.Mode(), err)
		}
	}

	// The stored key is used from now on; Core is not asked again.
	c2 := &fakeIdentityCore{identityErr: errors.New("must not be called")}
	src, err = prepareIdentity(context.Background(), c2, "syncthing/X", nil, path)
	if err != nil || src != node.IdentityDerived || c2.calls != 0 {
		t.Fatalf("stored: %q %v calls=%d", src, err, c2.calls)
	}
}

func TestPrepareIdentityPIN(t *testing.T) {
	path := keyPathIn(t)
	two := 2
	c := &fakeIdentityCore{pin: "4321", triesLeft: &two}
	ctx := context.Background()

	// No PIN: the API is told a PIN is needed; nothing is written.
	_, err := prepareIdentity(ctx, c, "syncthing/X", nil, path)
	var pe *api.RatspeakPINError
	if !errors.As(err, &pe) || pe.Wrong || pe.TriesLeft != nil || pe.Message != "Enter this identity's PIN" {
		t.Fatalf("no PIN: %v", err)
	}
	if !errors.Is(err, api.ErrRatspeakBadRequest) {
		t.Fatal("PIN error is not a 400")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("key written without PIN")
	}

	// Wrong PIN: one call, tries left passed on, no retry.
	_, err = prepareIdentity(ctx, c, "syncthing/X", []byte("0000"), path)
	if !errors.As(err, &pe) || !pe.Wrong || pe.TriesLeft == nil || *pe.TriesLeft != 2 {
		t.Fatalf("wrong PIN: %v", err)
	}
	if c.calls != 2 {
		t.Fatalf("derive called %d times, want 2", c.calls)
	}

	// Right PIN.
	src, err := prepareIdentity(ctx, c, "syncthing/X", []byte("4321"), path)
	if err != nil || src != node.IdentityDerived {
		t.Fatalf("right PIN: %q %v", src, err)
	}
	if c.passcodes[2] != "4321" {
		t.Fatalf("passcode sent: %q", c.passcodes[2])
	}
}

func TestPrepareIdentityFallback(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]*fakeIdentityCore{
		"unsupported": {unsupported: true},
		"hardware":    {hardware: true},
	} {
		t.Run(name, func(t *testing.T) {
			path := keyPathIn(t)
			// A stale marker from an interrupted write must not survive.
			if err := os.WriteFile(path+sourceSuffix, []byte(sourceText), 0o600); err != nil {
				t.Fatal(err)
			}
			src, err := prepareIdentity(ctx, c, "syncthing/X", nil, path)
			if err != nil || src != node.IdentityFallback {
				t.Fatalf("got %q, %v", src, err)
			}
			if name == "hardware" && c.calls != 0 {
				t.Fatal("derive called for a hardware identity")
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatal("key written; the node creates the fallback key")
			}
			if _, err := os.Stat(path + sourceSuffix); !os.IsNotExist(err) {
				t.Fatal("stale marker left")
			}
			// The key the node creates reads as a fallback key.
			if err := os.WriteFile(path, make([]byte, 64), 0o600); err != nil {
				t.Fatal(err)
			}
			if src, ok, err := storedIdentity(path); err != nil || !ok || src != node.IdentityFallback {
				t.Fatalf("stored: %q %v %v", src, ok, err)
			}
		})
	}
}

func TestPrepareIdentityErrors(t *testing.T) {
	ctx := context.Background()

	_, err := prepareIdentity(ctx, &fakeIdentityCore{erased: true}, "l", []byte("1"), keyPathIn(t))
	var pe *api.RatspeakPINError
	if errors.As(err, &pe) || !errors.Is(err, api.ErrRatspeakBadRequest) || err.Error() != "Too many wrong PINs, so this identity was erased." {
		t.Fatalf("erased: %v", err)
	}

	_, err = prepareIdentity(ctx, &fakeIdentityCore{identityErr: coreclient.ErrClosed}, "l", nil, keyPathIn(t))
	if !errors.Is(err, api.ErrRatspeakUnavailable) {
		t.Fatalf("Core down: %v", err)
	}
}
