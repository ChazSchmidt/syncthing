// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/syncthing/syncthing/lib/ratspeak"
)

type fakeDeriver struct {
	key   []byte
	err   error
	label string
}

func (d *fakeDeriver) DeriveChildIdentity(_ context.Context, label string) ([]byte, error) {
	d.label = label
	return d.key, d.err
}

func TestLoadKeyDerived(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity")
	d := &fakeDeriver{key: bytes.Repeat([]byte{7}, PrivateKeyLen)}
	key, src, err := loadKey(context.Background(), d, "syncthing/ABC", path)
	if err != nil || src != IdentityDerived || !bytes.Equal(key, d.key) {
		t.Fatalf("loadKey = %x, %s, %v", key, src, err)
	}
	if d.label != "syncthing/ABC" {
		t.Fatalf("label = %q", d.label)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("fallback file written although derivation succeeded")
	}
}

func TestLoadKeyFallback(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "identity")

	for _, d := range []ratspeak.ChildDeriver{
		nil,
		&fakeDeriver{err: fmt.Errorf("core says: %w", ratspeak.ErrUnsupported)},
	} {
		key, src, err := loadKey(context.Background(), d, "l", path)
		if err != nil || src != IdentityFallback || len(key) != PrivateKeyLen {
			t.Fatalf("loadKey = %d bytes, %s, %v", len(key), src, err)
		}
	}

	first, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	again, _, err := loadKey(context.Background(), nil, "l", path)
	if err != nil || !bytes.Equal(first, again) {
		t.Fatal("fallback key not stable")
	}
	if runtime.GOOS != "windows" {
		fi, err := os.Stat(path)
		if err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("mode = %v, %v", fi.Mode(), err)
		}
	}
}

func TestLoadKeyErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity")

	// A Core failure other than "unsupported" must not fall back.
	if _, _, err := loadKey(context.Background(), &fakeDeriver{err: errors.New("locked")}, "l", path); err == nil {
		t.Fatal("expected error")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("fallback used after a real derivation error")
	}
	if _, _, err := loadKey(context.Background(), &fakeDeriver{key: []byte{1, 2}}, "l", path); err == nil {
		t.Fatal("short derived key accepted")
	}

	if err := os.WriteFile(path, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadKey(context.Background(), nil, "l", path); err == nil {
		t.Fatal("bad identity file accepted")
	}
	if _, _, err := loadKey(context.Background(), nil, "l", ""); err == nil {
		t.Fatal("empty path accepted")
	}
}
