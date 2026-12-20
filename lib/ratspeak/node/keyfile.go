// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// PrivateKeyLen is the size of a Reticulum private key: X25519 private key
// followed by the Ed25519 private seed.
const PrivateKeyLen = 64

// loadOrCreateKeyFile reads the device's Ratspeak identity, a 64-byte raw key
// (the format Reticulum uses for identity files), or creates a random one
// with mode 0600. The identity is used for nothing but sync, so it does not
// link the device to any other Ratspeak identity.
func loadOrCreateKeyFile(path string) ([]byte, error) {
	if path == "" {
		return nil, errors.New("ratspeak: no identity path configured")
	}
	key, err := os.ReadFile(path)
	switch {
	case err == nil:
		if len(key) != PrivateKeyLen {
			return nil, fmt.Errorf("ratspeak: identity file %s has %d bytes, want %d", path, len(key), PrivateKeyLen)
		}
		if fi, err := os.Stat(path); err == nil && fi.Mode().Perm()&0o077 != 0 {
			_ = os.Chmod(path, 0o600)
		}
		return key, nil
	case !errors.Is(err, fs.ErrNotExist):
		return nil, fmt.Errorf("ratspeak: read identity file: %w", err)
	}

	key = make([]byte, PrivateKeyLen)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("ratspeak: create identity dir: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".ratspeak-identity-*")
	if err != nil {
		return nil, fmt.Errorf("ratspeak: create identity file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return nil, err
	}
	if _, err := tmp.Write(key); err != nil {
		tmp.Close()
		return nil, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return nil, err
	}
	if err := tmp.Close(); err != nil {
		return nil, err
	}
	// Link instead of rename so that two racing creators agree on one key.
	if err := os.Link(tmpName, path); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return loadOrCreateKeyFile(path)
		}
		// Filesystems without hard links.
		if err := os.Rename(tmpName, path); err != nil {
			return nil, fmt.Errorf("ratspeak: store identity file: %w", err)
		}
	}
	return key, nil
}
