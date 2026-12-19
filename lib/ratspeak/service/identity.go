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
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/syncthing/syncthing/lib/api"
	"github.com/syncthing/syncthing/lib/ratspeak"
	"github.com/syncthing/syncthing/lib/ratspeak/coreclient"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
)

const (
	// IdentityFileName is the sync identity key file in the config
	// directory: 64 raw bytes, mode 0600.
	IdentityFileName = "ratspeak-sync.identity"

	// sourceSuffix names the file next to the key that records a derived
	// key. Without it the key counts as a fallback key.
	sourceSuffix = ".source"
	sourceText   = "derived\n"
)

// identityCore is the part of the Core connection used to set up the sync
// identity.
type identityCore interface {
	Identity(ctx context.Context) (coreclient.Identity, error)
	DeriveChildIdentityWithAuth(ctx context.Context, label string, passcode []byte, confirmed bool) ([]byte, error)
}

// prepareIdentity makes sure node.Start (with no deriver) finds the right
// key at keyPath, and returns where the key comes from.
//
//   - An existing key file is kept, so the sync address never changes
//     without the user's say.
//   - Otherwise Core derives the key, with the PIN when one is given.
//     Turning the mode on is the user's confirmation, so confirmed is always
//     set; Core ignores it for a PIN-protected identity. The key is written
//     to keyPath with mode 0600.
//   - A hardware identity, or a Core without derive_child_identity, gives
//     IdentityFallback and writes nothing; node.Start then creates a random
//     key at keyPath.
//   - When Core needs the PIN or refuses it, a *api.RatspeakPINError is
//     returned and nothing is written. The PIN is never retried here.
//
// The caller owns passcode and clears it.
func prepareIdentity(ctx context.Context, c identityCore, label string, passcode []byte, keyPath string) (node.IdentitySource, error) {
	if src, ok, err := storedIdentity(keyPath); err != nil {
		return "", err
	} else if ok {
		return src, nil
	}

	id, err := c.Identity(ctx)
	if err != nil {
		return "", unavailable(err)
	}
	if id.Hardware {
		return fallback(keyPath)
	}

	key, err := c.DeriveChildIdentityWithAuth(ctx, label, passcode, true)
	if errors.Is(err, ratspeak.ErrUnsupported) {
		return fallback(keyPath)
	}
	if err != nil {
		return "", deriveError(err, len(passcode) > 0)
	}
	defer clear(key)
	if len(key) != node.PrivateKeyLen {
		return "", fmt.Errorf("ratspeak: derived key has %d bytes, want %d", len(key), node.PrivateKeyLen)
	}
	if err := writeDerivedKey(keyPath, key); err != nil {
		return "", err
	}
	return node.IdentityDerived, nil
}

// fallback removes a stale source marker so that the random key node.Start
// creates is reported as a fallback key.
func fallback(keyPath string) (node.IdentitySource, error) {
	if err := os.Remove(keyPath + sourceSuffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("ratspeak: identity source: %w", err)
	}
	return node.IdentityFallback, nil
}

// deriveError maps a derive_child_identity failure to an API error.
func deriveError(err error, pinGiven bool) error {
	var re *coreclient.RemoteError
	if !errors.As(err, &re) {
		return unavailable(err)
	}
	switch re.Code {
	case coreclient.CodeUnauthorized:
		msg := re.Message
		if msg == "" {
			msg = "Enter this identity's PIN"
		}
		return &api.RatspeakPINError{Message: msg, Wrong: pinGiven, TriesLeft: re.TriesLeft}
	case coreclient.CodeIdentityErased:
		return badRequest(re.Message)
	default:
		return fmt.Errorf("ratspeak: Core could not derive the sync identity: %s", re.Message)
	}
}

// storedIdentity reports whether a key file exists and where it came from.
func storedIdentity(keyPath string) (node.IdentitySource, bool, error) {
	if _, err := os.Stat(keyPath); errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	} else if err != nil {
		return "", false, fmt.Errorf("ratspeak: identity file: %w", err)
	}
	b, err := os.ReadFile(keyPath + sourceSuffix)
	if err == nil && bytes.Equal(b, []byte(sourceText)) {
		return node.IdentityDerived, true, nil
	}
	return node.IdentityFallback, true, nil
}

// writeDerivedKey writes the source marker, then the key. A failed key
// write removes the marker again, so a marker without a key is never left
// behind for long, and a key without a marker reads as a fallback key.
func writeDerivedKey(keyPath string, key []byte) error {
	dir := filepath.Dir(keyPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("ratspeak: identity dir: %w", err)
	}
	if err := writeFileAtomic(keyPath+sourceSuffix, []byte(sourceText)); err != nil {
		return fmt.Errorf("ratspeak: identity source: %w", err)
	}
	if err := writeFileAtomic(keyPath, key); err != nil {
		_ = os.Remove(keyPath + sourceSuffix)
		return fmt.Errorf("ratspeak: identity file: %w", err)
	}
	return nil
}

// writeFileAtomic writes data to path with mode 0600 through a synced
// temporary file and a rename.
func writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".ratspeak-tmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name) // no-op after the rename
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
