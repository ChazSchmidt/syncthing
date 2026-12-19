// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package ratspeak holds types shared by the Ratspeak transport, the Core
// client and the pairing service.
package ratspeak

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// ChildDeriver derives a child Reticulum identity from the active Ratspeak
// identity. The returned key is the 64-byte Reticulum private key layout
// (X25519 private key || Ed25519 private seed).
type ChildDeriver interface {
	DeriveChildIdentity(ctx context.Context, label string) ([]byte, error) // 64-byte RNS private key
}

// ErrUnsupported is returned (possibly wrapped) by a ChildDeriver when the
// running Core does not implement derive_child_identity.
var ErrUnsupported = errors.New("ratspeak: unsupported by Core")

const (
	// URLScheme is the Syncthing address scheme for Ratspeak links.
	URLScheme = "rat"

	// SyncAppName is the app name of the sync destination.
	SyncAppName = "ratspeak"

	// DestinationHashLen is the length of a Reticulum destination hash in
	// bytes.
	DestinationHashLen = 16
)

// SyncAspects are the destination aspects of the sync destination.
var SyncAspects = []string{"sync", "syncthing"}

// IdentityLabel returns the derivation label used for a Syncthing device.
func IdentityLabel(deviceID string) string {
	return "syncthing/" + deviceID
}

// ParseDestinationHash decodes a 32 character hex destination hash.
func ParseDestinationHash(s string) ([]byte, error) {
	if len(s) != 2*DestinationHashLen {
		return nil, fmt.Errorf("ratspeak: destination hash must be %d hex characters, got %d", 2*DestinationHashLen, len(s))
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("ratspeak: invalid destination hash: %w", err)
	}
	return b, nil
}

// ParseSyncURL parses a device address of the form rat://<32 hex> and
// returns the destination hash in lower case hex.
func ParseSyncURL(uri *url.URL) (string, error) {
	if uri == nil || uri.Scheme != URLScheme {
		return "", errors.New("ratspeak: not a rat:// address")
	}
	if uri.User != nil || uri.Path != "" || uri.RawQuery != "" || uri.Fragment != "" || uri.Opaque != "" {
		return "", fmt.Errorf("ratspeak: unexpected components in address %q", uri.String())
	}
	h := strings.ToLower(uri.Host)
	if _, err := ParseDestinationHash(h); err != nil {
		return "", err
	}
	return h, nil
}

// SyncURL returns the device address for a destination hash.
func SyncURL(destHash string) string {
	return URLScheme + "://" + strings.ToLower(destHash)
}
