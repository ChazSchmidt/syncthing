// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package ratspeak holds constants and address helpers shared by the
// Ratspeak transport, pairing and the owner lock.
package ratspeak

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// URLScheme is the Syncthing address scheme for Ratspeak links.
	URLScheme = "rat"

	// SyncAppName is the app name of the sync and pairing destinations.
	SyncAppName = "ratspeak"

	// DestinationHashLen is the length of a Reticulum destination hash in
	// bytes.
	DestinationHashLen = 16

	// MaxNameLen is the longest device name kept, in characters.
	MaxNameLen = 64

	maxDeviceIDLen = 80
)

var (
	// SyncAspects are the destination aspects of the sync destination.
	SyncAspects = []string{"sync", "syncthing"}

	// PairAspects are the destination aspects of the pairing destination.
	// It uses the same identity as the sync destination, so its hash
	// follows from a device's sync address once the identity is known.
	PairAspects = []string{"sync", "pair"}
)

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

// FormatID returns the Ratspeak ID of a device: its Syncthing device ID and
// its sync address in one string, "<device ID>@<sync address>". Sharing it
// gives a peer everything it needs to add the device.
func FormatID(deviceID, syncAddr string) string {
	return deviceID + "@" + strings.ToLower(syncAddr)
}

// ParseID splits a Ratspeak ID into the device ID and the sync address
// (lower case hex). The device ID is only checked for shape; the caller
// validates it as a Syncthing device ID.
func ParseID(s string) (deviceID, syncAddr string, err error) {
	s = strings.TrimSpace(s)
	at := strings.LastIndexByte(s, '@')
	if at <= 0 {
		return "", "", errors.New("ratspeak: ID must have the form <device ID>@<sync address>")
	}
	deviceID = strings.ToUpper(strings.TrimSpace(s[:at]))
	syncAddr = strings.ToLower(strings.TrimSpace(s[at+1:]))
	if len(deviceID) > maxDeviceIDLen {
		return "", "", errors.New("ratspeak: device ID too long")
	}
	for _, r := range deviceID {
		if !(r >= 'A' && r <= 'Z' || r >= '2' && r <= '7' || r == '-') {
			return "", "", errors.New("ratspeak: invalid character in device ID")
		}
	}
	if _, err := ParseDestinationHash(syncAddr); err != nil {
		return "", "", err
	}
	return deviceID, syncAddr, nil
}

// CleanName keeps the printable part of a device name a peer supplied, up
// to MaxNameLen characters.
func CleanName(name string) string {
	if !utf8.ValidString(name) {
		return ""
	}
	var b strings.Builder
	n := 0
	for _, r := range strings.TrimSpace(name) {
		if !unicode.IsPrint(r) {
			continue
		}
		if n++; n > MaxNameLen {
			break
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

// ShortID returns the first group of a device ID, the form used when a
// device is named in a message.
func ShortID(deviceID string) string {
	if i := strings.IndexByte(deviceID, '-'); i > 0 {
		return deviceID[:i]
	}
	if len(deviceID) > 7 {
		return deviceID[:7]
	}
	return deviceID
}
