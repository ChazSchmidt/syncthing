// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package coreclient

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// dataIdentifier is the folder name of the default Ratspeak profile inside
// the platform data directory (ratspeak-ipc DATA_IDENTIFIER).
const dataIdentifier = "org.ratspeak.desktop"

const (
	socketName = ".ratspeak-host.sock"
	// Longest socket path the host binds (sockaddr_un is 104 bytes on macOS,
	// 108 on Linux, NUL included).
	maxSocketPath = 100
)

// DefaultDataRoot returns RATSPEAK_DATA_DIR when set, else the default
// profile in the platform data directory.
func DefaultDataRoot() (string, error) {
	if dir := os.Getenv("RATSPEAK_DATA_DIR"); strings.TrimSpace(dir) != "" {
		return dir, nil
	}
	switch runtime.GOOS {
	case "android", "ios":
		return "", errors.New("coreclient: no default Ratspeak data directory on this platform")
	}
	if dir := platformDataDir(); dir != "" {
		return filepath.Join(dir, dataIdentifier), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		home = "."
	}
	return filepath.Join(home, dataIdentifier), nil
}

// platformDataDir mirrors the Rust dirs::data_dir().
func platformDataDir() string {
	home, _ := os.UserHomeDir()
	switch runtime.GOOS {
	case "windows":
		return os.Getenv("APPDATA")
	case "darwin":
		if home == "" {
			return ""
		}
		return filepath.Join(home, "Library", "Application Support")
	default:
		if dir := os.Getenv("XDG_DATA_HOME"); filepath.IsAbs(dir) {
			return dir
		}
		if home == "" {
			return ""
		}
		return filepath.Join(home, ".local", "share")
	}
}

// SocketPath returns the host socket for a data root: <root>/.ratspeak-host.sock,
// or, when that path is too long, ratspeak-host-<fnv1a64(root)>.sock in
// $XDG_RUNTIME_DIR, then in <tmp>/ratspeak-<euid>/, then /tmp/ratspeak-<euid>/.
func SocketPath(dataRoot string) string {
	return socketPath(dataRoot, os.Getenv("XDG_RUNTIME_DIR"), os.TempDir(), os.Geteuid())
}

func socketPath(dataRoot, runtimeDir, tempDir string, euid int) string {
	p := filepath.Join(dataRoot, socketName)
	if len(p) <= maxSocketPath {
		return p
	}
	root := dataRoot
	if abs, err := filepath.Abs(dataRoot); err == nil {
		root = abs
	}
	name := fmt.Sprintf("ratspeak-host-%016x.sock", fnv1a64([]byte(root)))
	private := fmt.Sprintf("ratspeak-%d", euid)
	var candidates []string
	if runtimeDir != "" && filepath.IsAbs(runtimeDir) {
		candidates = append(candidates, filepath.Join(runtimeDir, name))
	}
	candidates = append(candidates,
		filepath.Join(tempDir, private, name),
		filepath.Join("/tmp", private, name))
	for _, c := range candidates {
		if len(c) <= maxSocketPath {
			return c
		}
	}
	return candidates[len(candidates)-1]
}

func fnv1a64(b []byte) uint64 {
	h := uint64(0xcbf29ce484222325)
	for _, c := range b {
		h ^= uint64(c)
		h *= 0x100000001b3
	}
	return h
}
