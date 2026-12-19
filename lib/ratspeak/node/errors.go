// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import "errors"

var (
	// ErrSharedInstanceUnavailable means no shared Reticulum instance could
	// be reached.
	ErrSharedInstanceUnavailable = errors.New("ratspeak: shared Reticulum instance not reachable")
	// ErrClosed is returned by operations on a closed Node.
	ErrClosed = errors.New("ratspeak: node closed")
	// ErrListenerActive is returned by Listen while a listener is open.
	ErrListenerActive = errors.New("ratspeak: listener already open")
	// ErrAlreadyRunning is returned by Start while another Node is running.
	// Reticulum-Go keeps process-wide state, so one Node per process.
	ErrAlreadyRunning = errors.New("ratspeak: a node is already running in this process")
)
