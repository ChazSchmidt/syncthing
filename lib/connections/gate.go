// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package connections

import (
	"sync/atomic"

	"github.com/syncthing/syncthing/lib/protocol"
)

// A DeviceGate decides whether a device that is in the configuration may
// connect. It is asked for every connection, in either direction and over
// any transport, after the hello exchange. A non-nil error closes the
// connection. It must not block.
type DeviceGate func(id protocol.DeviceID, name string) error

var deviceGate atomic.Pointer[DeviceGate]

// SetDeviceGate sets the gate, or removes it when g is nil. Without a gate
// every configured device may connect, as in stock Syncthing.
func SetDeviceGate(g DeviceGate) {
	if g == nil {
		deviceGate.Store(nil)
		return
	}
	deviceGate.Store(&g)
}

func checkDeviceGate(id protocol.DeviceID, name string) error {
	if g := deviceGate.Load(); g != nil {
		return (*g)(id, name)
	}
	return nil
}
