// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package connections

import "github.com/syncthing/syncthing/lib/protocol"

// A DeviceGate decides whether a device that is in the configuration may
// connect. It is asked for every connection, in either direction and over
// any transport, after the hello exchange. A non-nil error closes the
// connection. A nil gate allows all configured devices.
type DeviceGate func(id protocol.DeviceID, name string) error

func (g DeviceGate) check(id protocol.DeviceID, name string) error {
	if g == nil {
		return nil
	}
	return g(id, name)
}
