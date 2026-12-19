// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package service

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/api"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/ratspeak/coreclient"
	"github.com/syncthing/syncthing/lib/ratspeak/pairing"
)

var (
	created = time.Date(2026, 3, 1, 12, 0, 0, 0, time.FixedZone("x", 3600))
	expires = created.Add(pairing.RequestTTL)
	peer    = strings.Repeat("ab", 16)
)

func TestToAPIRequest(t *testing.T) {
	in := pairing.Request{
		ID: "r1", Direction: pairing.Incoming, PeerAddress: peer, PeerName: "laptop",
		PeerDeviceID: "DEV", Created: created, Expires: expires, WrongCodes: 1,
		SignatureUnverified: true,
	}
	got := toAPIRequest(in)
	want := api.RatspeakRequest{
		ID: "r1", Direction: api.RatspeakIncoming, PeerAddress: peer, PeerName: "laptop",
		DeviceID: "DEV", Created: "2026-03-01T11:00:00Z", Expires: "2026-03-02T11:00:00Z",
		AttemptsLeft: 2,
	}
	if got != want {
		t.Fatalf("incoming:\n got %+v\nwant %+v", got, want)
	}

	// Core does not report signatures today; a request only shows as
	// valid if pairing says it was verified.
	in.SignatureUnverified = false
	if got := toAPIRequest(in); got.SignatureValid == nil || !*got.SignatureValid {
		t.Fatal("verified request not marked valid")
	}

	out := toAPIRequest(pairing.Request{ID: "r2", Direction: pairing.Outgoing, PeerAddress: peer})
	if out.Direction != api.RatspeakOutgoing || out.SignatureValid != nil || out.AttemptsLeft != 0 || out.Created != "" {
		t.Fatalf("outgoing: %+v", out)
	}

	in.WrongCodes = pairing.MaxWrongCodes + 1
	if got := toAPIRequest(in); got.AttemptsLeft != 0 {
		t.Fatalf("attempts left = %d", got.AttemptsLeft)
	}
	if got := toAPIRequests(nil); got == nil || len(got) != 0 {
		t.Fatal("nil requests")
	}
}

func TestToAPIPaired(t *testing.T) {
	ps := []pairing.PairedDevice{
		{DeviceID: "D1", Name: "one", PeerAddress: peer, Paired: created},
		{DeviceID: "D2", Name: "two", PeerAddress: peer},
	}
	got := toAPIPaired(ps, func(id string) string {
		if id == "D1" {
			return "cd"
		}
		return ""
	})
	want := []api.RatspeakPairedDevice{
		{DeviceID: "D1", Name: "one", PeerAddress: peer, SyncAddress: "cd", Paired: "2026-03-01T11:00:00Z"},
		{DeviceID: "D2", Name: "two", PeerAddress: peer},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v", got)
	}
}

func TestPairingError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		kind error
	}{
		{pairing.ErrNotFound, api.ErrRatspeakNotFound},
		{pairing.ErrWrongCode, api.ErrRatspeakBadRequest},
		{pairing.ErrTooManyAttempts, api.ErrRatspeakBadRequest},
		{pairing.ErrExpired, api.ErrRatspeakBadRequest},
		{pairing.ErrSelf, api.ErrRatspeakBadRequest},
		{pairing.ErrBusy, api.ErrRatspeakBadRequest},
		{fmt.Errorf("pairing: send request: %w", coreclient.ErrClosed), api.ErrRatspeakUnavailable},
		{&coreclient.RemoteError{Code: "service_unavailable", Message: "busy"}, api.ErrRatspeakUnavailable},
	} {
		got := pairingError(tc.err)
		if !errors.Is(got, tc.kind) || !errors.Is(got, tc.err) || got.Error() != tc.err.Error() {
			t.Errorf("%v: got %v", tc.err, got)
		}
	}
	other := errors.New("disk full")
	if got := pairingError(other); got != other {
		t.Errorf("other error changed: %v", got)
	}
	if pairingError(nil) != nil {
		t.Error("nil")
	}
}

func TestRatHash(t *testing.T) {
	if h := ratHash([]string{"dynamic", "rat://local", "tcp://1.2.3.4", "rat://cd"}); h != "cd" {
		t.Fatalf("got %q", h)
	}
	if h := ratHash([]string{"dynamic"}); h != "" {
		t.Fatalf("got %q", h)
	}
}

func TestSetRatDevice(t *testing.T) {
	id1, _ := protocol.DeviceIDFromString("AIR6LPZ7K4PTTUXQSMUUCPQ5YWOEDFIIQJUG7772YQXXR5YD6AWQ")
	id2, _ := protocol.DeviceIDFromString("GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY")
	var cfg config.Configuration
	cfg.Defaults.Device = config.DeviceConfiguration{Addresses: []string{"dynamic"}, Introducer: true, AutoAcceptFolders: true}
	cfg.Devices = []config.DeviceConfiguration{{DeviceID: id2, Name: "", Addresses: []string{"tcp://10.0.0.2", "rat://00"}, Introducer: true}}

	setRatDevice(&cfg, id1, "laptop", "rat://cd")
	dev, _, ok := cfg.Device(id1)
	if !ok || dev.Name != "laptop" || !slices.Equal(dev.Addresses, []string{"rat://cd"}) || dev.Introducer || dev.AutoAcceptFolders {
		t.Fatalf("new device: %+v", dev)
	}
	if !slices.Equal(cfg.Defaults.Device.Addresses, []string{"dynamic"}) {
		t.Fatal("defaults changed")
	}

	// An existing device keeps its settings and other addresses.
	setRatDevice(&cfg, id2, "desktop", "rat://ef")
	dev, _, _ = cfg.Device(id2)
	if dev.Name != "desktop" || !slices.Equal(dev.Addresses, []string{"rat://ef", "tcp://10.0.0.2"}) || !dev.Introducer {
		t.Fatalf("existing device: %+v", dev)
	}
	if len(cfg.Devices) != 2 {
		t.Fatalf("devices: %d", len(cfg.Devices))
	}
}
