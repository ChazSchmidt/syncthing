// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package connections

import (
	"context"
	"errors"
	"net"
	"net/url"
	"testing"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
)

type fakeRatNode struct{}

func (fakeRatNode) SyncAddress() string { return "00112233445566778899aabbccddeeff" }
func (fakeRatNode) Dial(context.Context, string) (net.Conn, error) {
	return nil, errors.New("not implemented")
}
func (fakeRatNode) Listen() (net.Listener, error) { return nil, errors.New("not implemented") }
func (fakeRatNode) Announce() error               { return nil }
func (fakeRatNode) Close() error                  { return nil }
func (fakeRatNode) DialPair(context.Context, string) (net.Conn, error) {
	return nil, errors.New("not implemented")
}
func (fakeRatNode) ListenPair() (net.Listener, error) { return nil, errors.New("not implemented") }
func (fakeRatNode) AnnouncePair() error               { return nil }
func (fakeRatNode) MessageAddress() string            { return "ffeeddccbbaa99887766554433221100" }
func (fakeRatNode) SendMessage(context.Context, string, string) error {
	return errors.New("not implemented")
}
func (fakeRatNode) SetMessageHandler(func(node.Message)) {}
func (fakeRatNode) SetMessaging(bool, string)            {}

func TestRatListenAddressIsCanonical(t *testing.T) {
	for _, addr := range []string{RatListenAddress, "rat:"} {
		uri, err := url.Parse(addr)
		if err != nil {
			t.Fatal(err)
		}
		if uri.String() != addr {
			t.Errorf("%q is not canonical (%q)", addr, uri.String())
		}
		if err := checkRatListenURI(uri); err != nil {
			t.Errorf("checkRatListenURI(%q): %v", addr, err)
		}
		if _, err := getListenerFactory(config.Configuration{}, uri); err != nil {
			t.Errorf("no listener for %q: %v", addr, err)
		}
	}
	for _, addr := range []string{"rat://other", "rat://local/x", "rat://00112233445566778899aabbccddeeff"} {
		uri, err := url.Parse(addr)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkRatListenURI(uri); err == nil {
			t.Errorf("checkRatListenURI(%q) succeeded", addr)
		}
	}
}

func TestRatDialerValidFollowsNode(t *testing.T) {
	uri, _ := url.Parse("rat://00112233445566778899aabbccddeeff")
	defer SetRatspeakNode(nil)

	SetRatspeakNode(nil)
	if _, err := getDialerFactory(config.Configuration{}, uri); !errors.Is(err, errUnsupported) {
		t.Fatalf("err = %v, want errUnsupported", err)
	}

	_, changed := currentRatspeakNode()
	SetRatspeakNode(fakeRatNode{})
	select {
	case <-changed:
	default:
		t.Fatal("change not signalled")
	}
	f, err := getDialerFactory(config.Configuration{}, uri)
	if err != nil {
		t.Fatal(err)
	}
	d := f.New(config.OptionsConfiguration{}, nil, nil, nil)
	if p := d.Priority("anything"); p != ratConnectionPriority {
		t.Fatalf("priority = %d", p)
	}
	if d.AllowsMultiConns() {
		t.Fatal("rat dialer allows multiple connections")
	}
	if !f.AlwaysWAN() {
		t.Fatal("rat dialer is not WAN")
	}
}

func TestRatDialerRejectsBadAddress(t *testing.T) {
	SetRatspeakNode(fakeRatNode{})
	defer SetRatspeakNode(nil)

	d := ratDialerFactory{}.New(config.OptionsConfiguration{}, nil, nil, nil)
	for _, addr := range []string{"rat://", "rat://xyz", "rat://00112233445566778899aabbccddeeff/p"} {
		uri, _ := url.Parse(addr)
		if _, err := d.Dial(context.Background(), protocol.EmptyDeviceID, uri); err == nil {
			t.Errorf("Dial(%q) succeeded", addr)
		}
	}
}

func TestRatConnType(t *testing.T) {
	if connTypeRatClient.String() != "rat-client" || connTypeRatServer.String() != "rat-server" {
		t.Fatal("bad conn type names")
	}
	if connTypeRatClient.Transport() != "rat" {
		t.Fatal("bad transport name")
	}
}

func TestDeviceGate(t *testing.T) {
	t.Cleanup(func() { SetDeviceGate(nil) })
	id := protocol.DeviceID{1}
	if err := checkDeviceGate(id, "a"); err != nil {
		t.Fatal(err)
	}
	held := errors.New("held")
	SetDeviceGate(func(got protocol.DeviceID, name string) error {
		if got != id || name != "a" {
			t.Errorf("gate called with %v %q", got, name)
		}
		return held
	})
	if err := checkDeviceGate(id, "a"); !errors.Is(err, held) {
		t.Fatalf("got %v", err)
	}
	SetDeviceGate(nil)
	if err := checkDeviceGate(id, "a"); err != nil {
		t.Fatal(err)
	}
}
