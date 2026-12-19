// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package connections

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/connections/registry"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/ratspeak"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
)

// Ratspeak (rat://) connections are links over Reticulum through the local
// Ratspeak Core. Device addresses are rat://<32 hex destination hash>. The
// listen address is RatListenAddress.
//
// The dialer and listener use the node set with SetRatspeakNode. Without a
// node the dialer is reported as disabled and the listener waits.

const (
	// ratConnectionPriority ranks rat:// below direct TCP and QUIC (default
	// priorities 10 to 40) and above relays (50). Lower is better.
	ratConnectionPriority = 45

	// ratTLSHandshakeTimeout is longer than tlsHandshakeTimeout because
	// links may cross slow or multi-hop paths.
	ratTLSHandshakeTimeout = time.Minute
)

var errRatspeakNotRunning = fmt.Errorf("%w: ratspeak node not running", errUnsupported)

var ratNode = struct {
	mu      sync.Mutex
	n       node.Node
	changed chan struct{}
}{changed: make(chan struct{})}

// SetRatspeakNode sets the node used for rat:// dialing and listening, or
// clears it when n is nil. A running rat:// listener restarts on the new
// node. The caller keeps ownership of n and closes it after clearing it.
func SetRatspeakNode(n node.Node) {
	ratNode.mu.Lock()
	ratNode.n = n
	close(ratNode.changed)
	ratNode.changed = make(chan struct{})
	ratNode.mu.Unlock()
}

// currentRatspeakNode returns the current node (possibly nil) and a channel
// that is closed when it changes.
func currentRatspeakNode() (node.Node, <-chan struct{}) {
	ratNode.mu.Lock()
	defer ratNode.mu.Unlock()
	return ratNode.n, ratNode.changed
}

func init() {
	dialers[ratspeak.URLScheme] = ratDialerFactory{}
}

type ratDialer struct {
	commonDialer
}

func (d *ratDialer) Dial(ctx context.Context, _ protocol.DeviceID, uri *url.URL) (internalConn, error) {
	dest, err := ratspeak.ParseSyncURL(uri)
	if err != nil {
		return internalConn{}, err
	}
	n, _ := currentRatspeakNode()
	if n == nil {
		return internalConn{}, errRatspeakNotRunning
	}

	conn, err := n.Dial(ctx, dest)
	if err != nil {
		return internalConn{}, err
	}

	tc := tls.Client(conn, d.tlsCfg)
	if err := ratTLSHandshake(tc); err != nil {
		tc.Close()
		return internalConn{}, err
	}

	return newInternalConn(tc, connTypeRatClient, false, d.wanPriority), nil
}

// Priority ignores the host: rat:// addresses are never LAN.
func (d *ratDialer) Priority(_ string) int {
	return d.wanPriority
}

func ratTLSHandshake(tc *tls.Conn) error {
	_ = tc.SetDeadline(time.Now().Add(ratTLSHandshakeTimeout))
	defer tc.SetDeadline(time.Time{})
	return tc.Handshake()
}

type ratDialerFactory struct{}

func (ratDialerFactory) New(opts config.OptionsConfiguration, tlsCfg *tls.Config, _ *registry.Registry, lanChecker *lanChecker) genericDialer {
	return &ratDialer{commonDialer{
		trafficClass:      opts.TrafficClass,
		reconnectInterval: time.Duration(opts.ReconnectIntervalS) * time.Second,
		tlsCfg:            tlsCfg,
		lanChecker:        lanChecker,
		lanPriority:       ratConnectionPriority,
		wanPriority:       ratConnectionPriority,
		// One link per device; parallel links share the same path.
		allowsMultiConns: false,
	}}
}

func (ratDialerFactory) AlwaysWAN() bool {
	return true
}

func (ratDialerFactory) Valid(_ config.Configuration) error {
	if n, _ := currentRatspeakNode(); n == nil {
		return errRatspeakNotRunning
	}
	return nil
}

func (ratDialerFactory) String() string {
	return "Ratspeak Dialer"
}
