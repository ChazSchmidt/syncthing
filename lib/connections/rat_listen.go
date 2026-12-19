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
	"log/slog"
	"net"
	"net/url"
	"strings"

	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/connections/registry"
	"github.com/syncthing/syncthing/lib/nat"
	"github.com/syncthing/syncthing/lib/ratspeak"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
	"github.com/syncthing/syncthing/lib/svcutil"
)

// RatListenAddress is the listen address that accepts links to this
// device's sync destination. "rat://" cannot be used: net/url renders it as
// "rat:", and the connection service skips listen addresses that are not in
// canonical form. "rat:" is accepted as well.
const RatListenAddress = "rat://local"

func init() {
	listeners[ratspeak.URLScheme] = &ratListenerFactory{}
}

type ratListener struct {
	svcutil.ServiceWithError
	onAddressesChangedNotifier

	uri     *url.URL
	tlsCfg  *tls.Config
	conns   chan internalConn
	factory listenerFactory
}

func (t *ratListener) serve(ctx context.Context) error {
	if err := checkRatListenURI(t.uri); err != nil {
		slog.WarnContext(ctx, "Failed to listen (Ratspeak)", slogutil.Error(err))
		return err
	}
	for {
		n, changed := currentRatspeakNode()
		if n == nil {
			l.Debugln("Listen (BEP/rat): waiting for Ratspeak node")
			select {
			case <-ctx.Done():
				return nil
			case <-changed:
				continue
			}
		}
		if err := t.serveNode(ctx, n, changed); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// serveNode accepts links on n until ctx is done or the node changes. It
// returns nil in both cases.
func (t *ratListener) serveNode(ctx context.Context, n node.Node, changed <-chan struct{}) error {
	lis, err := n.Listen()
	if err != nil {
		slog.WarnContext(ctx, "Failed to listen (Ratspeak)", slogutil.Error(err))
		return err
	}

	t.notifyAddressesChanged(t)
	defer t.clearAddresses(t)

	slog.InfoContext(ctx, "Ratspeak listener starting", slog.String("syncAddress", n.SyncAddress()))
	defer slog.InfoContext(ctx, "Ratspeak listener shutting down")

	acceptErr := make(chan error, 1)
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				acceptErr <- err
				return
			}
			l.Debugln("Listen (BEP/rat): link from", c.RemoteAddr())
			go t.handshake(ctx, c)
		}
	}()

	select {
	case <-ctx.Done():
		lis.Close()
		<-acceptErr
		return nil
	case <-changed:
		lis.Close()
		<-acceptErr
		return nil
	case err := <-acceptErr:
		lis.Close()
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
			return nil
		default:
		}
		slog.WarnContext(ctx, "Failed to accept Ratspeak link", slogutil.Error(err))
		return err
	}
}

func (t *ratListener) handshake(ctx context.Context, c net.Conn) {
	tc := tls.Server(c, t.tlsCfg)
	if err := ratTLSHandshake(tc); err != nil {
		slog.WarnContext(ctx, "Failed TLS handshake", slogutil.Address(tc.RemoteAddr()), slogutil.Error(err))
		tc.Close()
		return
	}
	select {
	case t.conns <- newInternalConn(tc, connTypeRatServer, false, ratConnectionPriority):
	case <-ctx.Done():
		tc.Close()
	}
}

func checkRatListenURI(uri *url.URL) error {
	if uri.Scheme != ratspeak.URLScheme || uri.User != nil || uri.Path != "" || uri.RawQuery != "" || uri.Fragment != "" || uri.Opaque != "" {
		return fmt.Errorf("invalid Ratspeak listen address %q, use %s", uri, RatListenAddress)
	}
	switch strings.ToLower(uri.Host) {
	case "", "local":
		return nil
	}
	return fmt.Errorf("invalid Ratspeak listen address %q, use %s", uri, RatListenAddress)
}

func (t *ratListener) URI() *url.URL {
	return t.uri
}

// WANAddresses returns nothing. The sync address is given to peers during
// pairing and is not published through discovery.
func (*ratListener) WANAddresses() []*url.URL {
	return nil
}

// LANAddresses returns nothing; see WANAddresses.
func (*ratListener) LANAddresses() []*url.URL {
	return nil
}

func (t *ratListener) String() string {
	return t.uri.String()
}

func (t *ratListener) Factory() listenerFactory {
	return t.factory
}

func (*ratListener) NATType() string {
	return "unknown"
}

type ratListenerFactory struct{}

func (f *ratListenerFactory) New(uri *url.URL, _ config.Wrapper, tlsCfg *tls.Config, conns chan internalConn, _ *nat.Service, _ *registry.Registry, _ *lanChecker) genericListener {
	t := &ratListener{
		uri:     uri,
		tlsCfg:  tlsCfg,
		conns:   conns,
		factory: f,
	}
	t.ServiceWithError = svcutil.AsService(t.serve, t.String())
	return t
}

// Valid is always nil so that the listener exists before the node starts;
// it waits for SetRatspeakNode.
func (ratListenerFactory) Valid(_ config.Configuration) error {
	return nil
}
