// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package node runs an embedded Reticulum-Go node attached to the shared
// Reticulum instance of a local Ratspeak Core, and exposes links to the
// sync destination as net.Conn and net.Listener.
//
// The node never opens radio or IP interfaces of its own. All traffic goes
// through the shared instance, so it uses whatever interfaces Core has.
//
// Reticulum-Go keeps process-wide state (I/O hub, known destinations), so
// only one Node may run per process.
package node

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"git.quad4.io/reticulum/Reticulum-Go/pkg/common"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/debug"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/destination"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/identity"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/link"
	rnsnode "git.quad4.io/reticulum/Reticulum-Go/pkg/node"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/transport"

	"github.com/syncthing/syncthing/lib/ratspeak"
)

const (
	// DefaultAnnounceInterval is used when NodeConfig.AnnounceInterval is
	// zero.
	DefaultAnnounceInterval = 30 * time.Minute

	// DefaultDialTimeout bounds path discovery plus link establishment when
	// the caller's context has no deadline.
	DefaultDialTimeout = 2 * time.Minute

	listenBacklog       = 16
	reconnectPollPeriod = 5 * time.Second
)

// NodeConfig configures Start.
type NodeConfig struct {
	SharedInstance   string                // e.g. "127.0.0.1:37430" or abstract socket name; auto-detect if empty
	IdentityPath     string                // fallback random identity file
	IdentityLabel    string                // "syncthing/<device-id>"
	Deriver          ratspeak.ChildDeriver // may be nil
	AnnounceInterval time.Duration
}

// Node is a running Reticulum node with one inbound sync destination.
type Node interface {
	SyncAddress() string
	Dial(ctx context.Context, destHash string) (net.Conn, error)
	Listen() (net.Listener, error)
	Announce() error
	Close() error
}

// Info is optional status a Node implementation may expose. Use a type
// assertion on Node to reach it.
type Info interface {
	IdentitySource() IdentitySource
	SharedInstanceEndpoint() string
	SharedInstanceConnected() bool
}

var (
	runningMu sync.Mutex
	running   bool
)

type rnode struct {
	n        *rnsnode.Node
	tr       *transport.Transport
	id       *identity.Identity
	dest     *destination.Destination
	syncAddr string
	source   IdentitySource
	endpoint endpoint

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	closed    bool
	listener  *listener
	links     map[*link.Link]struct{}
	closeOnce sync.Once
	closeErr  error
}

// Start attaches to the shared instance, loads the sync identity, registers
// and announces the sync destination, and starts the periodic announce.
// ctx bounds startup only.
func Start(ctx context.Context, cfg NodeConfig) (Node, error) {
	runningMu.Lock()
	defer runningMu.Unlock()
	if running {
		return nil, ErrAlreadyRunning
	}

	if cfg.AnnounceInterval <= 0 {
		cfg.AnnounceInterval = DefaultAnnounceInterval
	}

	key, source, err := loadKey(ctx, cfg.Deriver, cfg.IdentityLabel, cfg.IdentityPath)
	if err != nil {
		return nil, err
	}
	id, err := identity.FromBytes(key)
	clear(key)
	if err != nil {
		return nil, fmt.Errorf("ratspeak: load identity: %w", err)
	}

	ep, err := resolveEndpoint(cfg.SharedInstance, nil)
	if err != nil {
		id.Close()
		return nil, err
	}

	debug.SetDebugLevel(debug.DebugWarning)
	identity.InitKnownDestinationsPersistence("", true)

	n, err := rnsnode.New(rnsConfig(ep, cfg.IdentityPath))
	if err != nil {
		id.Close()
		return nil, fmt.Errorf("ratspeak: reticulum node: %w", err)
	}
	if err := n.Start(); err != nil {
		_ = n.Stop()
		id.Close()
		return nil, fmt.Errorf("ratspeak: start reticulum node: %w", err)
	}
	// Reticulum-Go binds the endpoint itself when it cannot join it, which
	// would make this process the shared instance. Refuse that.
	if !n.Config().ConnectedToSharedInstance {
		_ = n.Stop()
		id.Close()
		return nil, fmt.Errorf("%w: %s", ErrSharedInstanceUnavailable, ep)
	}

	tr := n.Transport()
	dest, err := destination.New(id, destination.In, destination.Single, ratspeak.SyncAppName, tr, ratspeak.SyncAspects...)
	if err != nil {
		_ = n.Stop()
		id.Close()
		return nil, fmt.Errorf("ratspeak: sync destination: %w", err)
	}

	rctx, cancel := context.WithCancel(context.Background())
	r := &rnode{
		n:        n,
		tr:       tr,
		id:       id,
		dest:     dest,
		syncAddr: hex.EncodeToString(dest.GetHash()),
		source:   source,
		endpoint: ep,
		ctx:      rctx,
		cancel:   cancel,
		links:    make(map[*link.Link]struct{}),
	}
	dest.AcceptsLinks(true)
	dest.SetLinkEstablishedCallback(r.onInboundLink)

	if err := r.Announce(); err != nil {
		slog.Warn("Ratspeak: initial announce failed", "error", err)
	}
	r.wg.Add(1)
	go r.announceLoop(cfg.AnnounceInterval)

	running = true
	slog.Info("Ratspeak node started", "syncAddress", r.syncAddr, "sharedInstance", ep.String(), "identity", string(source))
	return r, nil
}

// rnsConfig builds a Reticulum config that joins ep as a client and has no
// interfaces of its own. State is kept in memory; ConfigPath only anchors
// the directory Reticulum-Go reads optional tables from.
func rnsConfig(ep endpoint, identityPath string) *common.ReticulumConfig {
	c := common.DefaultConfig()
	c.EnableTransport = false
	c.ShareInstance = true
	c.EnableSandbox = false
	c.EnableSeccomp = false
	c.EnableControlAPI = false
	c.Interfaces = make(map[string]*common.InterfaceConfig)
	c.InMemoryStorage = true
	c.InMemoryPathTable = true
	c.InMemoryKnownDestinations = true
	c.AppName = "syncthing"
	if ep.unix {
		c.SharedInstanceType = common.SharedInstanceUnix
		c.InstanceName = ep.name
	} else {
		c.SharedInstanceType = common.SharedInstanceTCP
		c.SharedInstancePort = ep.port
		// Not used by a client; kept valid and next to the data port as
		// Core and Reticulum lay them out.
		if ep.port < 65535 {
			c.InstanceControlPort = ep.port + 1
		}
	}
	if identityPath != "" {
		c.ConfigPath = filepath.Join(filepath.Dir(identityPath), "reticulum", "config")
	}
	return c
}

func (r *rnode) SyncAddress() string { return r.syncAddr }

func (r *rnode) IdentitySource() IdentitySource { return r.source }

func (r *rnode) SharedInstanceEndpoint() string { return r.endpoint.String() }

func (r *rnode) SharedInstanceConnected() bool { return r.tr.ConnectedToSharedInstance() }

func (r *rnode) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

func (r *rnode) Announce() error {
	if r.isClosed() {
		return ErrClosed
	}
	return r.dest.Announce(false, nil, nil)
}

// announceLoop announces every interval, and again when the connection to
// the shared instance comes back after a drop (for example a Core restart).
func (r *rnode) announceLoop(interval time.Duration) {
	defer r.wg.Done()
	t := time.NewTicker(interval)
	defer t.Stop()
	poll := time.NewTicker(reconnectPollPeriod)
	defer poll.Stop()
	connected := r.tr.ConnectedToSharedInstance()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-t.C:
			if err := r.Announce(); err != nil {
				slog.Debug("Ratspeak: announce failed", "error", err)
			}
		case <-poll.C:
			now := r.tr.ConnectedToSharedInstance()
			if now && !connected {
				if err := r.Announce(); err != nil {
					slog.Debug("Ratspeak: announce after reconnect failed", "error", err)
				}
			}
			connected = now
		}
	}
}

func (r *rnode) trackLink(l *link.Link) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.links[l] = struct{}{}
	return true
}

func (r *rnode) untrackLink(l *link.Link) {
	r.mu.Lock()
	delete(r.links, l)
	r.mu.Unlock()
}

// onInboundLink runs when a peer's link to the sync destination becomes
// active. It installs the channel reader before returning so that early
// channel data is not dropped.
func (r *rnode) onInboundLink(v any) {
	l, ok := v.(*link.Link)
	if !ok || l == nil {
		return
	}
	r.mu.Lock()
	lis := r.listener
	r.mu.Unlock()
	if lis == nil || !r.trackLink(l) {
		l.Teardown()
		return
	}

	s := newLinkStream()
	s.attach(l)
	l.SetLinkClosedCallback(func(*link.Link) {
		s.markClosed()
		r.untrackLink(l)
	})
	// The link may have closed before the callback was set.
	if st := l.GetStatus(); st == link.StatusClosed || st == link.StatusFailed {
		s.markClosed()
		r.untrackLink(l)
	}

	c := newConn(s, Addr{Hash: r.syncAddr}, func() net.Addr { return inboundRemoteAddr(l) })
	if !lis.deliver(c) {
		_ = c.Close()
	}
}

// inboundRemoteAddr is the peer's sync address when the peer identified
// itself on the link (Dial does this), else the link ID.
func inboundRemoteAddr(l *link.Link) net.Addr {
	if rid := l.GetRemoteIdentity(); rid != nil {
		h := destination.Hash(rid, ratspeak.SyncAppName, ratspeak.SyncAspects...)
		return Addr{Hash: hex.EncodeToString(h)}
	}
	return Addr{Hash: "link:" + hex.EncodeToString(l.GetLinkID())}
}

// Listen returns a listener for links to the sync destination. Only one
// listener may be open at a time; close it before calling Listen again.
// Inbound links that arrive while no listener is open are torn down.
func (r *rnode) Listen() (net.Listener, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	if r.listener != nil {
		return nil, ErrListenerActive
	}
	var lis *listener
	lis = newListener(Addr{Hash: r.syncAddr}, listenBacklog, func() {
		r.mu.Lock()
		if r.listener == lis {
			r.listener = nil
		}
		r.mu.Unlock()
	})
	r.listener = lis
	return lis, nil
}

// Dial resolves a path to destHash (32 hex characters) through the shared
// instance, establishes a link and returns it as a net.Conn.
func (r *rnode) Dial(ctx context.Context, destHash string) (net.Conn, error) {
	if r.isClosed() {
		return nil, ErrClosed
	}
	destHash = strings.ToLower(destHash)
	hash, err := ratspeak.ParseDestinationHash(destHash)
	if err != nil {
		return nil, err
	}
	if destHash == r.syncAddr {
		return nil, errors.New("ratspeak: refusing to dial own sync address")
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultDialTimeout)
		defer cancel()
	}
	// Stop waiting if the node closes.
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		select {
		case <-r.ctx.Done():
			stop()
		case <-ctx.Done():
		}
	}()

	if err := r.tr.AwaitPath(ctx, hash); err != nil {
		return nil, fmt.Errorf("ratspeak: no path to %s: %w", destHash, err)
	}
	rid, err := r.recall(ctx, hash)
	if err != nil {
		return nil, fmt.Errorf("ratspeak: unknown identity for %s: %w", destHash, err)
	}
	out, err := destination.FromHash(hash, rid, destination.Single, r.tr)
	if err != nil {
		return nil, fmt.Errorf("ratspeak: destination %s: %w", destHash, err)
	}

	s := newLinkStream()
	established := make(chan struct{})
	l := link.NewLink(out, r.tr, nil,
		func(est *link.Link) {
			// Runs before the channel gate opens; install the reader here.
			s.attach(est)
			close(established)
		},
		func(cl *link.Link) {
			s.markClosed()
			r.untrackLink(cl)
		},
	)
	if !r.trackLink(l) {
		return nil, ErrClosed
	}
	if err := l.Establish(); err != nil {
		r.untrackLink(l)
		return nil, fmt.Errorf("ratspeak: establish link to %s: %w", destHash, err)
	}

	select {
	case <-established:
	case <-s.Done():
		r.untrackLink(l)
		return nil, fmt.Errorf("ratspeak: link to %s failed", destHash)
	case <-ctx.Done():
		l.Teardown()
		r.untrackLink(l)
		return nil, fmt.Errorf("ratspeak: link to %s: %w", destHash, ctx.Err())
	}

	// Lets the listener report our sync address as RemoteAddr. Best effort.
	if err := l.Identify(r.id); err != nil {
		slog.Debug("Ratspeak: link identify failed", "error", err)
	}

	remote := Addr{Hash: destHash}
	return newConn(s, Addr{Hash: r.syncAddr}, func() net.Addr { return remote }), nil
}

// recall returns the announced identity for hash. A path response carries
// the announce, so this normally succeeds at once after AwaitPath.
func (r *rnode) recall(ctx context.Context, hash []byte) (*identity.Identity, error) {
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		id, err := identity.Recall(hash)
		if err == nil {
			return id, nil
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-t.C:
		}
	}
}

// Close stops announcing, closes the listener, tears down all links and
// detaches from the shared instance.
func (r *rnode) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		lis := r.listener
		links := make([]*link.Link, 0, len(r.links))
		for l := range r.links {
			links = append(links, l)
		}
		r.links = map[*link.Link]struct{}{}
		r.mu.Unlock()

		r.cancel()
		r.wg.Wait()
		if lis != nil {
			_ = lis.Close()
		}
		for _, l := range links {
			l.Teardown()
		}
		r.closeErr = r.n.Stop()
		r.id.Close()

		runningMu.Lock()
		running = false
		runningMu.Unlock()
	})
	return r.closeErr
}
