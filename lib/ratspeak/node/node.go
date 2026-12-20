// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package node runs an embedded Reticulum-Go node attached to the shared
// Reticulum instance of a local Ratspeak Core. It exposes links to the sync
// and pairing destinations as net.Conn and net.Listener, and sends and
// receives Ratspeak messages under the device's own identity.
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
	"git.quad4.io/reticulum/Reticulum-Go/protocols/pkg/lxmf"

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
	SharedInstance   string // e.g. "127.0.0.1:37430" or abstract socket name; auto-detect if empty
	IdentityPath     string // the device's Ratspeak identity, created if missing
	AnnounceInterval time.Duration
}

// Node is a running Reticulum node. One identity serves three destinations:
// sync links, pairing links and Ratspeak messages.
type Node interface {
	// SyncAddress is the destination peers dial to sync.
	SyncAddress() string
	Dial(ctx context.Context, destHash string) (net.Conn, error)
	Listen() (net.Listener, error)
	Announce() error

	// DialPair connects to the pairing destination of the device whose
	// sync address is syncAddr.
	DialPair(ctx context.Context, syncAddr string) (net.Conn, error)
	ListenPair() (net.Listener, error)
	// AnnouncePair announces the pairing destination. It is announced
	// only on request, while pairing is open.
	AnnouncePair() error

	// MessageAddress is the address this device sends and receives
	// Ratspeak messages on.
	MessageAddress() string
	SendMessage(ctx context.Context, to, text string) error
	SetMessageHandler(func(Message))
	// SetMessaging turns announcing of the message address on or off.
	// name is the display name other Ratspeak apps show for it.
	SetMessaging(on bool, name string)

	Close() error
}

// Info is optional status a Node implementation may expose. Use a type
// assertion on Node to reach it.
type Info interface {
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
	pairDest *destination.Destination
	msgr     *lxmf.Messenger
	syncAddr string
	msgAddr  string
	endpoint endpoint

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu           sync.Mutex
	closed       bool
	listener     *listener
	pairListener *listener
	links        map[*link.Link]struct{}
	onMessage    func(Message)
	messaging    bool
	verifying    int
	closeOnce    sync.Once
	closeErr     error
}

// Start attaches to the shared instance, loads the device's identity,
// registers its destinations, announces the sync destination and starts the
// periodic announce.
func Start(cfg NodeConfig) (Node, error) {
	runningMu.Lock()
	defer runningMu.Unlock()
	if running {
		return nil, ErrAlreadyRunning
	}

	if cfg.AnnounceInterval <= 0 {
		cfg.AnnounceInterval = DefaultAnnounceInterval
	}

	key, err := loadOrCreateKeyFile(cfg.IdentityPath)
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
	pairDest, err := destination.New(id, destination.In, destination.Single, ratspeak.SyncAppName, tr, ratspeak.PairAspects...)
	if err != nil {
		_ = n.Stop()
		id.Close()
		return nil, fmt.Errorf("ratspeak: pairing destination: %w", err)
	}
	msgr, err := lxmf.NewDeliveryMessenger(id, tr)
	if err != nil {
		_ = n.Stop()
		id.Close()
		return nil, fmt.Errorf("ratspeak: message destination: %w", err)
	}

	rctx, cancel := context.WithCancel(context.Background())
	r := &rnode{
		n:        n,
		tr:       tr,
		id:       id,
		dest:     dest,
		pairDest: pairDest,
		msgr:     msgr,
		syncAddr: hex.EncodeToString(dest.GetHash()),
		msgAddr:  hex.EncodeToString(msgr.DestinationHash()),
		endpoint: ep,
		ctx:      rctx,
		cancel:   cancel,
		links:    make(map[*link.Link]struct{}),
	}
	dest.AcceptsLinks(true)
	dest.SetLinkEstablishedCallback(func(v any) { r.onInboundLink(v, r.syncListener) })
	pairDest.AcceptsLinks(true)
	pairDest.SetLinkEstablishedCallback(func(v any) { r.onInboundLink(v, r.pairingListener) })
	msgr.SetMessageHandler(r.onLXMF)

	if err := r.Announce(); err != nil {
		slog.Warn("Ratspeak: initial announce failed", "error", err)
	}
	r.wg.Add(1)
	go r.announceLoop(cfg.AnnounceInterval)

	running = true
	slog.Info("Ratspeak node started", "syncAddress", r.syncAddr, "sharedInstance", ep.String())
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
	err := r.dest.Announce(false, nil, nil)
	r.mu.Lock()
	messaging := r.messaging
	r.mu.Unlock()
	if messaging {
		err = errors.Join(err, r.msgr.Destination().Announce(false, nil, nil))
	}
	return err
}

func (r *rnode) AnnouncePair() error {
	if r.isClosed() {
		return ErrClosed
	}
	return r.pairDest.Announce(false, nil, nil)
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

func (r *rnode) syncListener() *listener {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.listener
}

func (r *rnode) pairingListener() *listener {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pairListener
}

// onInboundLink runs when a peer's link to the sync or pairing destination
// becomes active. It installs the channel reader before returning so that
// early channel data is not dropped.
func (r *rnode) onInboundLink(v any, listener func() *listener) {
	l, ok := v.(*link.Link)
	if !ok || l == nil {
		return
	}
	lis := listener()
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

// ListenPair returns a listener for links to the pairing destination, with
// the same rules as Listen.
func (r *rnode) ListenPair() (net.Listener, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	if r.pairListener != nil {
		return nil, ErrListenerActive
	}
	var lis *listener
	lis = newListener(Addr{Hash: hex.EncodeToString(r.pairDest.GetHash())}, listenBacklog, func() {
		r.mu.Lock()
		if r.pairListener == lis {
			r.pairListener = nil
		}
		r.mu.Unlock()
	})
	r.pairListener = lis
	return lis, nil
}

// Dial resolves a path to destHash (32 hex characters) through the shared
// instance, establishes a link and returns it as a net.Conn.
func (r *rnode) Dial(ctx context.Context, destHash string) (net.Conn, error) {
	return r.dial(ctx, destHash, false)
}

// DialPair links to the pairing destination that belongs to syncAddr. The
// identity is learned from the sync address; the pairing address follows
// from it.
func (r *rnode) DialPair(ctx context.Context, syncAddr string) (net.Conn, error) {
	return r.dial(ctx, syncAddr, true)
}

func (r *rnode) dial(ctx context.Context, destHash string, pairing bool) (net.Conn, error) {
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
	if pairing {
		hash = destination.Hash(rid, ratspeak.SyncAppName, ratspeak.PairAspects...)
		if err := r.tr.AwaitPath(ctx, hash); err != nil {
			return nil, fmt.Errorf("ratspeak: no path to the pairing address of %s: %w", destHash, err)
		}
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

// Close stops announcing, closes the listeners, tears down all links and
// detaches from the shared instance.
func (r *rnode) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		lis := r.listener
		pairLis := r.pairListener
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
		if pairLis != nil {
			_ = pairLis.Close()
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
