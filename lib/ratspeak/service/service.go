// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package service runs Ratspeak mode inside Syncthing. While the mode is on
// it keeps a connection to the local Ratspeak Core, the Reticulum node used
// by rat:// connections, and the pairing service, and it serves the
// /rest/ratspeak/ API.
//
// Start order: Core connection, sync identity, node, connections
// (SetRatspeakNode), pairing. Teardown runs in reverse. When the Core
// connection drops, pairing stops and starts again on a new connection; the
// node stays up, as it talks to Core's shared Reticulum instance directly.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/syncthing/syncthing/lib/api"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/connections"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/ratspeak"
	"github.com/syncthing/syncthing/lib/ratspeak/coreclient"
	"github.com/syncthing/syncthing/lib/ratspeak/mode"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
	"github.com/syncthing/syncthing/lib/ratspeak/pairing"
)

const (
	coreTimeout     = 30 * time.Second // one Core dial or call
	minRetry        = 5 * time.Second
	maxRetry        = 2 * time.Minute
	refreshInterval = time.Minute
	// While the mode is off, Core is probed only while someone is
	// looking at the status, and at most this often.
	probeInterval = 15 * time.Second
	statusWindow  = time.Minute
	redialDelay   = time.Second
)

// BackendSetter is the part of the API service that takes the backend.
type BackendSetter interface {
	SetRatspeakBackend(api.RatspeakBackend)
}

// configWrapper is the part of config.Wrapper the service uses.
type configWrapper interface {
	MyID() protocol.DeviceID
	ConfigPath() string
	Device(id protocol.DeviceID) (config.DeviceConfiguration, bool)
	Modify(fn config.ModifyFunction) (config.Waiter, error)
	Save() error
}

type modeSwitch interface {
	Enabled() (bool, error)
	Enable() error
	Disable() error
}

// core is a connection to Ratspeak Core.
type core interface {
	coreclient.Client
	identityCore
	RecentPayloadMessages(ctx context.Context) ([]coreclient.InboundMessage, error)
	Done() <-chan struct{}
}

// pairer is the pairing service.
type pairer interface {
	pairing.Service
	Start(ctx context.Context) error
	CatchUp(ctx context.Context, msgs []coreclient.InboundMessage)
}

type deps struct {
	dialCore   func(ctx context.Context) (core, error)
	startNode  func(ctx context.Context, cfg node.NodeConfig) (node.Node, error)
	setNode    func(node.Node)
	newPairing func(cfg pairing.Config) (pairer, error)
	now        func() time.Time
}

// Service is a suture service. It is also the API's RatspeakBackend.
type Service struct {
	cfg       configWrapper
	mode      modeSwitch
	api       BackendSetter
	deps      deps
	keyPath   string
	configDir string
	kick      chan struct{}

	opMu   sync.Mutex      // serializes start, stop and SetMode
	runCtx context.Context // Serve's context; nil when not serving

	mu            sync.Mutex // guards the fields below
	core          core
	node          node.Node
	pairing       pairer
	pairingStop   context.CancelFunc
	source        node.IdentitySource
	coreReachable bool
	primary       string
	displayName   string
	pinErr        *api.RatspeakPINError
	lastErr       string
	lastProbe     time.Time
	lastStatus    time.Time
}

var _ api.RatspeakBackend = (*Service)(nil)

// New returns the Ratspeak service for cfg. apiSvc may be nil when the GUI
// is disabled. appVersion is sent to Core.
func New(cfg config.Wrapper, apiSvc BackendSetter, appVersion string) *Service {
	s := newService(cfg, mode.New(cfg), apiSvc)
	s.deps = deps{
		dialCore: func(ctx context.Context) (core, error) {
			c, err := coreclient.Dial(ctx, coreclient.Options{AppVersion: appVersion})
			if err != nil {
				return nil, err
			}
			return c, nil
		},
		startNode: node.Start,
		setNode:   connections.SetRatspeakNode,
		newPairing: func(c pairing.Config) (pairer, error) {
			p, err := pairing.New(c)
			if err != nil {
				return nil, err
			}
			return p, nil
		},
		now: time.Now,
	}
	return s
}

func newService(cfg configWrapper, m modeSwitch, apiSvc BackendSetter) *Service {
	dir := filepath.Dir(cfg.ConfigPath())
	return &Service{
		cfg:       cfg,
		mode:      m,
		api:       apiSvc,
		keyPath:   filepath.Join(dir, IdentityFileName),
		configDir: dir,
		kick:      make(chan struct{}, 1),
	}
}

func (s *Service) String() string {
	return fmt.Sprintf("ratspeak.Service@%p", s)
}

// Serve runs until ctx ends. It brings Ratspeak mode up when the saved mode
// state says on, keeps it up across Core restarts, and tears it down on
// exit.
func (s *Service) Serve(ctx context.Context) error {
	s.opMu.Lock()
	s.runCtx = ctx
	s.opMu.Unlock()
	if s.api != nil {
		s.api.SetRatspeakBackend(s)
	}
	defer func() {
		if s.api != nil {
			s.api.SetRatspeakBackend(nil)
		}
		s.opMu.Lock()
		s.stopLocked()
		s.closeCoreLocked()
		s.runCtx = nil
		s.opMu.Unlock()
	}()

	refresh := time.NewTicker(refreshInterval)
	defer refresh.Stop()
	backoff := minRetry
	for {
		done, retry := s.reconcile(ctx)
		var timer *time.Timer
		var retryC <-chan time.Time
		if retry {
			timer = time.NewTimer(backoff)
			retryC = timer.C
			backoff = min(2*backoff, maxRetry)
		} else {
			backoff = minRetry
		}
		select {
		case <-ctx.Done():
		case <-s.kick:
		case <-retryC:
		case <-refresh.C:
		case <-done:
			slog.InfoContext(ctx, "Ratspeak Core connection closed; reconnecting")
			select {
			case <-ctx.Done():
			case <-time.After(redialDelay):
			}
		}
		if timer != nil {
			timer.Stop()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (s *Service) wake() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// reconcile brings the running state in line with the saved mode. It
// returns the Core connection's Done channel, if any, and whether to try
// again after a delay.
func (s *Service) reconcile(ctx context.Context) (<-chan struct{}, bool) {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	enabled, err := s.mode.Enabled()
	if err != nil {
		s.setErr(err)
		return nil, true
	}
	if !enabled {
		s.stopLocked()
		s.closeCoreLocked()
		if s.probeWanted() {
			s.probeLocked(ctx)
		}
		return nil, false
	}

	if err := s.ensureCoreLocked(ctx); err != nil {
		s.setErr(err)
		return nil, true
	}
	done := s.core.Done()
	if err := s.refreshIdentityLocked(ctx); err != nil {
		s.setErr(err)
		return done, true
	}
	if s.node == nil {
		s.mu.Lock()
		waitingForPIN := s.pinErr != nil
		s.mu.Unlock()
		if waitingForPIN {
			// Only the user can supply the PIN; do not ask Core again.
			return done, false
		}
		if err := s.startNodeLocked(ctx, nil); err != nil {
			var pe *api.RatspeakPINError
			if errors.As(err, &pe) {
				slog.WarnContext(ctx, "Ratspeak mode needs the identity's PIN; enter it on the Ratspeak page")
				return done, false
			}
			s.setErr(err)
			return done, true
		}
	}
	if s.pairing == nil {
		if err := s.startPairingLocked(ctx); err != nil {
			s.setErr(err)
			return done, true
		}
	}
	s.setErr(nil)
	return done, false
}

// ensureCoreLocked connects to Core unless a live connection exists. A
// closed connection takes pairing with it.
func (s *Service) ensureCoreLocked(ctx context.Context) error {
	if s.core != nil {
		select {
		case <-s.core.Done():
			s.stopPairingLocked()
			s.closeCoreLocked()
		default:
			return nil
		}
	}
	dctx, cancel := context.WithTimeout(ctx, coreTimeout)
	defer cancel()
	c, err := s.deps.dialCore(dctx)
	if err != nil {
		s.mu.Lock()
		s.coreReachable = false
		s.mu.Unlock()
		return fmt.Errorf("ratspeak: connect to Ratspeak Core: %w", err)
	}
	s.mu.Lock()
	s.core = c
	s.coreReachable = true
	s.mu.Unlock()
	return nil
}

func (s *Service) closeCoreLocked() {
	s.mu.Lock()
	c := s.core
	s.core = nil
	s.mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

// refreshIdentityLocked reads the active identity for the status page.
func (s *Service) refreshIdentityLocked(ctx context.Context) error {
	cctx, cancel := context.WithTimeout(ctx, coreTimeout)
	defer cancel()
	id, err := s.core.Identity(cctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		return fmt.Errorf("ratspeak: read active identity: %w", err)
	}
	s.coreReachable = true
	s.primary = strings.ToLower(id.LXMFAddress)
	s.displayName = id.DisplayName
	return nil
}

// startNodeLocked prepares the sync identity and starts the node. The node
// always loads the key file; prepareIdentity has written it, or left it to
// the node to create a fallback key.
func (s *Service) startNodeLocked(ctx context.Context, passcode []byte) error {
	label := ratspeak.IdentityLabel(s.cfg.MyID().String())
	cctx, cancel := context.WithTimeout(ctx, coreTimeout)
	src, err := prepareIdentity(cctx, s.core, label, passcode, s.keyPath)
	cancel()
	if err != nil {
		var pe *api.RatspeakPINError
		if errors.As(err, &pe) {
			s.mu.Lock()
			s.pinErr = pe
			s.mu.Unlock()
		}
		return err
	}
	n, err := s.deps.startNode(ctx, node.NodeConfig{
		IdentityPath:  s.keyPath,
		IdentityLabel: label,
	})
	if err != nil {
		return unavailable(fmt.Errorf("ratspeak: start node: %w", err))
	}
	s.deps.setNode(n)
	s.mu.Lock()
	s.node = n
	s.source = src
	s.pinErr = nil
	s.mu.Unlock()
	slog.InfoContext(ctx, "Ratspeak mode running", "syncAddress", n.SyncAddress(), "identity", string(src))
	return nil
}

// startPairingLocked starts pairing on the current Core connection and
// then catches up on pairing messages Core received while nothing was
// subscribed.
func (s *Service) startPairingLocked(ctx context.Context) error {
	myID := s.cfg.MyID()
	me, _ := s.cfg.Device(myID)
	p, err := s.deps.newPairing(pairing.Config{
		Client:      s.core,
		DeviceID:    myID.String(),
		SyncAddress: s.node.SyncAddress(),
		DeviceName:  me.Name,
		ConfigDir:   s.configDir,
		AddDevice:   s.addDevice,
		Logf: func(format string, args ...any) {
			slog.Info(fmt.Sprintf(format, args...))
		},
	})
	if err != nil {
		return err
	}
	pctx, stop := context.WithCancel(s.runCtx)
	if err := p.Start(pctx); err != nil {
		stop()
		return fmt.Errorf("ratspeak: start pairing: %w", err)
	}

	cctx, cancel := context.WithTimeout(ctx, coreTimeout)
	msgs, err := s.core.RecentPayloadMessages(cctx)
	cancel()
	switch {
	case err == nil:
		p.CatchUp(pctx, msgs)
	case errors.Is(err, ratspeak.ErrUnsupported):
		slog.DebugContext(ctx, "Ratspeak Core has no message search; missed pairing messages are not recovered")
	default:
		slog.WarnContext(ctx, "Ratspeak: could not read recent pairing messages", "error", err)
	}

	s.mu.Lock()
	s.pairing = p
	s.pairingStop = stop
	s.mu.Unlock()
	return nil
}

func (s *Service) stopPairingLocked() {
	s.mu.Lock()
	stop := s.pairingStop
	s.pairing, s.pairingStop = nil, nil
	s.mu.Unlock()
	if stop != nil {
		stop()
	}
}

// stopLocked tears down pairing, then the node. The Core connection is
// closed separately.
func (s *Service) stopLocked() {
	s.stopPairingLocked()
	s.mu.Lock()
	n := s.node
	s.node = nil
	s.source = ""
	s.mu.Unlock()
	if n != nil {
		s.deps.setNode(nil)
		if err := n.Close(); err != nil {
			slog.Warn("Ratspeak: closing node", "error", err)
		}
	}
}

// probeWanted reports whether the status page is open and Core has not
// been probed recently.
func (s *Service) probeWanted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.deps.now()
	return now.Sub(s.lastStatus) < statusWindow && now.Sub(s.lastProbe) >= probeInterval
}

// probeLocked connects to Core once to fill in the status while the mode
// is off.
func (s *Service) probeLocked(ctx context.Context) {
	s.mu.Lock()
	s.lastProbe = s.deps.now()
	s.mu.Unlock()
	err := s.ensureCoreLocked(ctx)
	if err == nil {
		err = s.refreshIdentityLocked(ctx)
		s.closeCoreLocked()
	}
	s.setErr(err)
}

func (s *Service) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		s.lastErr = ""
		return
	}
	s.lastErr = err.Error()
}

// addDevice is pairing's AddDevice callback. A new device gets the rat://
// address as its only address, with introducer and auto-accept off.
func (s *Service) addDevice(deviceID, name, address string) error {
	id, err := protocol.DeviceIDFromString(deviceID)
	if err != nil {
		return err
	}
	if id == s.cfg.MyID() {
		return errors.New("ratspeak: refusing to add this device to itself")
	}
	u, err := url.Parse(address)
	if err != nil {
		return err
	}
	hash, err := ratspeak.ParseSyncURL(u)
	if err != nil {
		return err
	}
	addr := ratspeak.SyncURL(hash)
	w, err := s.cfg.Modify(func(cfg *config.Configuration) {
		setRatDevice(cfg, id, name, addr)
	})
	if err != nil {
		return err
	}
	w.Wait()
	return s.cfg.Save()
}

// setRatDevice adds a device reached at addr, or points an existing device
// at addr. An existing device keeps its settings and non-rat addresses;
// its old rat:// addresses are replaced.
func setRatDevice(cfg *config.Configuration, id protocol.DeviceID, name, addr string) {
	if dev, _, ok := cfg.Device(id); ok {
		addrs := []string{addr}
		for _, a := range dev.Addresses {
			if !strings.HasPrefix(a, ratspeak.URLScheme+"://") {
				addrs = append(addrs, a)
			}
		}
		dev.Addresses = addrs
		if dev.Name == "" {
			dev.Name = name
		}
		cfg.SetDevice(dev)
		return
	}
	dev := cfg.Defaults.Device.Copy()
	dev.DeviceID = id
	dev.Name = name
	dev.Addresses = []string{addr}
	dev.Introducer = false
	dev.AutoAcceptFolders = false
	cfg.SetDevice(dev)
}

// API backend.

// Status implements api.RatspeakBackend.
func (s *Service) Status() api.RatspeakStatus {
	enabled, modeErr := s.mode.Enabled()

	s.mu.Lock()
	now := s.deps.now()
	wakeForProbe := !enabled && now.Sub(s.lastStatus) >= statusWindow
	s.lastStatus = now
	st := api.RatspeakStatus{
		Enabled:        enabled,
		CoreReachable:  s.coreReachable,
		PrimaryAddress: s.primary,
		DisplayName:    s.displayName,
		IdentitySource: string(s.source),
		SignatureCheck: api.RatspeakSignatureNotReported,
		Error:          s.lastErr,
	}
	if s.core != nil {
		select {
		case <-s.core.Done():
			st.CoreReachable = false
		default:
		}
	}
	if s.node != nil {
		st.SyncAddress = s.node.SyncAddress()
		st.SharedInstanceReachable = true
		if info, ok := s.node.(node.Info); ok {
			st.SharedInstanceReachable = info.SharedInstanceConnected()
		}
	}
	p := s.pairing
	pinErr := s.pinErr
	running := s.node != nil
	s.mu.Unlock()

	if p != nil {
		ps := p.Status()
		if ps.SignatureCheck == pairing.SignatureReported {
			st.SignatureCheck = api.RatspeakSignatureReported
		}
		if st.Error == "" {
			st.Error = ps.LastError
		}
	}
	if enabled && !running && pinErr != nil {
		st.PINRequired = true
		st.TriesLeft = pinErr.TriesLeft
		st.Error = pinErr.Message
	}
	if modeErr != nil {
		st.Error = modeErr.Error()
	}
	if wakeForProbe {
		s.wake()
	}
	return st
}

// SetMode implements api.RatspeakBackend. Turning the mode on first sets up
// the sync identity, so that a missing or wrong PIN leaves the mode off.
func (s *Service) SetMode(ctx context.Context, enabled bool, passcode []byte) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.runCtx == nil || s.runCtx.Err() != nil {
		return errNotServing
	}
	defer s.wake()

	if !enabled {
		// Restore the options first; if that fails the mode stays on and
		// so does the node, so the device stays reachable.
		if err := s.mode.Disable(); err != nil {
			return err
		}
		s.stopLocked()
		s.closeCoreLocked()
		s.mu.Lock()
		s.pinErr = nil
		s.mu.Unlock()
		return nil
	}

	if err := s.ensureCoreLocked(ctx); err != nil {
		return unavailable(err)
	}
	if err := s.refreshIdentityLocked(ctx); err != nil {
		return unavailable(err)
	}
	if s.node == nil {
		if err := s.startNodeLocked(ctx, passcode); err != nil {
			return err
		}
	}
	if err := s.mode.Enable(); err != nil {
		return err
	}
	if s.pairing == nil {
		if err := s.startPairingLocked(ctx); err != nil {
			// The mode is on; the service loop retries pairing.
			s.setErr(err)
		}
	}
	return nil
}

var errNotServing = unavailable(errors.New("ratspeak: service is not running"))

func (s *Service) currentPairing() pairer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pairing
}

// RequestPair implements api.RatspeakBackend.
func (s *Service) RequestPair(ctx context.Context, peerAddress, peerName string) (api.RatspeakRequest, error) {
	p := s.currentPairing()
	if p == nil {
		return api.RatspeakRequest{}, errNotRunning
	}
	r, err := p.RequestPair(ctx, peerAddress, peerName)
	if err != nil {
		return api.RatspeakRequest{}, pairingError(err)
	}
	return toAPIRequest(r), nil
}

// Pending implements api.RatspeakBackend.
func (s *Service) Pending() []api.RatspeakRequest {
	p := s.currentPairing()
	if p == nil {
		return nil
	}
	return toAPIRequests(p.Pending())
}

// Approve implements api.RatspeakBackend.
func (s *Service) Approve(ctx context.Context, reqID, code string) error {
	p := s.currentPairing()
	if p == nil {
		return errNotRunning
	}
	return pairingError(p.Approve(ctx, reqID, code))
}

// Deny implements api.RatspeakBackend.
func (s *Service) Deny(reqID string) error {
	p := s.currentPairing()
	if p == nil {
		return errNotRunning
	}
	return pairingError(p.Deny(reqID))
}

// Paired implements api.RatspeakBackend.
func (s *Service) Paired() []api.RatspeakPairedDevice {
	p := s.currentPairing()
	if p == nil {
		return nil
	}
	return toAPIPaired(p.Paired(), func(deviceID string) string {
		id, err := protocol.DeviceIDFromString(deviceID)
		if err != nil {
			return ""
		}
		dev, ok := s.cfg.Device(id)
		if !ok {
			return ""
		}
		return ratHash(dev.Addresses)
	})
}
