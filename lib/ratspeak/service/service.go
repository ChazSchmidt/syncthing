// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package service runs Ratspeak inside Syncthing: the Reticulum node used
// by rat:// connections, code pairing, the owner lock, and the
// /rest/ratspeak/ API.
//
// The only thing it needs from Ratspeak Core is the shared Reticulum
// instance. It does not use Core's control channel or any Core identity.
package service

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/syncthing/syncthing/lib/api"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/connections"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/ratspeak"
	"github.com/syncthing/syncthing/lib/ratspeak/mode"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
	"github.com/syncthing/syncthing/lib/ratspeak/owner"
	"github.com/syncthing/syncthing/lib/ratspeak/pairing"
)

const (
	// IdentityFileName holds the device's Ratspeak identity, next to
	// config.xml.
	IdentityFileName = "ratspeak-sync.identity"
	// OwnerFileName holds the owner lock's state, next to config.xml.
	OwnerFileName = "ratspeak-owner.json"

	minRetry        = 5 * time.Second
	maxRetry        = 2 * time.Minute
	refreshInterval = time.Minute
	pairDialTimeout = 3 * time.Minute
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
	DeviceList() []config.DeviceConfiguration
	Modify(fn config.ModifyFunction) (config.Waiter, error)
	RemoveDevice(id protocol.DeviceID) (config.Waiter, error)
	Save() error
}

type modeSwitch interface {
	Enabled() (bool, error)
	Enable() error
	Disable() error
}

type deps struct {
	startNode func(cfg node.NodeConfig) (node.Node, error)
	setNode   func(node.Node)
	setGate   func(connections.DeviceGate)
}

// Service is a suture service. It is also the API's RatspeakBackend.
type Service struct {
	cfg       configWrapper
	mode      modeSwitch
	api       BackendSetter
	deps      deps
	keyPath   string
	ownerPath string
	kick      chan struct{}

	opMu sync.Mutex // serializes start, stop and mode changes

	mu       sync.Mutex // guards the fields below
	node     node.Node
	pairing  *pairing.Service
	pairStop context.CancelFunc
	lock     *owner.Lock
	lockErr  error
	lastErr  string
}

var _ api.RatspeakBackend = (*Service)(nil)

// New returns the Ratspeak service for cfg. apiSvc may be nil when the GUI
// is disabled.
func New(cfg config.Wrapper, apiSvc BackendSetter) *Service {
	s := newService(cfg, mode.New(cfg), apiSvc)
	s.deps = deps{
		startNode: node.Start,
		setNode:   connections.SetRatspeakNode,
		setGate:   connections.SetDeviceGate,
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
		ownerPath: filepath.Join(dir, OwnerFileName),
		kick:      make(chan struct{}, 1),
	}
}

func (s *Service) String() string {
	return fmt.Sprintf("ratspeak.Service@%p", s)
}

// Serve runs until ctx ends. It applies the owner lock, brings the node up
// when the saved mode says on, keeps trying while Core is not running, and
// tears everything down on exit.
func (s *Service) Serve(ctx context.Context) error {
	lock, err := owner.Open(owner.Config{
		Path:         s.ownerPath,
		Send:         s.sendMessage,
		DeviceName:   s.deviceName,
		Devices:      s.otherDevices,
		RemoveDevice: s.removeDevice,
		Rand:         rand.Reader,
	})
	s.mu.Lock()
	s.lock, s.lockErr = lock, err
	s.mu.Unlock()
	if err != nil {
		// The lock's state cannot be read, so it is not known which
		// devices were approved. Hold them all until this is fixed.
		slog.ErrorContext(ctx, "Ratspeak owner lock state is unreadable; holding all connections", "error", err)
		s.deps.setGate(func(protocol.DeviceID, string) error { return err })
	} else {
		s.deps.setGate(func(id protocol.DeviceID, name string) error { return lock.Allow(id.String(), name) })
	}

	var wg sync.WaitGroup
	if lock != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = lock.Run(ctx)
		}()
	}
	if s.api != nil {
		s.api.SetRatspeakBackend(s)
	}
	defer func() {
		if s.api != nil {
			s.api.SetRatspeakBackend(nil)
		}
		s.opMu.Lock()
		s.stopLocked()
		s.opMu.Unlock()
		wg.Wait()
		s.deps.setGate(nil)
	}()

	refresh := time.NewTicker(refreshInterval)
	defer refresh.Stop()
	backoff := minRetry
	for {
		var retryC <-chan time.Time
		var timer *time.Timer
		if s.reconcile() {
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
// reports whether to try again after a delay.
func (s *Service) reconcile() (retry bool) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	on, err := s.mode.Enabled()
	if err != nil {
		s.setErr(err)
		return true
	}
	if !on {
		s.stopLocked()
		s.setErr(nil)
		return false
	}
	if err := s.startLocked(); err != nil {
		s.setErr(err)
		return true
	}
	s.setErr(nil)
	s.syncMessaging()
	return false
}

// startLocked starts the node and pairing if they are not running. The
// caller holds opMu.
func (s *Service) startLocked() error {
	s.mu.Lock()
	running := s.node != nil
	s.mu.Unlock()
	if running {
		return nil
	}
	n, err := s.deps.startNode(node.NodeConfig{IdentityPath: s.keyPath})
	if err != nil {
		return err
	}
	p := pairing.New(pairing.Config{
		Self: func() pairing.Info {
			return pairing.Info{DeviceID: s.cfg.MyID().String(), Name: s.deviceName(), SyncAddress: n.SyncAddress()}
		},
		AddDevice: func(i pairing.Info) error { return s.addDevice(i.DeviceID, i.Name, i.SyncAddress) },
	})
	lis, err := n.ListenPair()
	if err != nil {
		_ = n.Close()
		return err
	}
	pctx, stop := context.WithCancel(context.Background())
	go func() {
		_ = p.Serve(pctx, lis)
		_ = lis.Close()
	}()
	n.SetMessageHandler(s.onMessage)

	s.mu.Lock()
	s.node, s.pairing, s.pairStop = n, p, stop
	s.mu.Unlock()
	s.deps.setNode(n)
	return nil
}

// stopLocked stops pairing and the node. The caller holds opMu.
func (s *Service) stopLocked() {
	s.mu.Lock()
	n, stop := s.node, s.pairStop
	s.node, s.pairing, s.pairStop = nil, nil, nil
	s.mu.Unlock()
	if n == nil {
		return
	}
	stop()
	s.deps.setNode(nil)
	if err := n.Close(); err != nil {
		slog.Debug("Ratspeak: closing node", "error", err)
	}
}

// syncMessaging announces the message address while the owner lock is on.
func (s *Service) syncMessaging() {
	s.mu.Lock()
	n, lock := s.node, s.lock
	s.mu.Unlock()
	if n == nil || lock == nil {
		return
	}
	n.SetMessaging(lock.Status().Enabled, s.deviceName()+" (Syncthing)")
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

func (s *Service) onMessage(m node.Message) {
	s.mu.Lock()
	lock := s.lock
	s.mu.Unlock()
	if lock == nil {
		return
	}
	lock.Handle(owner.Message{ID: m.ID, From: m.From, FromKey: m.FromKey, Verified: m.Verified, Text: m.Text, Packed: m.Packed})
}

func (s *Service) sendMessage(ctx context.Context, to, text string) error {
	s.mu.Lock()
	n := s.node
	s.mu.Unlock()
	if n == nil {
		return errors.New("ratspeak: not running")
	}
	return n.SendMessage(ctx, to, text)
}

func (s *Service) deviceName() string {
	if dev, ok := s.cfg.Device(s.cfg.MyID()); ok && dev.Name != "" {
		return dev.Name
	}
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return s.cfg.MyID().Short().String()
}

func (s *Service) otherDevices() []owner.Device {
	var out []owner.Device
	for _, dev := range s.cfg.DeviceList() {
		if dev.DeviceID != s.cfg.MyID() {
			out = append(out, owner.Device{ID: dev.DeviceID.String(), Name: dev.Name})
		}
	}
	return out
}

func (s *Service) removeDevice(deviceID string) error {
	id, err := protocol.DeviceIDFromString(deviceID)
	if err != nil {
		return err
	}
	if id == s.cfg.MyID() {
		return errors.New("ratspeak: refusing to remove this device")
	}
	if _, ok := s.cfg.Device(id); !ok {
		return nil
	}
	w, err := s.cfg.RemoveDevice(id)
	if err != nil {
		return err
	}
	w.Wait()
	return s.cfg.Save()
}

// addDevice adds a device reached at a sync address. A new device gets the
// rat:// address as its only address, with introducer and auto-accept off.
func (s *Service) addDevice(deviceID, name, syncAddr string) error {
	id, err := protocol.DeviceIDFromString(deviceID)
	if err != nil {
		return err
	}
	if id == s.cfg.MyID() {
		return errors.New("ratspeak: refusing to add this device to itself")
	}
	if _, err := ratspeak.ParseDestinationHash(syncAddr); err != nil {
		return err
	}
	addr := ratspeak.SyncURL(syncAddr)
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
	s.mu.Lock()
	n, p, lock, lockErr, lastErr := s.node, s.pairing, s.lock, s.lockErr, s.lastErr
	s.mu.Unlock()

	st := api.RatspeakStatus{Error: lastErr}
	if on, err := s.mode.Enabled(); err != nil {
		st.Error = err.Error()
	} else {
		st.Enabled = on
	}
	if n != nil {
		st.SyncAddress = n.SyncAddress()
		st.ID = ratspeak.FormatID(s.cfg.MyID().String(), n.SyncAddress())
		st.Owner.MessageAddress = n.MessageAddress()
		if info, ok := n.(node.Info); ok {
			st.SharedInstance = info.SharedInstanceEndpoint()
			st.SharedInstanceReachable = info.SharedInstanceConnected()
		}
	}
	if p != nil {
		st.Pairing = pairingState(p.State())
	}
	switch {
	case lockErr != nil:
		st.Owner.Enabled = true
		st.Owner.Error = lockErr.Error()
	case lock != nil:
		ls := lock.Status()
		st.Owner.Enabled = ls.Enabled
		st.Owner.Address = ls.Owner
		st.Owner.Verified = ls.OwnerVerified
		st.Owner.ClaimCode = ls.ClaimCode
		st.Owner.ClaimCodeExpires = stamp(ls.ClaimCodeExpires)
		st.Owner.Approved = ls.Approved
		st.Owner.Error = ls.Error
		for _, r := range ls.Waiting {
			st.Owner.Waiting = append(st.Owner.Waiting, api.RatspeakWaiting{
				DeviceID: r.DeviceID, Name: r.Name, Code: r.Code,
				Created: stamp(r.Created), Expires: stamp(r.Expires), Sent: r.Sent,
			})
		}
	}
	return st
}

func pairingState(st pairing.State) api.RatspeakPairing {
	return api.RatspeakPairing{Open: st.Open, Code: st.Code, Expires: stamp(st.Expires), TriesLeft: st.TriesLeft}
}

func stamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// SetMode implements api.RatspeakBackend.
func (s *Service) SetMode(_ context.Context, enabled bool) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if !enabled {
		s.mu.Lock()
		lock, lockErr := s.lock, s.lockErr
		s.mu.Unlock()
		if lockErr != nil || (lock != nil && lock.Status().Enabled) {
			// With the lock on and the node off, nobody could be asked
			// to approve anything.
			return fmt.Errorf("%w: the owner lock is on; turn it off first", api.ErrRatspeakForbidden)
		}
		if err := s.mode.Disable(); err != nil {
			return err
		}
		s.stopLocked()
		s.setErr(nil)
		return nil
	}
	if err := s.mode.Enable(); err != nil {
		return err
	}
	if err := s.startLocked(); err != nil {
		// The mode stays on; Serve keeps trying.
		s.setErr(err)
		s.wake()
		if errors.Is(err, node.ErrSharedInstanceUnavailable) {
			return fmt.Errorf("%w: Ratspeak mode is on, but Ratspeak Core's shared instance is not reachable yet: %v", api.ErrRatspeakUnavailable, err)
		}
		return err
	}
	s.setErr(nil)
	s.syncMessaging()
	return nil
}

func (s *Service) running() (node.Node, *pairing.Service, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.node == nil || s.pairing == nil {
		return nil, nil, fmt.Errorf("%w: Ratspeak mode is off or Core is not reachable", api.ErrRatspeakUnavailable)
	}
	return s.node, s.pairing, nil
}

// AddDevice implements api.RatspeakBackend.
func (s *Service) AddDevice(ctx context.Context, ratspeakID, name, pairingCode string) (api.RatspeakDevice, error) {
	deviceID, syncAddr, err := ratspeak.ParseID(ratspeakID)
	if err != nil {
		return api.RatspeakDevice{}, fmt.Errorf("%w: %v", api.ErrRatspeakBadRequest, err)
	}
	id, err := protocol.DeviceIDFromString(deviceID)
	if err != nil {
		return api.RatspeakDevice{}, fmt.Errorf("%w: device ID: %v", api.ErrRatspeakBadRequest, err)
	}
	if id == s.cfg.MyID() {
		return api.RatspeakDevice{}, fmt.Errorf("%w: that is this device's own ID", api.ErrRatspeakBadRequest)
	}
	name = ratspeak.CleanName(name)

	if pairingCode == "" {
		if err := s.addDevice(id.String(), name, syncAddr); err != nil {
			return api.RatspeakDevice{}, err
		}
		return api.RatspeakDevice{DeviceID: id.String(), Name: name, SyncAddress: syncAddr}, nil
	}

	n, p, err := s.running()
	if err != nil {
		return api.RatspeakDevice{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, pairDialTimeout)
	defer cancel()
	conn, err := n.DialPair(ctx, syncAddr)
	if err != nil {
		return api.RatspeakDevice{}, fmt.Errorf("%w: could not reach the other device: %v", api.ErrRatspeakUnavailable, err)
	}
	defer conn.Close()
	peer, err := p.Initiate(ctx, conn, syncAddr, pairingCode, id.String())
	switch {
	case err == nil:
	case errors.Is(err, pairing.ErrWrongCode), errors.Is(err, pairing.ErrPeerUnverified), errors.Is(err, pairing.ErrBadCode),
		errors.Is(err, pairing.ErrNotOpen), errors.Is(err, pairing.ErrBusy), errors.Is(err, pairing.ErrOtherDevice):
		return api.RatspeakDevice{}, fmt.Errorf("%w: %v", api.ErrRatspeakBadRequest, err)
	default:
		return api.RatspeakDevice{}, err
	}
	if name == "" {
		name = peer.Name
	}
	return api.RatspeakDevice{DeviceID: peer.DeviceID, Name: name, SyncAddress: peer.SyncAddress, Paired: true}, nil
}

// SetPairing implements api.RatspeakBackend.
func (s *Service) SetPairing(open bool) (api.RatspeakPairing, error) {
	n, p, err := s.running()
	if err != nil {
		return api.RatspeakPairing{}, err
	}
	if !open {
		p.Close()
		return api.RatspeakPairing{}, nil
	}
	st, err := p.Open()
	if err != nil {
		return api.RatspeakPairing{}, err
	}
	if err := n.AnnouncePair(); err != nil {
		slog.Debug("Ratspeak: announce of the pairing address failed", "error", err)
	}
	return pairingState(st), nil
}

// SetOwnerLock implements api.RatspeakBackend.
func (s *Service) SetOwnerLock(enabled bool, ownerAddr string) error {
	s.mu.Lock()
	lock, lockErr := s.lock, s.lockErr
	s.mu.Unlock()
	if lockErr != nil {
		return lockErr
	}
	if lock == nil {
		return fmt.Errorf("%w: not started", api.ErrRatspeakUnavailable)
	}
	if !enabled {
		if err := lock.Disable(); err != nil {
			return ownerErr(err)
		}
		s.syncMessaging()
		return nil
	}
	// The lock asks the owner over Ratspeak, so the node has to be up.
	if _, _, err := s.running(); err != nil {
		return err
	}
	if err := lock.Enable(ownerAddr); err != nil {
		return ownerErr(err)
	}
	s.syncMessaging()
	return nil
}

func ownerErr(err error) error {
	if errors.Is(err, owner.ErrOwnerOnly) {
		return fmt.Errorf("%w: %v", api.ErrRatspeakForbidden, err)
	}
	return err
}
