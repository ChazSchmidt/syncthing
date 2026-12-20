// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package service

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/api"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/ratspeak"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
)

const ownerAddr = "0123456789abcdef0123456789abcdef"

var ownerKey = []byte("owner public key")

// fakeConfig is a configWrapper over an in-memory configuration.
type fakeConfig struct {
	mu      sync.Mutex
	path    string
	id      protocol.DeviceID
	cfg     config.Configuration
	saveErr error
}

type noWait struct{}

func (noWait) Wait() {}

func (c *fakeConfig) MyID() protocol.DeviceID { return c.id }
func (c *fakeConfig) ConfigPath() string      { return c.path }
func (c *fakeConfig) Save() error             { c.mu.Lock(); defer c.mu.Unlock(); return c.saveErr }

func (c *fakeConfig) Device(id protocol.DeviceID) (config.DeviceConfiguration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	dev, _, ok := c.cfg.Device(id)
	return dev, ok
}

func (c *fakeConfig) DeviceList() []config.DeviceConfiguration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.cfg.Devices)
}

func (c *fakeConfig) Modify(fn config.ModifyFunction) (config.Waiter, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fn(&c.cfg)
	return noWait{}, nil
}

func (c *fakeConfig) RemoveDevice(id protocol.DeviceID) (config.Waiter, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cfg.Devices = slices.DeleteFunc(c.cfg.Devices, func(d config.DeviceConfiguration) bool { return d.DeviceID == id })
	return noWait{}, nil
}

type fakeMode struct {
	mu sync.Mutex
	on bool
}

func (m *fakeMode) Enabled() (bool, error) { m.mu.Lock(); defer m.mu.Unlock(); return m.on, nil }
func (m *fakeMode) Enable() error          { m.mu.Lock(); defer m.mu.Unlock(); m.on = true; return nil }
func (m *fakeMode) Disable() error         { m.mu.Lock(); defer m.mu.Unlock(); m.on = false; return nil }

// fakeNet connects fake nodes by sync address.
type fakeNet struct {
	mu    sync.Mutex
	nodes map[string]*fakeNode
}

type fakeNode struct {
	net      *fakeNet
	syncAddr string
	msgAddr  string

	mu        sync.Mutex
	pair      *pipeListener
	handler   func(node.Message)
	messaging bool
	sent      []string
	closed    bool
}

func (n *fakeNode) SyncAddress() string    { return n.syncAddr }
func (n *fakeNode) MessageAddress() string { return n.msgAddr }
func (n *fakeNode) Announce() error        { return nil }
func (n *fakeNode) AnnouncePair() error    { return nil }

func (n *fakeNode) Dial(context.Context, string) (net.Conn, error) {
	return nil, errors.New("not implemented")
}
func (n *fakeNode) Listen() (net.Listener, error) { return nil, errors.New("not implemented") }

func (n *fakeNode) ListenPair() (net.Listener, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pair = &pipeListener{conns: make(chan net.Conn), done: make(chan struct{})}
	return n.pair, nil
}

func (n *fakeNode) DialPair(_ context.Context, syncAddr string) (net.Conn, error) {
	n.net.mu.Lock()
	peer := n.net.nodes[syncAddr]
	n.net.mu.Unlock()
	if peer == nil {
		return nil, errors.New("no path")
	}
	peer.mu.Lock()
	lis := peer.pair
	peer.mu.Unlock()
	a, b := net.Pipe()
	select {
	case lis.conns <- b:
		return a, nil
	case <-lis.done:
		return nil, errors.New("closed")
	}
}

func (n *fakeNode) SendMessage(_ context.Context, to, text string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sent = append(n.sent, to+": "+text)
	return nil
}

func (n *fakeNode) SetMessageHandler(h func(node.Message)) {
	n.mu.Lock()
	n.handler = h
	n.mu.Unlock()
}

func (n *fakeNode) SetMessaging(on bool, _ string) {
	n.mu.Lock()
	n.messaging = on
	n.mu.Unlock()
}

func (n *fakeNode) Close() error {
	n.mu.Lock()
	n.closed = true
	n.mu.Unlock()
	return nil
}

func (n *fakeNode) SharedInstanceEndpoint() string { return "127.0.0.1:37430" }
func (n *fakeNode) SharedInstanceConnected() bool  { return true }

type pipeListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *pipeListener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *pipeListener) Addr() net.Addr { return &net.UnixAddr{Name: "pair"} }

type harness struct {
	t    *testing.T
	svc  *Service
	cfg  *fakeConfig
	mode *fakeMode
	node *fakeNode
}

// start runs a service with Ratspeak mode on and waits for its node.
func start(t *testing.T, fn *fakeNet, n byte, modeOn bool) *harness {
	t.Helper()
	h := &harness{t: t, mode: &fakeMode{on: modeOn}}
	h.cfg = &fakeConfig{path: filepath.Join(t.TempDir(), "config.xml"), id: protocol.DeviceID{n}}
	h.cfg.cfg.Devices = []config.DeviceConfiguration{{DeviceID: h.cfg.id, Name: fmt.Sprintf("device-%d", n)}}
	h.node = &fakeNode{
		net:      fn,
		syncAddr: strings.Repeat(fmt.Sprintf("%02x", n), 16),
		msgAddr:  strings.Repeat(fmt.Sprintf("%02x", n+0x80), 16),
	}
	fn.mu.Lock()
	fn.nodes[h.node.syncAddr] = h.node
	fn.mu.Unlock()

	h.svc = newService(h.cfg, h.mode)
	h.svc.deps = deps{
		startNode: func(cfg node.NodeConfig) (node.Node, error) {
			if cfg.IdentityPath != filepath.Join(filepath.Dir(h.cfg.path), IdentityFileName) {
				t.Errorf("identity path %q", cfg.IdentityPath)
			}
			return h.node, nil
		},
		setNode: func(node.Node) {},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = h.svc.Serve(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	if modeOn {
		h.wait(func() bool { return h.svc.Status().SyncAddress != "" })
	}
	return h
}

func (h *harness) wait(cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (h *harness) sent() []string {
	h.node.mu.Lock()
	defer h.node.mu.Unlock()
	out := h.node.sent
	h.node.sent = nil
	return out
}

// fromOwner delivers a verified message from the owner.
func (h *harness) fromOwner(id, text string) {
	h.node.mu.Lock()
	handler := h.node.handler
	h.node.mu.Unlock()
	handler(node.Message{ID: id, From: ownerAddr, FromKey: ownerKey, Verified: true, Text: text})
}

func newNet() *fakeNet { return &fakeNet{nodes: make(map[string]*fakeNode)} }

func TestModeAndStatus(t *testing.T) {
	h := start(t, newNet(), 1, false)
	st := h.svc.Status()
	if st.Enabled || st.SyncAddress != "" || st.ID != "" || st.Owner.Enabled {
		t.Fatalf("%+v", st)
	}
	if _, err := h.svc.SetPairing(true); !errors.Is(err, api.ErrRatspeakUnavailable) {
		t.Fatalf("pairing while off: %v", err)
	}
	if err := h.svc.SetOwnerLock(true, ""); !errors.Is(err, api.ErrRatspeakUnavailable) {
		t.Fatalf("lock while off: %v", err)
	}

	if err := h.svc.SetMode(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	st = h.svc.Status()
	want := ratspeak.FormatID(h.cfg.id.String(), h.node.syncAddr)
	if !st.Enabled || st.SyncAddress != h.node.syncAddr || st.ID != want || !st.SharedInstanceReachable {
		t.Fatalf("%+v", st)
	}
	if st.Owner.MessageAddress != h.node.msgAddr || st.Pairing.Open {
		t.Fatalf("%+v", st)
	}

	if err := h.svc.SetMode(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if st := h.svc.Status(); st.Enabled || st.SyncAddress != "" || !h.node.closed {
		t.Fatalf("%+v", st)
	}
}

func TestAddDeviceByID(t *testing.T) {
	h := start(t, newNet(), 1, true)
	peer := protocol.DeviceID{9}
	addr := strings.Repeat("09", 16)

	dev, err := h.svc.AddDevice(context.Background(), ratspeak.FormatID(peer.String(), addr), "Server", "")
	if err != nil {
		t.Fatal(err)
	}
	if dev.Paired || dev.DeviceID != peer.String() || dev.SyncAddress != addr {
		t.Fatalf("%+v", dev)
	}
	got, ok := h.cfg.Device(peer)
	if !ok || got.Name != "Server" || len(got.Addresses) != 1 || got.Addresses[0] != "rat://"+addr || got.Introducer || got.AutoAcceptFolders {
		t.Fatalf("%+v", got)
	}

	for _, bad := range []string{"nonsense", peer.String(), ratspeak.FormatID(h.cfg.id.String(), addr), "AAAAAAA@" + addr} {
		if _, err := h.svc.AddDevice(context.Background(), bad, "", ""); !errors.Is(err, api.ErrRatspeakBadRequest) {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestPairWithCode(t *testing.T) {
	fn := newNet()
	a := start(t, fn, 1, true)
	b := start(t, fn, 2, true)

	if _, err := a.svc.AddDevice(context.Background(), b.svc.Status().ID, "", "K7Q2M9"); !errors.Is(err, api.ErrRatspeakBadRequest) {
		t.Fatalf("pairing while closed: %v", err)
	}

	st, err := b.svc.SetPairing(true)
	if err != nil || !st.Open || len(st.Code) != 6 {
		t.Fatalf("%+v %v", st, err)
	}
	if got := b.svc.Status().Pairing; got.Code != st.Code {
		t.Fatalf("%+v", got)
	}
	dev, err := a.svc.AddDevice(context.Background(), b.svc.Status().ID, "", st.Code)
	if err != nil {
		t.Fatal(err)
	}
	if !dev.Paired || dev.DeviceID != b.cfg.id.String() || dev.Name != "device-2" {
		t.Fatalf("%+v", dev)
	}
	onA, ok := a.cfg.Device(b.cfg.id)
	if !ok || onA.Addresses[0] != "rat://"+b.node.syncAddr || onA.Name != "device-2" {
		t.Fatalf("%+v", onA)
	}
	b.wait(func() bool { _, ok := b.cfg.Device(a.cfg.id); return ok })
	onB, _ := b.cfg.Device(a.cfg.id)
	if onB.Addresses[0] != "rat://"+a.node.syncAddr || onB.Name != "device-1" {
		t.Fatalf("%+v", onB)
	}
	if b.svc.Status().Pairing.Open {
		t.Fatal("pairing still open")
	}

	// The right code for a different device ID adds nobody.
	c := start(t, fn, 3, true)
	st, _ = c.svc.SetPairing(true)
	wrongID := ratspeak.FormatID(protocol.DeviceID{7}.String(), c.node.syncAddr)
	if _, err := a.svc.AddDevice(context.Background(), wrongID, "", st.Code); !errors.Is(err, api.ErrRatspeakBadRequest) {
		t.Fatalf("got %v", err)
	}
	if _, ok := a.cfg.Device(protocol.DeviceID{7}); ok {
		t.Fatal("added the wrong device")
	}
	if _, ok := c.cfg.Device(a.cfg.id); ok {
		t.Fatal("the other side added us")
	}
}

func TestOwnerLock(t *testing.T) {
	h := start(t, newNet(), 1, true)
	old, fresh := protocol.DeviceID{5}, protocol.DeviceID{6}
	_, _ = h.cfg.Modify(func(c *config.Configuration) { c.SetDevice(config.DeviceConfiguration{DeviceID: old, Name: "Old"}) })

	if err := h.svc.AllowDevice(fresh, "Phone"); err != nil {
		t.Fatalf("held with the lock off: %v", err)
	}
	if err := h.svc.SetOwnerLock(true, "not hex"); err == nil {
		t.Fatal("accepted a bad owner address")
	}
	if err := h.svc.SetOwnerLock(true, ownerAddr); err != nil {
		t.Fatal(err)
	}
	st := h.svc.Status().Owner
	if !st.Enabled || st.Address != ownerAddr || st.Verified || st.Approved != 1 || st.ClaimCode != "" {
		t.Fatalf("%+v", st)
	}
	h.node.mu.Lock()
	messaging := h.node.messaging
	h.node.mu.Unlock()
	if !messaging {
		t.Fatal("message address not announced")
	}

	// Devices that were there stay; a new one waits for the owner.
	if err := h.svc.AllowDevice(old, "Old"); err != nil {
		t.Fatal(err)
	}
	_, _ = h.cfg.Modify(func(c *config.Configuration) { c.SetDevice(config.DeviceConfiguration{DeviceID: fresh, Name: "Phone"}) })
	if err := h.svc.AllowDevice(fresh, "Phone"); err == nil {
		t.Fatal("new device not held")
	}
	var sent []string
	h.wait(func() bool { sent = append(sent, h.sent()...); return len(sent) == 1 })
	waiting := h.svc.Status().Owner.Waiting
	if len(waiting) != 1 || waiting[0].DeviceID != fresh.String() {
		t.Fatalf("%+v", waiting)
	}
	if !strings.HasPrefix(sent[0], ownerAddr+": device-1 wants to add Phone (") || !strings.Contains(sent[0], waiting[0].Code[:3]+" "+waiting[0].Code[3:]) {
		t.Fatalf("request: %q", sent[0])
	}

	// Turning things off locally is refused once there is an owner.
	if err := h.svc.SetOwnerLock(false, ""); !errors.Is(err, api.ErrRatspeakForbidden) {
		t.Fatalf("got %v", err)
	}
	if err := h.svc.SetMode(context.Background(), false); !errors.Is(err, api.ErrRatspeakForbidden) {
		t.Fatalf("got %v", err)
	}

	h.fromOwner("m1", waiting[0].Code)
	if err := h.svc.AllowDevice(fresh, "Phone"); err != nil {
		t.Fatalf("still held after approval: %v", err)
	}
	if st := h.svc.Status().Owner; !st.Verified || st.Approved != 2 || len(st.Waiting) != 0 {
		t.Fatalf("%+v", st)
	}

	h.fromOwner("m2", "/revoke phone")
	if _, ok := h.cfg.Device(fresh); ok {
		t.Fatal("revoked device still in the configuration")
	}
	if err := h.svc.AllowDevice(fresh, "Phone"); err == nil {
		t.Fatal("revoked device allowed")
	}

	h.fromOwner("m3", "/unlock")
	if st := h.svc.Status().Owner; st.Enabled {
		t.Fatalf("%+v", st)
	}
	if err := h.svc.AllowDevice(fresh, "Phone"); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.SetMode(context.Background(), false); err != nil {
		t.Fatal(err)
	}
}

func TestClaimFromStatus(t *testing.T) {
	h := start(t, newNet(), 1, true)
	if err := h.svc.SetOwnerLock(true, ""); err != nil {
		t.Fatal(err)
	}
	st := h.svc.Status().Owner
	if len(st.ClaimCode) != 6 || st.ClaimCodeExpires == "" || st.Address != "" {
		t.Fatalf("%+v", st)
	}
	h.fromOwner("c1", st.ClaimCode)
	if st := h.svc.Status().Owner; st.Address != ownerAddr || !st.Verified || st.ClaimCode != "" {
		t.Fatalf("%+v", st)
	}

	// Without an owner the lock can be turned off locally.
	h2 := start(t, newNet(), 2, true)
	_ = h2.svc.SetOwnerLock(true, "")
	if err := h2.svc.SetOwnerLock(false, ""); err != nil {
		t.Fatal(err)
	}
}

func TestGateBeforeServe(t *testing.T) {
	cfg := &fakeConfig{path: filepath.Join(t.TempDir(), "config.xml"), id: protocol.DeviceID{1}}
	mode := &fakeMode{}
	s := newService(cfg, mode)
	id := protocol.DeviceID{5}
	if err := s.AllowDevice(id, "Peer"); err != nil {
		t.Fatal(err)
	}
	if err := s.lock.Enable(ownerAddr); err != nil {
		t.Fatal(err)
	}
	s = newService(cfg, mode)
	if err := s.AllowDevice(id, "Peer"); err == nil {
		t.Fatal("new device allowed before Serve")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = s.Serve(ctx)
	if err := s.AllowDevice(id, "Peer"); err == nil {
		t.Fatal("gate removed when Serve stopped")
	}
}

func TestUnreadableLockHoldsEverything(t *testing.T) {
	cfg := &fakeConfig{path: filepath.Join(t.TempDir(), "config.xml"), id: protocol.DeviceID{1}}
	if err := os.WriteFile(filepath.Join(filepath.Dir(cfg.path), OwnerFileName), []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := newService(cfg, &fakeMode{})
	if err := s.AllowDevice(protocol.DeviceID{5}, "Old"); err == nil {
		t.Fatal("allowed with an unreadable lock")
	}
	if st := s.Status().Owner; !st.Enabled || st.Error == "" {
		t.Fatalf("%+v", st)
	}
}

func TestPairLocalName(t *testing.T) {
	fn := newNet()
	a, b := start(t, fn, 1, true), start(t, fn, 2, true)
	for _, test := range []struct{ input, want string }{{"Local label", "Local label"}, {"", "Local label"}, {"New label", "New label"}} {
		st, err := b.svc.SetPairing(true)
		if err != nil {
			t.Fatal(err)
		}
		dev, err := a.svc.AddDevice(context.Background(), b.svc.Status().ID, test.input, st.Code)
		if err != nil {
			t.Fatal(err)
		}
		saved, ok := a.cfg.Device(b.cfg.id)
		if !ok || !dev.Paired || dev.Name != test.want || saved.Name != test.want {
			t.Fatalf("response=%+v saved=%q", dev, saved.Name)
		}
		if remote, ok := b.cfg.Device(a.cfg.id); !ok || remote.Name != "device-1" {
			t.Fatalf("remote name %q", remote.Name)
		}
	}
}

func TestPairRemoteSaveFailure(t *testing.T) {
	fn := newNet()
	a, b := start(t, fn, 1, true), start(t, fn, 2, true)
	b.cfg.mu.Lock()
	b.cfg.saveErr = errors.New("write failed")
	b.cfg.mu.Unlock()
	st, err := b.svc.SetPairing(true)
	if err != nil {
		t.Fatal(err)
	}
	dev, err := a.svc.AddDevice(context.Background(), b.svc.Status().ID, "Local", st.Code)
	if err == nil || dev.Paired {
		t.Fatalf("response=%+v err=%v", dev, err)
	}
	if _, ok := a.cfg.Device(b.cfg.id); ok {
		t.Fatal("saved locally without confirmation")
	}
}
