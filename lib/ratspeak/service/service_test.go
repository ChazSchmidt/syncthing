// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package service

import (
	"context"
	"errors"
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
	"github.com/syncthing/syncthing/lib/ratspeak/coreclient"
	"github.com/syncthing/syncthing/lib/ratspeak/node"
	"github.com/syncthing/syncthing/lib/ratspeak/pairing"
)

// events records the order of start and stop steps across fakes.
type events struct {
	mu  sync.Mutex
	log []string
}

func (e *events) add(s string) {
	e.mu.Lock()
	e.log = append(e.log, s)
	e.mu.Unlock()
}

func (e *events) take() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	l := e.log
	e.log = nil
	return l
}

type fakeCore struct {
	fakeIdentityCore
	ev     *events
	done   chan struct{}
	once   sync.Once
	recent []coreclient.InboundMessage
}

func newFakeCore(ev *events, pin string) *fakeCore {
	return &fakeCore{fakeIdentityCore: fakeIdentityCore{pin: pin}, ev: ev, done: make(chan struct{})}
}

func (c *fakeCore) ActiveIdentity(context.Context) (string, string, error) {
	return "cd", "Node A", nil
}
func (c *fakeCore) DeriveChildIdentity(context.Context, string) ([]byte, error) {
	return nil, errors.New("not used")
}
func (c *fakeCore) SendMessage(context.Context, string, string, []byte) error { return nil }
func (c *fakeCore) Messages(context.Context) (<-chan coreclient.InboundMessage, error) {
	return make(chan coreclient.InboundMessage), nil
}
func (c *fakeCore) RecentPayloadMessages(context.Context) ([]coreclient.InboundMessage, error) {
	return c.recent, nil
}
func (c *fakeCore) Done() <-chan struct{} { return c.done }
func (c *fakeCore) Close() error {
	c.once.Do(func() {
		c.ev.add("core close")
		close(c.done)
	})
	return nil
}

type fakeNode struct {
	ev  *events
	cfg node.NodeConfig
}

func (n *fakeNode) SyncAddress() string                            { return strings.Repeat("5a", 16) }
func (n *fakeNode) Dial(context.Context, string) (net.Conn, error) { return nil, errors.New("no") }
func (n *fakeNode) Listen() (net.Listener, error)                  { return nil, errors.New("no") }
func (n *fakeNode) Announce() error                                { return nil }
func (n *fakeNode) Close() error                                   { n.ev.add("node close"); return nil }
func (n *fakeNode) IdentitySource() node.IdentitySource            { return node.IdentityFallback }
func (n *fakeNode) SharedInstanceEndpoint() string                 { return "127.0.0.1:37430" }
func (n *fakeNode) SharedInstanceConnected() bool                  { return true }

type fakePairer struct {
	ev      *events
	cfg     pairing.Config
	ctx     context.Context
	caught  []coreclient.InboundMessage
	pending []pairing.Request
	paired  []pairing.PairedDevice
}

func (p *fakePairer) Start(ctx context.Context) error {
	p.ctx = ctx
	p.ev.add("pairing start")
	go func() {
		<-ctx.Done()
		p.ev.add("pairing stop")
	}()
	return nil
}
func (p *fakePairer) CatchUp(_ context.Context, msgs []coreclient.InboundMessage) {
	p.caught = append(p.caught, msgs...)
}
func (p *fakePairer) Status() pairing.Status {
	return pairing.Status{SignatureCheck: pairing.SignatureNotReported}
}
func (p *fakePairer) RequestPair(context.Context, string, string) (pairing.Request, error) {
	return pairing.Request{}, pairing.ErrSelf
}
func (p *fakePairer) Pending() []pairing.Request                    { return p.pending }
func (p *fakePairer) Approve(context.Context, string, string) error { return pairing.ErrWrongCode }
func (p *fakePairer) Deny(string) error                             { return pairing.ErrNotFound }
func (p *fakePairer) Paired() []pairing.PairedDevice                { return p.paired }

type fakeMode struct {
	ev      *events
	enabled bool
}

func (m *fakeMode) Enabled() (bool, error) { return m.enabled, nil }
func (m *fakeMode) Enable() error          { m.enabled = true; m.ev.add("mode on"); return nil }
func (m *fakeMode) Disable() error         { m.enabled = false; m.ev.add("mode off"); return nil }

type noWait struct{}

func (noWait) Wait() {}

type fakeConfig struct {
	path  string
	myID  protocol.DeviceID
	mu    sync.Mutex
	cfg   config.Configuration
	saves int
}

func (c *fakeConfig) MyID() protocol.DeviceID { return c.myID }
func (c *fakeConfig) ConfigPath() string      { return c.path }
func (c *fakeConfig) Device(id protocol.DeviceID) (config.DeviceConfiguration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, _, ok := c.cfg.Device(id)
	return d, ok
}
func (c *fakeConfig) Modify(fn config.ModifyFunction) (config.Waiter, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fn(&c.cfg)
	return noWait{}, nil
}
func (c *fakeConfig) Save() error { c.saves++; return nil }

type harness struct {
	ev      *events
	svc     *Service
	cfg     *fakeConfig
	mode    *fakeMode
	cores   []*fakeCore
	nodes   []*fakeNode
	pairers []*fakePairer
	setNode []node.Node
	pin     string
	cancel  context.CancelFunc
}

func newHarness(t *testing.T, pin string, enabled bool) *harness {
	t.Helper()
	myID, _ := protocol.DeviceIDFromString("AIR6LPZ7K4PTTUXQSMUUCPQ5YWOEDFIIQJUG7772YQXXR5YD6AWQ")
	ev := &events{}
	h := &harness{ev: ev, pin: pin, mode: &fakeMode{ev: ev, enabled: enabled}}
	h.cfg = &fakeConfig{path: filepath.Join(t.TempDir(), "config.xml"), myID: myID}
	h.cfg.cfg.Devices = []config.DeviceConfiguration{{DeviceID: myID, Name: "laptop"}}
	h.svc = newService(h.cfg, h.mode, nil)
	h.svc.deps = deps{
		dialCore: func(context.Context) (core, error) {
			c := newFakeCore(ev, h.pin)
			c.recent = []coreclient.InboundMessage{{From: peer, Hash: "m1"}}
			h.cores = append(h.cores, c)
			ev.add("core dial")
			return c, nil
		},
		startNode: func(_ context.Context, cfg node.NodeConfig) (node.Node, error) {
			n := &fakeNode{ev: ev, cfg: cfg}
			h.nodes = append(h.nodes, n)
			ev.add("node start")
			return n, nil
		},
		setNode: func(n node.Node) {
			h.setNode = append(h.setNode, n)
			if n == nil {
				if len(h.pairers) > 0 && h.pairers[len(h.pairers)-1].ctx.Err() != nil {
					ev.add("pairing cancelled")
				}
				ev.add("set node nil")
			} else {
				ev.add("set node")
			}
		},
		newPairing: func(cfg pairing.Config) (pairer, error) {
			p := &fakePairer{ev: ev, cfg: cfg}
			h.pairers = append(h.pairers, p)
			return p, nil
		},
		now: time.Now,
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.svc.runCtx = ctx
	t.Cleanup(cancel)
	return h
}

// waitFor waits until the pairing goroutines have logged their stop.
func (h *harness) waitFor(t *testing.T, s string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		h.ev.mu.Lock()
		found := slices.Contains(h.ev.log, s)
		h.ev.mu.Unlock()
		if found {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("no %q in %v", s, h.ev.log)
}

func TestSetModePINFlow(t *testing.T) {
	h := newHarness(t, "4321", false)
	ctx := context.Background()

	// No PIN: refused, mode stays off, nothing started.
	err := h.svc.SetMode(ctx, true, nil)
	var pe *api.RatspeakPINError
	if !errors.As(err, &pe) || pe.Wrong {
		t.Fatalf("no PIN: %v", err)
	}
	if h.mode.enabled || len(h.nodes) != 0 || len(h.pairers) != 0 {
		t.Fatal("started without the PIN")
	}

	// Wrong PIN: refused again, Core asked once more.
	if err := h.svc.SetMode(ctx, true, []byte("0000")); !errors.As(err, &pe) || !pe.Wrong {
		t.Fatalf("wrong PIN: %v", err)
	}
	if calls := h.cores[0].calls; calls != 2 {
		t.Fatalf("derive calls = %d", calls)
	}

	// Right PIN: key written, node started without a deriver, mode on,
	// pairing started and caught up.
	h.ev.take()
	if err := h.svc.SetMode(ctx, true, []byte("4321")); err != nil {
		t.Fatal(err)
	}
	if got := h.ev.take(); !slices.Equal(got, []string{"node start", "set node", "mode on", "pairing start"}) {
		t.Fatalf("start order: %v", got)
	}
	n := h.nodes[0]
	if n.cfg.Deriver != nil || n.cfg.IdentityPath != h.svc.keyPath || n.cfg.IdentityLabel != ratspeak.IdentityLabel(h.cfg.myID.String()) {
		t.Fatalf("node config: %+v", n.cfg)
	}
	if src, ok, _ := storedIdentity(h.svc.keyPath); !ok || src != node.IdentityDerived {
		t.Fatal("derived key not stored")
	}
	p := h.pairers[0]
	if p.cfg.DeviceID != h.cfg.myID.String() || p.cfg.SyncAddress != n.SyncAddress() || p.cfg.DeviceName != "laptop" ||
		p.cfg.ConfigDir != filepath.Dir(h.cfg.path) || p.cfg.Client != h.cores[0] {
		t.Fatalf("pairing config: %+v", p.cfg)
	}
	if len(p.caught) != 1 || p.caught[0].Hash != "m1" {
		t.Fatalf("catch-up: %+v", p.caught)
	}

	st := h.svc.Status()
	want := api.RatspeakStatus{
		Enabled: true, CoreReachable: true, SharedInstanceReachable: true,
		PrimaryAddress: "cd", DisplayName: "Node A", SyncAddress: n.SyncAddress(),
		IdentitySource: api.RatspeakIdentityDerived, SignatureCheck: api.RatspeakSignatureNotReported,
	}
	if st != want {
		t.Fatalf("status:\n got %+v\nwant %+v", st, want)
	}

	// Off: reverse order.
	if err := h.svc.SetMode(ctx, false, nil); err != nil {
		t.Fatal(err)
	}
	h.waitFor(t, "pairing stop")
	got := slices.DeleteFunc(h.ev.take(), func(e string) bool { return e == "pairing stop" })
	if !slices.Equal(got, []string{"mode off", "pairing cancelled", "set node nil", "node close", "core close"}) {
		t.Fatalf("stop order: %v", got)
	}
	if st := h.svc.Status(); st.Enabled || st.SyncAddress != "" || st.IdentitySource != "" {
		t.Fatalf("status after off: %+v", st)
	}
}

func TestReconcileSeededMode(t *testing.T) {
	// Mode turned on before the first start (install script). The loop
	// asks Core without a PIN once and then waits for the user.
	h := newHarness(t, "4321", true)
	ctx := context.Background()

	if _, retry := h.svc.reconcile(ctx); retry {
		t.Fatal("retry while waiting for the PIN")
	}
	st := h.svc.Status()
	if !st.PINRequired || st.Enabled != true || st.SyncAddress != "" || st.Error != "Enter this identity's PIN" {
		t.Fatalf("status: %+v", st)
	}
	h.svc.reconcile(ctx)
	if calls := h.cores[0].calls; calls != 1 {
		t.Fatalf("Core asked for the key %d times without a PIN", calls)
	}

	if err := h.svc.SetMode(ctx, true, []byte("4321")); err != nil {
		t.Fatal(err)
	}
	if st := h.svc.Status(); st.PINRequired || st.SyncAddress == "" {
		t.Fatalf("status after PIN: %+v", st)
	}

	// Core restarts: pairing moves to the new connection, the node stays.
	h.ev.take()
	h.cores[0].Close()
	done, retry := h.svc.reconcile(ctx)
	if retry || done == nil {
		t.Fatal("reconnect failed")
	}
	h.waitFor(t, "pairing stop")
	if len(h.nodes) != 1 || len(h.pairers) != 2 || h.pairers[1].cfg.Client != h.cores[1] {
		t.Fatalf("after reconnect: nodes=%d pairers=%d", len(h.nodes), len(h.pairers))
	}
	for _, e := range h.ev.take() {
		if e == "node close" || e == "set node nil" {
			t.Fatalf("node restarted on Core reconnect: %s", e)
		}
	}
}

func TestReconcileFallbackNoPIN(t *testing.T) {
	// An unprotected identity on a Core without derive_child_identity.
	h := newHarness(t, "", true)
	h.svc.deps.dialCore = func(context.Context) (core, error) {
		c := newFakeCore(h.ev, "")
		c.unsupported = true
		h.cores = append(h.cores, c)
		return c, nil
	}
	if _, retry := h.svc.reconcile(context.Background()); retry {
		t.Fatal("retry")
	}
	if st := h.svc.Status(); st.IdentitySource != api.RatspeakIdentityFallback || st.SyncAddress == "" {
		t.Fatalf("status: %+v", st)
	}
	if _, err := os.Stat(h.svc.keyPath + sourceSuffix); !os.IsNotExist(err) {
		t.Fatal("marker written for a fallback key")
	}
}

func TestBackendWhenOff(t *testing.T) {
	h := newHarness(t, "", false)
	ctx := context.Background()
	if _, err := h.svc.RequestPair(ctx, peer, "x"); !errors.Is(err, api.ErrRatspeakUnavailable) {
		t.Fatalf("pair: %v", err)
	}
	if err := h.svc.Approve(ctx, "r", "ABCDEF"); !errors.Is(err, api.ErrRatspeakUnavailable) {
		t.Fatalf("approve: %v", err)
	}
	if h.svc.Pending() != nil || h.svc.Paired() != nil {
		t.Fatal("lists while off")
	}

	h.svc.runCtx = nil
	if err := h.svc.SetMode(ctx, true, nil); !errors.Is(err, api.ErrRatspeakUnavailable) {
		t.Fatalf("not serving: %v", err)
	}
}

func TestBackendPairing(t *testing.T) {
	h := newHarness(t, "", false)
	ctx := context.Background()
	if err := h.svc.SetMode(ctx, true, nil); err != nil {
		t.Fatal(err)
	}
	p := h.pairers[0]
	other, _ := protocol.DeviceIDFromString("GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY")
	p.pending = []pairing.Request{{ID: "r1", Direction: pairing.Incoming, SignatureUnverified: true}}
	p.paired = []pairing.PairedDevice{{DeviceID: other.String(), Name: "desktop"}}

	if err := p.cfg.AddDevice(other.String(), "desktop", "rat://"+strings.Repeat("EF", 16)); err != nil {
		t.Fatal(err)
	}
	if h.cfg.saves != 1 {
		t.Fatal("config not saved")
	}
	if err := p.cfg.AddDevice(h.cfg.myID.String(), "me", "rat://"+strings.Repeat("ef", 16)); err == nil {
		t.Fatal("added own device")
	}
	if err := p.cfg.AddDevice(other.String(), "desktop", "tcp://1.2.3.4"); err == nil {
		t.Fatal("added a non-rat address")
	}

	if got := h.svc.Pending(); len(got) != 1 || got[0].Direction != api.RatspeakIncoming || got[0].SignatureValid != nil {
		t.Fatalf("pending: %+v", got)
	}
	if got := h.svc.Paired(); len(got) != 1 || got[0].SyncAddress != strings.Repeat("ef", 16) {
		t.Fatalf("paired: %+v", got)
	}
	if err := h.svc.Approve(ctx, "r1", "ABCDEF"); !errors.Is(err, api.ErrRatspeakBadRequest) {
		t.Fatalf("approve: %v", err)
	}
	if err := h.svc.Deny("r1"); !errors.Is(err, api.ErrRatspeakNotFound) {
		t.Fatalf("deny: %v", err)
	}
}

type fakeAPI struct {
	ev *events
	mu sync.Mutex
	b  api.RatspeakBackend
}

func (a *fakeAPI) SetRatspeakBackend(b api.RatspeakBackend) {
	a.mu.Lock()
	a.b = b
	a.mu.Unlock()
	if b == nil {
		a.ev.add("backend nil")
	} else {
		a.ev.add("backend set")
	}
}

func TestServe(t *testing.T) {
	h := newHarness(t, "", true)
	fa := &fakeAPI{ev: h.ev}
	h.svc.api = fa
	h.svc.runCtx = nil
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- h.svc.Serve(ctx) }()

	h.waitFor(t, "pairing start")
	if got := h.ev.take(); !slices.Equal(got, []string{"backend set", "core dial", "node start", "set node", "pairing start"}) {
		t.Fatalf("start: %v", got)
	}

	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("serve: %v", err)
	}
	got := slices.DeleteFunc(h.ev.take(), func(e string) bool { return e == "pairing stop" })
	if !slices.Equal(got, []string{"backend nil", "pairing cancelled", "set node nil", "node close", "core close"}) {
		t.Fatalf("stop: %v", got)
	}
	if err := h.svc.SetMode(context.Background(), true, nil); !errors.Is(err, api.ErrRatspeakUnavailable) {
		t.Fatalf("SetMode after Serve: %v", err)
	}
}
