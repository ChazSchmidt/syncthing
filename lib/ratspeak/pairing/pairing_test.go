// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package pairing

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/ratspeak/coreclient"
)

// fakeNet routes messages between fake clients by primary address.
type fakeNet struct {
	mu      sync.Mutex
	clients map[string]*fakeClient
}

type fakeClient struct {
	net     *fakeNet
	addr    string
	name    string
	sig     *bool // SignatureValid on messages this client receives
	sendErr error

	mu    sync.Mutex
	inbox []coreclient.InboundMessage
	sent  []coreclient.InboundMessage
	ch    chan coreclient.InboundMessage
}

func (n *fakeNet) client(addr, name string) *fakeClient {
	c := &fakeClient{net: n, addr: addr, name: name}
	n.mu.Lock()
	n.clients[addr] = c
	n.mu.Unlock()
	return c
}

func (c *fakeClient) ActiveIdentity(context.Context) (string, string, error) {
	return c.addr, c.name, nil
}

func (c *fakeClient) DeriveChildIdentity(context.Context, string) ([]byte, error) {
	return nil, coreclient.ErrUnsupported
}

func (c *fakeClient) SendMessage(_ context.Context, to, text string, payload []byte) error {
	if c.sendErr != nil {
		return c.sendErr
	}
	// Round-trip through the text encoding Core carries.
	body, p := coreclient.DecodeContent(coreclient.EncodeContent(text, payload))
	msg := coreclient.InboundMessage{From: c.addr, Text: body, Payload: p, Received: time.Now()}
	c.mu.Lock()
	c.sent = append(c.sent, msg)
	c.mu.Unlock()
	c.net.mu.Lock()
	peer := c.net.clients[to]
	c.net.mu.Unlock()
	if peer != nil {
		peer.receive(msg)
	}
	return nil
}

func (c *fakeClient) receive(msg coreclient.InboundMessage) {
	msg.SignatureValid = c.sig
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ch != nil {
		c.ch <- msg
		return
	}
	c.inbox = append(c.inbox, msg)
}

func (c *fakeClient) Messages(context.Context) (<-chan coreclient.InboundMessage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ch = make(chan coreclient.InboundMessage, 16)
	return c.ch, nil
}

func (c *fakeClient) Close() error { return nil }

func (c *fakeClient) lastSent(t *testing.T) coreclient.InboundMessage {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.sent) == 0 {
		t.Fatal("nothing sent")
	}
	return c.sent[len(c.sent)-1]
}

// drain hands queued messages to the service synchronously.
func drain(s *Svc, c *fakeClient) {
	c.mu.Lock()
	msgs := c.inbox
	c.inbox = nil
	c.mu.Unlock()
	for _, m := range msgs {
		s.handle(context.Background(), m)
	}
}

type added struct{ id, name, addr string }

type node struct {
	svc    *Svc
	client *fakeClient
	added  []added
	dir    string
}

const (
	addrA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	addrB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	addrM = "cccccccccccccccccccccccccccccccc"
	syncA = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	syncB = "b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1"
	devA  = "AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA"
	devB  = "BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newNode(t *testing.T, n *fakeNet, clk *clock, addr, devID, syncAddr, name string) *node {
	t.Helper()
	nd := &node{client: n.client(addr, name+" primary"), dir: t.TempDir()}
	svc, err := New(Config{
		Client: nd.client, DeviceID: devID, SyncAddress: syncAddr, DeviceName: name,
		ConfigDir: nd.dir, Now: clk.now, Logf: t.Logf,
		AddDevice: func(id, name, address string) error {
			nd.added = append(nd.added, added{id, name, address})
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	nd.svc = svc
	return nd
}

func setup(t *testing.T) (*fakeNet, *clock, *node, *node) {
	n := &fakeNet{clients: map[string]*fakeClient{}}
	clk := &clock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	a := newNode(t, n, clk, addrA, devA, syncA, "laptop")
	b := newNode(t, n, clk, addrB, devB, syncB, "desktop")
	return n, clk, a, b
}

func codeOf(t *testing.T, m coreclient.InboundMessage) string {
	t.Helper()
	var w wire
	if err := json.Unmarshal(m.Payload, &w); err != nil {
		t.Fatal(err)
	}
	return w.Code
}

func TestCode(t *testing.T) {
	seen := map[string]bool{}
	for range 100 {
		c, err := newCode(defaultRand)
		if err != nil || len(c) != 6 || normalizeCode(c) != c {
			t.Fatalf("code %q %v", c, err)
		}
		seen[c] = true
	}
	if len(seen) < 95 {
		t.Fatal("codes repeat too often")
	}
	if normalizeCode("k7q-2xm") != "K7Q2XM" || normalizeCode("ILO000") != "110000" {
		t.Fatal("normalize")
	}
	for _, bad := range []string{"", "K7Q2X", "K7Q2XMM", "K7Q2XU"} {
		if normalizeCode(bad) != "" {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestHappyPath(t *testing.T) {
	_, _, a, b := setup(t)
	ctx := context.Background()

	req, err := a.svc.RequestPair(ctx, strings.ToUpper(addrB), "desktop")
	if err != nil {
		t.Fatal(err)
	}
	if req.Direction != Outgoing || req.PeerAddress != addrB {
		t.Fatalf("request = %+v", req)
	}
	sent := a.client.lastSent(t)
	code := codeOf(t, sent)
	if !strings.Contains(sent.Text, "Syncthing on laptop wants to pair") || !strings.Contains(sent.Text, code) {
		t.Fatalf("text = %q", sent.Text)
	}

	drain(b.svc, b.client)
	pending := b.svc.Pending()
	if len(pending) != 1 || pending[0].ID != req.ID || pending[0].Direction != Incoming ||
		pending[0].PeerDeviceID != devA || pending[0].PeerName != "laptop" || !pending[0].SignatureUnverified {
		t.Fatalf("B pending = %+v", pending)
	}
	if b.svc.Status().SignatureCheck != SignatureNotReported {
		t.Fatal("signature check not flagged")
	}

	if err := b.svc.Approve(ctx, req.ID, strings.ToLower(code)); err != nil {
		t.Fatal(err)
	}
	if len(b.added) != 1 || b.added[0] != (added{devA, "laptop", "rat://" + syncA}) {
		t.Fatalf("B added = %+v", b.added)
	}
	if len(b.svc.Pending()) != 0 || len(b.svc.Paired()) != 1 {
		t.Fatal("B state after approve")
	}
	// Single use.
	if err := b.svc.Approve(ctx, req.ID, code); !errors.Is(err, ErrNotFound) {
		t.Fatalf("reuse: %v", err)
	}

	drain(a.svc, a.client)
	if len(a.added) != 1 || a.added[0] != (added{devB, "desktop", "rat://" + syncB}) {
		t.Fatalf("A added = %+v", a.added)
	}
	if len(a.svc.Pending()) != 0 || len(a.svc.Paired()) != 1 {
		t.Fatal("A state after ack")
	}
	// A replayed ack does nothing.
	a.client.receive(b.client.lastSent(t))
	drain(a.svc, a.client)
	if len(a.added) != 1 {
		t.Fatal("replayed ack added again")
	}
}

func TestStartReceives(t *testing.T) {
	_, _, a, b := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := b.svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.svc.RequestPair(ctx, addrB, "desktop"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(b.svc.Pending()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("request not received")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestWrongCodeThreeTimes(t *testing.T) {
	_, _, a, b := setup(t)
	ctx := context.Background()
	req, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	code := codeOf(t, a.client.lastSent(t))
	drain(b.svc, b.client)

	wrong := "000000"
	if code == wrong {
		wrong = "111111"
	}
	for i := 1; i <= 2; i++ {
		if err := b.svc.Approve(ctx, req.ID, wrong); !errors.Is(err, ErrWrongCode) {
			t.Fatalf("try %d: %v", i, err)
		}
		if got := b.svc.Pending()[0].WrongCodes; got != i {
			t.Fatalf("wrong codes = %d", got)
		}
	}
	if err := b.svc.Approve(ctx, req.ID, "garbage"); !errors.Is(err, ErrTooManyAttempts) {
		t.Fatalf("third: %v", err)
	}
	if len(b.svc.Pending()) != 0 || len(b.added) != 0 {
		t.Fatal("request not cancelled")
	}
	if err := b.svc.Approve(ctx, req.ID, code); !errors.Is(err, ErrNotFound) {
		t.Fatalf("after cancel: %v", err)
	}
}

func TestExpiry(t *testing.T) {
	_, clk, a, b := setup(t)
	ctx := context.Background()
	req, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	code := codeOf(t, a.client.lastSent(t))
	drain(b.svc, b.client)

	clk.add(RequestTTL)
	if err := b.svc.Approve(ctx, req.ID, code); !errors.Is(err, ErrExpired) {
		t.Fatalf("approve after expiry: %v", err)
	}
	if len(b.added) != 0 {
		t.Fatal("device added after expiry")
	}
	// A's outgoing request also expires; a late ack is ignored.
	if len(a.svc.Pending()) != 0 {
		t.Fatal("A request not expired")
	}
	payload, _ := json.Marshal(wire{V: 1, Type: typeAck, ReqID: req.ID, DeviceID: devB, SyncAddr: syncB})
	a.client.receive(coreclient.InboundMessage{From: addrB, Payload: payload})
	drain(a.svc, a.client)
	if len(a.added) != 0 {
		t.Fatal("late ack accepted")
	}
}

func TestSpoofedAck(t *testing.T) {
	n, _, a, b := setup(t)
	ctx := context.Background()
	req, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	drain(b.svc, b.client)

	// A third party that knows the request ID acks from its own address.
	m := n.client(addrM, "other")
	payload, _ := json.Marshal(wire{V: 1, Type: typeAck, ReqID: req.ID, DeviceID: "MMMMMMM", SyncAddr: addrM})
	if err := m.SendMessage(ctx, addrA, "ok", payload); err != nil {
		t.Fatal(err)
	}
	drain(a.svc, a.client)
	if len(a.added) != 0 {
		t.Fatalf("spoofed ack accepted: %+v", a.added)
	}
	if len(a.svc.Pending()) != 1 {
		t.Fatal("spoofed ack consumed the request")
	}
	// An ack for an unknown request is ignored too.
	payload, _ = json.Marshal(wire{V: 1, Type: typeAck, ReqID: strings.Repeat("0", 32), DeviceID: devB, SyncAddr: syncB})
	b.client.SendMessage(ctx, addrA, "ok", payload)
	drain(a.svc, a.client)
	if len(a.added) != 0 {
		t.Fatal("unknown ack accepted")
	}
}

func TestInvalidSignatureDropped(t *testing.T) {
	_, _, a, b := setup(t)
	f := false
	b.client.sig = &f
	a.svc.RequestPair(context.Background(), addrB, "desktop")
	drain(b.svc, b.client)
	if len(b.svc.Pending()) != 0 {
		t.Fatal("request with invalid signature accepted")
	}
}

func TestRequireSignature(t *testing.T) {
	_, _, a, b := setup(t)
	b.svc.cfg.RequireSignature = true
	a.svc.RequestPair(context.Background(), addrB, "desktop")
	drain(b.svc, b.client)
	if len(b.svc.Pending()) != 0 {
		t.Fatal("unverified request accepted")
	}
	tr := true
	b.client.sig = &tr
	a.svc.RequestPair(context.Background(), addrB, "desktop")
	drain(b.svc, b.client)
	if p := b.svc.Pending(); len(p) != 1 || p[0].SignatureUnverified {
		t.Fatalf("verified request: %+v", p)
	}
}

func TestAckRetry(t *testing.T) {
	_, _, a, b := setup(t)
	ctx := context.Background()
	req, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	code := codeOf(t, a.client.lastSent(t))
	drain(b.svc, b.client)

	b.client.sendErr = errors.New("offline")
	if err := b.svc.Approve(ctx, req.ID, code); err == nil {
		t.Fatal("no error")
	}
	if len(b.added) != 1 || !b.svc.Pending()[0].AckFailed {
		t.Fatal("state after failed ack")
	}
	b.client.sendErr = nil
	if err := b.svc.Approve(ctx, req.ID, code); err != nil {
		t.Fatal(err)
	}
	if len(b.added) != 1 {
		t.Fatal("device added twice")
	}
	drain(a.svc, a.client)
	if len(a.added) != 1 {
		t.Fatal("A did not get the resent ack")
	}
}

func TestDenyAndValidation(t *testing.T) {
	_, _, a, b := setup(t)
	ctx := context.Background()
	if _, err := a.svc.RequestPair(ctx, "xyz", "x"); !errors.Is(err, ErrBadAddress) {
		t.Fatal(err)
	}
	if _, err := a.svc.RequestPair(ctx, addrA, "self"); !errors.Is(err, ErrSelf) {
		t.Fatal(err)
	}
	req, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	drain(b.svc, b.client)
	if err := b.svc.Deny(req.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.svc.Deny(req.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	// Messages without a payload, or with a bad one, are ignored.
	b.client.receive(coreclient.InboundMessage{From: addrA, Text: "hi"})
	b.client.receive(coreclient.InboundMessage{From: addrA, Payload: []byte(`{"v":1,"type":"pair_req","req_id":"x"}`)})
	drain(b.svc, b.client)
	if len(b.svc.Pending()) != 0 {
		t.Fatal("bad message accepted")
	}
}

func TestPersistence(t *testing.T) {
	_, clk, a, b := setup(t)
	ctx := context.Background()
	req, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	code := codeOf(t, a.client.lastSent(t))
	drain(b.svc, b.client)

	info, err := os.Stat(filepath.Join(b.dir, StateFile))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v", info.Mode())
	}

	// Restart B from disk and approve there.
	b2, err := New(Config{
		Client: b.client, DeviceID: devB, SyncAddress: syncB, DeviceName: "desktop",
		ConfigDir: b.dir, Now: clk.now, Logf: t.Logf,
		AddDevice: func(id, name, address string) error { b.added = append(b.added, added{id, name, address}); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b2.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if p := b2.Pending(); len(p) != 1 || p[0].ID != req.ID {
		t.Fatalf("reloaded pending = %+v", p)
	}
	if err := b2.Approve(ctx, req.ID, code); err != nil {
		t.Fatal(err)
	}
	b3, err := New(Config{
		Client: b.client, DeviceID: devB, SyncAddress: syncB, ConfigDir: b.dir, Now: clk.now,
		AddDevice: func(string, string, string) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(b3.Paired()) != 1 || len(b3.Pending()) != 0 {
		t.Fatal("paired state not persisted")
	}
}

func TestCatchUp(t *testing.T) {
	_, clk, a, b := setup(t)
	ctx := context.Background()

	// Three requests from A that B missed: one too old, one recent, and
	// one that B already denied.
	reqOld, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	old := a.client.lastSent(t)
	old.Received = clk.now()
	clk.add(RequestTTL)

	reqNew, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	recent := a.client.lastSent(t)
	recent.Received = clk.now().Add(-time.Hour)

	reqDenied, _ := a.svc.RequestPair(ctx, addrB, "desktop")
	drain(b.svc, b.client) // B sees all three live (the old one has a fresh clock here)
	denied := a.client.lastSent(t)
	denied.Received = clk.now()
	if err := b.svc.Deny(reqDenied.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.svc.Deny(reqOld.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.svc.Deny(reqNew.ID); err != nil {
		t.Fatal(err)
	}

	// A fresh B without the denied state in memory: the seen set comes
	// from disk.
	b2, err := New(Config{
		Client: b.client, DeviceID: devB, SyncAddress: syncB, ConfigDir: b.dir, Now: clk.now, Logf: t.Logf,
		AddDevice: func(string, string, string) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b2.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	b2.CatchUp(ctx, []coreclient.InboundMessage{denied, old, recent})
	if p := b2.Pending(); len(p) != 0 {
		t.Fatalf("denied requests came back: %+v", p)
	}

	// A B that never saw the recent request picks it up with its
	// original expiry; the old one stays out.
	dir := t.TempDir()
	b3, err := New(Config{
		Client: b.client, DeviceID: devB, SyncAddress: syncB, ConfigDir: dir, Now: clk.now, Logf: t.Logf,
		AddDevice: func(string, string, string) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b3.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	b3.CatchUp(ctx, []coreclient.InboundMessage{old, recent})
	p := b3.Pending()
	if len(p) != 1 || p[0].ID != reqNew.ID {
		t.Fatalf("pending after catch-up = %+v", p)
	}
	if want := recent.Received.Add(RequestTTL); !p[0].Expires.Equal(want) {
		t.Fatalf("expires = %v, want %v", p[0].Expires, want)
	}
	// Catching up twice does not duplicate.
	b3.CatchUp(ctx, []coreclient.InboundMessage{recent})
	if len(b3.Pending()) != 1 {
		t.Fatal("duplicate request")
	}
}
