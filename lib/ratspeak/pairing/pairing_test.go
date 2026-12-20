// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package pairing

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	addrA = "00112233445566778899aabbccddeeff"
	addrB = "ffeeddccbbaa99887766554433221100"
	devA  = "AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA"
	devB  = "BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB"
)

type side struct {
	*Service
	mu    sync.Mutex
	added []Info
}

func newSide(t *testing.T, self Info) *side {
	t.Helper()
	s := &side{}
	s.Service = New(Config{
		Self: func() Info { return self },
		AddDevice: func(i Info) error {
			s.mu.Lock()
			s.added = append(s.added, i)
			s.mu.Unlock()
			return nil
		},
		Timeout: 5 * time.Second,
	})
	return s
}

func (s *side) devices() []Info {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Info(nil), s.added...)
}

// run pairs a (initiator) with b (responder) over a pipe.
func run(a, b *side, code string) (Info, error, error) {
	ca, cb := net.Pipe()
	done := make(chan error, 1)
	go func() {
		defer cb.Close()
		done <- b.Respond(cb)
	}()
	peer, err := a.Initiate(context.Background(), ca, addrB, code, "")
	ca.Close()
	return peer, err, <-done
}

func TestPair(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, Name: "Laptop", SyncAddress: addrA})
	b := newSide(t, Info{DeviceID: devB, Name: "Server", SyncAddress: addrB})
	st, err := b.Open()
	if err != nil || !st.Open || len(st.Code) != 6 || st.TriesLeft != Tries {
		t.Fatalf("open: %+v %v", st, err)
	}
	peer, errA, errB := run(a, b, strings.ToLower(st.Code[:3])+" "+st.Code[3:])
	if errA != nil || errB != nil {
		t.Fatalf("pair: %v / %v", errA, errB)
	}
	want := Info{DeviceID: devB, Name: "Server", SyncAddress: addrB}
	if peer != want {
		t.Fatalf("initiator got %+v", peer)
	}
	if got := a.devices(); len(got) != 1 || got[0] != want {
		t.Fatalf("initiator added %+v", got)
	}
	wantA := Info{DeviceID: devA, Name: "Laptop", SyncAddress: addrA}
	if got := b.devices(); len(got) != 1 || got[0] != wantA {
		t.Fatalf("responder added %+v", got)
	}
	if b.State().Open {
		t.Fatal("the code can be used twice")
	}
	if _, errA, _ := run(a, b, st.Code); !errors.Is(errA, ErrNotOpen) {
		t.Fatalf("second use: %v", errA)
	}
}

func TestWrongCode(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, Name: "Laptop", SyncAddress: addrA})
	b := newSide(t, Info{DeviceID: devB, Name: "Server", SyncAddress: addrB})
	st, _ := b.Open()
	wrong := "111111"
	if st.Code == wrong {
		wrong = "222222"
	}
	for i := 1; i <= Tries; i++ {
		_, errA, errB := run(a, b, wrong)
		if !errors.Is(errA, ErrWrongCode) || !errors.Is(errB, ErrWrongCode) {
			t.Fatalf("try %d: %v / %v", i, errA, errB)
		}
		if got := b.State(); i < Tries && (!got.Open || got.TriesLeft != Tries-i) {
			t.Fatalf("try %d: state %+v", i, got)
		}
	}
	if b.State().Open {
		t.Fatal("pairing still open after the last try")
	}
	if _, errA, _ := run(a, b, st.Code); !errors.Is(errA, ErrNotOpen) {
		t.Fatalf("right code after lockout: %v", errA)
	}
	if len(a.devices())+len(b.devices()) != 0 {
		t.Fatal("a device was added")
	}
}

func TestClosedAndExpired(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, Name: "Laptop", SyncAddress: addrA})
	b := newSide(t, Info{DeviceID: devB, Name: "Server", SyncAddress: addrB})
	if _, errA, _ := run(a, b, "K7Q2M9"); !errors.Is(errA, ErrNotOpen) {
		t.Fatalf("closed: %v", errA)
	}
	if _, err := a.Initiate(context.Background(), nil, addrB, "K7Q2M0", ""); !errors.Is(err, ErrBadCode) {
		t.Fatalf("bad code: %v", err)
	}

	now := time.Unix(1_800_000_000, 0)
	b.cfg.Now = func() time.Time { return now }
	a.cfg.Now = b.cfg.Now
	st, _ := b.Open()
	now = now.Add(DefaultWindow)
	if b.State().Open {
		t.Fatal("open after the window")
	}
	if _, errA, _ := run(a, b, st.Code); !errors.Is(errA, ErrNotOpen) {
		t.Fatalf("expired: %v", errA)
	}
	st, _ = b.Open()
	b.Close()
	if _, errA, _ := run(a, b, st.Code); !errors.Is(errA, ErrNotOpen) {
		t.Fatalf("closed by hand: %v", errA)
	}
}

// The initiator can insist on a device ID. When the peer has another one,
// neither side adds the other.
func TestOtherDevice(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, Name: "Laptop", SyncAddress: addrA})
	b := newSide(t, Info{DeviceID: devB, Name: "Server", SyncAddress: addrB})
	st, _ := b.Open()
	ca, cb := net.Pipe()
	done := make(chan error, 1)
	go func() {
		defer cb.Close()
		done <- b.Respond(cb)
	}()
	_, err := a.Initiate(context.Background(), ca, addrB, st.Code, devA)
	ca.Close()
	if !errors.Is(err, ErrOtherDevice) {
		t.Fatalf("got %v", err)
	}
	if err := <-done; err == nil {
		t.Fatal("responder finished")
	}
	if len(a.devices())+len(b.devices()) != 0 {
		t.Fatal("a device was added")
	}
}

// A code is bound to the address it was shown for: the right code, relayed
// to a different responder address, does not work.
func TestBoundToAddress(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, Name: "Laptop", SyncAddress: addrA})
	b := newSide(t, Info{DeviceID: devB, Name: "Server", SyncAddress: addrA}) // answers as another address
	st, _ := b.Open()
	if _, errA, _ := run(a, b, st.Code); !errors.Is(errA, ErrWrongCode) {
		t.Fatalf("got %v", errA)
	}
}

// A responder that does not know the code cannot finish, and the initiator
// adds nothing.
func TestImpostorResponder(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, Name: "Laptop", SyncAddress: addrA})
	ca, cb := net.Pipe()
	defer ca.Close()
	go func() {
		defer cb.Close()
		buf := make([]byte, len(preface))
		_, _ = cb.Read(buf)
		_, _ = readFrame(cb, frameShare)
		sp, _ := newSpake(rand.Reader, false, "111111", pairingContext(addrB))
		_ = writeFrame(cb, frameShare, sp.share)
		_, _ = readFrame(cb, frameConfirm)
		_ = writeFrame(cb, frameConfirm, bytes.Repeat([]byte{1}, 80))
	}()
	if _, err := a.Initiate(context.Background(), ca, addrB, "K7Q2M9", ""); !errors.Is(err, ErrPeerUnverified) {
		t.Fatalf("got %v", err)
	}
	if len(a.devices()) != 0 {
		t.Fatal("a device was added")
	}
}

// A caller that hangs up after seeing the responder's share has spent a try.
func TestAbandonCountsAsTry(t *testing.T) {
	b := newSide(t, Info{DeviceID: devB, Name: "Server", SyncAddress: addrB})
	_, _ = b.Open()
	ca, cb := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- b.Respond(cb) }()
	sp, _ := newSpake(rand.Reader, true, "111111", pairingContext(addrB))
	_, _ = ca.Write(preface)
	_ = writeFrame(ca, frameShare, sp.share)
	_, _ = readFrame(ca, frameShare)
	ca.Close()
	<-done
	cb.Close()
	if got := b.State().TriesLeft; got != Tries-1 {
		t.Fatalf("tries left: %d", got)
	}
}

func TestServeAndGarbage(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, Name: "Laptop", SyncAddress: addrA})
	b := newSide(t, Info{DeviceID: devB, Name: "Server", SyncAddress: addrB})
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- b.Serve(ctx, l) }()

	st, _ := b.Open()
	g, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = g.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
	_ = g.Close()

	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Initiate(context.Background(), c, addrB, st.Code, devB); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	deadline := time.Now().Add(5 * time.Second)
	for len(b.devices()) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(b.devices()) != 1 {
		t.Fatal("responder did not add the device")
	}
	cancel()
	if err := <-served; !errors.Is(err, context.Canceled) {
		t.Fatalf("serve: %v", err)
	}
}

func TestSpake(t *testing.T) {
	ctx := []byte("ctx")
	a, _ := newSpake(rand.Reader, true, "K7Q2M9", ctx)
	b, _ := newSpake(rand.Reader, false, "K7Q2M9", ctx)
	ka, errA := a.finish(b.share, ctx)
	kb, errB := b.finish(a.share, ctx)
	if errA != nil || errB != nil || !bytes.Equal(ka, kb) || len(ka) != 32 {
		t.Fatalf("keys differ: %v %v", errA, errB)
	}
	c, _ := newSpake(rand.Reader, false, "K7Q2M8", ctx)
	kc, _ := c.finish(a.share, ctx)
	if bytes.Equal(ka, kc) {
		t.Fatal("same key from different codes")
	}
	for _, bad := range [][]byte{nil, make([]byte, 33), bytes.Repeat([]byte{2}, 33)[:32]} {
		if _, err := a.finish(bad, ctx); err == nil {
			t.Fatalf("accepted share %x", bad)
		}
	}
	// The blinding points are on the curve and the scalar is in range.
	if !p256.IsOnCurve(spakeM.x, spakeM.y) || !p256.IsOnCurve(spakeN.x, spakeN.y) { //nolint:staticcheck
		t.Fatal("bad constants")
	}
	if w := codeScalar("K7Q2M9", ctx); w.Sign() <= 0 || w.Cmp(p256.Params().N) >= 0 {
		t.Fatal("scalar out of range")
	}
}

func TestResponderSaveFailure(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, SyncAddress: addrA})
	b := newSide(t, Info{DeviceID: devB, SyncAddress: addrB})
	failed := errors.New("could not write configuration")
	b.cfg.AddDevice = func(Info) error { return failed }
	st, err := b.Open()
	if err != nil {
		t.Fatal(err)
	}
	peer, errA, errB := run(a, b, st.Code)
	if !errors.Is(errA, ErrRemoteSave) || !errors.Is(errB, failed) || peer != (Info{}) {
		t.Fatalf("peer=%v initiator=%v responder=%v", peer, errA, errB)
	}
}

type dropDoneConn struct{ net.Conn }

func (c dropDoneConn) Write(p []byte) (int, error) {
	if len(p) == 3 && p[2] == frameDone {
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}

func TestLostConfirmation(t *testing.T) {
	a := newSide(t, Info{DeviceID: devA, SyncAddress: addrA})
	b := newSide(t, Info{DeviceID: devB, SyncAddress: addrB})
	st, err := b.Open()
	if err != nil {
		t.Fatal(err)
	}
	ca, cb := net.Pipe()
	defer ca.Close()
	done := make(chan error, 1)
	go func() { defer cb.Close(); done <- b.Respond(dropDoneConn{cb}) }()
	peer, err := a.Initiate(context.Background(), ca, addrB, st.Code, devB)
	if !errors.Is(err, ErrUnconfirmed) || peer != (Info{}) {
		t.Fatalf("peer=%v err=%v", peer, err)
	}
	if err := <-done; !errors.Is(err, net.ErrClosed) || len(b.devices()) != 1 {
		t.Fatalf("responder: %v", err)
	}
}
