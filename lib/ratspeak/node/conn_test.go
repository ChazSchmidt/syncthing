// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

// fakeStream is an in-memory byteStream. Writes accept at most mdu bytes per
// call and block once quota is used up.
type fakeStream struct {
	mu      sync.Mutex
	in      bytes.Buffer
	eof     bool
	out     bytes.Buffer
	mdu     int
	quota   int // bytes accepted before the window closes; <0 means no limit
	changed chan struct{}

	done      chan struct{}
	doneOnce  sync.Once
	closeCall chan struct{}
}

func newFakeStream(mdu int) *fakeStream {
	return &fakeStream{
		mdu:       mdu,
		quota:     -1,
		changed:   make(chan struct{}),
		done:      make(chan struct{}),
		closeCall: make(chan struct{}, 1),
	}
}

func (f *fakeStream) notifyLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fakeStream) feed(b []byte, eof bool) {
	f.mu.Lock()
	f.in.Write(b)
	f.eof = f.eof || eof
	f.notifyLocked()
	f.mu.Unlock()
}

func (f *fakeStream) written() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.out.Bytes()...)
}

func (f *fakeStream) linkClose() { f.doneOnce.Do(func() { close(f.done) }) }

func (f *fakeStream) ReadContext(ctx context.Context, p []byte) (int, error) {
	for {
		f.mu.Lock()
		if f.in.Len() > 0 {
			n, _ := f.in.Read(p)
			f.mu.Unlock()
			return n, nil
		}
		if f.eof {
			f.mu.Unlock()
			return 0, io.EOF
		}
		ch := f.changed
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ch:
		}
	}
}

func (f *fakeStream) WriteContext(ctx context.Context, p []byte) (int, error) {
	for {
		select {
		case <-f.done:
			return 0, errors.New("link not ready")
		default:
		}
		f.mu.Lock()
		if f.quota != 0 {
			n := min(len(p), f.mdu)
			if f.quota > 0 {
				n = min(n, f.quota)
				f.quota -= n
			}
			f.out.Write(p[:n])
			f.mu.Unlock()
			return n, nil
		}
		ch := f.changed
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ch:
		case <-f.done:
		}
	}
}

func (f *fakeStream) Done() <-chan struct{} { return f.done }

func (f *fakeStream) Close() error {
	f.linkClose()
	select {
	case f.closeCall <- struct{}{}:
	default:
	}
	return nil
}

func newTestConn(f *fakeStream) *conn {
	remote := Addr{Hash: "00112233445566778899aabbccddeeff"}
	return newConn(f, Addr{Hash: "ffeeddccbbaa99887766554433221100"}, func() net.Addr { return remote })
}

func TestConnWriteChunks(t *testing.T) {
	f := newFakeStream(7)
	c := newTestConn(f)
	defer c.Close()

	data := bytes.Repeat([]byte("0123456789"), 100)
	n, err := c.Write(data)
	if err != nil || n != len(data) {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if !bytes.Equal(f.written(), data) {
		t.Fatal("written data differs")
	}
}

func TestConnReadThenEOF(t *testing.T) {
	f := newFakeStream(10)
	c := newTestConn(f)
	defer c.Close()

	f.feed([]byte("hello"), true)
	got, err := io.ReadAll(c)
	if err != nil || string(got) != "hello" {
		t.Fatalf("ReadAll = %q, %v", got, err)
	}
}

func TestConnRemoteCloseGivesEOF(t *testing.T) {
	f := newFakeStream(10)
	c := newTestConn(f)
	defer c.Close()

	f.feed([]byte("abc"), false)
	f.linkClose()
	buf := make([]byte, 10)
	n, err := c.Read(buf)
	if err != nil || string(buf[:n]) != "abc" {
		t.Fatalf("first Read = %q, %v", buf[:n], err)
	}
	if _, err := c.Read(buf); !errors.Is(err, io.EOF) {
		t.Fatalf("second Read err = %v, want EOF", err)
	}
	if _, err := c.Write([]byte("x")); !errors.Is(err, ErrLinkClosed) {
		t.Fatalf("Write after link close err = %v, want ErrLinkClosed", err)
	}
}

func TestConnReadDeadline(t *testing.T) {
	f := newFakeStream(10)
	c := newTestConn(f)
	defer c.Close()

	_ = c.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	start := time.Now()
	_, err := c.Read(make([]byte, 1))
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("deadline took too long")
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatal("error is not a net.Error timeout")
	}

	// Clearing the deadline makes reads work again.
	_ = c.SetReadDeadline(time.Time{})
	f.feed([]byte("z"), false)
	buf := make([]byte, 1)
	if n, err := c.Read(buf); err != nil || n != 1 {
		t.Fatalf("Read after clearing deadline = %d, %v", n, err)
	}
}

func TestConnDeadlineInterruptsBlockedRead(t *testing.T) {
	f := newFakeStream(10)
	c := newTestConn(f)
	defer c.Close()

	errc := make(chan error, 1)
	go func() {
		_, err := c.Read(make([]byte, 1))
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)
	_ = c.SetReadDeadline(time.Now())
	select {
	case err := <-errc:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("err = %v, want deadline exceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Read was not interrupted")
	}
}

func TestConnWriteDeadlinePartial(t *testing.T) {
	f := newFakeStream(4)
	c := newTestConn(f)
	defer c.Close()

	// The window closes after 10 bytes.
	f.mu.Lock()
	f.quota = 10
	f.mu.Unlock()
	_ = c.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
	n, err := c.Write(bytes.Repeat([]byte("a"), 64))
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if n != 10 || len(f.written()) != 10 {
		t.Fatalf("n = %d, written %d", n, len(f.written()))
	}
}

func TestConnLocalClose(t *testing.T) {
	f := newFakeStream(10)
	c := newTestConn(f)

	errc := make(chan error, 1)
	go func() {
		_, err := c.Read(make([]byte, 1))
		errc <- err
	}()
	time.Sleep(10 * time.Millisecond)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errc:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Read err = %v, want net.ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not unblock Read")
	}
	select {
	case <-f.closeCall:
	case <-time.After(time.Second):
		t.Fatal("stream was not closed")
	}
	if _, err := c.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Write after Close err = %v", err)
	}
	if err := c.Close(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("second Close err = %v", err)
	}
}

func TestConnAddrs(t *testing.T) {
	c := newTestConn(newFakeStream(1))
	defer c.Close()
	if c.LocalAddr().Network() != "rat" || c.RemoteAddr().String() != "00112233445566778899aabbccddeeff" {
		t.Fatalf("addrs = %v %v", c.LocalAddr(), c.RemoteAddr())
	}
}

func TestListener(t *testing.T) {
	closed := false
	l := newListener(Addr{Hash: "aa"}, 1, func() { closed = true })

	c1 := newTestConn(newFakeStream(1))
	if !l.deliver(c1) {
		t.Fatal("deliver failed")
	}
	f2 := newFakeStream(1)
	c2 := newTestConn(f2)
	if l.deliver(c2) {
		t.Fatal("deliver beyond backlog succeeded")
	}
	got, err := l.Accept()
	if err != nil || got != c1 {
		t.Fatalf("Accept = %v, %v", got, err)
	}

	f3 := newFakeStream(1)
	if !l.deliver(newTestConn(f3)) {
		t.Fatal("deliver failed")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if !closed {
		t.Fatal("onClose not called")
	}
	select {
	case <-f3.closeCall:
	case <-time.After(time.Second):
		t.Fatal("queued conn not closed by listener Close")
	}
	if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close err = %v", err)
	}
	if l.deliver(newTestConn(newFakeStream(1))) {
		t.Fatal("deliver after Close succeeded")
	}
}
