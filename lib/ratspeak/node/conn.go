// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// byteStream is a reliable, ordered byte stream over one Reticulum link.
// linkStream implements it on a Reticulum Channel; tests use a fake.
type byteStream interface {
	// ReadContext blocks until data is available, the stream reached EOF
	// (io.EOF) or ctx is done. Buffered data is returned even if ctx is
	// already done.
	ReadContext(ctx context.Context, p []byte) (int, error)
	// WriteContext writes a prefix of p and returns its length. It may
	// block for flow control until ctx is done.
	WriteContext(ctx context.Context, p []byte) (int, error)
	// Done is closed when the underlying link is closed.
	Done() <-chan struct{}
	// Close tears the link down. It may wait a bounded time for written
	// data to be acknowledged first.
	Close() error
}

// ErrLinkClosed is returned by writes after the peer or the network closed
// the link.
var ErrLinkClosed = errors.New("ratspeak: link closed")

// Addr is a Reticulum address: a destination hash, or a link ID when the
// remote destination is unknown.
type Addr struct {
	Hash string // lower case hex
}

func (Addr) Network() string  { return "rat" }
func (a Addr) String() string { return a.Hash }

// conn adapts a byteStream to net.Conn.
//
// Deadlines: a deadline interrupts a blocked Read or Write and later calls
// fail with os.ErrDeadlineExceeded until the deadline is moved. Bytes a
// Write already handed to the link before its deadline expired are still
// delivered, and the partial count is returned.
type conn struct {
	s      byteStream
	local  net.Addr
	remote func() net.Addr

	ctx    context.Context // done on local Close or link close
	cancel context.CancelFunc

	readMu  sync.Mutex
	writeMu sync.Mutex

	mu          sync.Mutex
	closed      bool // closed locally
	readDL      time.Time
	writeDL     time.Time
	readDLChan  chan struct{} // closed and replaced when readDL changes
	writeDLChan chan struct{}

	closeOnce sync.Once
}

func newConn(s byteStream, local net.Addr, remote func() net.Addr) *conn {
	ctx, cancel := context.WithCancel(context.Background())
	c := &conn{
		s:           s,
		local:       local,
		remote:      remote,
		ctx:         ctx,
		cancel:      cancel,
		readDLChan:  make(chan struct{}),
		writeDLChan: make(chan struct{}),
	}
	go func() {
		select {
		case <-s.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	return c
}

func (c *conn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *conn) linkDone() bool {
	select {
	case <-c.s.Done():
		return true
	default:
		return false
	}
}

// opContext returns a context that ends at the deadline, when the deadline
// is changed, or when the connection ends.
func (c *conn) opContext(read bool) (context.Context, context.CancelFunc, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil, net.ErrClosed
	}
	dl, changed := c.writeDL, c.writeDLChan
	if read {
		dl, changed = c.readDL, c.readDLChan
	}
	c.mu.Unlock()

	if !dl.IsZero() && !time.Now().Before(dl) {
		return nil, nil, os.ErrDeadlineExceeded
	}
	var ctx context.Context
	var cancel context.CancelFunc
	if dl.IsZero() {
		ctx, cancel = context.WithCancel(c.ctx)
	} else {
		ctx, cancel = context.WithDeadline(c.ctx, dl)
	}
	go func() {
		select {
		case <-changed:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel, nil
}

func (c *conn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for {
		ctx, cancel, err := c.opContext(true)
		if err != nil {
			return 0, err
		}
		n, err := c.s.ReadContext(ctx, p)
		cancel()
		if n > 0 || err == nil {
			return n, nil
		}
		if errors.Is(err, io.EOF) {
			return 0, io.EOF
		}
		switch {
		case c.isClosed():
			return 0, net.ErrClosed
		case c.linkDone():
			return 0, io.EOF
		case errors.Is(err, context.DeadlineExceeded):
			return 0, os.ErrDeadlineExceeded
		case errors.Is(err, context.Canceled):
			continue // deadline changed
		default:
			return 0, err
		}
	}
}

func (c *conn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	written := 0
	for written < len(p) {
		ctx, cancel, err := c.opContext(false)
		if err != nil {
			return written, err
		}
		n, err := c.s.WriteContext(ctx, p[written:])
		cancel()
		written += n
		if err == nil {
			if n == 0 {
				return written, io.ErrShortWrite
			}
			continue
		}
		switch {
		case c.isClosed():
			return written, net.ErrClosed
		case c.linkDone():
			return written, ErrLinkClosed
		case errors.Is(err, context.DeadlineExceeded):
			return written, os.ErrDeadlineExceeded
		case errors.Is(err, context.Canceled):
			continue // deadline changed
		default:
			return written, err
		}
	}
	return written, nil
}

// Close returns immediately. The link is torn down in the background once
// written data is acknowledged or a timeout passes.
func (c *conn) Close() error {
	err := net.ErrClosed
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		c.cancel()
		go func() { _ = c.s.Close() }()
		err = nil
	})
	return err
}

func (c *conn) LocalAddr() net.Addr  { return c.local }
func (c *conn) RemoteAddr() net.Addr { return c.remote() }

func (c *conn) SetDeadline(t time.Time) error {
	c.setDeadline(true, t)
	c.setDeadline(false, t)
	return nil
}

func (c *conn) SetReadDeadline(t time.Time) error {
	c.setDeadline(true, t)
	return nil
}

func (c *conn) SetWriteDeadline(t time.Time) error {
	c.setDeadline(false, t)
	return nil
}

func (c *conn) setDeadline(read bool, t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if read {
		c.readDL = t
		close(c.readDLChan)
		c.readDLChan = make(chan struct{})
	} else {
		c.writeDL = t
		close(c.writeDLChan)
		c.writeDLChan = make(chan struct{})
	}
}

// listener is a net.Listener fed by the node's inbound link callback.
type listener struct {
	addr    net.Addr
	conns   chan net.Conn
	done    chan struct{}
	onClose func()

	mu     sync.Mutex // serializes deliver and Close
	closed bool
}

func newListener(addr net.Addr, backlog int, onClose func()) *listener {
	return &listener{
		addr:    addr,
		conns:   make(chan net.Conn, backlog),
		done:    make(chan struct{}),
		onClose: onClose,
	}
}

// deliver queues an inbound connection. It returns false when the listener
// is closed or its backlog is full; the caller then closes the connection.
func (l *listener) deliver(c net.Conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	select {
	case l.conns <- c:
		return true
	default:
		return false
	}
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

// Close stops accepting and closes connections still queued.
func (l *listener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return net.ErrClosed
	}
	l.closed = true
	close(l.done)
	for drained := false; !drained; {
		select {
		case c := <-l.conns:
			_ = c.Close()
		default:
			drained = true
		}
	}
	l.mu.Unlock()
	if l.onClose != nil {
		l.onClose()
	}
	return nil
}

func (l *listener) Addr() net.Addr { return l.addr }
