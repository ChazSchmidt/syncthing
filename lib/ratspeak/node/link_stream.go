// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"sync"
	"time"

	"git.quad4.io/reticulum/Reticulum-Go/pkg/buffer"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/channel"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/link"
)

// streamID is the Buffer stream used in both directions. Each side's reader
// only sees messages from the peer, so one ID is enough (as in the Python
// Buffer examples).
const streamID = 0

// closeLinger bounds how long Close waits for the channel TX ring to drain
// before tearing the link down.
const closeLinger = 5 * time.Second

// linkStream is a byteStream over a Reticulum link, using the link's Channel
// with the Buffer stream message (RNS.Buffer equivalent).
//
// It is created before the link is up so that the closed callback can be
// wired at link construction; attach is called from the established
// callback, which must install the channel reader before returning.
type linkStream struct {
	l *link.Link

	mu sync.Mutex
	ch *channel.Channel
	r  *buffer.RawChannelReader
	w  *buffer.RawChannelWriter

	done     chan struct{}
	doneOnce sync.Once
}

func newLinkStream() *linkStream {
	return &linkStream{done: make(chan struct{})}
}

func (s *linkStream) attach(l *link.Link) {
	ch := l.GetChannel()
	r := buffer.NewRawChannelReader(streamID, ch)
	// Syncthing traffic is TLS, so compression would never pay off.
	w := buffer.NewRawChannelWriterWithOptions(streamID, ch, buffer.WriterOptions{Compression: buffer.CompressionDisabled})
	s.mu.Lock()
	s.l, s.ch, s.r, s.w = l, ch, r, w
	s.mu.Unlock()
}

// markClosed is called from the link closed callback.
func (s *linkStream) markClosed() {
	s.doneOnce.Do(func() { close(s.done) })
}

func (s *linkStream) Done() <-chan struct{} { return s.done }

func (s *linkStream) ReadContext(ctx context.Context, p []byte) (int, error) {
	s.mu.Lock()
	r := s.r
	s.mu.Unlock()
	if r == nil {
		return 0, ErrLinkClosed
	}
	return r.ReadContext(ctx, p)
}

func (s *linkStream) WriteContext(ctx context.Context, p []byte) (int, error) {
	s.mu.Lock()
	w := s.w
	s.mu.Unlock()
	if w == nil {
		return 0, ErrLinkClosed
	}
	return w.WriteContext(ctx, p)
}

func (s *linkStream) Close() error {
	s.mu.Lock()
	l, ch := s.l, s.ch
	s.mu.Unlock()
	if ch != nil {
		select {
		case <-s.done:
		default:
			ch.WaitTxIdle(closeLinger)
		}
	}
	if l != nil {
		l.Teardown()
	}
	s.markClosed()
	return nil
}
