// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package coreclient

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Frame kinds of the host protocol. Each frame is a 4-byte big-endian body
// length, then the body: one kind byte and its payload.
const (
	KindMessage byte = 1 // one JSON message
	KindBinary  byte = 2 // call id (u64 BE), then reply bytes
	KindStream  byte = 3 // stream id (u32 BE), then data (protocol 1.1)
)

// MaxFrameLen is the largest body (kind byte plus payload) either side sends.
const MaxFrameLen = 4 << 20

var ErrMalformedFrame = errors.New("coreclient: malformed frame")

// WriteFrame writes one frame of the given kind.
func WriteFrame(w io.Writer, kind byte, payload []byte) error {
	n := len(payload) + 1
	if n > MaxFrameLen {
		return fmt.Errorf("coreclient: frame of %d bytes exceeds the limit", n)
	}
	buf := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(buf, uint32(n))
	buf[4] = kind
	copy(buf[5:], payload)
	_, err := w.Write(buf)
	return err
}

// ReadFrame reads one frame and returns its kind and payload.
func ReadFrame(r io.Reader) (byte, []byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return 0, nil, ErrMalformedFrame
	}
	if n > MaxFrameLen {
		return 0, nil, fmt.Errorf("coreclient: frame of %d bytes exceeds the limit", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}
	kind := body[0]
	switch kind {
	case KindMessage:
	case KindBinary:
		if n < 1+8 {
			return 0, nil, ErrMalformedFrame
		}
	case KindStream:
		if n < 1+4 {
			return 0, nil, ErrMalformedFrame
		}
	default:
		return 0, nil, fmt.Errorf("coreclient: unknown frame kind %d", kind)
	}
	return kind, body[1:], nil
}
