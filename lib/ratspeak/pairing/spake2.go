// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package pairing

import (
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"math/big"
)

// SPAKE2 over P-256 (RFC 9382). Two parties that share a short code agree on
// a strong key. Someone who does not know the code gets one guess per run
// and learns nothing that lets it test further guesses offline.
//
// The standard library has no point arithmetic outside the deprecated
// crypto/elliptic functions; for P-256 they are backed by the constant-time
// nistec implementation.

var (
	p256 = elliptic.P256()
	// M and N from RFC 9382 section 6. Nobody knows their discrete logs.
	spakeM = mustPoint("02886e2f97ace46e55ba9dd7242579f2993b64e16ef3dcab95afd497333d8fa12f")
	spakeN = mustPoint("03d8bbd6c639c62937b04d997f38c3770719c629d7014d49a24b4f98baa1292b49")
)

var errBadShare = errors.New("pairing: invalid key share")

type point struct{ x, y *big.Int }

func mustPoint(compressed string) point {
	b, err := hex.DecodeString(compressed)
	if err != nil {
		panic(err)
	}
	x, y := elliptic.UnmarshalCompressed(p256, b) //nolint:staticcheck
	if x == nil {
		panic("pairing: bad curve constant")
	}
	return point{x, y}
}

func (p point) add(q point) point {
	x, y := p256.Add(p.x, p.y, q.x, q.y) //nolint:staticcheck
	return point{x, y}
}

func (p point) mul(k *big.Int) point {
	x, y := p256.ScalarMult(p.x, p.y, scalarBytes(k)) //nolint:staticcheck
	return point{x, y}
}

func (p point) neg() point {
	return point{p.x, new(big.Int).Sub(p256.Params().P, p.y)}
}

func (p point) isIdentity() bool {
	return p.x.Sign() == 0 && p.y.Sign() == 0
}

func (p point) bytes() []byte {
	return elliptic.MarshalCompressed(p256, p.x, p.y) //nolint:staticcheck
}

func basePoint(k *big.Int) point {
	x, y := p256.ScalarBaseMult(scalarBytes(k)) //nolint:staticcheck
	return point{x, y}
}

func scalarBytes(k *big.Int) []byte {
	return k.FillBytes(make([]byte, 32))
}

// codeScalar maps a code and the context it is used in to a scalar.
func codeScalar(code string, context []byte) *big.Int {
	h := sha512.New()
	h.Write([]byte("ratspeak pairing code v1"))
	writeLV(h, context)
	writeLV(h, []byte(code))
	w := new(big.Int).SetBytes(h.Sum(nil))
	return w.Mod(w, p256.Params().N)
}

func randomScalar(r io.Reader) (*big.Int, error) {
	n := p256.Params().N
	// 64 bits more than the order, so the reduction is unbiased.
	var b [40]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return nil, err
	}
	k := new(big.Int).SetBytes(b[:])
	k.Mod(k, new(big.Int).Sub(n, big.NewInt(1)))
	return k.Add(k, big.NewInt(1)), nil
}

// spake is one side's state. The initiator blinds with M, the responder
// with N.
type spake struct {
	initiator bool
	w, secret *big.Int
	share     []byte
}

func newSpake(r io.Reader, initiator bool, code string, context []byte) (*spake, error) {
	k, err := randomScalar(r)
	if err != nil {
		return nil, err
	}
	w := codeScalar(code, context)
	blind := spakeN
	if initiator {
		blind = spakeM
	}
	return &spake{
		initiator: initiator,
		w:         w,
		secret:    k,
		share:     basePoint(k).add(blind.mul(w)).bytes(),
	}, nil
}

// finish takes the peer's share and returns the session key. Both sides get
// the same key only if they used the same code and context.
func (s *spake) finish(peerShare, context []byte) ([]byte, error) {
	if len(peerShare) != 33 {
		return nil, errBadShare
	}
	x, y := elliptic.UnmarshalCompressed(p256, peerShare) //nolint:staticcheck
	if x == nil {
		return nil, errBadShare
	}
	peer := point{x, y}
	blind := spakeM
	if s.initiator {
		blind = spakeN
	}
	k := peer.add(blind.mul(s.w).neg()).mul(s.secret)
	if k.isIdentity() {
		return nil, errBadShare
	}

	shareA, shareB := s.share, peerShare
	if !s.initiator {
		shareA, shareB = peerShare, s.share
	}
	h := sha256.New()
	h.Write([]byte("ratspeak pairing transcript v1"))
	writeLV(h, context)
	writeLV(h, shareA)
	writeLV(h, shareB)
	writeLV(h, k.bytes())
	writeLV(h, scalarBytes(s.w))
	return h.Sum(nil), nil
}

func writeLV(w io.Writer, b []byte) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(b)))
	_, _ = w.Write(n[:])
	_, _ = w.Write(b)
}
