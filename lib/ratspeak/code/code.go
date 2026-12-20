// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package code implements the six-character codes used for pairing and for
// the owner lock, and the limit on wrong codes.
//
// The alphabet, the rotation and the limits follow Ratspeak Agent, so that
// codes look and behave the same across Ratspeak tools.
package code

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"regexp"
	"strings"
	"time"
)

const (
	// Alphabet has 32 symbols, 5 bits each. It leaves out I, L, O and 0.
	Alphabet = "123456789ABCDEFGHJKMNPQRSTUVWXYZ"

	// Len is the number of characters in a code (30 bits).
	Len = 6

	// Period is how long a rotating code is shown.
	Period = time.Minute

	// Grace is how long the previous rotating code is still accepted, so
	// that a message already on its way can cross a code boundary.
	Grace = 10 * time.Second
)

// A message that consists of one code and nothing else. Codes are shown as
// two groups of three; the space is optional and case does not matter.
var wholeMessage = regexp.MustCompile(`^\s*([1-9A-HJKMNP-Za-hjkmnp-z]{3})[\s-]*([1-9A-HJKMNP-Za-hjkmnp-z]{3})\s*$`)

func encode(n uint32) string {
	var b [Len]byte
	for i := range b {
		b[i] = Alphabet[n>>(25-5*i)&31]
	}
	return string(b[:])
}

// Random returns a uniformly random code read from r.
func Random(r io.Reader) (string, error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return "", err
	}
	return encode(binary.BigEndian.Uint32(b[:]) & 0x3fffffff), nil
}

// Rotating returns the code for the period that contains t. Both ends derive
// it from a shared secret and the period counter.
func Rotating(secret []byte, t time.Time) string {
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(t.Unix()/int64(Period/time.Second)))
	mac := hmac.New(sha256.New, secret)
	mac.Write(counter[:])
	digest := mac.Sum(nil)
	offset := digest[len(digest)-1] & 15
	return encode(binary.BigEndian.Uint32(digest[offset:offset+4]) & 0x3fffffff)
}

// NextRotation returns when the code for t stops being shown.
func NextRotation(t time.Time) time.Time {
	return t.Truncate(Period).Add(Period)
}

// Accepts reports whether supplied is the rotating code at now, or the
// previous one within Grace of the rotation.
func Accepts(secret []byte, supplied string, now time.Time) bool {
	supplied, ok := Normalize(supplied)
	if !ok || len(secret) == 0 {
		return false
	}
	if hmac.Equal([]byte(Rotating(secret, now)), []byte(supplied)) {
		return true
	}
	if now.Sub(now.Truncate(Period)) < Grace {
		return hmac.Equal([]byte(Rotating(secret, now.Add(-Period))), []byte(supplied))
	}
	return false
}

// Normalize removes spaces and dashes and upper-cases s. It reports whether
// the result is a well-formed code.
func Normalize(s string) (string, bool) {
	s = strings.ToUpper(strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '-':
			return -1
		}
		return r
	}, s))
	if len(s) != Len {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(Alphabet, s[i]) < 0 {
			return "", false
		}
	}
	return s, true
}

// Extract returns the code when text is one code and nothing else.
func Extract(text string) (string, bool) {
	m := wholeMessage.FindStringSubmatch(text)
	if m == nil {
		return "", false
	}
	return strings.ToUpper(m[1] + m[2]), true
}

// Format returns c as two groups of three, the way codes are displayed.
func Format(c string) string {
	if len(c) != Len {
		return c
	}
	return c[:3] + " " + c[3:]
}

// Equal compares two normalized codes in constant time.
func Equal(a, b string) bool {
	return hmac.Equal([]byte(a), []byte(b))
}

const (
	// Tries wrong codes block a sender for Block. After that every
	// further wrong code blocks it again.
	Tries = 3
	Block = 10 * time.Minute

	limiterKeep    = time.Hour
	limiterEntries = 256
)

// Limiter counts wrong codes per sender. The zero value is ready to use. It
// is not safe for concurrent use.
type Limiter struct {
	Senders map[string]*Attempts `json:"senders,omitempty"`
}

// Attempts is one sender's record.
type Attempts struct {
	Misses int       `json:"misses"`
	At     time.Time `json:"at"`
	Until  time.Time `json:"until,omitempty"`
}

// BlockedUntil returns when peer may try again, or the zero time when it is
// not blocked.
func (l *Limiter) BlockedUntil(peer string, now time.Time) time.Time {
	if a := l.Senders[peer]; a != nil && a.Until.After(now) {
		return a.Until
	}
	return time.Time{}
}

// Miss records a wrong code from peer and returns when its block ends, or
// the zero time when it is not blocked yet.
func (l *Limiter) Miss(peer string, now time.Time) time.Time {
	l.prune(now)
	if l.Senders == nil {
		l.Senders = make(map[string]*Attempts)
	}
	a := l.Senders[peer]
	if a == nil {
		if len(l.Senders) >= limiterEntries {
			l.dropOldest()
		}
		a = &Attempts{}
		l.Senders[peer] = a
	}
	a.Misses++
	a.At = now
	a.Until = time.Time{}
	if a.Misses >= Tries {
		a.Until = now.Add(Block)
	}
	return a.Until
}

// Clear forgets peer's record.
func (l *Limiter) Clear(peer string) {
	delete(l.Senders, peer)
}

func (l *Limiter) prune(now time.Time) {
	for p, a := range l.Senders {
		if now.Sub(a.At) > limiterKeep && !a.Until.After(now) {
			delete(l.Senders, p)
		}
	}
}

func (l *Limiter) dropOldest() {
	var oldest string
	var at time.Time
	for p, a := range l.Senders {
		if oldest == "" || a.At.Before(at) {
			oldest, at = p, a.At
		}
	}
	delete(l.Senders, oldest)
}
