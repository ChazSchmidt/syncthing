// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package code

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestRandom(t *testing.T) {
	for i := 0; i < 100; i++ {
		c, err := Random(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if n, ok := Normalize(c); !ok || n != c {
			t.Fatalf("bad code %q", c)
		}
	}
	if c, _ := Random(bytes.NewReader([]byte{0xff, 0xff, 0xff, 0xff})); c != "ZZZZZZ" {
		t.Fatalf("got %q", c)
	}
	if c, _ := Random(bytes.NewReader([]byte{0, 0, 0, 0})); c != "111111" {
		t.Fatalf("got %q", c)
	}
}

func TestRotating(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	t0 := time.Unix(1_800_000_000, 0).Truncate(Period)
	c0 := Rotating(secret, t0)
	if Rotating(secret, t0.Add(59*time.Second)) != c0 {
		t.Fatal("code changed inside a period")
	}
	c1 := Rotating(secret, t0.Add(Period))
	if c1 == c0 {
		t.Fatal("code did not rotate")
	}
	if !NextRotation(t0.Add(5 * time.Second)).Equal(t0.Add(Period)) {
		t.Fatal("wrong rotation time")
	}

	if !Accepts(secret, strings.ToLower(Format(c0)), t0.Add(30*time.Second)) {
		t.Fatal("current code refused")
	}
	if !Accepts(secret, c0, t0.Add(Period+5*time.Second)) {
		t.Fatal("previous code refused inside the grace time")
	}
	if Accepts(secret, c0, t0.Add(Period+Grace)) {
		t.Fatal("previous code accepted after the grace time")
	}
	if Accepts(secret, c1, t0) {
		t.Fatal("future code accepted")
	}
	if Accepts(nil, c0, t0) || Accepts(secret, "", t0) || Accepts(secret, "ABC", t0) {
		t.Fatal("accepted without a secret or a code")
	}
	if Rotating([]byte("another secret"), t0) == c0 {
		t.Fatal("code does not depend on the secret")
	}
}

func TestNormalizeExtract(t *testing.T) {
	for in, want := range map[string]string{
		"k7q2m9":    "K7Q2M9",
		"K7Q 2M9":   "K7Q2M9",
		" k7q-2m9 ": "K7Q2M9",
	} {
		if got, ok := Normalize(in); !ok || got != want {
			t.Errorf("Normalize(%q) = %q, %v", in, got, ok)
		}
		if got, ok := Extract(in); !ok || got != want {
			t.Errorf("Extract(%q) = %q, %v", in, got, ok)
		}
	}
	for _, bad := range []string{"", "K7Q2M", "K7Q2M9X", "K7Q2M0", "K7Q2MI", "K7Q2ML", "K7Q2MO"} {
		if _, ok := Normalize(bad); ok {
			t.Errorf("Normalize(%q) accepted", bad)
		}
	}
	for _, bad := range []string{"code K7Q2M9", "K7Q2M9 please", "K7Q2M9\nK7Q2M9", "/status", "K7Q2M0"} {
		if _, ok := Extract(bad); ok {
			t.Errorf("Extract(%q) accepted", bad)
		}
	}
	if Format("K7Q2M9") != "K7Q 2M9" {
		t.Fatal("wrong format")
	}
	if !Equal("K7Q2M9", "K7Q2M9") || Equal("K7Q2M9", "K7Q2M8") {
		t.Fatal("Equal is wrong")
	}
}

func TestLimiter(t *testing.T) {
	var l Limiter
	now := time.Unix(1_800_000_000, 0)
	if !l.BlockedUntil("a", now).IsZero() {
		t.Fatal("blocked before any miss")
	}
	for i := 1; i < Tries; i++ {
		if until := l.Miss("a", now); !until.IsZero() {
			t.Fatalf("blocked after %d misses", i)
		}
	}
	until := l.Miss("a", now)
	if !until.Equal(now.Add(Block)) || !l.BlockedUntil("a", now.Add(time.Minute)).Equal(until) {
		t.Fatal("not blocked after three misses")
	}
	if !l.BlockedUntil("b", now).IsZero() {
		t.Fatal("another sender is blocked")
	}
	// After the block, one more wrong code blocks again.
	later := now.Add(Block + time.Second)
	if !l.BlockedUntil("a", later).IsZero() {
		t.Fatal("still blocked after the block ended")
	}
	if l.Miss("a", later).IsZero() {
		t.Fatal("a further miss did not block again")
	}
	l.Clear("a")
	if !l.BlockedUntil("a", later).IsZero() || l.Senders["a"] != nil {
		t.Fatal("Clear did not forget the sender")
	}

	// The table is bounded and old records go away.
	for i := 0; i < 2*limiterEntries; i++ {
		l.Miss(fmt.Sprintf("p%d", i), later)
	}
	if len(l.Senders) > limiterEntries {
		t.Fatalf("%d records kept", len(l.Senders))
	}
	l.Miss("z", later.Add(2*limiterKeep))
	if len(l.Senders) != 1 {
		t.Fatalf("old records kept: %d", len(l.Senders))
	}
}
