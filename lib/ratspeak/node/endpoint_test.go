// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"errors"
	"runtime"
	"strings"
	"testing"
)

func TestParseEndpoint(t *testing.T) {
	tcp := []struct {
		in   string
		port int
	}{
		{"127.0.0.1:37430", 37430},
		{"localhost:37428", 37428},
		{":37430", 37430},
		{"[::1]:37430", 37430},
		{"tcp:37431", 37431},
	}
	for _, tc := range tcp {
		ep, err := parseEndpoint(tc.in)
		if err != nil || ep.unix || ep.port != tc.port {
			t.Errorf("parseEndpoint(%q) = %+v, %v", tc.in, ep, err)
		}
	}

	for _, in := range []string{"", "10.0.0.1:37430", "127.0.0.1", "tcp:0", "tcp:x", "unix:", "@rns/"} {
		if _, err := parseEndpoint(in); err == nil {
			t.Errorf("parseEndpoint(%q) succeeded", in)
		}
	}

	if runtime.GOOS != "linux" {
		if _, err := parseEndpoint("unix:default"); err == nil {
			t.Error("unix endpoint accepted on non-Linux")
		}
		return
	}
	for _, in := range []string{"unix:ratspeak-0011223344556677", "@rns/ratspeak-0011223344556677", "\x00rns/ratspeak-0011223344556677", "unix:rns/ratspeak-0011223344556677"} {
		ep, err := parseEndpoint(in)
		if err != nil || !ep.unix || ep.name != "ratspeak-0011223344556677" {
			t.Errorf("parseEndpoint(%q) = %+v, %v", in, ep, err)
		}
		if n, a := ep.dialArgs(); n != "unix" || a != "@rns/ratspeak-0011223344556677" {
			t.Errorf("dialArgs = %s %s", n, a)
		}
	}
}

const procNetUnix = `Num       RefCount Protocol Flags    Type St Inode Path
0000000000000000: 00000002 00000000 00010000 0001 01 1001 @rns/ratspeak-ffff000011112222
0000000000000000: 00000003 00000000 00000000 0001 03 1002 @rns/ratspeak-ffff000011112222
0000000000000000: 00000002 00000000 00010000 0001 01 1003 @rns/default
0000000000000000: 00000002 00000000 00010000 0001 01 1004 @rns/ratspeak-0000aaaabbbbcccc
0000000000000000: 00000002 00000000 00000000 0001 03 1005 @rns/notlistening
0000000000000000: 00000002 00000000 00010000 0001 01 1006 /run/user/1000/bus
0000000000000000: 00000002 00000000 00010000 0001 01 1007 @other
0000000000000000: 00000002 00000000 00000000 0001 03 1008
`

func TestParseProcNetUnix(t *testing.T) {
	names, err := parseProcNetUnix(strings.NewReader(procNetUnix))
	if err != nil {
		t.Fatal(err)
	}
	want := "ratspeak-ffff000011112222,default,ratspeak-0000aaaabbbbcccc"
	if got := strings.Join(names, ","); got != want {
		t.Fatalf("names = %s, want %s", got, want)
	}
}

func TestCandidateEndpoints(t *testing.T) {
	names := []string{"ratspeak-ffff000011112222", "default", "ratspeak-0000aaaabbbbcccc", "other"}
	var got []string
	for _, ep := range candidateEndpoints(names) {
		got = append(got, ep.String())
	}
	want := []string{"127.0.0.1:37430"}
	if runtime.GOOS == "linux" {
		want = append(want, "@rns/ratspeak-0000aaaabbbbcccc", "@rns/ratspeak-ffff000011112222", "@rns/default")
	}
	want = append(want, "127.0.0.1:37428")
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("candidates = %v, want %v", got, want)
	}
}

func TestResolveEndpoint(t *testing.T) {
	down := errors.New("refused")

	// Configured endpoint is probed and reported when unreachable.
	_, err := resolveEndpoint("127.0.0.1:37430", func(endpoint) error { return down })
	if !errors.Is(err, ErrSharedInstanceUnavailable) {
		t.Fatalf("err = %v", err)
	}
	ep, err := resolveEndpoint("127.0.0.1:40000", func(endpoint) error { return nil })
	if err != nil || ep.port != 40000 {
		t.Fatalf("ep = %+v, %v", ep, err)
	}

	// Auto-detect picks the first reachable candidate.
	ep, err = resolveEndpoint("", func(e endpoint) error {
		if !e.unix && e.port == LegacySharedInstancePort {
			return nil
		}
		return down
	})
	if err != nil || ep.port != LegacySharedInstancePort {
		t.Fatalf("ep = %+v, %v", ep, err)
	}
	ep, err = resolveEndpoint("", func(e endpoint) error { return nil })
	if err != nil || ep.port != CoreSharedInstancePort {
		t.Fatalf("ep = %+v, %v", ep, err)
	}
	if _, err := resolveEndpoint("", func(endpoint) error { return down }); !errors.Is(err, ErrSharedInstanceUnavailable) {
		t.Fatalf("err = %v", err)
	}
}
