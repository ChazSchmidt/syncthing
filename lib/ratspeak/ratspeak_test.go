// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package ratspeak

import (
	"net/url"
	"testing"
)

func TestParseSyncURL(t *testing.T) {
	ok := map[string]string{
		"rat://00112233445566778899aabbccddeeff": "00112233445566778899aabbccddeeff",
		"rat://00112233445566778899AABBCCDDEEFF": "00112233445566778899aabbccddeeff",
	}
	for in, want := range ok {
		u, err := url.Parse(in)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ParseSyncURL(u)
		if err != nil || got != want {
			t.Errorf("ParseSyncURL(%q) = %q, %v", in, got, err)
		}
		if SyncURL(got) != "rat://"+want {
			t.Errorf("SyncURL(%q) = %q", got, SyncURL(got))
		}
	}

	bad := []string{
		"rat://",
		"rat://0011",
		"rat://00112233445566778899aabbccddeefg",
		"rat://00112233445566778899aabbccddeeff00",
		"rat://00112233445566778899aabbccddeeff/x",
		"rat://00112233445566778899aabbccddeeff?x=1",
		"rat://user@00112233445566778899aabbccddeeff",
		"tcp://00112233445566778899aabbccddeeff",
	}
	for _, in := range bad {
		u, err := url.Parse(in)
		if err != nil {
			continue
		}
		if _, err := ParseSyncURL(u); err == nil {
			t.Errorf("ParseSyncURL(%q) succeeded", in)
		}
	}
	if _, err := ParseSyncURL(nil); err == nil {
		t.Error("nil URL accepted")
	}
}

func TestIdentityLabel(t *testing.T) {
	if got := IdentityLabel("ABC-DEF"); got != "syncthing/ABC-DEF" {
		t.Fatal(got)
	}
}
