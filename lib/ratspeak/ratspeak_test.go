// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package ratspeak

import (
	"net/url"
	"strings"
	"testing"
)

const testHash = "00112233445566778899aabbccddeeff"

func TestSyncURL(t *testing.T) {
	u, err := url.Parse(SyncURL("00112233445566778899AABBCCDDEEFF"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := ParseSyncURL(u)
	if err != nil || h != testHash {
		t.Fatalf("got %q, %v", h, err)
	}
	for _, bad := range []string{"tcp://" + testHash, "rat://" + testHash + "/x", "rat://abc", "rat://user@" + testHash, "rat://" + testHash + "?a=b"} {
		u, err := url.Parse(bad)
		if err != nil {
			continue
		}
		if _, err := ParseSyncURL(u); err == nil {
			t.Errorf("%q: expected an error", bad)
		}
	}
}

func TestID(t *testing.T) {
	const dev = "ABCDEFG-HIJKLMN-OPQRSTU-VWXYZ23-4567ABC-DEFGHIJ-KLMNOPQ-RSTUVWX"
	id := FormatID(dev, "00112233445566778899AABBCCDDEEFF")
	d, a, err := ParseID("  " + id + "\n")
	if err != nil || d != dev || a != testHash {
		t.Fatalf("got %q %q %v", d, a, err)
	}
	if d, _, err := ParseID("abcdefg-hijklmn@" + testHash); err != nil || d != "ABCDEFG-HIJKLMN" {
		t.Fatalf("lower case device ID: %q %v", d, err)
	}
	for _, bad := range []string{"", dev, "@" + testHash, dev + "@abc", "ABC DEF@" + testHash, "ABC1@" + testHash} {
		if _, _, err := ParseID(bad); err == nil {
			t.Errorf("%q: expected an error", bad)
		}
	}
}

func TestCleanName(t *testing.T) {
	if got := CleanName("  My\x00 Laptop\n"); got != "My Laptop" {
		t.Fatalf("%q", got)
	}
	if got := CleanName(strings.Repeat("x", 200)); len(got) != MaxNameLen {
		t.Fatalf("len %d", len(got))
	}
	if got := CleanName("\xff\xfe"); got != "" {
		t.Fatalf("%q", got)
	}
	if ShortID("ABCDEFG-HIJKLMN") != "ABCDEFG" || ShortID("ABCDEFGHIJ") != "ABCDEFG" || ShortID("ABC") != "ABC" {
		t.Fatal("wrong short ID")
	}
}
