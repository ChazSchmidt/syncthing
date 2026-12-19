// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package pairing

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"io"
	"strings"
)

// crockford is the Crockford base32 alphabet.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

const codeLen = 6

// newCode returns a random six-character Crockford base32 code.
func newCode(r io.Reader) (string, error) {
	var b [codeLen]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return "", err
	}
	out := make([]byte, codeLen)
	for i, v := range b {
		out[i] = crockford[v&31] // 256 is a multiple of 32: uniform
	}
	return string(out), nil
}

// normalizeCode applies Crockford decoding rules: case-insensitive, I and L
// read as 1, O as 0, and hyphens and spaces ignored. It returns "" for input
// that is not a valid code.
func normalizeCode(s string) string {
	var b strings.Builder
	for _, c := range strings.ToUpper(s) {
		switch c {
		case '-', ' ', '\t':
			continue
		case 'I', 'L':
			c = '1'
		case 'O':
			c = '0'
		}
		if !strings.ContainsRune(crockford, c) {
			return ""
		}
		b.WriteRune(c)
	}
	if b.Len() != codeLen {
		return ""
	}
	return b.String()
}

func codesEqual(a, b string) bool {
	return a != "" && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// newRequestID returns 128 random bits as 32 hex characters.
func newRequestID(r io.Reader) (string, error) {
	var b [16]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func isHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

var defaultRand io.Reader = rand.Reader
