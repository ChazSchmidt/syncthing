// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package coreclient

import (
	"encoding/base64"
	"encoding/json"
	"strings"
)

// PayloadPrefix starts the final text line that carries a machine payload.
// Core's send_lxmf_message (API 1.1) takes no custom LXMF fields, so the
// payload travels in the message text.
const PayloadPrefix = "ratspeak-sync:v1:"

// EncodeContent appends payload to text as a final line
// "ratspeak-sync:v1:<base64url(payload)>". A nil payload leaves text as is.
func EncodeContent(text string, payload []byte) string {
	if payload == nil {
		return text
	}
	line := PayloadPrefix + base64.RawURLEncoding.EncodeToString(payload)
	if text == "" {
		return line
	}
	return strings.TrimRight(text, "\n") + "\n\n" + line
}

// DecodeContent splits a message into its human text and its payload. The
// payload is returned only when the last non-empty line carries the prefix
// and decodes to valid JSON; otherwise content is returned unchanged.
func DecodeContent(content string) (string, []byte) {
	trimmed := strings.TrimRight(content, "\r\n \t")
	idx := strings.LastIndexByte(trimmed, '\n')
	last := strings.TrimSpace(trimmed[idx+1:])
	if !strings.HasPrefix(last, PayloadPrefix) {
		return content, nil
	}
	enc := strings.TrimRight(last[len(PayloadPrefix):], "=")
	payload, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil || !json.Valid(payload) {
		return content, nil
	}
	text := ""
	if idx >= 0 {
		text = strings.TrimRight(trimmed[:idx], "\r\n \t")
	}
	return text, payload
}
