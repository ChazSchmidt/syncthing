// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package coreclient

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/ratspeak"
)

func TestFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, KindMessage, []byte(`{"type":"x"}`)); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	if got := raw[:5]; !bytes.Equal(got, []byte{0, 0, 0, 13, 1}) {
		t.Fatalf("header = %v", got)
	}
	kind, payload, err := ReadFrame(&buf)
	if err != nil || kind != KindMessage || string(payload) != `{"type":"x"}` {
		t.Fatalf("got %d %q %v", kind, payload, err)
	}
}

func TestFrameErrors(t *testing.T) {
	cases := map[string][]byte{
		"empty body":   {0, 0, 0, 0},
		"unknown kind": {0, 0, 0, 1, 9},
		"short binary": {0, 0, 0, 3, 2, 0, 0},
		"too large":    {0x01, 0, 0, 0, 1},
		"truncated":    {0, 0, 0, 5, 1, '{'},
	}
	for name, b := range cases {
		if _, _, err := ReadFrame(bytes.NewReader(b)); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if err := WriteFrame(&bytes.Buffer{}, KindMessage, make([]byte, MaxFrameLen)); err == nil {
		t.Error("oversized write accepted")
	}
}

func TestSocketPath(t *testing.T) {
	if got := socketPath("/home/u/.local/share/org.ratspeak.desktop", "", "/tmp", 1000); got != "/home/u/.local/share/org.ratspeak.desktop/.ratspeak-host.sock" {
		t.Fatalf("short root: %s", got)
	}
	long := "/" + strings.Repeat("d", 120)
	want := "/run/user/1000/ratspeak-host-" + hex16(fnv1a64([]byte(long))) + ".sock"
	if got := socketPath(long, "/run/user/1000", "/tmp", 1000); got != want {
		t.Fatalf("long root: %s, want %s", got, want)
	}
	if got := socketPath(long, "", "/tmp", 1000); !strings.HasPrefix(got, "/tmp/ratspeak-1000/ratspeak-host-") {
		t.Fatalf("no runtime dir: %s", got)
	}
	// Known FNV-1a 64 vectors.
	if fnv1a64(nil) != 0xcbf29ce484222325 || fnv1a64([]byte("a")) != 0xaf63dc4c8601ec8c {
		t.Fatal("fnv1a64 mismatch")
	}
}

func hex16(v uint64) string {
	const digits = "0123456789abcdef"
	b := make([]byte, 16)
	for i := 15; i >= 0; i-- {
		b[i] = digits[v&0xf]
		v >>= 4
	}
	return string(b)
}

func TestPayloadRoundTrip(t *testing.T) {
	payload := []byte(`{"v":1,"type":"pair_req","code":"K7Q2XM"}`)
	content := EncodeContent("Approve with code K7Q2XM.", payload)
	if !strings.Contains(content, "\n"+PayloadPrefix) {
		t.Fatalf("no payload line: %q", content)
	}
	text, got := DecodeContent(content)
	if text != "Approve with code K7Q2XM." || !bytes.Equal(got, payload) {
		t.Fatalf("decode: %q %q", text, got)
	}
	// Trailing whitespace and padded base64 are tolerated.
	padded := "hi\n" + PayloadPrefix + base64.URLEncoding.EncodeToString(payload) + "\n"
	if _, got := DecodeContent(padded); !bytes.Equal(got, payload) {
		t.Fatalf("padded: %q", got)
	}
	// Payload only.
	if text, got := DecodeContent(EncodeContent("", payload)); text != "" || !bytes.Equal(got, payload) {
		t.Fatalf("payload only: %q %q", text, got)
	}
}

func TestPayloadIgnored(t *testing.T) {
	for _, s := range []string{
		"plain text",
		"text\n" + PayloadPrefix + "!!!",
		"text\n" + PayloadPrefix + base64.RawURLEncoding.EncodeToString([]byte("not json")),
		PayloadPrefix + "e30\nmore text",
	} {
		text, p := DecodeContent(s)
		if p != nil || text != s {
			t.Errorf("%q: got payload %q", s, p)
		}
	}
	if EncodeContent("x", nil) != "x" {
		t.Error("nil payload changed text")
	}
}

// fakeHost serves one connection with canned behaviour.
type fakeHost struct {
	t        *testing.T
	conn     net.Conn
	hello    map[string]any
	calls    chan map[string]any
	noDerive bool
	pin      string // derive_child_identity requires this passcode when set
}

func (h *fakeHost) read() (map[string]any, error) {
	kind, body, err := ReadFrame(h.conn)
	if err != nil {
		return nil, err
	}
	if kind != KindMessage {
		h.t.Errorf("client sent kind %d", kind)
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		h.t.Errorf("bad json: %v", err)
	}
	return m, nil
}

func (h *fakeHost) send(v any) {
	b, _ := json.Marshal(v)
	if err := WriteFrame(h.conn, KindMessage, b); err != nil {
		h.t.Logf("host write: %v", err)
	}
}

func (h *fakeHost) serve(reject bool) {
	m, err := h.read()
	if err != nil {
		return
	}
	h.hello = m
	if reject {
		h.send(map[string]any{"type": "rejected", "error": map[string]any{"code": "version_mismatch", "message": "old", "update": "network"}})
		return
	}
	h.send(map[string]any{
		"type": "welcome", "protocol": map[string]int{"major": 1, "minor": 1},
		"api": map[string]int{"major": 1, "minor": 1}, "host_version": "1.0.0",
		"epoch": "e1", "igen": 4, "rgen": 2, "identity": map[string]any{"locked": false, "active": "aa"},
	})
	for {
		m, err := h.read()
		if err != nil {
			return
		}
		if h.calls != nil {
			h.calls <- m
		}
		switch m["type"] {
		case "subscribe":
			h.send(map[string]any{"type": "event", "epoch": "e1", "seq": 1, "igen": 4, "rgen": 2, "name": "stats_update", "payload": map[string]any{}})
			h.send(map[string]any{"type": "event", "epoch": "e1", "seq": 2, "igen": 4, "rgen": 2, "name": "lxmf_message", "payload": map[string]any{
				"id": "ff01", "source": strings.Repeat("ab", 16), "destination": strings.Repeat("cd", 16),
				"content": EncodeContent("hello", []byte(`{"v":1}`)), "title": "", "timestamp": 1700000000.5,
				"state": "received", "direction": "inbound", "reply_to_id": "", "reply_to_preview": "",
			}})
		case "call":
			id := m["id"]
			switch m["name"] {
			case "api_identity":
				h.send(map[string]any{"type": "reply", "id": id, "igen": 5, "result": map[string]any{
					"exists": true, "hash": "11", "lxmf_destination": strings.Repeat("cd", 16),
					"display_name": "Node A", "status": "", "nickname": "", "is_hardware": false,
				}})
			case "send_lxmf_message":
				h.send(map[string]any{"type": "reply", "id": id, "result": map[string]any{"msg_id": "m1", "client_msg_id": nil}})
			case "derive_child_identity":
				if h.noDerive {
					h.send(map[string]any{"type": "reply", "id": id, "error": map[string]any{"code": "unknown_command", "message": "no such command"}})
					break
				}
				key := bytes.Repeat([]byte{7}, 64)
				p := m["payload"].(map[string]any)
				if h.pin != "" {
					pass, ok := p["passcode"].(string)
					if !ok {
						h.send(map[string]any{"type": "reply", "id": id, "error": map[string]any{"code": "unauthorized", "message": "Enter this identity's PIN"}})
						break
					}
					if pass != h.pin {
						h.send(map[string]any{"type": "reply", "id": id, "error": map[string]any{"code": "unauthorized", "message": "Incorrect PIN. 2 tries left before this identity is erased.", "tries_left": 2}})
						break
					}
				} else if p["confirmed"] != true {
					h.send(map[string]any{"type": "reply", "id": id, "error": map[string]any{"code": "bad_request", "message": "Confirm before showing or exporting this identity's key"}})
					break
				}
				h.send(map[string]any{"type": "reply", "id": id, "result": map[string]any{
					"label": p["label"], "private_key_base64": base64.StdEncoding.EncodeToString(key), "identity_hash": "22",
				}})
			case "api_search_messages":
				msg := func(dir, src, content string, ts float64) map[string]any {
					return map[string]any{"id": "m-" + dir, "source": src, "destination": strings.Repeat("cd", 16), "content": content,
						"title": "", "timestamp": ts, "state": "delivered", "direction": dir}
				}
				h.send(map[string]any{"type": "reply", "id": id, "result": []any{
					msg("inbound", strings.Repeat("ab", 16), EncodeContent("pair?", []byte(`{"v":1}`)), 1700000100),
					msg("outbound", strings.Repeat("cd", 16), EncodeContent("pair?", []byte(`{"v":1}`)), 1700000050),
					msg("inbound", strings.Repeat("ab", 16), "mentions "+PayloadPrefix+" only", 1700000000),
				}})
			default:
				h.send(map[string]any{"type": "reply", "id": id, "error": map[string]any{"code": "unknown_command", "message": "?"}})
			}
		}
	}
}

func newPair(t *testing.T, noDerive bool) (*Conn, *fakeHost) {
	t.Helper()
	cs, hs := net.Pipe()
	h := &fakeHost{t: t, conn: hs, calls: make(chan map[string]any, 16), noDerive: noDerive}
	go h.serve(false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := NewConn(ctx, cs, Options{AppVersion: "test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(); hs.Close() })
	return c, h
}

func TestHandshake(t *testing.T) {
	c, h := newPair(t, false)
	if h.hello["type"] != "hello" || h.hello["client"] != "cli" || h.hello["app_version"] != "test" {
		t.Fatalf("hello = %v", h.hello)
	}
	proto := h.hello["protocol"].(map[string]any)
	if proto["major"] != 1.0 || proto["minor"] != 1.0 {
		t.Fatalf("protocol = %v", proto)
	}
	api := h.hello["api"].(map[string]any)
	if api["min"].(map[string]any)["major"] != 1.0 || api["max"].(map[string]any)["minor"] != 1.0 {
		t.Fatalf("api = %v", api)
	}
	if w := c.Welcome(); w.Igen != 4 || w.HostVersion != "1.0.0" || w.Identity.Active != "aa" {
		t.Fatalf("welcome = %+v", w)
	}
}

func TestHandshakeRejected(t *testing.T) {
	cs, hs := net.Pipe()
	defer hs.Close()
	h := &fakeHost{t: t, conn: hs}
	go h.serve(true)
	_, err := NewConn(context.Background(), cs, Options{})
	var re *RemoteError
	if !errors.As(err, &re) || re.Code != "version_mismatch" || re.Update != "network" {
		t.Fatalf("err = %v", err)
	}
}

func TestCalls(t *testing.T) {
	c, h := newPair(t, false)
	ctx := context.Background()

	addr, name, err := c.ActiveIdentity(ctx)
	if err != nil || addr != strings.Repeat("cd", 16) || name != "Node A" {
		t.Fatalf("identity: %q %q %v", addr, name, err)
	}
	call := <-h.calls
	if call["igen"] != 4.0 {
		t.Fatalf("first call igen = %v", call["igen"])
	}

	if err := c.SendMessage(ctx, strings.Repeat("ab", 16), "hi", []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	call = <-h.calls
	if call["igen"] != 5.0 {
		t.Fatalf("igen not updated from reply: %v", call["igen"])
	}
	args := call["payload"].(map[string]any)["args"].(map[string]any)
	if args["dest_hash"] != strings.Repeat("ab", 16) {
		t.Fatalf("args = %v", args)
	}
	if text, p := DecodeContent(args["content"].(string)); text != "hi" || string(p) != `{"v":1}` {
		t.Fatalf("content = %q", args["content"])
	}

	key, err := c.DeriveChildIdentityWithAuth(ctx, "syncthing/ABC", nil, true)
	if err != nil || len(key) != 64 || key[0] != 7 {
		t.Fatalf("derive: %v %v", key, err)
	}
	call = <-h.calls
	if p := call["payload"].(map[string]any); p["label"] != "syncthing/ABC" || p["confirmed"] != true || p["passcode"] != nil {
		t.Fatalf("derive payload = %v", call["payload"])
	}
	if call["type"] != "call" || call["name"] != "derive_child_identity" || call["igen"] != 5.0 {
		t.Fatalf("derive call = %v", call)
	}

	id, err := c.Identity(ctx)
	if err != nil || id.Hardware || id.LXMFAddress != strings.Repeat("cd", 16) {
		t.Fatalf("identity: %+v %v", id, err)
	}
	<-h.calls

	msgs, err := c.RecentPayloadMessages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || msgs[0].From != strings.Repeat("ab", 16) || string(msgs[0].Payload) != `{"v":1}` || msgs[0].Received.Unix() != 1700000100 {
		t.Fatalf("messages = %+v", msgs)
	}
	call = <-h.calls
	if call["payload"].(map[string]any)["q"] != PayloadPrefix {
		t.Fatalf("search payload = %v", call["payload"])
	}
}

func TestDerivePasscode(t *testing.T) {
	c, h := newPair(t, false)
	h.pin = "12\"34\\56\n"
	ctx := context.Background()

	_, err := c.DeriveChildIdentityWithAuth(ctx, "syncthing/ABC", nil, true)
	var re *RemoteError
	if !errors.As(err, &re) || re.Code != CodeUnauthorized || re.TriesLeft != nil {
		t.Fatalf("no PIN: %v", err)
	}
	<-h.calls

	_, err = c.DeriveChildIdentityWithAuth(ctx, "syncthing/ABC", []byte("000000"), false)
	if !errors.As(err, &re) || re.Code != CodeUnauthorized || re.TriesLeft == nil || *re.TriesLeft != 2 {
		t.Fatalf("wrong PIN: %v", err)
	}
	<-h.calls

	pass := []byte(h.pin)
	key, err := c.DeriveChildIdentityWithAuth(ctx, "syncthing/ABC", pass, false)
	if err != nil || len(key) != 64 {
		t.Fatalf("right PIN: %v", err)
	}
	call := <-h.calls
	if p := call["payload"].(map[string]any); p["passcode"] != h.pin || p["confirmed"] != nil {
		t.Fatalf("payload = %v", p)
	}
	if string(pass) != h.pin {
		t.Fatal("caller's passcode was modified")
	}
}

func TestAppendJSONString(t *testing.T) {
	for _, s := range []string{"", "abc", "a\"b\\c", "\x00\x1f\x7f", "päss", "\xff\xfe", "\u2028"} {
		got := appendJSONString(nil, []byte(s))
		want, _ := json.Marshal(s)
		var back, wantBack string
		if err := json.Unmarshal(got, &back); err != nil {
			t.Fatalf("%q: %s: %v", s, got, err)
		}
		_ = json.Unmarshal(want, &wantBack)
		if back != wantBack {
			t.Errorf("%q: got %q, want %q", s, back, wantBack)
		}
	}
}

func TestDeriveUnsupported(t *testing.T) {
	c, _ := newPair(t, true)
	_, err := c.DeriveChildIdentityWithAuth(context.Background(), "syncthing/ABC", nil, true)
	if !errors.Is(err, ErrUnsupported) || !errors.Is(err, ratspeak.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
	re := &RemoteError{Code: "unknown_command"}
	if !errors.Is(re, ratspeak.ErrUnsupported) || errors.Is(&RemoteError{Code: "unauthorized"}, ratspeak.ErrUnsupported) {
		t.Fatal("RemoteError.Is")
	}
}

func TestMessages(t *testing.T) {
	c, _ := newPair(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := c.Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-ch:
		if m.From != strings.Repeat("ab", 16) || m.Text != "hello" || string(m.Payload) != `{"v":1}` || m.Hash != "ff01" {
			t.Fatalf("message = %+v", m)
		}
		if m.SignatureValid != nil {
			t.Fatal("signature validity reported")
		}
		if m.Received.Unix() != 1700000000 {
			t.Fatalf("received = %v", m.Received)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no message")
	}
	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("unexpected message")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("channel not closed")
	}
}

func TestCloseFailsPending(t *testing.T) {
	cs, hs := net.Pipe()
	go func() {
		h := &fakeHost{t: t, conn: hs}
		m, _ := h.read()
		_ = m
		h.send(map[string]any{"type": "welcome", "protocol": map[string]int{"major": 1, "minor": 1}, "host_version": "1", "epoch": "e", "igen": 1, "rgen": 1, "identity": map[string]any{"locked": false}})
		h.read() // the call; never answered
		hs.Close()
	}()
	c, err := NewConn(context.Background(), cs, Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = c.ActiveIdentity(context.Background())
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v", err)
	}
	<-c.Done()
}
