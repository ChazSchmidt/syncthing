// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package coreclient is a client for Ratspeak Core's host protocol
// (ratspeak-core docs/host-protocol.md). It connects as client kind "cli",
// which must run as the same OS user as ratspeakd.
package coreclient

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/syncthing/syncthing/lib/ratspeak"
)

// Client is the part of Core that Syncthing uses.
type Client interface {
	ActiveIdentity(ctx context.Context) (lxmfAddress, displayName string, err error)
	DeriveChildIdentity(ctx context.Context, label string) ([]byte, error)
	SendMessage(ctx context.Context, to, text string, payload []byte) error
	Messages(ctx context.Context) (<-chan InboundMessage, error)
	Close() error
}

// InboundMessage is an LXMF message delivered to the active identity.
type InboundMessage struct {
	From, Text, Hash string
	Payload          []byte // decoded pairing payload, if any
	SignatureValid   *bool  // nil when Core does not say
	Received         time.Time
}

// ErrUnsupported is returned when Core does not know a command
// (error code unknown_command), e.g. derive_child_identity on an older Core.
// errors.Is also matches it against ratspeak.ErrUnsupported, so a Conn can
// be used as a ratspeak.ChildDeriver.
var ErrUnsupported error = unsupportedError{}

type unsupportedError struct{}

func (unsupportedError) Error() string {
	return "coreclient: command not supported by this Ratspeak Core"
}

func (unsupportedError) Is(target error) bool { return target == ratspeak.ErrUnsupported }

// ErrClosed is returned once the connection to Core is closed.
var ErrClosed = errors.New("coreclient: connection closed")

// Protocol and API versions this client speaks.
var (
	ProtocolVersion = Version{Major: 1, Minor: 1}
	APIRange        = Range{Min: Version{Major: 1, Minor: 0}, Max: Version{Major: 1, Minor: 1}}
)

// Wire names used by this client.
const (
	cmdActiveIdentity  = "api_identity"
	cmdSendMessage     = "send_lxmf_message"
	cmdDeriveChild     = "derive_child_identity"
	cmdSearchMessages  = "api_search_messages"
	eventLxmfMessage   = "lxmf_message"
	codeUnknownCommand = "unknown_command"
)

// Error codes Core uses for identity authorization.
const (
	// CodeUnauthorized: the identity's PIN is missing or wrong. A wrong PIN
	// may carry TriesLeft.
	CodeUnauthorized = "unauthorized"
	// CodeIdentityErased: too many wrong PINs; Core erased the identity.
	CodeIdentityErased = "identity_erased"
)

type Version struct {
	Major uint16 `json:"major"`
	Minor uint16 `json:"minor"`
}

type Range struct {
	Min Version `json:"min"`
	Max Version `json:"max"`
}

// RemoteError is an error reply from Core.
type RemoteError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Update    string `json:"update,omitempty"`
	TriesLeft *int   `json:"tries_left,omitempty"`
}

func (e *RemoteError) Error() string {
	return fmt.Sprintf("ratspeak core: %s: %s", e.Code, e.Message)
}

// Is makes errors.Is(err, ErrUnsupported) (and ratspeak.ErrUnsupported)
// true for unknown_command.
func (e *RemoteError) Is(target error) bool {
	return (target == ErrUnsupported || target == ratspeak.ErrUnsupported) && e.Code == codeUnknownCommand
}

// Welcome is the host's answer to hello.
type Welcome struct {
	Protocol    Version  `json:"protocol"`
	API         *Version `json:"api,omitempty"`
	HostVersion string   `json:"host_version"`
	Epoch       string   `json:"epoch"`
	Igen        uint64   `json:"igen"`
	Rgen        uint64   `json:"rgen"`
	Identity    struct {
		Locked bool   `json:"locked"`
		Active string `json:"active,omitempty"`
	} `json:"identity"`
}

// Options configure Dial.
type Options struct {
	// SocketPath overrides endpoint discovery.
	SocketPath string
	// DataRoot is the Ratspeak profile; DefaultDataRoot() when empty.
	DataRoot string
	// AppVersion is sent in hello.
	AppVersion string
	// Token is the per-run app token, as 64 hex characters, for hosts that
	// require one (iOS). Leave empty elsewhere.
	Token string
}

// Dial connects to the host socket and performs the handshake.
func Dial(ctx context.Context, opts Options) (*Conn, error) {
	path := opts.SocketPath
	if path == "" {
		root := opts.DataRoot
		if root == "" {
			var err error
			if root, err = DefaultDataRoot(); err != nil {
				return nil, err
			}
		}
		path = SocketPath(root)
	}
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("coreclient: connect %s: %w", path, err)
	}
	c, err := NewConn(ctx, nc, opts)
	if err != nil {
		nc.Close()
		return nil, err
	}
	return c, nil
}

// Conn is a Client over one host connection. It does not reconnect; when
// Done is closed, dial again.
type Conn struct {
	nc      net.Conn
	welcome Welcome

	wmu sync.Mutex // serializes frame writes

	mu         sync.Mutex
	nextID     uint64
	igen       uint64
	pending    map[uint64]chan reply
	subs       map[int]chan InboundMessage
	nextSub    int
	subscribed bool
	err        error

	done      chan struct{}
	closeOnce sync.Once
}

var _ Client = (*Conn)(nil)

type reply struct {
	result json.RawMessage
	binary []byte
	err    error
}

type hostMessage struct {
	Type    string          `json:"type"`
	ID      uint64          `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *RemoteError    `json:"error"`
	Igen    *uint64         `json:"igen"`
	Name    string          `json:"name"`
	Payload json.RawMessage `json:"payload"`
	Epoch   string          `json:"epoch"`
	Seq     uint64          `json:"seq"`
	Reason  string          `json:"reason"`
}

// NewConn performs the hello handshake on an established connection and
// starts reading. Exposed for tests and custom transports.
func NewConn(ctx context.Context, nc net.Conn, opts Options) (*Conn, error) {
	appVersion := opts.AppVersion
	if appVersion == "" {
		appVersion = "0.0.0"
	}
	hello := map[string]any{
		"type":         "hello",
		"protocol":     ProtocolVersion,
		"app_version":  appVersion,
		"client":       "cli",
		"api":          APIRange,
		"capabilities": []string{},
	}
	if opts.Token != "" {
		hello["token"] = opts.Token
	}
	if dl, ok := ctx.Deadline(); ok {
		nc.SetDeadline(dl)
		defer nc.SetDeadline(time.Time{})
	}
	stop := context.AfterFunc(ctx, func() { nc.SetDeadline(time.Unix(1, 0)) })
	defer stop()

	if err := writeJSON(nc, hello); err != nil {
		return nil, fmt.Errorf("coreclient: hello: %w", err)
	}
	kind, body, err := ReadFrame(nc)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("coreclient: handshake: %w", err)
	}
	if kind != KindMessage {
		return nil, fmt.Errorf("coreclient: handshake: %w", ErrMalformedFrame)
	}
	var head struct {
		Type  string       `json:"type"`
		Error *RemoteError `json:"error"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return nil, fmt.Errorf("coreclient: handshake: %w", err)
	}
	switch head.Type {
	case "welcome":
	case "rejected":
		if head.Error == nil {
			head.Error = &RemoteError{Code: "rejected"}
		}
		return nil, head.Error
	default:
		return nil, fmt.Errorf("coreclient: handshake: unexpected %q", head.Type)
	}
	c := &Conn{
		nc:      nc,
		pending: make(map[uint64]chan reply),
		subs:    make(map[int]chan InboundMessage),
		done:    make(chan struct{}),
	}
	if err := json.Unmarshal(body, &c.welcome); err != nil {
		return nil, fmt.Errorf("coreclient: welcome: %w", err)
	}
	if c.welcome.Protocol.Major != ProtocolVersion.Major {
		return nil, fmt.Errorf("coreclient: host speaks protocol %d.x", c.welcome.Protocol.Major)
	}
	c.igen = c.welcome.Igen
	go c.readLoop()
	return c, nil
}

// Welcome returns the host's welcome.
func (c *Conn) Welcome() Welcome { return c.welcome }

// Done is closed when the connection ends.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err returns why the connection ended, or nil while it is open.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *Conn) Close() error {
	c.shutdown(ErrClosed)
	return nil
}

func (c *Conn) shutdown(err error) {
	c.closeOnce.Do(func() {
		c.nc.Close()
		c.mu.Lock()
		c.err = err
		for id, ch := range c.pending {
			ch <- reply{err: err}
			delete(c.pending, id)
		}
		for id, ch := range c.subs {
			close(ch)
			delete(c.subs, id)
		}
		c.mu.Unlock()
		close(c.done)
	})
}

func (c *Conn) readLoop() {
	for {
		kind, body, err := ReadFrame(c.nc)
		if err != nil {
			c.shutdown(fmt.Errorf("%w: %v", ErrClosed, err))
			return
		}
		switch kind {
		case KindMessage:
			var m hostMessage
			if err := json.Unmarshal(body, &m); err != nil {
				c.shutdown(fmt.Errorf("%w: bad message: %v", ErrClosed, err))
				return
			}
			c.handle(&m)
			// handle keeps copies only; replies may carry key material.
			clear(body)
		case KindBinary:
			id := binary.BigEndian.Uint64(body)
			c.deliver(id, reply{binary: append([]byte(nil), body[8:]...)})
		case KindStream:
			// Not used by this client.
		}
	}
}

func (c *Conn) handle(m *hostMessage) {
	switch m.Type {
	case "reply":
		if m.Igen != nil {
			c.setIgen(*m.Igen, true)
		}
		if m.Error != nil {
			c.deliver(m.ID, reply{err: m.Error})
		} else {
			c.deliver(m.ID, reply{result: m.Result})
		}
	case "event":
		if m.Igen != nil {
			c.setIgen(*m.Igen, false)
		}
		if m.Name == eventLxmfMessage {
			if msg, ok := parseInbound(m.Payload); ok {
				c.publish(msg)
			}
		}
	case "resync":
		if m.Igen != nil {
			c.setIgen(*m.Igen, true)
		}
	}
}

func (c *Conn) setIgen(v uint64, force bool) {
	c.mu.Lock()
	if force || v > c.igen {
		c.igen = v
	}
	c.mu.Unlock()
}

func (c *Conn) deliver(id uint64, r reply) {
	c.mu.Lock()
	ch, ok := c.pending[id]
	delete(c.pending, id)
	c.mu.Unlock()
	if ok {
		ch <- r
	}
}

func (c *Conn) publish(msg InboundMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, ch := range c.subs {
		select {
		case ch <- msg:
		default:
			// Subscriber is not keeping up; drop rather than stall replies.
		}
	}
}

// Call sends one command and decodes its JSON reply into out (may be nil).
func (c *Conn) Call(ctx context.Context, name string, args any, out any) error {
	r, err := c.call(ctx, name, args)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	if r.binary != nil {
		if b, ok := out.(*[]byte); ok {
			*b = r.binary
			return nil
		}
		return fmt.Errorf("coreclient: %s: unexpected binary reply", name)
	}
	if err := json.Unmarshal(r.result, out); err != nil {
		return fmt.Errorf("coreclient: %s: decode reply: %w", name, err)
	}
	return nil
}

func (c *Conn) call(ctx context.Context, name string, args any) (reply, error) {
	if args == nil {
		args = struct{}{}
	}
	return c.roundTrip(ctx, func(id, igen uint64) error {
		return c.write(map[string]any{"type": "call", "id": id, "name": name, "payload": args, "igen": igen})
	})
}

// callSecret is call for arguments that hold a secret. args must be a JSON
// object. The frame is built here rather than by encoding/json, so the
// secret is copied only into this buffer, which is cleared once written.
func (c *Conn) callSecret(ctx context.Context, name string, args []byte) (reply, error) {
	return c.roundTrip(ctx, func(id, igen uint64) error {
		frame := make([]byte, 0, len(args)+len(name)+96)
		frame = append(frame, 0, 0, 0, 0, KindMessage)
		frame = append(frame, `{"type":"call","id":`...)
		frame = strconv.AppendUint(frame, id, 10)
		frame = append(frame, `,"name":`...)
		frame = appendJSONString(frame, []byte(name))
		frame = append(frame, `,"payload":`...)
		frame = append(frame, args...)
		frame = append(frame, `,"igen":`...)
		frame = strconv.AppendUint(frame, igen, 10)
		frame = append(frame, '}')
		defer clear(frame)
		n := len(frame) - 4
		if n > MaxFrameLen {
			return fmt.Errorf("coreclient: frame of %d bytes exceeds the limit", n)
		}
		binary.BigEndian.PutUint32(frame, uint32(n))
		c.wmu.Lock()
		defer c.wmu.Unlock()
		_, err := c.nc.Write(frame)
		return err
	})
}

// roundTrip registers a call ID, sends the call with send and waits for the
// reply.
func (c *Conn) roundTrip(ctx context.Context, send func(id, igen uint64) error) (reply, error) {
	ch := make(chan reply, 1)
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return reply{}, err
	}
	c.nextID++
	id := c.nextID
	igen := c.igen
	c.pending[id] = ch
	c.mu.Unlock()

	if err := send(id, igen); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		c.shutdown(fmt.Errorf("%w: %v", ErrClosed, err))
		return reply{}, err
	}
	select {
	case r := <-ch:
		return r, r.err
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return reply{}, ctx.Err()
	}
}

func (c *Conn) write(v any) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return writeJSON(c.nc, v)
}

func writeJSON(nc net.Conn, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return WriteFrame(nc, KindMessage, b)
}

// activeIdentity is the api_identity reply (outputs/ActiveIdentity).
type activeIdentity struct {
	Exists          bool    `json:"exists"`
	Hash            *string `json:"hash"`
	LxmfDestination *string `json:"lxmf_destination"`
	DisplayName     string  `json:"display_name"`
	Status          string  `json:"status"`
	Nickname        string  `json:"nickname"`
	IsHardware      bool    `json:"is_hardware"`
}

// Identity is the active identity as api_identity reports it.
type Identity struct {
	LXMFAddress string // 32 hex characters
	DisplayName string
	// Hardware is true when the private key stays on a security key. No
	// child identity can be derived from it.
	Hardware bool
}

// Identity returns the active identity.
func (c *Conn) Identity(ctx context.Context) (Identity, error) {
	var id activeIdentity
	if err := c.Call(ctx, cmdActiveIdentity, struct{}{}, &id); err != nil {
		return Identity{}, err
	}
	if !id.Exists || id.LxmfDestination == nil || *id.LxmfDestination == "" {
		return Identity{}, errors.New("coreclient: Ratspeak Core has no active identity")
	}
	return Identity{LXMFAddress: *id.LxmfDestination, DisplayName: id.DisplayName, Hardware: id.IsHardware}, nil
}

// ActiveIdentity returns the active identity's LXMF delivery address
// (32 hex characters) and display name.
func (c *Conn) ActiveIdentity(ctx context.Context) (string, string, error) {
	id, err := c.Identity(ctx)
	if err != nil {
		return "", "", err
	}
	return id.LXMFAddress, id.DisplayName, nil
}

// sendLxmfArgs is inputs/SendLxmfArgs; it goes under the "args" key.
type sendLxmfArgs struct {
	DestHash    string `json:"dest_hash"`
	Content     string `json:"content"`
	ClientMsgID string `json:"client_msg_id,omitempty"`
}

type sendOutcome struct {
	MsgID       *string `json:"msg_id"`
	ClientMsgID *string `json:"client_msg_id"`
	OK          *bool   `json:"ok"`
}

// SendMessage sends an LXMF message from the active identity to the LXMF
// address `to`. A non-nil payload is appended to text as described in
// EncodeContent.
func (c *Conn) SendMessage(ctx context.Context, to, text string, payload []byte) error {
	args := map[string]any{"args": sendLxmfArgs{
		DestHash: to,
		Content:  EncodeContent(text, payload),
	}}
	var out sendOutcome
	if err := c.Call(ctx, cmdSendMessage, args, &out); err != nil {
		return err
	}
	if out.OK != nil && !*out.OK {
		return errors.New("coreclient: send_lxmf_message was not accepted")
	}
	return nil
}

// childIdentity is the derive_child_identity reply.
type childIdentity struct {
	Label            string    `json:"label"`
	PrivateKeyBase64 rawSecret `json:"private_key_base64"`
	IdentityHash     string    `json:"identity_hash"`
}

// rawSecret holds a JSON string without escapes (such as base64) as bytes,
// so that it can be cleared after use.
type rawSecret []byte

func (s *rawSecret) UnmarshalJSON(b []byte) error {
	if len(b) < 2 || b[0] != '"' || b[len(b)-1] != '"' || bytes.IndexByte(b, '\\') >= 0 {
		return errors.New("expected a plain JSON string")
	}
	*s = append((*s)[:0], b[1:len(b)-1]...)
	return nil
}

// DeriveChildIdentity asks Core for the child identity under label without
// a PIN or confirmation. Current Core versions refuse that; use
// DeriveChildIdentityWithAuth. It returns ErrUnsupported when Core predates
// derive_child_identity.
func (c *Conn) DeriveChildIdentity(ctx context.Context, label string) ([]byte, error) {
	return c.DeriveChildIdentityWithAuth(ctx, label, nil, false)
}

// DeriveChildIdentityWithAuth asks Core for the child identity under label
// and returns its 64-byte Reticulum private key (X25519 || Ed25519 seed).
//
// Like Core's key exports it needs the identity's passcode (PIN) when the
// identity has one, otherwise confirmed set to true. A missing or wrong PIN
// gives a *RemoteError with Code CodeUnauthorized (TriesLeft is set once few
// tries are left); after too many wrong PINs in a row Core erases the
// identity (CodeIdentityErased). Never retry a PIN without asking the user.
//
// The passcode is not kept or logged. This function clears its own copies;
// the caller clears passcode. It returns ErrUnsupported when Core predates
// derive_child_identity.
func (c *Conn) DeriveChildIdentityWithAuth(ctx context.Context, label string, passcode []byte, confirmed bool) ([]byte, error) {
	args := make([]byte, 0, len(label)+2*len(passcode)+48)
	args = append(args, `{"label":`...)
	args = appendJSONString(args, []byte(label))
	if len(passcode) > 0 {
		args = append(args, `,"passcode":`...)
		args = appendJSONString(args, passcode)
	}
	if confirmed {
		args = append(args, `,"confirmed":true`...)
	}
	args = append(args, '}')
	r, err := c.callSecret(ctx, cmdDeriveChild, args)
	clear(args)
	if err != nil {
		if errors.Is(err, ErrUnsupported) {
			return nil, ErrUnsupported
		}
		return nil, err
	}
	defer clear(r.result)
	var out childIdentity
	defer func() { clear(out.PrivateKeyBase64) }()
	if r.binary != nil {
		clear(r.binary)
		return nil, errors.New("coreclient: derive_child_identity: unexpected binary reply")
	}
	if err := json.Unmarshal(r.result, &out); err != nil {
		return nil, fmt.Errorf("coreclient: derive_child_identity: decode reply: %w", err)
	}
	enc := bytes.TrimRight(out.PrivateKeyBase64, "=")
	key := make([]byte, base64.RawStdEncoding.DecodedLen(len(enc)))
	n, err := base64.RawStdEncoding.Decode(key, enc)
	if err != nil || n != 64 {
		clear(key)
		if err != nil {
			return nil, fmt.Errorf("coreclient: derive_child_identity: bad key: %w", err)
		}
		return nil, fmt.Errorf("coreclient: derive_child_identity: key is %d bytes, want 64", n)
	}
	return key[:n], nil
}

// appendJSONString appends s to dst as a JSON string. Invalid UTF-8 becomes
// U+FFFD, as encoding/json does.
func appendJSONString(dst, s []byte) []byte {
	const hexDigits = "0123456789abcdef"
	dst = append(dst, '"')
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			switch {
			case b == '"' || b == '\\':
				dst = append(dst, '\\', b)
			case b < 0x20:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0xf])
			default:
				dst = append(dst, b)
			}
			i++
			continue
		}
		r, size := utf8.DecodeRune(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, `\ufffd`...)
		} else {
			dst = append(dst, s[i:i+size]...)
		}
		i += size
	}
	return append(dst, '"')
}

// RecentPayloadMessages returns recent inbound messages to the active
// identity whose text ends in a payload line (see EncodeContent), newest
// first. It uses Core's message search, which returns at most 50 matches.
// It returns ErrUnsupported when Core has no message search.
func (c *Conn) RecentPayloadMessages(ctx context.Context) ([]InboundMessage, error) {
	var raw []json.RawMessage
	if err := c.Call(ctx, cmdSearchMessages, map[string]string{"q": PayloadPrefix}, &raw); err != nil {
		if errors.Is(err, ErrUnsupported) {
			return nil, ErrUnsupported
		}
		return nil, err
	}
	out := make([]InboundMessage, 0, len(raw))
	for _, r := range raw {
		if m, ok := parseInbound(r); ok && m.Payload != nil {
			out = append(out, m)
		}
	}
	return out, nil
}

// inboundEvent is outputs/InboundMessage, the lxmf_message event payload.
// Core drops messages whose signature fails to verify, but it also delivers
// messages from senders whose key it does not know, without saying which;
// the event has no signature field, so SignatureValid stays nil.
type inboundEvent struct {
	ID        string  `json:"id"`
	Source    string  `json:"source"`
	Content   string  `json:"content"`
	Title     string  `json:"title"`
	Timestamp float64 `json:"timestamp"`
	Direction string  `json:"direction"`
}

func parseInbound(raw json.RawMessage) (InboundMessage, bool) {
	var ev inboundEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return InboundMessage{}, false
	}
	if ev.Direction != "inbound" || ev.Source == "" {
		return InboundMessage{}, false
	}
	text, payload := DecodeContent(ev.Content)
	msg := InboundMessage{
		From:           ev.Source,
		Text:           text,
		Hash:           ev.ID,
		Payload:        payload,
		SignatureValid: nil,
		Received:       time.Now(),
	}
	if ev.Timestamp > 0 && !math.IsInf(ev.Timestamp, 0) && !math.IsNaN(ev.Timestamp) {
		sec, frac := math.Modf(ev.Timestamp)
		msg.Received = time.Unix(int64(sec), int64(frac*1e9))
	}
	return msg, true
}

// Messages subscribes to inbound LXMF messages. The channel is closed when
// ctx ends or the connection closes. The host does not replay events from
// before the first subscribe.
func (c *Conn) Messages(ctx context.Context) (<-chan InboundMessage, error) {
	ch := make(chan InboundMessage, 64)
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return nil, err
	}
	first := !c.subscribed
	c.subscribed = true
	id := c.nextSub
	c.nextSub++
	c.subs[id] = ch
	c.mu.Unlock()

	if first {
		if err := c.write(map[string]any{"type": "subscribe"}); err != nil {
			c.shutdown(fmt.Errorf("%w: %v", ErrClosed, err))
			return nil, err
		}
	}
	go func() {
		select {
		case <-ctx.Done():
			c.mu.Lock()
			if _, ok := c.subs[id]; ok {
				delete(c.subs, id)
				close(ch)
			}
			c.mu.Unlock()
		case <-c.done:
		}
	}()
	return ch, nil
}
