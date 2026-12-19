// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// Identity sources reported in RatspeakStatus.IdentitySource.
const (
	RatspeakIdentityDerived  = "derived"  // child identity derived by Core
	RatspeakIdentityFallback = "fallback" // random identity stored in the config dir
)

// Signature check values reported in RatspeakStatus.SignatureCheck.
const (
	RatspeakSignatureReported    = "reported"     // Core reports signature validity
	RatspeakSignatureNotReported = "not_reported" // Core does not; requests are unverified
)

// Request directions reported in RatspeakRequest.Direction.
const (
	RatspeakIncoming = "incoming" // a peer asked to pair with us; needs a code
	RatspeakOutgoing = "outgoing" // we asked a peer; waiting for its ack
)

// Errors a RatspeakBackend can wrap (with %w) to select the HTTP status
// code. Any other error is reported as 500.
var (
	ErrRatspeakBadRequest  = errors.New("bad request")            // 400, e.g. wrong or expired code
	ErrRatspeakNotFound    = errors.New("not found")              // 404, unknown request ID
	ErrRatspeakUnavailable = errors.New("ratspeak not available") // 503, e.g. Core unreachable
)

// RatspeakStatus is returned by GET /rest/ratspeak/status.
type RatspeakStatus struct {
	Enabled                 bool   `json:"enabled"`
	CoreReachable           bool   `json:"coreReachable"`
	SharedInstanceReachable bool   `json:"sharedInstanceReachable"`
	PrimaryAddress          string `json:"primaryAddress"`
	DisplayName             string `json:"displayName,omitempty"`
	SyncAddress             string `json:"syncAddress"`
	IdentitySource          string `json:"identitySource"` // RatspeakIdentityDerived, RatspeakIdentityFallback or ""
	SignatureCheck          string `json:"signatureCheck,omitempty"`
	// PINRequired is set when mode is on but the sync identity could not
	// be derived because Core needs the identity's PIN. Send it once with
	// POST /rest/ratspeak/mode.
	PINRequired bool   `json:"pinRequired,omitempty"`
	TriesLeft   *int   `json:"triesLeft,omitempty"`
	Error       string `json:"error,omitempty"`
}

// RatspeakPINError is returned by SetMode when Core needs the identity's
// PIN to derive the sync identity, or refused the PIN given. The API sends
// it as a 400 with a JSON body.
type RatspeakPINError struct {
	Message string `json:"error"`
	// Wrong is true when a PIN was given and Core refused it.
	Wrong bool `json:"wrongPIN,omitempty"`
	// TriesLeft is set when Core reports how many wrong PINs remain
	// before it erases the identity.
	TriesLeft   *int `json:"triesLeft,omitempty"`
	PINRequired bool `json:"pinRequired"` // always true; lets clients tell this error apart
}

func (e *RatspeakPINError) Error() string { return e.Message }

// Is makes errors.Is(err, ErrRatspeakBadRequest) true.
func (e *RatspeakPINError) Is(target error) bool { return target == ErrRatspeakBadRequest }

// RatspeakRequest is a pending pairing request, in either direction.
// Times are RFC 3339 strings; empty when unknown.
type RatspeakRequest struct {
	ID           string `json:"id"`
	Direction    string `json:"direction"` // RatspeakIncoming or RatspeakOutgoing
	PeerAddress  string `json:"peerAddress"`
	PeerName     string `json:"peerName"`
	DeviceID     string `json:"deviceID,omitempty"`
	Created      string `json:"created,omitempty"`
	Expires      string `json:"expires,omitempty"`
	AttemptsLeft int    `json:"attemptsLeft,omitempty"`
	// SignatureValid is nil when Core does not report whether the
	// message signature was valid.
	SignatureValid *bool `json:"signatureValid"`
}

// RatspeakPairedDevice is a device paired through Ratspeak.
type RatspeakPairedDevice struct {
	DeviceID    string `json:"deviceID"`
	Name        string `json:"name"`
	PeerAddress string `json:"peerAddress"`
	SyncAddress string `json:"syncAddress,omitempty"`
	Paired      string `json:"paired,omitempty"` // RFC 3339
}

// RatspeakBackend is what the API needs from Ratspeak mode. The pairing
// methods mirror pairing.Service (lib/ratspeak/pairing); an adapter maps
// its types to the ones above.
type RatspeakBackend interface {
	Status() RatspeakStatus
	// SetMode turns Ratspeak mode on or off. passcode is the identity's
	// PIN, or empty. It is used for one derivation and never stored; the
	// caller clears it after the call.
	SetMode(ctx context.Context, enabled bool, passcode []byte) error
	RequestPair(ctx context.Context, peerAddress, peerName string) (RatspeakRequest, error)
	Pending() []RatspeakRequest
	Approve(ctx context.Context, reqID, code string) error
	Deny(reqID string) error
	Paired() []RatspeakPairedDevice
}

// ratspeakHolder is embedded in service so the backend can be set after
// the API has started.
type ratspeakHolder struct {
	ratspeakMut     sync.RWMutex
	ratspeakBackend RatspeakBackend
}

// SetRatspeakBackend sets or clears (nil) the backend for /rest/ratspeak/.
func (h *ratspeakHolder) SetRatspeakBackend(b RatspeakBackend) {
	h.ratspeakMut.Lock()
	h.ratspeakBackend = b
	h.ratspeakMut.Unlock()
}

// ratspeak returns the backend, or writes a 503 and returns nil.
func (h *ratspeakHolder) ratspeak(w http.ResponseWriter) RatspeakBackend {
	h.ratspeakMut.RLock()
	b := h.ratspeakBackend
	h.ratspeakMut.RUnlock()
	if b == nil {
		http.Error(w, "Ratspeak mode is not available in this instance", http.StatusServiceUnavailable)
	}
	return b
}

const (
	maxRatspeakRequestSize = 16 << 10
	maxRatspeakNameRunes   = 64
	maxRatspeakIDLen       = 128
	maxRatspeakPasscodeLen = 1024
)

var (
	ratspeakAddressRe = regexp.MustCompile(`^[0-9a-f]{32}$`)
	// Crockford base32 alphabet: digits and letters without I, L, O, U.
	ratspeakCodeRe = regexp.MustCompile(`^[0-9A-HJKMNP-TV-Z]{6}$`)
)

func (s *service) getRatspeakStatus(w http.ResponseWriter, _ *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	sendJSON(w, b.Status())
}

func (s *service) postRatspeakMode(w http.ResponseWriter, r *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	var req struct {
		Enabled  *bool          `json:"enabled"`
		Passcode ratspeakSecret `json:"passcode"`
	}
	defer func() { clear(req.Passcode) }()
	if !decodeRatspeakRequest(w, r, &req) {
		return
	}
	if req.Enabled == nil {
		http.Error(w, "missing field: enabled", http.StatusBadRequest)
		return
	}
	if len(req.Passcode) > maxRatspeakPasscodeLen {
		http.Error(w, "passcode too long", http.StatusBadRequest)
		return
	}
	var passcode []byte
	if *req.Enabled {
		passcode = req.Passcode
	}
	if err := b.SetMode(r.Context(), *req.Enabled, passcode); err != nil {
		var pinErr *RatspeakPINError
		if errors.As(err, &pinErr) {
			pe := *pinErr
			pe.PINRequired = true
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(pe)
			return
		}
		ratspeakError(w, err)
		return
	}
	sendJSON(w, b.Status())
}

// ratspeakSecret is a JSON string kept as bytes so that it can be cleared
// after use. Strings with escapes pass through a Go string, which cannot be
// cleared; a PIN rarely has any.
type ratspeakSecret []byte

func (p *ratspeakSecret) UnmarshalJSON(b []byte) error {
	if bytes.Equal(b, []byte("null")) {
		*p = nil
		return nil
	}
	if len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' && bytes.IndexByte(b, '\\') < 0 {
		*p = append((*p)[:0], b[1:len(b)-1]...)
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	*p = []byte(s)
	return nil
}

func (s *service) postRatspeakPair(w http.ResponseWriter, r *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	var req struct {
		Address string `json:"address"`
		Name    string `json:"name"`
	}
	if !decodeRatspeakRequest(w, r, &req) {
		return
	}
	addr, ok := normalizeRatspeakAddress(req.Address)
	if !ok {
		http.Error(w, "invalid Ratspeak address: expected 32 hex characters", http.StatusBadRequest)
		return
	}
	name, ok := normalizeRatspeakName(req.Name)
	if !ok {
		http.Error(w, "invalid name: expected 1 to 64 printable characters", http.StatusBadRequest)
		return
	}
	pr, err := b.RequestPair(r.Context(), addr, name)
	if err != nil {
		ratspeakError(w, err)
		return
	}
	sendJSON(w, pr)
}

func (s *service) getRatspeakPending(w http.ResponseWriter, _ *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	reqs := b.Pending()
	if reqs == nil {
		reqs = []RatspeakRequest{}
	}
	sendJSON(w, reqs)
}

func (s *service) postRatspeakApprove(w http.ResponseWriter, r *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	var req struct {
		ID   string `json:"id"`
		Code string `json:"code"`
	}
	if !decodeRatspeakRequest(w, r, &req) {
		return
	}
	id, ok := normalizeRatspeakID(req.ID)
	if !ok {
		http.Error(w, "invalid request id", http.StatusBadRequest)
		return
	}
	code, ok := normalizeRatspeakCode(req.Code)
	if !ok {
		http.Error(w, "invalid code: expected 6 characters", http.StatusBadRequest)
		return
	}
	if err := b.Approve(r.Context(), id, code); err != nil {
		ratspeakError(w, err)
		return
	}
	sendJSON(w, map[string]bool{"ok": true})
}

func (s *service) postRatspeakDeny(w http.ResponseWriter, r *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if !decodeRatspeakRequest(w, r, &req) {
		return
	}
	id, ok := normalizeRatspeakID(req.ID)
	if !ok {
		http.Error(w, "invalid request id", http.StatusBadRequest)
		return
	}
	if err := b.Deny(id); err != nil {
		ratspeakError(w, err)
		return
	}
	sendJSON(w, map[string]bool{"ok": true})
}

func (s *service) getRatspeakPaired(w http.ResponseWriter, _ *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	devs := b.Paired()
	if devs == nil {
		devs = []RatspeakPairedDevice{}
	}
	sendJSON(w, devs)
}

func decodeRatspeakRequest(w http.ResponseWriter, r *http.Request, to any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRatspeakRequestSize)).Decode(to); err != nil {
		http.Error(w, "invalid request body: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func ratspeakError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrRatspeakBadRequest):
		code = http.StatusBadRequest
	case errors.Is(err, ErrRatspeakNotFound):
		code = http.StatusNotFound
	case errors.Is(err, ErrRatspeakUnavailable):
		code = http.StatusServiceUnavailable
	}
	http.Error(w, err.Error(), code)
}

// normalizeRatspeakAddress accepts a destination hash in either case, with
// optional surrounding whitespace and angle brackets.
func normalizeRatspeakAddress(s string) (string, bool) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "<")
	s = strings.TrimSuffix(s, ">")
	s = strings.ToLower(strings.TrimSpace(s))
	return s, ratspeakAddressRe.MatchString(s)
}

func normalizeRatspeakName(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if s == "" || !utf8.ValidString(s) || utf8.RuneCountInString(s) > maxRatspeakNameRunes {
		return "", false
	}
	for _, r := range s {
		if !unicode.IsPrint(r) {
			return "", false
		}
	}
	return s, true
}

// normalizeRatspeakCode uppercases the code, drops spaces and dashes, and
// maps the Crockford look-alikes I and L to 1 and O to 0.
func normalizeRatspeakCode(s string) (string, bool) {
	s = strings.Map(func(r rune) rune {
		switch r {
		case ' ', '-', '\t':
			return -1
		case 'I', 'i', 'L', 'l':
			return '1'
		case 'O', 'o':
			return '0'
		}
		return unicode.ToUpper(r)
	}, s)
	return s, ratspeakCodeRe.MatchString(s)
}

func normalizeRatspeakID(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if s == "" || len(s) > maxRatspeakIDLen {
		return "", false
	}
	for _, r := range s {
		if r < 0x21 || r > 0x7e {
			return "", false
		}
	}
	return s, true
}
