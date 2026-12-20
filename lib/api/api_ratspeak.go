// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"sync"
)

// Errors a RatspeakBackend can wrap (with %w) to select the HTTP status
// code. Any other error is reported as 500.
var (
	ErrRatspeakBadRequest  = errors.New("bad request")            // 400, e.g. wrong code
	ErrRatspeakForbidden   = errors.New("forbidden")              // 403, only the owner can do this
	ErrRatspeakUnavailable = errors.New("ratspeak not available") // 503, e.g. Core unreachable
)

// RatspeakStatus is returned by GET /rest/ratspeak/status.
type RatspeakStatus struct {
	Enabled                 bool   `json:"enabled"`
	SharedInstanceReachable bool   `json:"sharedInstanceReachable"`
	SharedInstance          string `json:"sharedInstance,omitempty"`
	// SyncAddress is this device's Ratspeak address for sync.
	SyncAddress string `json:"syncAddress"`
	// ID is this device's Ratspeak ID, "<device ID>@<sync address>". It is
	// what another device needs to add this one.
	ID      string          `json:"id"`
	Pairing RatspeakPairing `json:"pairing"`
	Owner   RatspeakOwner   `json:"owner"`
	Error   string          `json:"error,omitempty"`
}

// RatspeakPairing is the state of code pairing on this device. Times are
// RFC 3339 strings.
type RatspeakPairing struct {
	Open      bool   `json:"open"`
	Code      string `json:"code,omitempty"`
	Expires   string `json:"expires,omitempty"`
	TriesLeft int    `json:"triesLeft,omitempty"`
}

// RatspeakOwner is the state of the owner lock.
type RatspeakOwner struct {
	Enabled bool `json:"enabled"`
	// Address is the owner's Ratspeak address; empty while the lock waits
	// to be claimed.
	Address string `json:"address,omitempty"`
	// Verified is true once a signed message from the owner has arrived.
	Verified bool `json:"verified"`
	// MessageAddress is where this device receives Ratspeak messages. The
	// owner sends the claim code, approvals and commands to it.
	MessageAddress string `json:"messageAddress,omitempty"`
	// ClaimCode is shown while the lock waits for an owner.
	ClaimCode        string            `json:"claimCode,omitempty"`
	ClaimCodeExpires string            `json:"claimCodeExpires,omitempty"`
	Approved         int               `json:"approved"`
	Waiting          []RatspeakWaiting `json:"waiting"`
	Error            string            `json:"error,omitempty"`
}

// RatspeakWaiting is a device held until the owner approves it.
type RatspeakWaiting struct {
	DeviceID string `json:"deviceID"`
	Name     string `json:"name"`
	Code     string `json:"code"`
	Created  string `json:"created"`
	Expires  string `json:"expires"`
	// Sent is true once the request has reached the network.
	Sent bool `json:"sent"`
}

// RatspeakDevice is a device added through Ratspeak.
type RatspeakDevice struct {
	DeviceID    string `json:"deviceID"`
	Name        string `json:"name"`
	SyncAddress string `json:"syncAddress"`
	// Paired is true when both devices added each other with a code. When
	// false, the other device still has to accept this one.
	Paired bool `json:"paired"`
}

// RatspeakBackend is what the API needs from the Ratspeak service.
type RatspeakBackend interface {
	Status() RatspeakStatus
	// SetMode turns Ratspeak mode on or off.
	SetMode(ctx context.Context, enabled bool) error
	// AddDevice adds the device with the given Ratspeak ID. With a code it
	// pairs: the other device, which shows the code, adds this one too.
	AddDevice(ctx context.Context, ratspeakID, name, code string) (RatspeakDevice, error)
	// SetPairing opens pairing with a new code, or closes it.
	SetPairing(open bool) (RatspeakPairing, error)
	// SetOwnerLock turns the owner lock on, optionally naming the owner,
	// or off. Turning it off works only while it has no owner.
	SetOwnerLock(enabled bool, owner string) error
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
		http.Error(w, "Ratspeak is not available in this instance", http.StatusServiceUnavailable)
	}
	return b
}

const (
	maxRatspeakRequestSize = 16 << 10
	maxRatspeakIDLen       = 128
	maxRatspeakNameLen     = 256
)

var (
	ratspeakAddressRe = regexp.MustCompile(`^[0-9a-f]{32}$`)
	ratspeakIDRe      = regexp.MustCompile(`^[A-Z2-7-]{1,80}@[0-9a-f]{32}$`)
	// Six characters from the code alphabet: no I, L, O or 0.
	ratspeakCodeRe = regexp.MustCompile(`^[1-9A-HJKMNP-Z]{6}$`)
)

func (s *service) getRatspeakStatus(w http.ResponseWriter, _ *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	st := b.Status()
	if st.Owner.Waiting == nil {
		st.Owner.Waiting = []RatspeakWaiting{}
	}
	sendJSON(w, st)
}

func (s *service) postRatspeakMode(w http.ResponseWriter, r *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if !decodeRatspeakRequest(w, r, &req) {
		return
	}
	if req.Enabled == nil {
		http.Error(w, "missing field: enabled", http.StatusBadRequest)
		return
	}
	if err := b.SetMode(r.Context(), *req.Enabled); err != nil {
		ratspeakError(w, err)
		return
	}
	s.getRatspeakStatus(w, r)
}

func (s *service) postRatspeakDevice(w http.ResponseWriter, r *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	var req struct {
		ID   string `json:"id"`
		Name string `json:"name"`
		Code string `json:"code"`
	}
	if !decodeRatspeakRequest(w, r, &req) {
		return
	}
	id, ok := normalizeRatspeakID(req.ID)
	if !ok {
		http.Error(w, "invalid Ratspeak ID: expected <device ID>@<32 hex characters>", http.StatusBadRequest)
		return
	}
	if len(req.Name) > maxRatspeakNameLen {
		http.Error(w, "name too long", http.StatusBadRequest)
		return
	}
	code := ""
	if strings.TrimSpace(req.Code) != "" {
		if code, ok = normalizeRatspeakCode(req.Code); !ok {
			http.Error(w, "invalid code: expected 6 characters", http.StatusBadRequest)
			return
		}
	}
	dev, err := b.AddDevice(r.Context(), id, strings.TrimSpace(req.Name), code)
	if err != nil {
		ratspeakError(w, err)
		return
	}
	sendJSON(w, dev)
}

func (s *service) postRatspeakPairing(w http.ResponseWriter, r *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	var req struct {
		Open *bool `json:"open"`
	}
	if !decodeRatspeakRequest(w, r, &req) {
		return
	}
	if req.Open == nil {
		http.Error(w, "missing field: open", http.StatusBadRequest)
		return
	}
	st, err := b.SetPairing(*req.Open)
	if err != nil {
		ratspeakError(w, err)
		return
	}
	sendJSON(w, st)
}

func (s *service) postRatspeakOwner(w http.ResponseWriter, r *http.Request) {
	b := s.ratspeak(w)
	if b == nil {
		return
	}
	var req struct {
		Enabled *bool  `json:"enabled"`
		Owner   string `json:"owner"`
	}
	if !decodeRatspeakRequest(w, r, &req) {
		return
	}
	if req.Enabled == nil {
		http.Error(w, "missing field: enabled", http.StatusBadRequest)
		return
	}
	owner := ""
	if strings.TrimSpace(req.Owner) != "" {
		var ok bool
		if owner, ok = normalizeRatspeakAddress(req.Owner); !ok {
			http.Error(w, "invalid owner address: expected 32 hex characters", http.StatusBadRequest)
			return
		}
	}
	if err := b.SetOwnerLock(*req.Enabled, owner); err != nil {
		ratspeakError(w, err)
		return
	}
	s.getRatspeakStatus(w, r)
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
	case errors.Is(err, ErrRatspeakForbidden):
		code = http.StatusForbidden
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

// normalizeRatspeakID accepts "<device ID>@<sync address>" with either part
// in any case and surrounding whitespace.
func normalizeRatspeakID(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if len(s) > maxRatspeakIDLen {
		return "", false
	}
	dev, addr, ok := strings.Cut(s, "@")
	if !ok {
		return "", false
	}
	s = strings.ToUpper(strings.TrimSpace(dev)) + "@" + strings.ToLower(strings.TrimSpace(addr))
	return s, ratspeakIDRe.MatchString(s)
}

// normalizeRatspeakCode uppercases the code and drops spaces and dashes.
func normalizeRatspeakCode(s string) (string, bool) {
	s = strings.ToUpper(strings.Map(func(r rune) rune {
		switch r {
		case ' ', '-', '\t':
			return -1
		}
		return r
	}, s))
	return s, ratspeakCodeRe.MatchString(s)
}
