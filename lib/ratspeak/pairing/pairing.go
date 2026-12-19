// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package pairing pairs Syncthing devices over Ratspeak. A request goes from
// this device's primary Ratspeak address to the peer's primary address with a
// six-character code; the peer's owner enters the code to approve, and both
// sides then add each other with a rat:// address. See
// docs/ratspeak/SPEC.md, section 6.
package pairing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/syncthing/syncthing/lib/ratspeak/coreclient"
)

const (
	// RequestTTL is how long a request stays valid.
	RequestTTL = 24 * time.Hour
	// MaxWrongCodes wrong codes cancel a request.
	MaxWrongCodes = 3
	// StateFile is the file name under Config.ConfigDir.
	StateFile = "ratspeak-pairing.json"

	maxIncoming  = 32
	maxNameRunes = 64

	typeRequest = "pair_req"
	typeAck     = "pair_ack"
)

var (
	ErrNotFound        = errors.New("pairing: no such request")
	ErrExpired         = errors.New("pairing: request expired")
	ErrWrongCode       = errors.New("pairing: wrong code")
	ErrTooManyAttempts = errors.New("pairing: too many wrong codes; request cancelled")
	ErrBadAddress      = errors.New("pairing: address must be 32 hex characters")
	ErrSelf            = errors.New("pairing: cannot pair with this device's own address")
	ErrBusy            = errors.New("pairing: request is being processed")
)

// Service is the pairing state machine.
type Service interface {
	Status() Status
	RequestPair(ctx context.Context, peerAddress, peerName string) (Request, error)
	Pending() []Request
	Approve(ctx context.Context, reqID, code string) error
	Deny(reqID string) error
	Paired() []PairedDevice
}

// Direction of a request, seen from this device.
type Direction string

const (
	Outgoing Direction = "outgoing" // this device asked; waiting for the ack
	Incoming Direction = "incoming" // a peer asked; waiting for the code
)

// SignatureCheck says whether Core reports signature validity for
// pairing messages.
type SignatureCheck string

const (
	SignatureUnknown     SignatureCheck = "unknown"      // no pairing message seen yet
	SignatureReported    SignatureCheck = "reported"     // Core said valid
	SignatureNotReported SignatureCheck = "not_reported" // Core did not say
)

// Status is a snapshot for the Ratspeak page.
type Status struct {
	CoreReachable  bool           `json:"coreReachable"`
	PrimaryAddress string         `json:"primaryAddress"`
	PrimaryName    string         `json:"primaryName"`
	DeviceID       string         `json:"deviceID"`
	DeviceName     string         `json:"deviceName"`
	SyncAddress    string         `json:"syncAddress"`
	Pending        int            `json:"pending"`
	Paired         int            `json:"paired"`
	SignatureCheck SignatureCheck `json:"signatureCheck"`
	LastError      string         `json:"lastError,omitempty"`
}

// Request is a pairing request in progress. Codes and sync addresses are
// not exposed.
type Request struct {
	ID           string    `json:"id"`
	Direction    Direction `json:"direction"`
	PeerAddress  string    `json:"peerAddress"`
	PeerName     string    `json:"peerName"`
	PeerDeviceID string    `json:"peerDeviceID,omitempty"`
	Created      time.Time `json:"created"`
	Expires      time.Time `json:"expires"`
	WrongCodes   int       `json:"wrongCodes"`
	// AckFailed: the device was added but the ack could not be sent.
	// Approving again with the same code resends it.
	AckFailed bool `json:"ackFailed,omitempty"`
	// SignatureUnverified: Core did not report a valid signature for the
	// request (incoming) or the ack (never set on outgoing before the ack).
	SignatureUnverified bool `json:"signatureUnverified,omitempty"`
}

// PairedDevice is a device added through pairing.
type PairedDevice struct {
	DeviceID            string    `json:"deviceID"`
	Name                string    `json:"name"`
	PeerAddress         string    `json:"peerAddress"`
	Paired              time.Time `json:"paired"`
	SignatureUnverified bool      `json:"signatureUnverified,omitempty"`
}

// Config configures a pairing service.
type Config struct {
	Client      coreclient.Client
	DeviceID    string // this device's Syncthing device ID
	SyncAddress string // this device's sync destination hash (32 hex)
	DeviceName  string // this device's name, shown to peers
	ConfigDir   string // where StateFile is kept
	// AddDevice adds a Syncthing device with the given address
	// ("rat://<32 hex>").
	AddDevice func(deviceID, name, address string) error
	// RequireSignature drops pairing messages unless Core reports a valid
	// signature. Core API 1.1 never reports one, so leave this off until it
	// does; requests are then flagged SignatureUnverified instead.
	RequireSignature bool

	Now  func() time.Time // defaults to time.Now
	Rand io.Reader        // defaults to crypto/rand
	Logf func(format string, args ...any)
}

// wire is the machine payload of pair_req and pair_ack.
type wire struct {
	V          int    `json:"v"`
	Type       string `json:"type"`
	ReqID      string `json:"req_id"`
	DeviceID   string `json:"device_id"`
	SyncAddr   string `json:"sync_addr"`
	DeviceName string `json:"device_name"`
	Code       string `json:"code,omitempty"`
}

type requestRecord struct {
	Request
	Code         string `json:"code"`
	PeerSyncAddr string `json:"peerSyncAddr,omitempty"`
	busy         bool
}

type pairedRecord struct {
	PairedDevice
	SyncAddr string `json:"syncAddr"`
}

type stateFile struct {
	Version  int              `json:"version"`
	Requests []*requestRecord `json:"requests"`
	Paired   []*pairedRecord  `json:"paired"`
	// Seen maps the IDs of incoming requests to when they may be
	// forgotten, so that a request that was approved, denied or cancelled
	// is not added again from Core's message history.
	Seen map[string]time.Time `json:"seen,omitempty"`
}

// Svc implements Service.
type Svc struct {
	cfg Config

	mu          sync.Mutex
	requests    map[string]*requestRecord
	paired      []*pairedRecord
	seen        map[string]time.Time
	primary     string
	primaryName string
	reachable   bool
	sigCheck    SignatureCheck
	lastErr     string
}

var _ Service = (*Svc)(nil)

// New loads saved state and returns a service. Call Start to read the
// active identity and receive messages.
func New(cfg Config) (*Svc, error) {
	if cfg.Client == nil || cfg.AddDevice == nil {
		return nil, errors.New("pairing: Client and AddDevice are required")
	}
	if cfg.DeviceID == "" || !isHex(strings.ToLower(cfg.SyncAddress), 32) {
		return nil, errors.New("pairing: DeviceID and a 32-hex SyncAddress are required")
	}
	if cfg.ConfigDir == "" {
		return nil, errors.New("pairing: ConfigDir is required")
	}
	cfg.SyncAddress = strings.ToLower(cfg.SyncAddress)
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Rand == nil {
		cfg.Rand = defaultRand
	}
	if cfg.Logf == nil {
		cfg.Logf = log.Printf
	}
	s := &Svc{cfg: cfg, requests: make(map[string]*requestRecord), seen: make(map[string]time.Time), sigCheck: SignatureUnknown}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

// Start reads the active identity and handles inbound messages until ctx
// ends or the message channel closes. It returns once subscribed.
func (s *Svc) Start(ctx context.Context) error {
	if err := s.Refresh(ctx); err != nil {
		return err
	}
	ch, err := s.cfg.Client.Messages(ctx)
	if err != nil {
		s.setErr(err)
		return err
	}
	go func() {
		for m := range ch {
			s.handle(ctx, m)
		}
		s.mu.Lock()
		s.reachable = false
		if ctx.Err() == nil {
			s.lastErr = "connection to Ratspeak Core closed"
		}
		s.mu.Unlock()
	}()
	return nil
}

// Refresh reads the active identity from Core.
func (s *Svc) Refresh(ctx context.Context) error {
	addr, name, err := s.cfg.Client.ActiveIdentity(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.reachable = false
		s.lastErr = err.Error()
		return err
	}
	s.primary = strings.ToLower(addr)
	s.primaryName = name
	s.reachable = true
	s.lastErr = ""
	return nil
}

func (s *Svc) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked()
	return Status{
		CoreReachable:  s.reachable,
		PrimaryAddress: s.primary,
		PrimaryName:    s.primaryName,
		DeviceID:       s.cfg.DeviceID,
		DeviceName:     s.cfg.DeviceName,
		SyncAddress:    s.cfg.SyncAddress,
		Pending:        len(s.requests),
		Paired:         len(s.paired),
		SignatureCheck: s.sigCheck,
		LastError:      s.lastErr,
	}
}

func (s *Svc) Pending() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked()
	out := make([]Request, 0, len(s.requests))
	for _, r := range s.requests {
		out = append(out, r.Request)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Created.Before(out[j].Created) })
	return out
}

func (s *Svc) Paired() []PairedDevice {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PairedDevice, len(s.paired))
	for i, p := range s.paired {
		out[i] = p.PairedDevice
	}
	return out
}

// RequestPair sends a pairing request to the peer's primary address.
func (s *Svc) RequestPair(ctx context.Context, peerAddress, peerName string) (Request, error) {
	peer := strings.ToLower(strings.TrimSpace(peerAddress))
	if !isHex(peer, 32) {
		return Request{}, ErrBadAddress
	}
	s.mu.Lock()
	primary := s.primary
	s.mu.Unlock()
	if primary == "" {
		if err := s.Refresh(ctx); err != nil {
			return Request{}, err
		}
		s.mu.Lock()
		primary = s.primary
		s.mu.Unlock()
	}
	if peer == primary {
		return Request{}, ErrSelf
	}
	code, err := newCode(s.cfg.Rand)
	if err != nil {
		return Request{}, err
	}
	id, err := newRequestID(s.cfg.Rand)
	if err != nil {
		return Request{}, err
	}
	now := s.cfg.Now()
	rec := &requestRecord{
		Request: Request{
			ID:          id,
			Direction:   Outgoing,
			PeerAddress: peer,
			PeerName:    cleanName(peerName),
			Created:     now,
			Expires:     now.Add(RequestTTL),
		},
		Code: code,
	}
	payload, err := json.Marshal(wire{
		V: 1, Type: typeRequest, ReqID: id, DeviceID: s.cfg.DeviceID,
		SyncAddr: s.cfg.SyncAddress, DeviceName: s.cfg.DeviceName, Code: code,
	})
	if err != nil {
		return Request{}, err
	}
	text := fmt.Sprintf("Syncthing on %s wants to pair with this device. To approve, enter code %s on the Ratspeak page of Syncthing here.",
		displayName(s.cfg.DeviceName), code)

	// Record first so an ack can never arrive for an unknown request.
	s.mu.Lock()
	s.requests[id] = rec
	s.mu.Unlock()
	if err := s.cfg.Client.SendMessage(ctx, peer, text, payload); err != nil {
		s.mu.Lock()
		delete(s.requests, id)
		s.mu.Unlock()
		s.setErr(err)
		return Request{}, fmt.Errorf("pairing: send request: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saveLocked()
	return rec.Request, nil
}

// Approve checks the code of an incoming request. On a match it adds the
// peer device and sends the ack. Three wrong codes cancel the request.
func (s *Svc) Approve(ctx context.Context, reqID, code string) error {
	s.mu.Lock()
	rec, ok := s.requests[reqID]
	if !ok || rec.Direction != Incoming {
		s.mu.Unlock()
		return ErrNotFound
	}
	if !s.cfg.Now().Before(rec.Expires) {
		delete(s.requests, reqID)
		s.saveLocked()
		s.mu.Unlock()
		return ErrExpired
	}
	if rec.busy {
		s.mu.Unlock()
		return ErrBusy
	}
	if !codesEqual(normalizeCode(code), rec.Code) {
		rec.WrongCodes++
		if rec.WrongCodes >= MaxWrongCodes {
			delete(s.requests, reqID)
			s.saveLocked()
			s.mu.Unlock()
			return ErrTooManyAttempts
		}
		s.saveLocked()
		s.mu.Unlock()
		return ErrWrongCode
	}
	rec.busy = true
	resendOnly := rec.AckFailed
	r := *rec
	s.mu.Unlock()

	if !resendOnly {
		if err := s.cfg.AddDevice(r.PeerDeviceID, r.PeerName, "rat://"+r.PeerSyncAddr); err != nil {
			s.mu.Lock()
			rec.busy = false
			s.lastErr = err.Error()
			s.mu.Unlock()
			return fmt.Errorf("pairing: add device: %w", err)
		}
		s.mu.Lock()
		s.addPairedLocked(r.PeerDeviceID, r.PeerName, r.PeerAddress, r.PeerSyncAddr, r.SignatureUnverified)
		s.mu.Unlock()
	}

	payload, _ := json.Marshal(wire{
		V: 1, Type: typeAck, ReqID: r.ID, DeviceID: s.cfg.DeviceID,
		SyncAddr: s.cfg.SyncAddress, DeviceName: s.cfg.DeviceName,
	})
	text := fmt.Sprintf("Syncthing on %s accepted the pairing request.", displayName(s.cfg.DeviceName))
	err := s.cfg.Client.SendMessage(ctx, r.PeerAddress, text, payload)

	s.mu.Lock()
	defer s.mu.Unlock()
	rec.busy = false
	if err != nil {
		rec.AckFailed = true
		s.lastErr = err.Error()
		s.saveLocked()
		return fmt.Errorf("pairing: device added, but the ack was not sent (approve again to retry): %w", err)
	}
	delete(s.requests, reqID) // codes are single use
	s.saveLocked()
	return nil
}

// Deny drops a request in either direction. The peer is not told.
func (s *Svc) Deny(reqID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.requests[reqID]
	if !ok {
		return ErrNotFound
	}
	if rec.busy {
		return ErrBusy
	}
	delete(s.requests, reqID)
	s.saveLocked()
	return nil
}

// CatchUp handles pairing messages that arrived while the service was not
// subscribed, for example from Core's message history at startup. Messages
// older than RequestTTL are skipped, a request keeps its original expiry,
// and a request seen before is not added again. Call it after Start so that
// nothing falls between the history and the subscription.
func (s *Svc) CatchUp(ctx context.Context, msgs []coreclient.InboundMessage) {
	msgs = append([]coreclient.InboundMessage(nil), msgs...)
	sort.SliceStable(msgs, func(i, j int) bool { return msgs[i].Received.Before(msgs[j].Received) })
	now := s.cfg.Now()
	for _, m := range msgs {
		if m.Received.IsZero() || !now.Before(m.Received.Add(RequestTTL)) {
			continue
		}
		created := m.Received
		if created.After(now) {
			created = now
		}
		s.handleAt(ctx, m, created)
	}
}

func (s *Svc) handle(ctx context.Context, m coreclient.InboundMessage) {
	s.handleAt(ctx, m, s.cfg.Now())
}

// handleAt handles one message; created is the time a new request counts
// from.
func (s *Svc) handleAt(ctx context.Context, m coreclient.InboundMessage, created time.Time) {
	if m.Payload == nil {
		return
	}
	var w wire
	if err := json.Unmarshal(m.Payload, &w); err != nil || w.V != 1 {
		return
	}
	from := strings.ToLower(m.From)

	s.mu.Lock()
	if m.SignatureValid == nil {
		if s.sigCheck != SignatureReported {
			s.sigCheck = SignatureNotReported
		}
	} else {
		s.sigCheck = SignatureReported
	}
	primary := s.primary
	s.mu.Unlock()

	if m.SignatureValid != nil && !*m.SignatureValid {
		s.cfg.Logf("ratspeak pairing: dropped %s from %s: invalid signature", w.Type, from)
		return
	}
	if m.SignatureValid == nil && s.cfg.RequireSignature {
		s.cfg.Logf("ratspeak pairing: dropped %s from %s: signature not reported by Core", w.Type, from)
		return
	}
	if !isHex(from, 32) || from == primary {
		return
	}
	if !isHex(w.ReqID, 32) || !validDeviceID(w.DeviceID) || !isHex(strings.ToLower(w.SyncAddr), 32) {
		s.cfg.Logf("ratspeak pairing: dropped malformed %s from %s", w.Type, from)
		return
	}
	if w.DeviceID == s.cfg.DeviceID {
		return
	}
	unverified := m.SignatureValid == nil

	switch w.Type {
	case typeRequest:
		s.handleRequest(from, w, unverified, created)
	case typeAck:
		s.handleAck(ctx, from, w, unverified)
	}
}

func (s *Svc) handleRequest(from string, w wire, unverified bool, created time.Time) {
	code := normalizeCode(w.Code)
	if code == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked()
	if _, dup := s.requests[w.ReqID]; dup {
		return
	}
	if _, done := s.seen[w.ReqID]; done {
		return
	}
	incoming := 0
	for _, r := range s.requests {
		if r.Direction == Incoming {
			incoming++
		}
	}
	if incoming >= maxIncoming {
		s.cfg.Logf("ratspeak pairing: dropped request from %s: too many pending requests", from)
		return
	}
	s.requests[w.ReqID] = &requestRecord{
		Request: Request{
			ID:                  w.ReqID,
			Direction:           Incoming,
			PeerAddress:         from,
			PeerName:            cleanName(w.DeviceName),
			PeerDeviceID:        w.DeviceID,
			Created:             created,
			Expires:             created.Add(RequestTTL),
			SignatureUnverified: unverified,
		},
		Code:         code,
		PeerSyncAddr: strings.ToLower(w.SyncAddr),
	}
	// Kept for twice the TTL so that clock skew between the sender's
	// message time and ours cannot bring a request back from history.
	s.seen[w.ReqID] = created.Add(2 * RequestTTL)
	s.saveLocked()
}

func (s *Svc) handleAck(_ context.Context, from string, w wire, unverified bool) {
	s.mu.Lock()
	rec, ok := s.requests[w.ReqID]
	switch {
	case !ok || rec.Direction != Outgoing || rec.busy:
		s.mu.Unlock()
		return
	case rec.PeerAddress != from:
		s.mu.Unlock()
		s.cfg.Logf("ratspeak pairing: dropped ack for %s: sent by %s, expected %s", w.ReqID, from, rec.PeerAddress)
		return
	case !s.cfg.Now().Before(rec.Expires):
		delete(s.requests, w.ReqID)
		s.saveLocked()
		s.mu.Unlock()
		return
	}
	rec.busy = true
	name := rec.PeerName
	if name == "" {
		name = cleanName(w.DeviceName)
	}
	syncAddr := strings.ToLower(w.SyncAddr)
	s.mu.Unlock()

	err := s.cfg.AddDevice(w.DeviceID, name, "rat://"+syncAddr)

	s.mu.Lock()
	defer s.mu.Unlock()
	rec.busy = false
	if err != nil {
		s.lastErr = err.Error()
		s.cfg.Logf("ratspeak pairing: add device %s: %v", w.DeviceID, err)
		return
	}
	delete(s.requests, w.ReqID)
	s.addPairedLocked(w.DeviceID, name, from, syncAddr, unverified)
	s.saveLocked()
}

func (s *Svc) addPairedLocked(deviceID, name, peer, syncAddr string, unverified bool) {
	p := &pairedRecord{
		PairedDevice: PairedDevice{
			DeviceID: deviceID, Name: name, PeerAddress: peer,
			Paired: s.cfg.Now(), SignatureUnverified: unverified,
		},
		SyncAddr: syncAddr,
	}
	for i, old := range s.paired {
		if old.DeviceID == deviceID {
			s.paired[i] = p
			return
		}
	}
	s.paired = append(s.paired, p)
}

func (s *Svc) pruneLocked() {
	now := s.cfg.Now()
	changed := false
	for id, r := range s.requests {
		if !r.busy && !now.Before(r.Expires) {
			delete(s.requests, id)
			changed = true
		}
	}
	for id, until := range s.seen {
		if !now.Before(until) {
			delete(s.seen, id)
			changed = true
		}
	}
	if changed {
		s.saveLocked()
	}
}

func (s *Svc) setErr(err error) {
	s.mu.Lock()
	s.lastErr = err.Error()
	s.mu.Unlock()
}

func (s *Svc) path() string { return filepath.Join(s.cfg.ConfigDir, StateFile) }

func (s *Svc) load() error {
	b, err := os.ReadFile(s.path())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("pairing: read state: %w", err)
	}
	var st stateFile
	if err := json.Unmarshal(b, &st); err != nil {
		return fmt.Errorf("pairing: parse state: %w", err)
	}
	for _, r := range st.Requests {
		if r != nil && r.ID != "" {
			s.requests[r.ID] = r
		}
	}
	for _, p := range st.Paired {
		if p != nil {
			s.paired = append(s.paired, p)
		}
	}
	for id, until := range st.Seen {
		s.seen[id] = until
	}
	// State written before Seen existed: pending incoming requests count
	// as seen.
	for id, r := range s.requests {
		if _, ok := s.seen[id]; !ok && r.Direction == Incoming {
			s.seen[id] = r.Created.Add(2 * RequestTTL)
		}
	}
	return nil
}

// saveLocked writes the state atomically. Errors are kept in LastError.
func (s *Svc) saveLocked() {
	st := stateFile{Version: 1, Paired: s.paired, Seen: s.seen}
	for _, r := range s.requests {
		st.Requests = append(st.Requests, r)
	}
	sort.Slice(st.Requests, func(i, j int) bool { return st.Requests[i].Created.Before(st.Requests[j].Created) })
	if err := writeFileAtomic(s.path(), st); err != nil {
		s.lastErr = err.Error()
		s.cfg.Logf("ratspeak pairing: save state: %v", err)
	}
}

func writeFileAtomic(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".ratspeak-pairing-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if err := f.Chmod(0o600); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// validDeviceID is a loose check; AddDevice parses the ID properly.
func validDeviceID(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if !(c == '-' || c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z') {
			return false
		}
	}
	return true
}

func cleanName(s string) string {
	var b strings.Builder
	n := 0
	for _, c := range strings.TrimSpace(s) {
		if unicode.IsControl(c) {
			continue
		}
		if n == maxNameRunes {
			break
		}
		b.WriteRune(c)
		n++
	}
	return strings.TrimSpace(b.String())
}

func displayName(s string) string {
	if s = cleanName(s); s == "" {
		return "another device"
	}
	return s
}
