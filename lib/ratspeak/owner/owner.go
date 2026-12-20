// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package owner implements the owner lock.
//
// A locked device has one owner, a Ratspeak address. A device that is added
// to the configuration, by hand, by pairing or by an introducer, cannot
// connect until the owner approves it. The device asks the owner in a
// Ratspeak message that carries a code; the owner approves by replying with
// that code. The code only names the request. What makes the approval count
// is that the reply is a signed message from the owner's key.
//
// The owner is set when the lock is turned on, or claimed afterwards by
// sending the device the code it displays. Once there is an owner, only the
// owner can turn the lock off.
package owner

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/syncthing/syncthing/lib/ratspeak"
	"github.com/syncthing/syncthing/lib/ratspeak/code"
)

const (
	// RequestLife is how long the owner has to answer a request. It is
	// long because the owner may be out of reach for a while.
	RequestLife = 24 * time.Hour

	// RevokedQuiet is how long a revoked device is refused without asking
	// the owner again.
	RevokedQuiet = 24 * time.Hour

	// MaxWaiting is the number of requests that can wait at once.
	MaxWaiting = 8

	// MaxApproved is the number of approved devices kept.
	MaxApproved = 256

	// MaxText is the longest message sent, in bytes, so that it fits in
	// one Ratspeak packet.
	MaxText = 240

	// claimMisses wrong claim codes, from any senders, pause claiming for
	// claimPause. Senders are cheap to make, so the per-sender limit alone
	// would not bound guessing.
	claimMisses = 10
	claimPause  = 10 * time.Minute

	maxSeen    = 1024
	maxOutbox  = 16
	maxParts   = 5
	sendBurst  = 6
	sendRefill = 10 * time.Second
	retryEvery = time.Minute
	secretLen  = 32
)

// Each successful submission starts the delay to the next reminder.
// A local send does not confirm receipt on the owner's device.
var reminderDelays = [...]time.Duration{5 * time.Minute, time.Hour, 6 * time.Hour}

const helpText = "Commands: /status, /devices, /revoke <device>, /unlock. To approve a device, reply with the code from its request."

var (
	// ErrOwnerOnly means the change has to come from the owner, as a
	// Ratspeak message.
	ErrOwnerOnly = errors.New("owner lock: only the owner can do that, with a message to this device")
	// ErrNoOwner means the lock is on and nobody has claimed it yet.
	ErrNoOwner = errors.New("owner lock: no owner yet")
	// ErrWaiting means the owner has been asked and has not answered.
	ErrWaiting = errors.New("owner lock: waiting for the owner's approval")
	// ErrRevoked means the owner revoked the device.
	ErrRevoked = errors.New("owner lock: revoked by the owner")
	// ErrFull means too many requests are waiting.
	ErrFull = errors.New("owner lock: too many devices are waiting for approval")
)

// Message is a Ratspeak message received by this device.
type Message struct {
	ID       string // message hash, hex
	From     string // sender's address, 32 hex characters
	FromKey  []byte // sender's public key
	Verified bool   // the signature was checked against FromKey
	Text     string
	Packed   []byte // the signed message as received
}

// Device is a device in the Syncthing configuration.
type Device struct {
	ID   string
	Name string
}

// Config configures a Lock.
type Config struct {
	// Path is the state file.
	Path string
	// Send sends a Ratspeak message.
	Send func(ctx context.Context, to, text string) error
	// DeviceName returns this device's name.
	DeviceName func() string
	// Devices lists the other devices in the configuration.
	Devices func() []Device
	// RemoveDevice removes a device from the configuration.
	RemoveDevice func(deviceID string) error

	Now  func() time.Time // default time.Now
	Rand io.Reader        // required
}

// Approval records why a device may connect.
type Approval struct {
	Name string    `json:"name"`
	At   time.Time `json:"at"`
	// How is "existing" for devices present when the lock was turned on,
	// and "owner" for devices the owner approved.
	How string `json:"how"`
	// Proof is the owner's signed reply, kept so that the approval can be
	// shown to others later.
	Proof []byte `json:"proof,omitempty"`
}

// Request is a device waiting for the owner.
type Request struct {
	DeviceID string    `json:"deviceID"`
	Name     string    `json:"name"`
	Code     string    `json:"code"`
	Created  time.Time `json:"created"`
	Expires  time.Time `json:"expires"`
	// Sent is true once the request has gone out to the owner.
	Sent    bool      `json:"sent"`
	Sends   uint      `json:"sends,omitempty"`
	NextTry time.Time `json:"nextTry,omitzero"`
}

type state struct {
	Enabled  bool                 `json:"enabled"`
	Secret   []byte               `json:"secret,omitempty"`
	Owner    string               `json:"owner,omitempty"`
	OwnerKey []byte               `json:"ownerKey,omitempty"`
	Claimed  time.Time            `json:"claimed,omitempty"`
	Approved map[string]*Approval `json:"approved,omitempty"`
	Requests map[string]*Request  `json:"requests,omitempty"`
	Revoked  map[string]time.Time `json:"revoked,omitempty"`
	Seen     []string             `json:"seen,omitempty"`
	Limiter  code.Limiter         `json:"limiter"`
	Misses   int                  `json:"misses,omitempty"`
	MissedAt time.Time            `json:"missedAt,omitempty"`
}

// Status is what the Ratspeak page shows.
type Status struct {
	Enabled bool
	Owner   string
	// OwnerVerified is true once a signed message from the owner has been
	// seen and its key recorded.
	OwnerVerified bool
	// ClaimCode is set while the lock waits for an owner.
	ClaimCode        string
	ClaimCodeExpires time.Time
	Approved         int
	Waiting          []Request
	Error            string
}

// Lock is the owner lock of one device.
type Lock struct {
	cfg Config

	mu      sync.Mutex
	st      state
	outbox  []outgoing
	tokens  int
	refill  time.Time
	saveErr error
	wake    chan struct{}
}

type outgoing struct{ to, text string }

// Open loads the lock's state. A missing file means the lock is off.
func Open(cfg Config) (*Lock, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Rand == nil || cfg.Send == nil || cfg.DeviceName == nil || cfg.Devices == nil || cfg.RemoveDevice == nil {
		return nil, errors.New("owner lock: incomplete configuration")
	}
	l := &Lock{cfg: cfg, tokens: sendBurst, wake: make(chan struct{}, 1)}
	bs, err := os.ReadFile(cfg.Path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return l, nil
	case err != nil:
		return nil, fmt.Errorf("owner lock: %w", err)
	}
	if err := json.Unmarshal(bs, &l.st); err != nil {
		return nil, fmt.Errorf("owner lock: state file %s: %w", cfg.Path, err)
	}
	if l.st.Enabled && len(l.st.Secret) != secretLen {
		return nil, fmt.Errorf("owner lock: state file %s is incomplete", cfg.Path)
	}
	// Older state files recorded only whether a packet was submitted.
	for id, r := range l.st.Requests {
		if r == nil || id != r.DeviceID {
			return nil, fmt.Errorf("owner lock: invalid waiting request in %s", cfg.Path)
		}
		if r.Sent && r.Sends == 0 {
			r.Sends = 1
			r.NextTry = r.Created.Add(reminderDelays[0])
		}
	}
	return l, nil
}

// Enable turns the lock on. ownerAddr may be empty, in which case the lock
// waits for an owner to claim it. Devices already in the configuration stay
// approved.
func (l *Lock) Enable(ownerAddr string) error {
	ownerAddr = strings.ToLower(strings.TrimSpace(ownerAddr))
	if ownerAddr != "" {
		if _, err := ratspeak.ParseDestinationHash(ownerAddr); err != nil {
			return err
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.st.Enabled {
		switch {
		case ownerAddr == "" || ownerAddr == l.st.Owner:
			return nil
		case l.st.Owner != "":
			return ErrOwnerOnly
		}
		prev := l.st
		l.st.Owner = ownerAddr
		return l.commit(prev)
	}
	secret := make([]byte, secretLen)
	if _, err := io.ReadFull(l.cfg.Rand, secret); err != nil {
		return err
	}
	now := l.cfg.Now()
	st := state{Enabled: true, Secret: secret, Owner: ownerAddr, Approved: make(map[string]*Approval)}
	for _, d := range l.cfg.Devices() {
		st.Approved[d.ID] = &Approval{Name: ratspeak.CleanName(d.Name), At: now, How: "existing"}
	}
	prev := l.st
	l.st = st
	return l.commit(prev)
}

// Disable turns the lock off. It only works while there is no owner.
func (l *Lock) Disable() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.st.Enabled {
		return nil
	}
	if l.st.Owner != "" {
		return ErrOwnerOnly
	}
	prev := l.st
	l.st = state{}
	return l.commit(prev)
}

// Status returns the state to display.
func (l *Lock) Status() Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := Status{Enabled: l.st.Enabled, Owner: l.st.Owner, OwnerVerified: len(l.st.OwnerKey) > 0}
	if l.saveErr != nil {
		s.Error = l.saveErr.Error()
	}
	if !l.st.Enabled {
		return s
	}
	now := l.cfg.Now()
	if l.st.Owner == "" {
		s.ClaimCode = code.Rotating(l.st.Secret, now)
		s.ClaimCodeExpires = code.NextRotation(now)
	}
	l.prune(now)
	s.Approved = len(l.st.Approved)
	for _, r := range l.st.Requests {
		s.Waiting = append(s.Waiting, *r)
	}
	sort.Slice(s.Waiting, func(i, j int) bool { return s.Waiting[i].Created.Before(s.Waiting[j].Created) })
	return s
}

// Allow reports whether a device in the configuration may connect. When it
// may not, and there is an owner, the owner is asked for approval.
func (l *Lock) Allow(deviceID, name string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.st.Enabled {
		return nil
	}
	if _, ok := l.st.Approved[deviceID]; ok {
		return nil
	}
	if l.st.Owner == "" {
		return ErrNoOwner
	}
	now := l.cfg.Now()
	l.prune(now)
	if _, ok := l.st.Revoked[deviceID]; ok {
		return ErrRevoked
	}
	if _, ok := l.st.Requests[deviceID]; ok {
		return ErrWaiting
	}
	if len(l.st.Requests) >= MaxWaiting {
		return ErrFull
	}
	c, err := l.newCode()
	if err != nil {
		return err
	}
	if l.st.Requests == nil {
		l.st.Requests = make(map[string]*Request)
	}
	l.st.Requests[deviceID] = &Request{
		DeviceID: deviceID,
		Name:     ratspeak.CleanName(name),
		Code:     c,
		Created:  now,
		Expires:  now.Add(RequestLife),
	}
	if err := l.save(); err != nil {
		delete(l.st.Requests, deviceID)
		return err
	}
	l.kick()
	return ErrWaiting
}

// Handle processes a received message. Messages that do not come from the
// owner get no answer.
func (l *Lock) Handle(msg Message) {
	after := l.handle(msg)
	if after != nil {
		after()
	}
}

func (l *Lock) handle(msg Message) (after func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.st.Enabled || !msg.Verified || len(msg.FromKey) == 0 || msg.ID == "" {
		return nil
	}
	from := strings.ToLower(msg.From)
	now := l.cfg.Now()

	if l.st.Owner == "" {
		l.claim(from, msg, now)
		return nil
	}

	if from != l.st.Owner || (len(l.st.OwnerKey) > 0 && subtle.ConstantTimeCompare(l.st.OwnerKey, msg.FromKey) != 1) {
		return nil
	}

	// Keep the previous state and queued replies until the write succeeds.
	// Commands replace map entries. In-flight sends retain the same request pointers.
	prev, outbox := l.st, l.outbox
	if !l.firstSight(msg.ID) {
		return nil
	}
	if len(l.st.OwnerKey) == 0 {
		l.st.OwnerKey = append([]byte(nil), msg.FromKey...)
		l.st.Claimed = now
	}
	l.st.Approved = maps.Clone(prev.Approved)
	l.st.Requests = maps.Clone(prev.Requests)
	l.st.Revoked = maps.Clone(prev.Revoked)

	text := strings.TrimSpace(msg.Text)
	if strings.HasPrefix(text, "/") {
		after = l.command(text, now)
	} else if c, ok := code.Extract(text); ok {
		l.approve(c, msg, now)
	} else {
		l.reply(helpText)
	}
	if err := l.commit(prev); err != nil {
		l.outbox = outbox
		l.reply("Could not save the owner lock. Check storage on the device and send the command again.")
		return nil
	}
	return after
}

// claim handles a message while there is no owner: only the current code is
// accepted, and anything else is dropped without an answer.
func (l *Lock) claim(from string, msg Message, now time.Time) {
	if now.Sub(l.st.MissedAt) >= claimPause {
		l.st.Misses = 0
	}
	if l.st.Misses >= claimMisses || !l.st.Limiter.BlockedUntil(from, now).IsZero() {
		return
	}
	c, ok := code.Extract(msg.Text)
	if !ok {
		return
	}
	if !code.Accepts(l.st.Secret, c, now) {
		l.st.Limiter.Miss(from, now)
		l.st.Misses++
		l.st.MissedAt = now
		_ = l.save()
		return
	}
	// A new secret, so the code that was just used is dead.
	secret := make([]byte, secretLen)
	if _, err := io.ReadFull(l.cfg.Rand, secret); err != nil {
		return
	}
	prev := l.st
	l.st.Secret = secret
	l.st.Owner = from
	l.st.OwnerKey = append([]byte(nil), msg.FromKey...)
	l.st.Claimed = now
	l.st.Limiter = code.Limiter{}
	l.st.Misses = 0
	l.firstSight(msg.ID)
	if err := l.commit(prev); err != nil {
		return
	}
	l.reply(fmt.Sprintf("You now own %s. New devices need your approval before they can connect. %s", l.name(), helpText))
}

func (l *Lock) approve(c string, msg Message, now time.Time) {
	l.prune(now)
	for id, r := range l.st.Requests {
		if !code.Equal(r.Code, c) {
			continue
		}
		if len(l.st.Approved) >= MaxApproved {
			l.reply("Too many approved devices. Revoke one first.")
			return
		}
		if l.st.Approved == nil {
			l.st.Approved = make(map[string]*Approval)
		}
		l.st.Approved[id] = &Approval{Name: r.Name, At: now, How: "owner", Proof: append([]byte(nil), msg.Packed...)}
		delete(l.st.Requests, id)
		delete(l.st.Revoked, id)
		l.reply(fmt.Sprintf("Approved %s on %s.", label(r.Name, id), l.name()))
		return
	}
	l.reply("No request is waiting for that code.")
}

func (l *Lock) command(text string, now time.Time) (after func()) {
	cmd, arg, _ := strings.Cut(text, " ")
	arg = strings.TrimSpace(arg)
	l.prune(now)
	switch strings.ToLower(cmd) {
	case "/status":
		l.reply(fmt.Sprintf("%s is locked to you. %d approved, %d waiting.", l.name(), len(l.st.Approved), len(l.st.Requests)))
	case "/devices":
		l.replyLines(l.deviceLines())
	case "/revoke":
		return l.revoke(arg, now)
	case "/unlock":
		owner, name := l.st.Owner, l.name()
		l.st = state{}
		l.outbox = []outgoing{{owner, fmt.Sprintf("Owner lock is off on %s.", name)}}
		l.kick()
	default:
		l.reply(helpText)
	}
	return nil
}

func (l *Lock) revoke(arg string, now time.Time) (after func()) {
	if arg == "" {
		l.reply("Usage: /revoke <device name or ID>")
		return nil
	}
	names := make(map[string]string)
	for _, d := range l.cfg.Devices() {
		names[d.ID] = ratspeak.CleanName(d.Name)
	}
	for id, a := range l.st.Approved {
		if names[id] == "" {
			names[id] = a.Name
		}
	}
	for id, r := range l.st.Requests {
		if names[id] == "" {
			names[id] = r.Name
		}
	}
	want := strings.ToUpper(arg)
	var byID, byName []string
	for id, name := range names {
		if len(want) >= 4 && strings.HasPrefix(id, want) {
			byID = append(byID, id)
		}
		if strings.EqualFold(name, arg) {
			byName = append(byName, id)
		}
	}
	match := byID
	if len(match) == 0 {
		match = byName
	}
	switch len(match) {
	case 0:
		l.reply(fmt.Sprintf("No device matches %q. Send /devices for the list.", clip(arg, 40)))
		return nil
	case 1:
	default:
		l.reply(fmt.Sprintf("More than one device matches %q. Use the ID from /devices.", clip(arg, 40)))
		return nil
	}
	id := match[0]
	delete(l.st.Approved, id)
	delete(l.st.Requests, id)
	if l.st.Revoked == nil {
		l.st.Revoked = make(map[string]time.Time)
	}
	l.st.Revoked[id] = now
	who := label(names[id], id)
	// The configuration is changed outside the lock.
	return func() {
		text := fmt.Sprintf("Revoked %s on %s.", who, l.name())
		if err := l.cfg.RemoveDevice(id); err != nil {
			text = fmt.Sprintf("Revoked %s on %s. It can no longer connect, but removing it from the device list failed.", who, l.name())
		}
		l.mu.Lock()
		l.reply(text)
		l.mu.Unlock()
	}
}

func (l *Lock) deviceLines() []string {
	inConfig := make(map[string]string)
	for _, d := range l.cfg.Devices() {
		inConfig[d.ID] = ratspeak.CleanName(d.Name)
	}
	var lines []string
	for id, a := range l.st.Approved {
		name, ok := inConfig[id]
		if !ok {
			continue
		}
		if name == "" {
			name = a.Name
		}
		lines = append(lines, "Approved: "+label(name, id))
	}
	sort.Strings(lines)
	var waiting []string
	for id, r := range l.st.Requests {
		waiting = append(waiting, fmt.Sprintf("Waiting: %s, code %s", label(r.Name, id), code.Format(r.Code)))
	}
	sort.Strings(waiting)
	lines = append(lines, waiting...)
	if len(lines) == 0 {
		lines = []string{"No other devices."}
	}
	return lines
}

// Run sends queued messages until ctx ends.
func (l *Lock) Run(ctx context.Context) error {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		l.flush(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.wake:
		case <-t.C:
		}
	}
}

// flush sends what is due and allowed by the pacing.
func (l *Lock) flush(ctx context.Context) {
	for ctx.Err() == nil {
		l.mu.Lock()
		now := l.cfg.Now()
		l.prune(now)
		if l.refill.IsZero() {
			l.refill = now
		}
		if n := int(now.Sub(l.refill) / sendRefill); n > 0 {
			l.tokens = min(sendBurst, l.tokens+n)
			l.refill = l.refill.Add(time.Duration(n) * sendRefill)
		}
		var out outgoing
		var req *Request
		switch {
		case l.tokens == 0:
		case len(l.outbox) > 0:
			out = l.outbox[0]
			l.outbox = l.outbox[1:]
		case l.st.Enabled && l.st.Owner != "":
			for _, r := range l.st.Requests {
				if r.Sends > uint(len(reminderDelays)) || r.NextTry.After(now) {
					continue
				}
				// New requests have priority over reminders.
				if req == nil || (req.Sent && !r.Sent) || (req.Sent == r.Sent && r.Created.Before(req.Created)) {
					req = r
				}
			}
			if req != nil {
				req.NextTry = now.Add(retryEvery)
				out = outgoing{l.st.Owner, fmt.Sprintf("%s wants to add %s. Reply %s to approve.", l.name(), label(req.Name, req.DeviceID), code.Format(req.Code))}
			}
		}
		if out.to == "" {
			l.mu.Unlock()
			return
		}
		l.tokens--
		l.mu.Unlock()

		err := l.cfg.Send(ctx, out.to, out.text)
		if req != nil && err == nil {
			l.mu.Lock()
			// The request may have been answered or dropped meanwhile.
			if cur := l.st.Requests[req.DeviceID]; cur == req {
				cur.Sent = true
				cur.Sends++
				if cur.Sends <= uint(len(reminderDelays)) {
					cur.NextTry = l.cfg.Now().Add(reminderDelays[cur.Sends-1])
				} else {
					cur.NextTry = time.Time{}
				}
				// Preserve pacing in memory even if the disk is temporarily unavailable.
				_ = l.save()
			}
			l.mu.Unlock()
		}
	}
}

// reply queues a message to the owner. The caller holds the lock.
func (l *Lock) reply(text string) {
	if l.st.Owner == "" || len(l.outbox) >= maxOutbox {
		return
	}
	l.outbox = append(l.outbox, outgoing{l.st.Owner, clip(text, MaxText)})
	l.kick()
}

// replyLines queues lines as few messages as fit.
func (l *Lock) replyLines(lines []string) {
	var parts []string
	var cur string
	for i, line := range lines {
		line = clip(line, MaxText)
		if cur != "" && len(cur)+1+len(line) > MaxText {
			parts = append(parts, cur)
			cur = ""
			if len(parts) == maxParts-1 {
				cur = fmt.Sprintf("...and %d more.", len(lines)-i)
				break
			}
		}
		if cur != "" {
			cur += "\n"
		}
		cur += line
	}
	parts = append(parts, cur)
	for _, p := range parts {
		l.reply(p)
	}
}

func (l *Lock) kick() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// firstSight records a message ID and reports whether it is new, so that a
// message delivered again is not acted on twice.
func (l *Lock) firstSight(id string) bool {
	for _, s := range l.st.Seen {
		if s == id {
			return false
		}
	}
	l.st.Seen = append(l.st.Seen, id)
	if len(l.st.Seen) > maxSeen {
		l.st.Seen = l.st.Seen[len(l.st.Seen)-maxSeen:]
	}
	return true
}

func (l *Lock) prune(now time.Time) {
	for id, r := range l.st.Requests {
		if !now.Before(r.Expires) {
			delete(l.st.Requests, id)
		}
	}
	for id, at := range l.st.Revoked {
		if now.Sub(at) >= RevokedQuiet {
			delete(l.st.Revoked, id)
		}
	}
}

func (l *Lock) newCode() (string, error) {
	for range 16 {
		c, err := code.Random(l.cfg.Rand)
		if err != nil {
			return "", err
		}
		taken := false
		for _, r := range l.st.Requests {
			taken = taken || r.Code == c
		}
		if !taken {
			return c, nil
		}
	}
	return "", errors.New("owner lock: could not pick a code")
}

func (l *Lock) name() string {
	if n := ratspeak.CleanName(l.cfg.DeviceName()); n != "" {
		return clip(n, 40)
	}
	return "this device"
}

// commit restores the previous policy on a failed write. The caller holds
// the lock so no connection or outgoing reply can observe an uncommitted change.
func (l *Lock) commit(prev state) error {
	if err := l.save(); err != nil {
		l.st = prev
		return err
	}
	return nil
}

// save writes the state file. The caller holds the lock.
func (l *Lock) save() error {
	l.saveErr = l.write()
	return l.saveErr
}

func (l *Lock) write() error {
	if !l.st.Enabled {
		if err := os.Remove(l.cfg.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	bs, err := json.MarshalIndent(&l.st, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(l.cfg.Path), ".owner-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(bs); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), l.cfg.Path)
}

func label(name, deviceID string) string {
	short := ratspeak.ShortID(deviceID)
	if name == "" {
		return short
	}
	return clip(name, 40) + " (" + short + ")"
}

// clip shortens s to at most n bytes without cutting a character.
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	n -= 3
	for n > 0 && s[n]&0xc0 == 0x80 {
		n--
	}
	return s[:n] + "..."
}
