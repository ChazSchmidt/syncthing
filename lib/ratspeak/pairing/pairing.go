// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package pairing adds two devices to each other with a six-character code.
//
// The device to be added opens pairing and shows a code. The other device
// is given its Ratspeak ID and the code, connects to its pairing
// destination, and the two run a password-authenticated key exchange. The
// code itself never crosses the network. When both sides hold the same key
// they exchange device IDs and add each other.
//
// A code is valid for one pairing, for a limited time, and for a small
// number of attempts. Pairing is closed unless someone opened it.
package pairing

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/syncthing/syncthing/lib/ratspeak"
	"github.com/syncthing/syncthing/lib/ratspeak/code"
)

const (
	// DefaultWindow is how long pairing stays open.
	DefaultWindow = 10 * time.Minute

	// DefaultTimeout bounds one handshake. Links over slow carriers need
	// time.
	DefaultTimeout = 2 * time.Minute

	// Tries is how many failed handshakes close pairing.
	Tries = 3

	maxFrame = 2048
)

var preface = []byte("RSPAIR1\x00")

// Frame types.
const (
	frameShare      = 1
	frameConfirm    = 2
	frameInfo       = 3
	frameDone       = 4
	frameClosed     = 16
	frameBusy       = 17
	frameWrong      = 18
	frameSaveFailed = 19
)

var (
	// ErrNotOpen means the peer is not accepting pairing right now.
	ErrNotOpen = errors.New("pairing: the other device has not opened pairing")
	// ErrBusy means the peer is in the middle of another pairing.
	ErrBusy = errors.New("pairing: the other device is busy pairing")
	// ErrWrongCode means the peer did not accept the code.
	ErrWrongCode = errors.New("pairing: wrong code")
	// ErrPeerUnverified means the peer could not show that it knows the
	// code, so it is not the device that displays it.
	ErrPeerUnverified = errors.New("pairing: the other device does not know the code")
	// ErrBadCode means the code given is not six valid characters.
	ErrBadCode = errors.New("pairing: a code is six characters")
	// ErrOtherDevice means the device that knows the code is not the
	// device that was asked for.
	ErrOtherDevice = errors.New("pairing: the device at that address has a different device ID")

	// ErrRemoteSave means the responder reported a configuration error.
	ErrRemoteSave = errors.New("pairing: the other device could not save its configuration")
	// ErrUnconfirmed means the responder may already have saved the device.
	ErrUnconfirmed = errors.New("pairing: confirmation lost; check the other device before retrying")

	errProtocol = errors.New("pairing: protocol error")
)

// Info describes one device to the other.
type Info struct {
	DeviceID    string `json:"deviceID"`
	Name        string `json:"name"`
	SyncAddress string `json:"syncAddress"`
}

// Config configures a Service.
type Config struct {
	// Self returns this device. It is called for every handshake.
	Self func() Info
	// AddDevice saves a paired device to the configuration.
	AddDevice func(Info) error

	Rand    io.Reader        // default crypto/rand
	Now     func() time.Time // default time.Now
	Window  time.Duration    // default DefaultWindow
	Timeout time.Duration    // default DefaultTimeout
}

// State is what the pairing page shows.
type State struct {
	Open      bool
	Code      string
	Expires   time.Time
	TriesLeft int
}

// Service runs both sides of pairing.
type Service struct {
	cfg Config

	mu        sync.Mutex
	code      string
	expires   time.Time
	triesLeft int
	busy      bool
}

// New returns a Service. Pairing starts closed.
func New(cfg Config) *Service {
	if cfg.Rand == nil {
		cfg.Rand = rand.Reader
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Window <= 0 {
		cfg.Window = DefaultWindow
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	return &Service{cfg: cfg}
}

// Open opens pairing with a new code and returns the state to display.
func (s *Service) Open() (State, error) {
	c, err := code.Random(s.cfg.Rand)
	if err != nil {
		return State{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.code = c
	s.expires = s.cfg.Now().Add(s.cfg.Window)
	s.triesLeft = Tries
	return s.stateLocked(), nil
}

// Close closes pairing and forgets the code.
func (s *Service) Close() {
	s.mu.Lock()
	s.closeLocked()
	s.mu.Unlock()
}

// State returns the current pairing state.
func (s *Service) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stateLocked()
}

func (s *Service) closeLocked() {
	s.code, s.expires, s.triesLeft = "", time.Time{}, 0
}

func (s *Service) stateLocked() State {
	if s.code == "" || !s.cfg.Now().Before(s.expires) {
		s.closeLocked()
		return State{}
	}
	return State{Open: true, Code: s.code, Expires: s.expires, TriesLeft: s.triesLeft}
}

// Serve answers pairing connections from l until ctx ends or l closes.
func (s *Service) Serve(ctx context.Context, l net.Listener) error {
	stop := context.AfterFunc(ctx, func() { _ = l.Close() })
	defer stop()
	for {
		c, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		go func() {
			defer c.Close()
			_ = s.Respond(c)
		}()
	}
}

// Respond runs the responder side on c. It returns nil after a completed
// pairing.
func (s *Service) Respond(c net.Conn) error {
	_ = c.SetDeadline(s.cfg.Now().Add(s.cfg.Timeout))

	got := make([]byte, len(preface))
	if _, err := io.ReadFull(c, got); err != nil {
		return err
	}
	if !hmac.Equal(got, preface) {
		return errProtocol
	}
	shareA, err := readFrame(c, frameShare)
	if err != nil {
		return err
	}

	// One handshake at a time, so that tries cannot be spent in parallel.
	s.mu.Lock()
	st := s.stateLocked()
	switch {
	case !st.Open:
		s.mu.Unlock()
		return errors.Join(ErrNotOpen, writeFrame(c, frameClosed, nil))
	case s.busy:
		s.mu.Unlock()
		return errors.Join(ErrBusy, writeFrame(c, frameBusy, nil))
	}
	s.busy = true
	s.mu.Unlock()
	release := sync.OnceFunc(func() {
		s.mu.Lock()
		s.busy = false
		s.mu.Unlock()
	})
	defer release()

	self := s.cfg.Self()
	ctxBytes := pairingContext(self.SyncAddress)
	sp, err := newSpake(s.cfg.Rand, false, st.Code, ctxBytes)
	if err != nil {
		return err
	}
	if err := writeFrame(c, frameShare, sp.share); err != nil {
		return err
	}
	key, err := sp.finish(shareA, ctxBytes)
	if err != nil {
		s.miss(st.Code)
		release()
		return errors.Join(err, writeFrame(c, frameWrong, nil))
	}
	confirmA, err := readFrame(c, frameConfirm)
	if err != nil {
		// A peer that stops here has seen our share and may be guessing.
		s.miss(st.Code)
		return err
	}
	if !hmac.Equal(confirmA, mac(key, "confirm initiator")) {
		s.miss(st.Code)
		release()
		return errors.Join(ErrWrongCode, writeFrame(c, frameWrong, nil))
	}

	// The peer knows the code. The code is used up, whatever happens next.
	s.mu.Lock()
	if s.code == st.Code {
		s.closeLocked()
	}
	s.mu.Unlock()

	sealed, err := seal(key, "seal responder", self)
	if err != nil {
		return err
	}
	if err := writeFrame(c, frameConfirm, append(mac(key, "confirm responder"), sealed...)); err != nil {
		return err
	}
	msg, err := readFrame(c, frameInfo)
	if err != nil {
		return err
	}
	peer, err := open(key, "seal initiator", msg)
	if err != nil {
		return err
	}
	// A peer can start the next exchange as soon as it reads the result.
	err = s.cfg.AddDevice(peer)
	release()
	if err != nil {
		return errors.Join(fmt.Errorf("pairing: add device: %w", err), writeFrame(c, frameSaveFailed, nil))
	}
	return writeFrame(c, frameDone, nil)
}

// miss counts a failed handshake against the code it used.
func (s *Service) miss(used string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.code != used {
		return
	}
	s.triesLeft--
	if s.triesLeft <= 0 {
		s.closeLocked()
	}
}

// Initiate pairs both devices using the peer's advertised name.
func (s *Service) Initiate(ctx context.Context, c net.Conn, peerSyncAddr, pairingCode, wantDeviceID string) (Info, error) {
	peer, err := s.Exchange(ctx, c, peerSyncAddr, pairingCode, wantDeviceID)
	if err != nil {
		return Info{}, err
	}
	if err := s.cfg.AddDevice(peer); err != nil {
		return Info{}, fmt.Errorf("pairing: add device: %w", err)
	}
	return peer, nil
}

// Exchange runs the initiator side on c, a connection to the pairing
// destination of the device whose sync address is peerSyncAddr. The caller
// saves the returned peer with its local settings after confirmation.
// A mismatched wantDeviceID stops the exchange before either side adds a device.
func (s *Service) Exchange(ctx context.Context, c net.Conn, peerSyncAddr, pairingCode, wantDeviceID string) (Info, error) {
	pairingCode, ok := code.Normalize(pairingCode)
	if !ok {
		return Info{}, ErrBadCode
	}
	peerSyncAddr = strings.ToLower(peerSyncAddr)
	if _, err := ratspeak.ParseDestinationHash(peerSyncAddr); err != nil {
		return Info{}, err
	}

	deadline := s.cfg.Now().Add(s.cfg.Timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = c.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = c.SetDeadline(time.Unix(1, 0)) })
	defer stop()

	ctxBytes := pairingContext(peerSyncAddr)
	sp, err := newSpake(s.cfg.Rand, true, pairingCode, ctxBytes)
	if err != nil {
		return Info{}, err
	}
	if _, err := c.Write(preface); err != nil {
		return Info{}, err
	}
	if err := writeFrame(c, frameShare, sp.share); err != nil {
		return Info{}, err
	}
	shareB, err := readFrame(c, frameShare)
	if err != nil {
		return Info{}, err
	}
	key, err := sp.finish(shareB, ctxBytes)
	if err != nil {
		return Info{}, err
	}
	if err := writeFrame(c, frameConfirm, mac(key, "confirm initiator")); err != nil {
		return Info{}, err
	}
	msg, err := readFrame(c, frameConfirm)
	if err != nil {
		return Info{}, err
	}
	if len(msg) < sha256.Size || !hmac.Equal(msg[:sha256.Size], mac(key, "confirm responder")) {
		return Info{}, ErrPeerUnverified
	}
	peer, err := open(key, "seal responder", msg[sha256.Size:])
	if err != nil {
		return Info{}, err
	}
	// The address that was dialed is the one that proved knowledge of the
	// code; do not let the peer name another.
	peer.SyncAddress = peerSyncAddr
	if wantDeviceID != "" && peer.DeviceID != wantDeviceID {
		return Info{}, ErrOtherDevice
	}

	sealed, err := seal(key, "seal initiator", s.cfg.Self())
	if err != nil {
		return Info{}, err
	}
	if err := writeFrame(c, frameInfo, sealed); err != nil {
		return Info{}, err
	}
	// The responder confirms only after saving the initiating device.
	done, err := readFrame(c, frameDone)
	if errors.Is(err, ErrRemoteSave) {
		return Info{}, err
	}
	if err != nil {
		return Info{}, fmt.Errorf("%w: %w", ErrUnconfirmed, err)
	}
	if len(done) != 0 {
		return Info{}, ErrUnconfirmed
	}
	return peer, nil
}

func pairingContext(responderSyncAddr string) []byte {
	return []byte("responder=" + strings.ToLower(responderSyncAddr))
}

func mac(key []byte, label string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(label))
	return m.Sum(nil)
}

// seal encrypts info under a key used for this one message.
func seal(key []byte, label string, info Info) ([]byte, error) {
	plain, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	aead, err := newAEAD(key, label)
	if err != nil {
		return nil, err
	}
	return aead.Seal(nil, make([]byte, aead.NonceSize()), plain, nil), nil
}

func open(key []byte, label string, sealed []byte) (Info, error) {
	aead, err := newAEAD(key, label)
	if err != nil {
		return Info{}, err
	}
	plain, err := aead.Open(nil, make([]byte, aead.NonceSize()), sealed, nil)
	if err != nil {
		return Info{}, errProtocol
	}
	var info Info
	if err := json.Unmarshal(plain, &info); err != nil {
		return Info{}, errProtocol
	}
	return cleanInfo(info)
}

func newAEAD(key []byte, label string) (cipher.AEAD, error) {
	block, err := aes.NewCipher(mac(key, label))
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// cleanInfo validates what a peer said about itself.
func cleanInfo(info Info) (Info, error) {
	deviceID, syncAddr, err := ratspeak.ParseID(ratspeak.FormatID(info.DeviceID, info.SyncAddress))
	if err != nil {
		return Info{}, fmt.Errorf("pairing: peer sent an invalid ID: %w", err)
	}
	return Info{DeviceID: deviceID, Name: ratspeak.CleanName(info.Name), SyncAddress: syncAddr}, nil
}

func writeFrame(w io.Writer, typ byte, payload []byte) error {
	if len(payload)+1 > maxFrame {
		return errProtocol
	}
	buf := make([]byte, 3, 3+len(payload))
	binary.BigEndian.PutUint16(buf, uint16(len(payload)+1))
	buf[2] = typ
	_, err := w.Write(append(buf, payload...))
	return err
}

// readFrame reads one frame of type want. The peer's refusals come back as
// errors.
func readFrame(r io.Reader, want byte) ([]byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(hdr[:]))
	if n < 1 || n > maxFrame {
		return nil, errProtocol
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	switch buf[0] {
	case want:
		return buf[1:], nil
	case frameClosed:
		return nil, ErrNotOpen
	case frameBusy:
		return nil, ErrBusy
	case frameWrong:
		return nil, ErrWrongCode
	case frameSaveFailed:
		if want == frameDone {
			return nil, ErrRemoteSave
		}
		return nil, errProtocol
	}
	return nil, errProtocol
}
