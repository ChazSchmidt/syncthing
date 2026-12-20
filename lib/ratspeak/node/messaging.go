// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"git.quad4.io/reticulum/Reticulum-Go/pkg/common"
	"git.quad4.io/reticulum/Reticulum-Go/pkg/identity"
	"git.quad4.io/reticulum/Reticulum-Go/protocols/pkg/lxmf"

	"github.com/syncthing/syncthing/lib/ratspeak"
)

const (
	// DefaultSendTimeout bounds finding the recipient when the caller's
	// context has no deadline.
	DefaultSendTimeout = time.Minute

	// A message from a sender we have not heard an announce from cannot
	// be checked until its identity is known. This many such messages are
	// held at once while the identity is looked up, for this long each.
	maxVerifying  = 8
	verifyTimeout = 30 * time.Second
)

// Message is a Ratspeak message received on the message address.
type Message struct {
	ID       string // message hash, hex
	From     string // sender's address, hex
	FromKey  []byte // sender's public key, when Verified
	Verified bool   // the signature was checked against FromKey
	Text     string
	Packed   []byte // the signed message as received
}

func (r *rnode) MessageAddress() string { return r.msgAddr }

func (r *rnode) SetMessageHandler(h func(Message)) {
	r.mu.Lock()
	r.onMessage = h
	r.mu.Unlock()
}

func (r *rnode) SetMessaging(on bool, name string) {
	r.mu.Lock()
	changed := on && !r.messaging
	r.messaging = on
	r.mu.Unlock()
	if !on {
		return
	}
	// The display name and "no stamp required", the form Ratspeak and
	// other LXMF clients read from an announce.
	appData, err := lxmf.EncodeAnnounceAppDataV5(ratspeak.CleanName(name), -1)
	if err != nil {
		appData = lxmf.EncodeAnnounceAppData(ratspeak.CleanName(name))
	}
	r.msgr.Destination().SetDefaultAppData(appData)
	if changed {
		if err := r.msgr.Destination().Announce(false, nil, nil); err != nil {
			slog.Debug("Ratspeak: announce of the message address failed", "error", err)
		}
	}
}

// SendMessage sends text as a single-packet Ratspeak message. The recipient
// must be reachable now; nothing is queued.
func (r *rnode) SendMessage(ctx context.Context, to, text string) error {
	if r.isClosed() {
		return ErrClosed
	}
	hash, err := ratspeak.ParseDestinationHash(strings.ToLower(to))
	if err != nil {
		return err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultSendTimeout)
		defer cancel()
	}
	if err := r.tr.AwaitPath(ctx, hash); err != nil {
		return fmt.Errorf("ratspeak: no path to %s: %w", to, err)
	}
	if _, err := r.recall(ctx, hash); err != nil {
		return fmt.Errorf("ratspeak: unknown identity for %s: %w", to, err)
	}
	msg, err := r.msgr.Compose(hash, "", text, nil)
	if err != nil {
		return err
	}
	if lxmf.NeedsDirectDelivery(msg) {
		return errors.New("ratspeak: message too long for one packet")
	}
	return r.msgr.Send(msg)
}

// onLXMF receives every message addressed to this device.
func (r *rnode) onLXMF(msg *lxmf.LXMessage, _ common.NetworkInterface) {
	if msg == nil || len(msg.SourceHash) != ratspeak.DestinationHashLen {
		return
	}
	if msg.SignatureValidated {
		r.deliver(msg)
		return
	}
	if msg.UnverifiedReason != lxmf.UnverifiedSourceUnknown || len(msg.Packed) <= ratspeak.DestinationHashLen {
		return
	}

	// Ask the network who the sender is, then check the signature.
	r.mu.Lock()
	if r.closed || r.verifying >= maxVerifying {
		r.mu.Unlock()
		return
	}
	r.verifying++
	r.mu.Unlock()
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer func() {
			r.mu.Lock()
			r.verifying--
			r.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(r.ctx, verifyTimeout)
		defer cancel()
		if err := r.tr.AwaitPath(ctx, msg.SourceHash); err != nil {
			return
		}
		if _, err := r.recall(ctx, msg.SourceHash); err != nil {
			return
		}
		checked, err := lxmf.UnpackFromBytes(msg.DestinationHash, msg.Packed[ratspeak.DestinationHashLen:], lxmf.RecallSource)
		if err != nil || checked == nil || !checked.SignatureValidated {
			return
		}
		r.deliver(checked)
	}()
}

func (r *rnode) deliver(msg *lxmf.LXMessage) {
	r.mu.Lock()
	h := r.onMessage
	r.mu.Unlock()
	if h == nil {
		return
	}
	id, err := identity.Recall(msg.SourceHash)
	if err != nil || id == nil {
		return
	}
	h(Message{
		ID:       hex.EncodeToString(msg.Hash),
		From:     hex.EncodeToString(msg.SourceHash),
		FromKey:  append([]byte(nil), id.GetPublicKey()...),
		Verified: true,
		Text:     msg.ContentString(),
		Packed:   append([]byte(nil), msg.Packed...),
	})
}
