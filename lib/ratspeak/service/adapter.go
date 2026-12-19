// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package service

import (
	"errors"
	"strings"
	"time"

	"github.com/syncthing/syncthing/lib/api"
	"github.com/syncthing/syncthing/lib/ratspeak/coreclient"
	"github.com/syncthing/syncthing/lib/ratspeak/pairing"
)

// apiError carries an API status sentinel (api.ErrRatspeak*) next to the
// error it classifies, without changing the message.
type apiError struct {
	kind error
	err  error
}

func (e *apiError) Error() string   { return e.err.Error() }
func (e *apiError) Unwrap() []error { return []error{e.kind, e.err} }

func classify(kind, err error) error {
	if err == nil {
		return nil
	}
	return &apiError{kind: kind, err: err}
}

func unavailable(err error) error { return classify(api.ErrRatspeakUnavailable, err) }

func badRequest(msg string) error { return classify(api.ErrRatspeakBadRequest, errors.New(msg)) }

var errNotRunning = unavailable(errors.New("ratspeak: mode is off or Ratspeak Core is not connected"))

// pairingError maps a pairing error to an API status.
func pairingError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, pairing.ErrNotFound):
		return classify(api.ErrRatspeakNotFound, err)
	case errors.Is(err, pairing.ErrExpired),
		errors.Is(err, pairing.ErrWrongCode),
		errors.Is(err, pairing.ErrTooManyAttempts),
		errors.Is(err, pairing.ErrBadAddress),
		errors.Is(err, pairing.ErrSelf),
		errors.Is(err, pairing.ErrBusy):
		return classify(api.ErrRatspeakBadRequest, err)
	case errors.Is(err, coreclient.ErrClosed):
		return classify(api.ErrRatspeakUnavailable, err)
	}
	var re *coreclient.RemoteError
	if errors.As(err, &re) {
		return classify(api.ErrRatspeakUnavailable, err)
	}
	return err
}

func rfc3339(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// toAPIRequest maps a pairing request. Core does not report signature
// validity, so SignatureValid stays nil for unverified requests and for
// outgoing requests (the ack has not arrived yet).
func toAPIRequest(r pairing.Request) api.RatspeakRequest {
	out := api.RatspeakRequest{
		ID:          r.ID,
		Direction:   api.RatspeakOutgoing,
		PeerAddress: r.PeerAddress,
		PeerName:    r.PeerName,
		DeviceID:    r.PeerDeviceID,
		Created:     rfc3339(r.Created),
		Expires:     rfc3339(r.Expires),
	}
	if r.Direction == pairing.Incoming {
		out.Direction = api.RatspeakIncoming
		out.AttemptsLeft = max(pairing.MaxWrongCodes-r.WrongCodes, 0)
		if !r.SignatureUnverified {
			valid := true
			out.SignatureValid = &valid
		}
	}
	return out
}

func toAPIRequests(rs []pairing.Request) []api.RatspeakRequest {
	out := make([]api.RatspeakRequest, len(rs))
	for i, r := range rs {
		out[i] = toAPIRequest(r)
	}
	return out
}

// toAPIPaired maps paired devices. syncAddr returns a device's current
// rat:// destination hash from the Syncthing config, or "".
func toAPIPaired(ps []pairing.PairedDevice, syncAddr func(deviceID string) string) []api.RatspeakPairedDevice {
	out := make([]api.RatspeakPairedDevice, len(ps))
	for i, p := range ps {
		out[i] = api.RatspeakPairedDevice{
			DeviceID:    p.DeviceID,
			Name:        p.Name,
			PeerAddress: p.PeerAddress,
			Paired:      rfc3339(p.Paired),
		}
		if syncAddr != nil {
			out[i].SyncAddress = syncAddr(p.DeviceID)
		}
	}
	return out
}

// ratHash returns the destination hash of the first rat:// address.
func ratHash(addrs []string) string {
	const prefix = "rat://"
	for _, a := range addrs {
		if h, ok := strings.CutPrefix(a, prefix); ok && h != "local" {
			return h
		}
	}
	return ""
}
