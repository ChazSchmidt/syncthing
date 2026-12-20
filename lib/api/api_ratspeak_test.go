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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const (
	testRatAddr = "00112233445566778899aabbccddeeff"
	testRatDev  = "ABCDEFG-HIJKLMN-OPQRSTU-VWXYZ23-4567ABC-DEFGHIJ-KLMNOPQ-RSTUVWX"
)

type fakeRatspeakBackend struct {
	status RatspeakStatus
	err    error

	modeCalls []bool
	addID     string
	addName   string
	addCode   string
	pairOpen  []bool
	lockCalls []string
}

func (f *fakeRatspeakBackend) Status() RatspeakStatus { return f.status }

func (f *fakeRatspeakBackend) SetMode(_ context.Context, enabled bool) error {
	f.modeCalls = append(f.modeCalls, enabled)
	if f.err != nil {
		return f.err
	}
	f.status.Enabled = enabled
	return nil
}

func (f *fakeRatspeakBackend) AddDevice(_ context.Context, id, name, code string) (RatspeakDevice, error) {
	f.addID, f.addName, f.addCode = id, name, code
	if f.err != nil {
		return RatspeakDevice{}, f.err
	}
	return RatspeakDevice{DeviceID: testRatDev, Name: name, SyncAddress: testRatAddr, Paired: code != ""}, nil
}

func (f *fakeRatspeakBackend) SetPairing(open bool) (RatspeakPairing, error) {
	f.pairOpen = append(f.pairOpen, open)
	if f.err != nil {
		return RatspeakPairing{}, f.err
	}
	if !open {
		return RatspeakPairing{}, nil
	}
	return RatspeakPairing{Open: true, Code: "K7Q2M9", TriesLeft: 3}, nil
}

func (f *fakeRatspeakBackend) SetOwnerLock(enabled bool, owner string) error {
	f.lockCalls = append(f.lockCalls, fmt.Sprintf("%v %s", enabled, owner))
	if f.err != nil {
		return f.err
	}
	f.status.Owner.Enabled = enabled
	f.status.Owner.Address = owner
	return nil
}

func ratspeakDo(t *testing.T, h http.HandlerFunc, method, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/rest/ratspeak/x", strings.NewReader(body))
	rec := httptest.NewRecorder()
	h(rec, req)
	return rec
}

func ratspeakResponse(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	var fields map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

func TestRatspeakNoBackend(t *testing.T) {
	t.Parallel()

	s := &service{}
	handlers := map[string]http.HandlerFunc{
		"status":  s.getRatspeakStatus,
		"mode":    s.postRatspeakMode,
		"device":  s.postRatspeakDevice,
		"pairing": s.postRatspeakPairing,
		"owner":   s.postRatspeakOwner,
	}
	for name, h := range handlers {
		rec := ratspeakDo(t, h, http.MethodPost, `{}`)
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("%s: got %d, want 503", name, rec.Code)
		}
	}

	// Clearing the backend restores the 503.
	s.SetRatspeakBackend(&fakeRatspeakBackend{})
	if rec := ratspeakDo(t, s.getRatspeakStatus, http.MethodGet, ""); rec.Code != http.StatusOK {
		t.Fatalf("status with backend: got %d", rec.Code)
	}
	s.SetRatspeakBackend(nil)
	if rec := ratspeakDo(t, s.getRatspeakStatus, http.MethodGet, ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status after clearing backend: got %d", rec.Code)
	}
}

func TestRatspeakStatus(t *testing.T) {
	t.Parallel()

	fb := &fakeRatspeakBackend{status: RatspeakStatus{
		Enabled:     true,
		SyncAddress: testRatAddr,
		ID:          testRatDev + "@" + testRatAddr,
		Pairing:     RatspeakPairing{Open: true, Code: "K7Q2M9", TriesLeft: 3},
		Owner:       RatspeakOwner{Enabled: true, Address: testRatAddr, Approved: 2},
	}}
	s := &service{}
	s.SetRatspeakBackend(fb)

	rec := ratspeakDo(t, s.getRatspeakStatus, http.MethodGet, "")
	got := ratspeakResponse(t, rec)
	if got["id"] != testRatDev+"@"+testRatAddr || got["enabled"] != true {
		t.Fatalf("%v", got)
	}
	owner := got["owner"].(map[string]any)
	// An empty list, not null, so that clients can iterate.
	if w, ok := owner["waiting"].([]any); !ok || len(w) != 0 {
		t.Fatalf("waiting = %#v", owner["waiting"])
	}
	if got["pairing"].(map[string]any)["code"] != "K7Q2M9" {
		t.Fatalf("%v", got["pairing"])
	}
}

func TestRatspeakMode(t *testing.T) {
	t.Parallel()

	fb := &fakeRatspeakBackend{}
	s := &service{}
	s.SetRatspeakBackend(fb)

	for _, body := range []string{``, `{`, `{}`, `{"enabled":"yes"}`} {
		if rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, body); rec.Code != http.StatusBadRequest {
			t.Errorf("%q: got %d", body, rec.Code)
		}
	}
	if len(fb.modeCalls) != 0 {
		t.Fatalf("backend called for bad requests: %v", fb.modeCalls)
	}
	rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, `{"enabled":true}`)
	if ratspeakResponse(t, rec)["enabled"] != true {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}

	for err, want := range map[error]int{
		fmt.Errorf("%w: no", ErrRatspeakBadRequest):  http.StatusBadRequest,
		fmt.Errorf("%w: no", ErrRatspeakForbidden):   http.StatusForbidden,
		fmt.Errorf("%w: no", ErrRatspeakUnavailable): http.StatusServiceUnavailable,
		errors.New("something else"):                 http.StatusInternalServerError,
	} {
		fb.err = err
		if rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, `{"enabled":false}`); rec.Code != want {
			t.Errorf("%v: got %d, want %d", err, rec.Code, want)
		}
	}
}

func TestRatspeakDevice(t *testing.T) {
	t.Parallel()

	fb := &fakeRatspeakBackend{}
	s := &service{}
	s.SetRatspeakBackend(fb)
	id := testRatDev + "@" + testRatAddr

	body := fmt.Sprintf(`{"id":" %s@%s ","name":" Server ","code":"k7q 2m9"}`, strings.ToLower(testRatDev), strings.ToUpper(testRatAddr))
	rec := ratspeakDo(t, s.postRatspeakDevice, http.MethodPost, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	if fb.addID != id || fb.addName != "Server" || fb.addCode != "K7Q2M9" {
		t.Fatalf("backend got %q %q %q", fb.addID, fb.addName, fb.addCode)
	}
	if ratspeakResponse(t, rec)["paired"] != true {
		t.Fatalf("%s", rec.Body)
	}

	// Without a code the device is only added.
	rec = ratspeakDo(t, s.postRatspeakDevice, http.MethodPost, fmt.Sprintf(`{"id":%q}`, id))
	if fb.addCode != "" || ratspeakResponse(t, rec)["paired"] != false {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}

	fb.addID = ""
	for _, body := range []string{
		`{}`,
		fmt.Sprintf(`{"id":%q}`, testRatDev),
		fmt.Sprintf(`{"id":%q}`, testRatAddr),
		fmt.Sprintf(`{"id":"%s@abc"}`, testRatDev),
		fmt.Sprintf(`{"id":"bad id@%s"}`, testRatAddr),
		fmt.Sprintf(`{"id":%q,"code":"K7Q2M"}`, id),
		fmt.Sprintf(`{"id":%q,"code":"K7Q2M0"}`, id),
		fmt.Sprintf(`{"id":%q,"name":%q}`, id, strings.Repeat("x", 300)),
	} {
		if rec := ratspeakDo(t, s.postRatspeakDevice, http.MethodPost, body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: got %d", body, rec.Code)
		}
	}
	if fb.addID != "" {
		t.Fatal("backend called for a bad request")
	}
}

func TestRatspeakPairing(t *testing.T) {
	t.Parallel()

	fb := &fakeRatspeakBackend{}
	s := &service{}
	s.SetRatspeakBackend(fb)

	if rec := ratspeakDo(t, s.postRatspeakPairing, http.MethodPost, `{}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("got %d", rec.Code)
	}
	rec := ratspeakDo(t, s.postRatspeakPairing, http.MethodPost, `{"open":true}`)
	if ratspeakResponse(t, rec)["code"] != "K7Q2M9" {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	rec = ratspeakDo(t, s.postRatspeakPairing, http.MethodPost, `{"open":false}`)
	if ratspeakResponse(t, rec)["open"] != false {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	if len(fb.pairOpen) != 2 || !fb.pairOpen[0] || fb.pairOpen[1] {
		t.Fatalf("%v", fb.pairOpen)
	}
}

func TestRatspeakOwner(t *testing.T) {
	t.Parallel()

	fb := &fakeRatspeakBackend{}
	s := &service{}
	s.SetRatspeakBackend(fb)

	for _, body := range []string{`{}`, `{"enabled":true,"owner":"abc"}`, `{"enabled":true,"owner":"` + testRatDev + `"}`} {
		if rec := ratspeakDo(t, s.postRatspeakOwner, http.MethodPost, body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: got %d", body, rec.Code)
		}
	}
	rec := ratspeakDo(t, s.postRatspeakOwner, http.MethodPost, `{"enabled":true,"owner":" <`+strings.ToUpper(testRatAddr)+`> "}`)
	owner, ok := ratspeakResponse(t, rec)["owner"].(map[string]any)
	if !ok || owner["address"] != testRatAddr || owner["enabled"] != true {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	if rec := ratspeakDo(t, s.postRatspeakOwner, http.MethodPost, `{"enabled":true}`); rec.Code != http.StatusOK {
		t.Fatalf("got %d", rec.Code)
	}
	fb.err = fmt.Errorf("%w: only the owner", ErrRatspeakForbidden)
	if rec := ratspeakDo(t, s.postRatspeakOwner, http.MethodPost, `{"enabled":false}`); rec.Code != http.StatusForbidden {
		t.Fatalf("got %d", rec.Code)
	}
	want := []string{"true " + testRatAddr, "true ", "false "}
	if strings.Join(fb.lockCalls, "|") != strings.Join(want, "|") {
		t.Fatalf("%q", fb.lockCalls)
	}
}

func TestRatspeakBodyLimit(t *testing.T) {
	t.Parallel()

	s := &service{}
	s.SetRatspeakBackend(&fakeRatspeakBackend{})
	body := `{"enabled":true,"x":"` + strings.Repeat("a", maxRatspeakRequestSize) + `"}`
	if rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, body); rec.Code != http.StatusBadRequest {
		t.Fatalf("got %d", rec.Code)
	}
}
