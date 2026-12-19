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

type fakeRatspeakBackend struct {
	status  RatspeakStatus
	pending []RatspeakRequest
	paired  []RatspeakPairedDevice
	err     error

	modeCalls    []bool
	passcodes    []string
	pinErr       *RatspeakPINError
	pairAddr     string
	pairName     string
	approveID    string
	approveCode  string
	deniedID     string
	approveCalls int
}

func (f *fakeRatspeakBackend) Status() RatspeakStatus { return f.status }

func (f *fakeRatspeakBackend) SetMode(_ context.Context, enabled bool, passcode []byte) error {
	f.modeCalls = append(f.modeCalls, enabled)
	f.passcodes = append(f.passcodes, string(passcode))
	if f.pinErr != nil && len(passcode) == 0 {
		return f.pinErr
	}
	if f.err != nil {
		return f.err
	}
	f.status.Enabled = enabled
	return nil
}

func (f *fakeRatspeakBackend) RequestPair(_ context.Context, addr, name string) (RatspeakRequest, error) {
	f.pairAddr, f.pairName = addr, name
	if f.err != nil {
		return RatspeakRequest{}, f.err
	}
	return RatspeakRequest{ID: "req1", Direction: RatspeakOutgoing, PeerAddress: addr, PeerName: name}, nil
}

func (f *fakeRatspeakBackend) Pending() []RatspeakRequest { return f.pending }

func (f *fakeRatspeakBackend) Approve(_ context.Context, id, code string) error {
	f.approveCalls++
	f.approveID, f.approveCode = id, code
	return f.err
}

func (f *fakeRatspeakBackend) Deny(id string) error {
	f.deniedID = id
	return f.err
}

func (f *fakeRatspeakBackend) Paired() []RatspeakPairedDevice { return f.paired }

func ratspeakDo(t *testing.T, h http.HandlerFunc, method, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/rest/ratspeak/x", strings.NewReader(body))
	rec := httptest.NewRecorder()
	h(rec, req)
	return rec
}

func TestRatspeakNoBackend(t *testing.T) {
	t.Parallel()

	s := &service{}
	handlers := map[string]http.HandlerFunc{
		"status":  s.getRatspeakStatus,
		"pending": s.getRatspeakPending,
		"paired":  s.getRatspeakPaired,
		"mode":    s.postRatspeakMode,
		"pair":    s.postRatspeakPair,
		"approve": s.postRatspeakApprove,
		"deny":    s.postRatspeakDeny,
	}
	for name, h := range handlers {
		rec := ratspeakDo(t, h, http.MethodPost, `{}`)
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("%s: got %d, want 503", name, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "not available") {
			t.Errorf("%s: unexpected body %q", name, rec.Body.String())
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

func TestRatspeakStatusAndLists(t *testing.T) {
	t.Parallel()

	valid := true
	fb := &fakeRatspeakBackend{
		status: RatspeakStatus{
			Enabled:        true,
			CoreReachable:  true,
			PrimaryAddress: strings.Repeat("ab", 16),
			SyncAddress:    strings.Repeat("cd", 16),
			IdentitySource: RatspeakIdentityDerived,
		},
	}
	s := &service{}
	s.SetRatspeakBackend(fb)

	rec := ratspeakDo(t, s.getRatspeakStatus, http.MethodGet, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
	var st RatspeakStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if st != fb.status {
		t.Errorf("status: got %+v, want %+v", st, fb.status)
	}

	// Nil slices are sent as empty JSON arrays.
	for name, h := range map[string]http.HandlerFunc{"pending": s.getRatspeakPending, "paired": s.getRatspeakPaired} {
		rec := ratspeakDo(t, h, http.MethodGet, "")
		if got := strings.TrimSpace(rec.Body.String()); got != "[]" {
			t.Errorf("%s: got %q, want []", name, got)
		}
	}

	fb.pending = []RatspeakRequest{{ID: "r1", Direction: RatspeakIncoming, PeerName: "laptop", SignatureValid: &valid}, {ID: "r2"}}
	fb.paired = []RatspeakPairedDevice{{DeviceID: "dev", Name: "laptop"}}

	rec = ratspeakDo(t, s.getRatspeakPending, http.MethodGet, "")
	var pending []RatspeakRequest
	if err := json.Unmarshal(rec.Body.Bytes(), &pending); err != nil {
		t.Fatal(err)
	}
	if len(pending) != 2 || pending[0].ID != "r1" || pending[0].SignatureValid == nil || !*pending[0].SignatureValid || pending[1].SignatureValid != nil {
		t.Errorf("pending: got %+v", pending)
	}
	// signatureValid is always present, as null when unknown.
	if !strings.Contains(rec.Body.String(), `"signatureValid": null`) {
		t.Errorf("pending: expected explicit null signatureValid in %s", rec.Body.String())
	}

	rec = ratspeakDo(t, s.getRatspeakPaired, http.MethodGet, "")
	var paired []RatspeakPairedDevice
	if err := json.Unmarshal(rec.Body.Bytes(), &paired); err != nil {
		t.Fatal(err)
	}
	if len(paired) != 1 || paired[0].Name != "laptop" {
		t.Errorf("paired: got %+v", paired)
	}
}

func TestRatspeakMode(t *testing.T) {
	t.Parallel()

	fb := &fakeRatspeakBackend{}
	s := &service{}
	s.SetRatspeakBackend(fb)

	rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, `{"enabled": true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("enable: got %d: %s", rec.Code, rec.Body)
	}
	var st RatspeakStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if !st.Enabled {
		t.Error("enable: returned status not enabled")
	}

	rec = ratspeakDo(t, s.postRatspeakMode, http.MethodPost, `{"enabled": false}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("disable: got %d", rec.Code)
	}
	if len(fb.modeCalls) != 2 || !fb.modeCalls[0] || fb.modeCalls[1] {
		t.Errorf("mode calls: got %v", fb.modeCalls)
	}

	for _, body := range []string{``, `{}`, `{"enabled": "yes"}`, `not json`} {
		if rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, body); rec.Code != http.StatusBadRequest {
			t.Errorf("body %q: got %d, want 400", body, rec.Code)
		}
	}
	if len(fb.modeCalls) != 2 {
		t.Errorf("backend called on bad input: %v", fb.modeCalls)
	}

	fb.err = errors.New("config locked")
	if rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, `{"enabled": true}`); rec.Code != http.StatusInternalServerError {
		t.Errorf("backend error: got %d, want 500", rec.Code)
	}
}

func TestRatspeakModePIN(t *testing.T) {
	t.Parallel()

	two := 2
	fb := &fakeRatspeakBackend{pinErr: &RatspeakPINError{Message: "Enter this identity's PIN", TriesLeft: &two}}
	s := &service{}
	s.SetRatspeakBackend(fb)

	rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, `{"enabled": true}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("no PIN: got %d", rec.Code)
	}
	var body struct {
		Error       string `json:"error"`
		PINRequired bool   `json:"pinRequired"`
		TriesLeft   *int   `json:"triesLeft"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body %q: %v", rec.Body, err)
	}
	if !body.PINRequired || body.Error != "Enter this identity's PIN" || body.TriesLeft == nil || *body.TriesLeft != 2 {
		t.Errorf("body = %+v", body)
	}

	// The passcode reaches the backend, also with escapes; it is not
	// passed when turning the mode off.
	for _, tc := range []struct{ body, want string }{
		{`{"enabled": true, "passcode": "123456"}`, "123456"},
		{`{"enabled": true, "passcode": "12\"34"}`, `12"34`},
		{`{"enabled": false, "passcode": "123456"}`, ""},
		{`{"enabled": true, "passcode": null}`, ""},
	} {
		fb.passcodes = nil
		rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, tc.body)
		if len(fb.passcodes) != 1 || fb.passcodes[0] != tc.want {
			t.Errorf("%s: passcodes %q (status %d)", tc.body, fb.passcodes, rec.Code)
		}
	}

	long := `{"enabled": true, "passcode": "` + strings.Repeat("1", maxRatspeakPasscodeLen+1) + `"}`
	fb.passcodes = nil
	if rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, long); rec.Code != http.StatusBadRequest || len(fb.passcodes) != 0 {
		t.Errorf("long passcode: got %d", rec.Code)
	}
	if rec := ratspeakDo(t, s.postRatspeakMode, http.MethodPost, `{"enabled": true, "passcode": 1234}`); rec.Code != http.StatusBadRequest {
		t.Errorf("numeric passcode: got %d", rec.Code)
	}
	if !errors.Is(fb.pinErr, ErrRatspeakBadRequest) {
		t.Error("PIN error is not a bad request")
	}
}

func TestRatspeakPair(t *testing.T) {
	t.Parallel()

	addr := "0123456789abcdef0123456789abcdef"
	cases := []struct {
		body     string
		code     int
		wantAddr string
		wantName string
	}{
		{`{"address": "` + addr + `", "name": "Laptop"}`, http.StatusOK, addr, "Laptop"},
		{`{"address": " <` + strings.ToUpper(addr) + `> ", "name": "  Laptop  "}`, http.StatusOK, addr, "Laptop"},
		{`{"address": "` + addr[:31] + `", "name": "Laptop"}`, http.StatusBadRequest, "", ""},
		{`{"address": "` + addr + `0", "name": "Laptop"}`, http.StatusBadRequest, "", ""},
		{`{"address": "` + strings.Repeat("g", 32) + `", "name": "Laptop"}`, http.StatusBadRequest, "", ""},
		{`{"address": "` + addr + `", "name": ""}`, http.StatusBadRequest, "", ""},
		{`{"address": "` + addr + `", "name": "a\nb"}`, http.StatusBadRequest, "", ""},
		{`{"address": "` + addr + `", "name": "` + strings.Repeat("x", 65) + `"}`, http.StatusBadRequest, "", ""},
		{`{"name": "Laptop"}`, http.StatusBadRequest, "", ""},
	}
	for i, tc := range cases {
		fb := &fakeRatspeakBackend{}
		s := &service{}
		s.SetRatspeakBackend(fb)
		rec := ratspeakDo(t, s.postRatspeakPair, http.MethodPost, tc.body)
		if rec.Code != tc.code {
			t.Errorf("case %d: got %d, want %d: %s", i, rec.Code, tc.code, rec.Body)
			continue
		}
		if fb.pairAddr != tc.wantAddr || fb.pairName != tc.wantName {
			t.Errorf("case %d: backend got (%q, %q), want (%q, %q)", i, fb.pairAddr, fb.pairName, tc.wantAddr, tc.wantName)
		}
		if tc.code == http.StatusOK {
			var req RatspeakRequest
			if err := json.Unmarshal(rec.Body.Bytes(), &req); err != nil {
				t.Fatal(err)
			}
			if req.ID != "req1" || req.Direction != RatspeakOutgoing {
				t.Errorf("case %d: got %+v", i, req)
			}
		}
	}

	fb := &fakeRatspeakBackend{err: fmt.Errorf("core: %w", ErrRatspeakUnavailable)}
	s := &service{}
	s.SetRatspeakBackend(fb)
	rec := ratspeakDo(t, s.postRatspeakPair, http.MethodPost, `{"address": "`+addr+`", "name": "Laptop"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("unavailable: got %d, want 503", rec.Code)
	}
}

func TestRatspeakApprove(t *testing.T) {
	t.Parallel()

	cases := []struct {
		body     string
		code     int
		wantCode string
	}{
		{`{"id": "r1", "code": "K7Q2XM"}`, http.StatusOK, "K7Q2XM"},
		{`{"id": "r1", "code": "k7q-2xm"}`, http.StatusOK, "K7Q2XM"},
		{`{"id": "r1", "code": " k7q 2xm "}`, http.StatusOK, "K7Q2XM"},
		{`{"id": "r1", "code": "IOL2XM"}`, http.StatusOK, "1012XM"},
		{`{"id": "r1", "code": "K7Q2X"}`, http.StatusBadRequest, ""},
		{`{"id": "r1", "code": "K7Q2XMM"}`, http.StatusBadRequest, ""},
		{`{"id": "r1", "code": "K7Q2XU"}`, http.StatusBadRequest, ""},
		{`{"id": "r1", "code": "K7Q2X!"}`, http.StatusBadRequest, ""},
		{`{"id": "", "code": "K7Q2XM"}`, http.StatusBadRequest, ""},
		{`{"id": "a b", "code": "K7Q2XM"}`, http.StatusBadRequest, ""},
		{`{"code": "K7Q2XM"}`, http.StatusBadRequest, ""},
	}
	for i, tc := range cases {
		fb := &fakeRatspeakBackend{}
		s := &service{}
		s.SetRatspeakBackend(fb)
		rec := ratspeakDo(t, s.postRatspeakApprove, http.MethodPost, tc.body)
		if rec.Code != tc.code {
			t.Errorf("case %d: got %d, want %d: %s", i, rec.Code, tc.code, rec.Body)
			continue
		}
		if tc.code == http.StatusOK && (fb.approveID != "r1" || fb.approveCode != tc.wantCode) {
			t.Errorf("case %d: backend got (%q, %q)", i, fb.approveID, fb.approveCode)
		}
		if tc.code != http.StatusOK && fb.approveCalls != 0 {
			t.Errorf("case %d: backend called on bad input", i)
		}
	}

	errCases := []struct {
		err  error
		code int
	}{
		{fmt.Errorf("wrong code, 2 attempts left: %w", ErrRatspeakBadRequest), http.StatusBadRequest},
		{fmt.Errorf("request r1: %w", ErrRatspeakNotFound), http.StatusNotFound},
		{fmt.Errorf("core: %w", ErrRatspeakUnavailable), http.StatusServiceUnavailable},
		{errors.New("disk full"), http.StatusInternalServerError},
	}
	for _, tc := range errCases {
		fb := &fakeRatspeakBackend{err: tc.err}
		s := &service{}
		s.SetRatspeakBackend(fb)
		rec := ratspeakDo(t, s.postRatspeakApprove, http.MethodPost, `{"id": "r1", "code": "K7Q2XM"}`)
		if rec.Code != tc.code {
			t.Errorf("%v: got %d, want %d", tc.err, rec.Code, tc.code)
		}
		if !strings.Contains(rec.Body.String(), tc.err.Error()) {
			t.Errorf("%v: body %q lacks error text", tc.err, rec.Body)
		}
	}
}

func TestRatspeakDeny(t *testing.T) {
	t.Parallel()

	fb := &fakeRatspeakBackend{}
	s := &service{}
	s.SetRatspeakBackend(fb)

	if rec := ratspeakDo(t, s.postRatspeakDeny, http.MethodPost, `{"id": "r1"}`); rec.Code != http.StatusOK {
		t.Fatalf("deny: got %d", rec.Code)
	}
	if fb.deniedID != "r1" {
		t.Errorf("deny: backend got %q", fb.deniedID)
	}
	if rec := ratspeakDo(t, s.postRatspeakDeny, http.MethodPost, `{}`); rec.Code != http.StatusBadRequest {
		t.Errorf("deny without id: got %d, want 400", rec.Code)
	}

	fb.err = fmt.Errorf("request r9: %w", ErrRatspeakNotFound)
	if rec := ratspeakDo(t, s.postRatspeakDeny, http.MethodPost, `{"id": "r9"}`); rec.Code != http.StatusNotFound {
		t.Errorf("deny unknown: got %d, want 404", rec.Code)
	}
}

// TestRatspeakRoutes checks that the routes are registered and use the
// normal API authentication.
func TestRatspeakRoutes(t *testing.T) {
	t.Parallel()

	baseURL := startHTTP(t, apiCfg)
	cli := &http.Client{}

	routes := []struct{ method, path string }{
		{http.MethodGet, "/rest/ratspeak/status"},
		{http.MethodGet, "/rest/ratspeak/pending"},
		{http.MethodGet, "/rest/ratspeak/paired"},
		{http.MethodPost, "/rest/ratspeak/mode"},
		{http.MethodPost, "/rest/ratspeak/pair"},
		{http.MethodPost, "/rest/ratspeak/approve"},
		{http.MethodPost, "/rest/ratspeak/deny"},
	}
	for _, rt := range routes {
		for _, withKey := range []bool{false, true} {
			req, err := http.NewRequest(rt.method, baseURL+rt.path, strings.NewReader(`{}`))
			if err != nil {
				t.Fatal(err)
			}
			if withKey {
				req.Header.Set("X-API-Key", testAPIKey)
			}
			resp, err := cli.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			// No backend is set by startHTTP, so an authorized request
			// reaches the handler and gets 503.
			want := http.StatusForbidden
			if withKey {
				want = http.StatusServiceUnavailable
			}
			if resp.StatusCode != want {
				t.Errorf("%s %s (key=%v): got %d, want %d", rt.method, rt.path, withKey, resp.StatusCode, want)
			}
		}
	}
}
