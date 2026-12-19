// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package mode

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/protocol"
)

var device1, device2 protocol.DeviceID

func init() {
	device1, _ = protocol.DeviceIDFromString("AIR6LPZ7K4PTTUXQSMUUCPQ5YWOEDFIIQJUG7772YQXXR5YD6AWQ")
	device2, _ = protocol.DeviceIDFromString("GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY")
}

// startWrapper mirrors the helper in lib/config tests: Modify only returns
// once Serve has handled the change.
func startWrapper(t *testing.T, cfg config.Configuration) (config.Wrapper, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.xml")
	w := config.Wrap(path, cfg, device1, events.NoopLogger)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.Serve(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return w, dir
}

func defaultConfig() config.Configuration {
	return config.New(device1)
}

func readState(t *testing.T, path string) State {
	t.Helper()
	bs, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var st State
	if err := json.Unmarshal(bs, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestEnableSetsOptionsAndSavesPrevious(t *testing.T) {
	w, dir := startWrapper(t, defaultConfig())
	m := New(w)

	if got := m.StatePath(); got != filepath.Join(dir, StateFileName) {
		t.Fatalf("state path %q, want it next to config.xml", got)
	}
	if on, err := m.Enabled(); err != nil || on {
		t.Fatalf("Enabled() = %v, %v before Enable", on, err)
	}

	if err := m.Enable(); err != nil {
		t.Fatal(err)
	}

	opts := w.Options()
	if opts.GlobalAnnEnabled || opts.LocalAnnEnabled || opts.RelaysEnabled || opts.NATEnabled {
		t.Errorf("options not all off: global=%v local=%v relays=%v nat=%v",
			opts.GlobalAnnEnabled, opts.LocalAnnEnabled, opts.RelaysEnabled, opts.NATEnabled)
	}
	if !slices.Contains(opts.RawListenAddresses, ListenAddress) {
		t.Errorf("listen addresses %v lack %q", opts.RawListenAddresses, ListenAddress)
	}
	if !slices.Contains(opts.RawListenAddresses, "default") {
		t.Errorf("existing listen address removed: %v", opts.RawListenAddresses)
	}

	st := readState(t, m.StatePath())
	if !st.Enabled || st.Previous == nil {
		t.Fatalf("state %+v, want enabled with previous values", st)
	}
	want := Saved{
		GlobalAnnounceEnabled: true,
		LocalAnnounceEnabled:  true,
		RelaysEnabled:         true,
		NATEnabled:            true,
		ListenAddressAdded:    true,
	}
	if *st.Previous != want {
		t.Errorf("previous %+v, want %+v", *st.Previous, want)
	}

	if on, err := m.Enabled(); err != nil || !on {
		t.Errorf("Enabled() = %v, %v after Enable", on, err)
	}

	if _, err := os.Stat(w.ConfigPath()); err != nil {
		t.Errorf("config not saved: %v", err)
	}
}

func TestDisableRestoresPreviousValues(t *testing.T) {
	cfg := defaultConfig()
	// Non-default starting values, to show they are restored and not reset
	// to defaults.
	cfg.Options.RelaysEnabled = false
	cfg.Options.LocalAnnEnabled = false
	cfg.Options.RawListenAddresses = []string{"tcp://0.0.0.0:22001"}
	w, _ := startWrapper(t, cfg)
	m := New(w)

	if err := m.Enable(); err != nil {
		t.Fatal(err)
	}
	if err := m.Disable(); err != nil {
		t.Fatal(err)
	}

	opts := w.Options()
	if !opts.GlobalAnnEnabled || opts.LocalAnnEnabled || opts.RelaysEnabled || !opts.NATEnabled {
		t.Errorf("not restored: global=%v local=%v relays=%v nat=%v",
			opts.GlobalAnnEnabled, opts.LocalAnnEnabled, opts.RelaysEnabled, opts.NATEnabled)
	}
	if !slices.Equal(opts.RawListenAddresses, []string{"tcp://0.0.0.0:22001"}) {
		t.Errorf("listen addresses %v, want original", opts.RawListenAddresses)
	}

	st := readState(t, m.StatePath())
	if st.Enabled || st.Previous != nil {
		t.Errorf("state %+v, want disabled with no saved values", st)
	}
}

func TestDisableKeepsPreexistingRatListenAddress(t *testing.T) {
	cfg := defaultConfig()
	cfg.Options.RawListenAddresses = []string{"default", ListenAddress}
	w, _ := startWrapper(t, cfg)
	m := New(w)

	if err := m.Enable(); err != nil {
		t.Fatal(err)
	}
	if n := countOf(w.Options().RawListenAddresses, ListenAddress); n != 1 {
		t.Errorf("%q listed %d times", ListenAddress, n)
	}
	if err := m.Disable(); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(w.Options().RawListenAddresses, ListenAddress) {
		t.Errorf("pre-existing %q removed", ListenAddress)
	}
}

func TestEnableTwiceKeepsOriginalValues(t *testing.T) {
	w, _ := startWrapper(t, defaultConfig())
	m := New(w)

	if err := m.Enable(); err != nil {
		t.Fatal(err)
	}
	// Relays are turned back on while the mode is on. A second Enable must
	// turn them off without saving "off" as the value to restore.
	waiter, err := w.Modify(func(cfg *config.Configuration) { cfg.Options.RelaysEnabled = true })
	if err != nil {
		t.Fatal(err)
	}
	waiter.Wait()

	if err := m.Enable(); err != nil {
		t.Fatal(err)
	}
	if w.Options().RelaysEnabled {
		t.Error("relays still enabled after second Enable")
	}
	st := readState(t, m.StatePath())
	if !st.Previous.GlobalAnnounceEnabled || !st.Previous.RelaysEnabled {
		t.Errorf("second Enable overwrote saved values: %+v", *st.Previous)
	}

	if err := m.Disable(); err != nil {
		t.Fatal(err)
	}
	if !w.Options().GlobalAnnEnabled {
		t.Error("global announce not restored")
	}
}

func TestStateSurvivesNewManager(t *testing.T) {
	w, _ := startWrapper(t, defaultConfig())
	if err := New(w).Enable(); err != nil {
		t.Fatal(err)
	}

	// A fresh Manager, as after a restart, restores from the file.
	m2 := New(w)
	if on, err := m2.Enabled(); err != nil || !on {
		t.Fatalf("Enabled() = %v, %v from a new Manager", on, err)
	}
	if err := m2.Disable(); err != nil {
		t.Fatal(err)
	}
	opts := w.Options()
	if !opts.GlobalAnnEnabled || !opts.LocalAnnEnabled || !opts.RelaysEnabled || !opts.NATEnabled {
		t.Error("values not restored by a new Manager")
	}
	if slices.Contains(opts.RawListenAddresses, ListenAddress) {
		t.Errorf("%q not removed", ListenAddress)
	}
}

func TestDisableWhenOffIsNoop(t *testing.T) {
	w, _ := startWrapper(t, defaultConfig())
	m := New(w)
	before := w.RawCopy()
	if err := m.Disable(); err != nil {
		t.Fatal(err)
	}
	after := w.RawCopy()
	if before.Options.GlobalAnnEnabled != after.Options.GlobalAnnEnabled ||
		!slices.Equal(before.Options.RawListenAddresses, after.Options.RawListenAddresses) {
		t.Error("Disable changed config while mode was off")
	}
	if _, err := os.Stat(m.StatePath()); !os.IsNotExist(err) {
		t.Errorf("state file created by no-op Disable: %v", err)
	}
}

func TestCorruptStateRefusesToChangeConfig(t *testing.T) {
	w, _ := startWrapper(t, defaultConfig())
	m := New(w)
	if err := os.WriteFile(m.StatePath(), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := m.Enable(); err == nil {
		t.Error("Enable succeeded with a corrupt state file")
	}
	if err := m.Disable(); err == nil {
		t.Error("Disable succeeded with a corrupt state file")
	}
	if !w.Options().GlobalAnnEnabled {
		t.Error("config changed despite the error")
	}
}

func TestVerifyDefaultConfig(t *testing.T) {
	fs := Verify(defaultConfig())
	if !ContactsSyncthingServers(fs) {
		t.Fatal("default config should contact Syncthing servers")
	}
	if Compliant(fs) {
		t.Fatal("default config reported compliant")
	}
	for _, setting := range []string{"globalAnnounceEnabled", "relaysEnabled", "natEnabled", "localAnnounceEnabled", "listenAddresses"} {
		if findSetting(fs, setting) == nil {
			t.Errorf("no finding for %s", setting)
		}
	}
	if f := findSetting(fs, "globalAnnounceEnabled"); f != nil && !slices.Contains(f.Hosts, "discovery-lookup.syncthing.net") {
		t.Errorf("global discovery hosts %v", f.Hosts)
	}
	if f := findSetting(fs, "relaysEnabled"); f != nil && !slices.Contains(f.Hosts, "relays.syncthing.net") {
		t.Errorf("relay hosts %v", f.Hosts)
	}
}

func TestVerifyAfterApply(t *testing.T) {
	cfg := defaultConfig()
	Apply(&cfg.Options)
	fs := Verify(cfg)
	if ContactsSyncthingServers(fs) {
		t.Errorf("server findings after Apply: %+v", fs)
	}
	if !Compliant(fs) {
		t.Errorf("not compliant after Apply: %+v", fs)
	}
	// Defaults leave crash reports and upgrade checks on; those are
	// advisory only.
	if findSetting(fs, "crashReportingEnabled") == nil {
		t.Error("expected advisory for crash reporting")
	}
}

func TestVerifyDeviceAddresses(t *testing.T) {
	cfg := defaultConfig()
	Apply(&cfg.Options)
	cfg.Devices = append(cfg.Devices,
		config.DeviceConfiguration{DeviceID: device2, Name: "b", Addresses: []string{
			"dynamic",
			"rat://0123456789abcdef0123456789abcdef",
			"relay://relay.example.org:22067/?id=X",
			"tcp://192.0.2.10:22000",
		}},
	)
	fs := Verify(cfg)
	var paths, servers int
	for _, f := range fs {
		if f.Setting != "devices[b].addresses" {
			continue
		}
		switch f.Severity {
		case SeverityPath:
			paths++
			if !slices.Contains(f.Hosts, "192.0.2.10") {
				t.Errorf("hosts %v", f.Hosts)
			}
		case SeverityServer:
			servers++
		}
	}
	if paths != 1 || servers != 0 {
		t.Errorf("got %d path and %d server findings for device b, want 1 and 0 (relays off)", paths, servers)
	}

	cfg.Options.RelaysEnabled = true
	if !ContactsSyncthingServers(Verify(cfg)) {
		t.Error("relay device address with relays on should count as server contact")
	}
}

func TestVerifyStunNeedsNAT(t *testing.T) {
	cfg := defaultConfig()
	Apply(&cfg.Options)
	cfg.Options.NATEnabled = true
	f := findSetting(Verify(cfg), "natEnabled")
	if f == nil || f.Severity != SeverityServer {
		t.Fatalf("finding %+v, want STUN server finding", f)
	}
}

func findSetting(fs []Finding, setting string) *Finding {
	for i := range fs {
		if fs[i].Setting == setting {
			return &fs[i]
		}
	}
	return nil
}

func countOf(ss []string, s string) int {
	n := 0
	for _, v := range ss {
		if v == s {
			n++
		}
	}
	return n
}
