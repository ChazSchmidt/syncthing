// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package mode switches Syncthing in and out of Ratspeak mode.
//
// Ratspeak mode turns off global discovery, local discovery, relays and NAT
// traversal, and adds the "rat://local" listen address so that peers are reached
// only over Reticulum. The option values in effect before the switch are saved
// to a small JSON file next to config.xml so that turning the mode off
// restores them, also after a restart.
package mode

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/syncthing/syncthing/lib/config"
)

const (
	// ListenAddress is the listen address that means "listen on this
	// device's sync destination". It must match connections.RatListenAddress.
	ListenAddress = "rat://local"

	// StateFileName is the name of the state file, kept in the same
	// directory as config.xml.
	StateFileName = "ratspeak-mode.json"

	stateVersion = 1
)

// Saved holds the option values in effect before Ratspeak mode was turned
// on. The JSON names match Syncthing's REST names for the same options.
type Saved struct {
	GlobalAnnounceEnabled bool `json:"globalAnnounceEnabled"`
	LocalAnnounceEnabled  bool `json:"localAnnounceEnabled"`
	RelaysEnabled         bool `json:"relaysEnabled"`
	NATEnabled            bool `json:"natEnabled"`
	// ListenAddressAdded is true if Ratspeak mode added ListenAddress to the
	// listen addresses, so that turning it off removes it again. An entry
	// that was there before is left alone.
	ListenAddressAdded bool `json:"listenAddressAdded"`
}

// State is the content of the state file.
type State struct {
	Version   int       `json:"version"`
	Enabled   bool      `json:"enabled"`
	ChangedAt time.Time `json:"changedAt"`
	// Previous is set while Enabled is true.
	Previous *Saved `json:"previous,omitempty"`
}

// Manager turns Ratspeak mode on and off for one config wrapper. The
// wrapper's Serve loop must be running, as for any other Modify call.
type Manager struct {
	cfg       config.Wrapper
	statePath string
	mut       sync.Mutex
	now       func() time.Time
}

// New returns a Manager that keeps its state file next to the wrapper's
// config file.
func New(cfg config.Wrapper) *Manager {
	return NewWithStatePath(cfg, filepath.Join(filepath.Dir(cfg.ConfigPath()), StateFileName))
}

// NewWithStatePath returns a Manager that keeps its state in the given file.
func NewWithStatePath(cfg config.Wrapper, statePath string) *Manager {
	return &Manager{cfg: cfg, statePath: statePath, now: time.Now}
}

// StatePath returns the path of the state file.
func (m *Manager) StatePath() string {
	return m.statePath
}

// Enabled reports whether Ratspeak mode is on according to the state file.
func (m *Manager) Enabled() (bool, error) {
	m.mut.Lock()
	defer m.mut.Unlock()
	st, err := m.load()
	if err != nil {
		return false, err
	}
	return st.Enabled, nil
}

// Enable turns Ratspeak mode on. The current option values are written to
// the state file before the config is changed. Calling Enable while the mode
// is already on applies the settings again without replacing the saved
// values.
func (m *Manager) Enable() error {
	m.mut.Lock()
	defer m.mut.Unlock()

	st, err := m.load()
	if err != nil {
		return err
	}

	if !st.Enabled {
		opts := m.cfg.Options()
		st = State{
			Version:   stateVersion,
			Enabled:   true,
			ChangedAt: m.now().UTC(),
			Previous: &Saved{
				GlobalAnnounceEnabled: opts.GlobalAnnEnabled,
				LocalAnnounceEnabled:  opts.LocalAnnEnabled,
				RelaysEnabled:         opts.RelaysEnabled,
				NATEnabled:            opts.NATEnabled,
				ListenAddressAdded:    !slices.Contains(opts.RawListenAddresses, ListenAddress),
			},
		}
		// Write the state first. If the config change below fails or the
		// process dies, the next Enable or Disable still knows the values
		// to restore.
		if err := m.store(st); err != nil {
			return err
		}
	}

	waiter, err := m.cfg.Modify(func(cfg *config.Configuration) {
		Apply(&cfg.Options)
	})
	if err != nil {
		return fmt.Errorf("ratspeak mode: modify config: %w", err)
	}
	waiter.Wait()
	return m.save()
}

// Disable turns Ratspeak mode off and restores the option values saved by
// Enable. It does nothing if the mode is not on.
func (m *Manager) Disable() error {
	m.mut.Lock()
	defer m.mut.Unlock()

	st, err := m.load()
	if err != nil {
		return err
	}
	if !st.Enabled {
		return nil
	}
	if st.Previous == nil {
		return fmt.Errorf("ratspeak mode: %s: enabled but no saved values", m.statePath)
	}

	prev := *st.Previous
	waiter, err := m.cfg.Modify(func(cfg *config.Configuration) {
		Restore(&cfg.Options, prev)
	})
	if err != nil {
		return fmt.Errorf("ratspeak mode: modify config: %w", err)
	}
	waiter.Wait()
	if err := m.save(); err != nil {
		return err
	}

	// Only now forget the saved values. If we fail before this point the
	// state still says "enabled" and Disable can be run again.
	return m.store(State{
		Version:   stateVersion,
		Enabled:   false,
		ChangedAt: m.now().UTC(),
	})
}

// Apply sets the Ratspeak mode values on opts.
func Apply(opts *config.OptionsConfiguration) {
	opts.GlobalAnnEnabled = false
	opts.LocalAnnEnabled = false
	opts.RelaysEnabled = false
	opts.NATEnabled = false
	if !slices.Contains(opts.RawListenAddresses, ListenAddress) {
		opts.RawListenAddresses = append(slices.Clone(opts.RawListenAddresses), ListenAddress)
	}
}

// Restore puts back the values in prev.
func Restore(opts *config.OptionsConfiguration, prev Saved) {
	opts.GlobalAnnEnabled = prev.GlobalAnnounceEnabled
	opts.LocalAnnEnabled = prev.LocalAnnounceEnabled
	opts.RelaysEnabled = prev.RelaysEnabled
	opts.NATEnabled = prev.NATEnabled
	if prev.ListenAddressAdded {
		opts.RawListenAddresses = slices.DeleteFunc(slices.Clone(opts.RawListenAddresses), func(s string) bool {
			return s == ListenAddress
		})
	}
}

func (m *Manager) save() error {
	if m.cfg.ConfigPath() == "" {
		return nil
	}
	if err := m.cfg.Save(); err != nil {
		return fmt.Errorf("ratspeak mode: save config: %w", err)
	}
	return nil
}

// load reads the state file. A missing file means the mode is off.
func (m *Manager) load() (State, error) {
	bs, err := os.ReadFile(m.statePath)
	if errors.Is(err, os.ErrNotExist) {
		return State{Version: stateVersion}, nil
	}
	if err != nil {
		return State{}, fmt.Errorf("ratspeak mode: read state: %w", err)
	}
	var st State
	if err := json.Unmarshal(bs, &st); err != nil {
		return State{}, fmt.Errorf("ratspeak mode: parse %s: %w", m.statePath, err)
	}
	if st.Version != stateVersion {
		return State{}, fmt.Errorf("ratspeak mode: %s: unsupported version %d", m.statePath, st.Version)
	}
	return st, nil
}

// store writes the state file atomically: temp file, fsync, rename, fsync
// of the directory.
func (m *Manager) store(st State) error {
	bs, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	bs = append(bs, '\n')

	dir := filepath.Dir(m.statePath)
	tmp, err := os.CreateTemp(dir, "."+StateFileName+".tmp.")
	if err != nil {
		return fmt.Errorf("ratspeak mode: write state: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename

	if _, err := tmp.Write(bs); err != nil {
		tmp.Close()
		return fmt.Errorf("ratspeak mode: write state: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("ratspeak mode: write state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("ratspeak mode: write state: %w", err)
	}
	if err := os.Rename(tmpName, m.statePath); err != nil {
		return fmt.Errorf("ratspeak mode: write state: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync() // best effort; not supported on every platform
		d.Close()
	}
	return nil
}
