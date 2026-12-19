// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Shared instance endpoints used by Ratspeak Core and stock Reticulum.
//
// Core in managed mode with sharing on listens on TCP 127.0.0.1:37430 (data)
// and 37431 (RPC), on every platform. A Core profile whose own config sets
// share_instance = Yes without a shared_instance_type uses the Reticulum
// default for the platform, which on Linux is the abstract socket
// @rns/ratspeak-<16 hex> (the suffix is derived from Core's config dir).
// Stock Reticulum uses @rns/default on Linux and TCP 37428 elsewhere.
const (
	CoreSharedInstancePort   = 37430
	LegacySharedInstancePort = 37428

	abstractPrefix     = "@rns/"
	coreInstancePrefix = "ratspeak-"
	defaultInstance    = "default"

	probeTimeout = time.Second
)

// endpoint is a resolved shared instance location.
type endpoint struct {
	unix bool
	port int    // TCP data port on 127.0.0.1 when !unix
	name string // abstract socket name without the "rns/" prefix when unix
}

func (e endpoint) String() string {
	if e.unix {
		return abstractPrefix + e.name
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(e.port))
}

func (e endpoint) dialArgs() (network, address string) {
	if e.unix {
		// Go maps a leading '@' to the Linux abstract namespace.
		return "unix", abstractPrefix + e.name
	}
	return "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(e.port))
}

// parseEndpoint parses NodeConfig.SharedInstance. Accepted forms:
//
//	127.0.0.1:37430, localhost:37430, :37430, tcp:37430   TCP on loopback
//	unix:<name>, @rns/<name>, \x00rns/<name>              Linux abstract socket
//
// Reticulum-Go only dials TCP shared instances on 127.0.0.1, so other hosts
// are rejected.
func parseEndpoint(s string) (endpoint, error) {
	s = strings.TrimSpace(s)
	switch {
	case s == "":
		return endpoint{}, errors.New("empty shared instance address")
	case strings.HasPrefix(s, "unix:"):
		return unixEndpoint(strings.TrimPrefix(s, "unix:"))
	case strings.HasPrefix(s, abstractPrefix):
		return unixEndpoint(strings.TrimPrefix(s, abstractPrefix))
	case strings.HasPrefix(s, "\x00rns/"):
		return unixEndpoint(strings.TrimPrefix(s, "\x00rns/"))
	case strings.HasPrefix(s, "tcp:"):
		return tcpEndpoint(strings.TrimPrefix(s, "tcp:"))
	}
	host, port, err := net.SplitHostPort(s)
	if err != nil {
		return endpoint{}, fmt.Errorf("shared instance address %q: %w", s, err)
	}
	switch host {
	case "", "127.0.0.1", "localhost", "::1":
	default:
		return endpoint{}, fmt.Errorf("shared instance address %q: only loopback is supported", s)
	}
	return tcpEndpoint(port)
}

func tcpEndpoint(port string) (endpoint, error) {
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return endpoint{}, fmt.Errorf("invalid shared instance port %q", port)
	}
	return endpoint{port: p}, nil
}

func unixEndpoint(name string) (endpoint, error) {
	name = strings.TrimPrefix(name, "rns/")
	if name == "" || strings.ContainsAny(name, "/\x00") {
		return endpoint{}, fmt.Errorf("invalid shared instance name %q", name)
	}
	if runtime.GOOS != "linux" {
		return endpoint{}, errors.New("abstract unix shared instances are only supported on Linux")
	}
	return endpoint{unix: true, name: name}, nil
}

// candidateEndpoints lists endpoints to try when SharedInstance is empty, in
// order of preference.
func candidateEndpoints(abstractNames []string) []endpoint {
	cands := []endpoint{{port: CoreSharedInstancePort}}
	if runtime.GOOS == "linux" {
		var core []string
		hasDefault := false
		for _, n := range abstractNames {
			switch {
			case strings.HasPrefix(n, coreInstancePrefix):
				core = append(core, n)
			case n == defaultInstance:
				hasDefault = true
			}
		}
		sort.Strings(core)
		for _, n := range core {
			cands = append(cands, endpoint{unix: true, name: n})
		}
		if hasDefault {
			cands = append(cands, endpoint{unix: true, name: defaultInstance})
		}
	}
	cands = append(cands, endpoint{port: LegacySharedInstancePort})
	return cands
}

// resolveEndpoint returns the configured endpoint, or the first reachable
// candidate when cfg is empty. A configured endpoint is probed too, so that
// a missing Core is reported here rather than by Reticulum-Go, which would
// otherwise bind the address itself and become a shared instance server.
func resolveEndpoint(cfg string, probe func(endpoint) error) (endpoint, error) {
	if probe == nil {
		probe = probeEndpoint
	}
	if strings.TrimSpace(cfg) != "" {
		ep, err := parseEndpoint(cfg)
		if err != nil {
			return endpoint{}, err
		}
		if err := probe(ep); err != nil {
			return endpoint{}, fmt.Errorf("%w: %s: %w", ErrSharedInstanceUnavailable, ep, err)
		}
		return ep, nil
	}
	var names []string
	if runtime.GOOS == "linux" {
		names, _ = listAbstractRNSSockets("/proc/net/unix")
	}
	var tried []string
	for _, ep := range candidateEndpoints(names) {
		if err := probe(ep); err == nil {
			return ep, nil
		}
		tried = append(tried, ep.String())
	}
	return endpoint{}, fmt.Errorf("%w: tried %s", ErrSharedInstanceUnavailable, strings.Join(tried, ", "))
}

func probeEndpoint(ep endpoint) error {
	network, addr := ep.dialArgs()
	c, err := net.DialTimeout(network, addr, probeTimeout)
	if err != nil {
		return err
	}
	return c.Close()
}

// listAbstractRNSSockets returns the names of listening abstract sockets
// under @rns/ found in a /proc/net/unix style file.
func listAbstractRNSSockets(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseProcNetUnix(f)
}

// soAcceptCon is __SO_ACCEPTCON in the Flags column of /proc/net/unix.
const soAcceptCon = 0x10000

func parseProcNetUnix(r io.Reader) ([]string, error) {
	seen := make(map[string]struct{})
	var out []string
	sc := bufio.NewScanner(r)
	first := true
	for sc.Scan() {
		if first {
			first = false
			continue // header
		}
		// Num RefCount Protocol Flags Type St Inode [Path]
		fields := strings.Fields(sc.Text())
		if len(fields) < 8 {
			continue
		}
		flags, err := strconv.ParseUint(fields[3], 16, 32)
		if err != nil || flags&soAcceptCon == 0 {
			continue
		}
		p := fields[7]
		if !strings.HasPrefix(p, abstractPrefix) {
			continue
		}
		name := strings.TrimPrefix(p, abstractPrefix)
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out, sc.Err()
}
