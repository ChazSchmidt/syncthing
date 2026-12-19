// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package mode

import (
	"net"
	"net/url"
	"slices"
	"strings"

	"github.com/syncthing/syncthing/lib/config"
)

// Severity classifies a Finding.
type Severity string

const (
	// SeverityServer: the setting makes Syncthing contact discovery, relay
	// or STUN servers.
	SeverityServer Severity = "server"
	// SeverityPath: the setting announces the device or carries traffic
	// outside Ratspeak, without involving a third-party Syncthing server.
	SeverityPath Severity = "path"
	// SeverityAdvisory: the setting contacts other Syncthing-run services
	// (usage reports, crash reports, upgrade checks). These do not reveal
	// which devices sync together.
	SeverityAdvisory Severity = "advisory"
)

// Finding is one setting that leaves Syncthing reachable or visible outside
// Ratspeak.
type Finding struct {
	Setting  string   `json:"setting"`
	Severity Severity `json:"severity"`
	Detail   string   `json:"detail"`
	Hosts    []string `json:"hosts,omitempty"`
}

// Verify checks cfg against Ratspeak mode. It does no network or DNS
// lookups. An empty result means the configuration matches Ratspeak mode
// and nothing in it contacts a Syncthing-run service.
func Verify(cfg config.Configuration) []Finding {
	opts := cfg.Options
	var fs []Finding

	if opts.GlobalAnnEnabled {
		fs = append(fs, Finding{
			Setting:  "globalAnnounceEnabled",
			Severity: SeverityServer,
			Detail:   "global discovery announces this device and looks up peers",
			Hosts:    hosts(opts.GlobalDiscoveryServers()),
		})
	}

	if opts.RelaysEnabled {
		var relayHosts []string
		for _, addr := range opts.ListenAddresses() {
			if isRelayAddress(addr) {
				relayHosts = append(relayHosts, hosts([]string{addr})...)
			}
		}
		fs = append(fs, Finding{
			Setting:  "relaysEnabled",
			Severity: SeverityServer,
			Detail:   "relay listener joins a relay pool and the relay dialer connects to relays",
			Hosts:    uniq(relayHosts),
		})
	}

	if !opts.IsStunDisabled() {
		fs = append(fs, Finding{
			Setting:  "natEnabled",
			Severity: SeverityServer,
			Detail:   "STUN queries reveal this device's external address",
			Hosts:    stunHosts(opts.RawStunServers),
		})
	}
	if opts.NATEnabled {
		fs = append(fs, Finding{
			Setting:  "natEnabled",
			Severity: SeverityPath,
			Detail:   "UPnP/NAT-PMP opens a port mapping on the local gateway",
		})
	}

	if opts.LocalAnnEnabled {
		fs = append(fs, Finding{
			Setting:  "localAnnounceEnabled",
			Severity: SeverityPath,
			Detail:   "local discovery broadcasts this device ID on the LAN",
		})
	}

	if !slices.Contains(opts.ListenAddresses(), ListenAddress) {
		fs = append(fs, Finding{
			Setting:  "listenAddresses",
			Severity: SeverityPath,
			Detail:   "no " + ListenAddress + " listen address; peers cannot connect over Ratspeak",
		})
	}

	for _, dev := range cfg.Devices {
		for _, addr := range dev.Addresses {
			if addr == "dynamic" || strings.HasPrefix(addr, "rat://") {
				continue
			}
			sev := SeverityPath
			if isRelayAddress(addr) {
				if !opts.RelaysEnabled {
					continue // the relay dialer is disabled
				}
				sev = SeverityServer
			}
			name := dev.Name
			if name == "" {
				name = dev.DeviceID.Short().String()
			}
			fs = append(fs, Finding{
				Setting:  "devices[" + name + "].addresses",
				Severity: sev,
				Detail:   "static address " + addr + " is dialed outside Ratspeak",
				Hosts:    hosts([]string{addr}),
			})
		}
	}

	if opts.URAccepted > 0 {
		fs = append(fs, Finding{
			Setting:  "urAccepted",
			Severity: SeverityAdvisory,
			Detail:   "usage reports are sent",
			Hosts:    hosts([]string{opts.URURL}),
		})
	}
	if opts.CREnabled {
		fs = append(fs, Finding{
			Setting:  "crashReportingEnabled",
			Severity: SeverityAdvisory,
			Detail:   "crash reports are sent",
			Hosts:    hosts([]string{opts.CRURL}),
		})
	}
	if opts.AutoUpgradeIntervalH > 0 {
		fs = append(fs, Finding{
			Setting:  "autoUpgradeIntervalH",
			Severity: SeverityAdvisory,
			Detail:   "upgrade checks are made (release builds only); an upgrade would replace this fork with stock Syncthing",
			Hosts:    hosts([]string{opts.ReleasesURL}),
		})
	}

	return fs
}

// ContactsSyncthingServers reports whether any finding makes Syncthing
// contact discovery, relay or STUN servers.
func ContactsSyncthingServers(fs []Finding) bool {
	return slices.ContainsFunc(fs, func(f Finding) bool { return f.Severity == SeverityServer })
}

// Compliant reports whether the findings show full Ratspeak mode: no server
// contact and no path outside Ratspeak. Advisory findings are ignored.
func Compliant(fs []Finding) bool {
	return !slices.ContainsFunc(fs, func(f Finding) bool { return f.Severity != SeverityAdvisory })
}

func isRelayAddress(addr string) bool {
	return strings.HasPrefix(addr, "relay://") || strings.HasPrefix(addr, "dynamic+")
}

// stunHosts lists STUN hosts without resolving the "default" SRV record.
func stunHosts(raw []string) []string {
	var out []string
	for _, s := range raw {
		if s == "default" {
			out = append(out, "_stun._udp.syncthing.net (SRV)")
			out = append(out, hosts(config.DefaultFallbackStunServers)...)
			continue
		}
		out = append(out, hosts([]string{s})...)
	}
	return uniq(out)
}

// hosts extracts host names from URLs or host:port strings.
func hosts(addrs []string) []string {
	var out []string
	for _, a := range addrs {
		if u, err := url.Parse(a); err == nil && u.Host != "" {
			out = append(out, u.Hostname())
			continue
		}
		if h, _, err := net.SplitHostPort(a); err == nil && h != "" {
			out = append(out, h)
			continue
		}
		if a != "" {
			out = append(out, a)
		}
	}
	return uniq(out)
}

func uniq(ss []string) []string {
	out := ss[:0:0]
	for _, s := range ss {
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}
