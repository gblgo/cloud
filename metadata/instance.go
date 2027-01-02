// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

// Package metadata describes service instances shared by registries and clients.
package metadata

import (
	"errors"
	"maps"
	"math"
	"net/netip"
	"strings"

	"github.com/gblgo/cloud/internal/service"
)

// Instance is one advertised endpoint of a named service.
// The adapter owns registry-specific identifiers, namespaces and groups.
type Instance struct {
	Id        string            // Optional identifier assigned by the provider.
	Name      string            // Logical service name, matched exactly.
	Address   string            // Hostname or bare IP address, without a port or brackets.
	Port      int               // Actual advertised port, including when the listener used port 0.
	Scheme    string            // Optional protocol name, such as http or https.
	Version   string            // Provider-supplied release identifier, if available.
	Weight    float64           // Relative routing weight. Zero leaves the weight unspecified.
	Unhealthy bool              // Set by the provider to exclude this instance from routing.
	Metadata  map[string]string // Provider attributes. Clone before handing them to another owner.
}

// Clone returns an independent copy for a registry or discovery snapshot.
func (i Instance) Clone() Instance {
	i.Metadata = maps.Clone(i.Metadata)
	return i
}

// Validate checks the advertised endpoint without resolving its hostname.
// Adapters may impose additional constraints on a service or protocol.
func (i Instance) Validate() error {
	if err := service.ValidateName(i.Name); err != nil {
		return err
	}
	switch {
	case !validAddress(i.Address):
		return errors.New("cloud: instance address must be a hostname or a specific IP address")
	case i.Port < 1 || i.Port > 65535:
		return errors.New("cloud: instance port must be between 1 and 65535")
	case !validScheme(i.Scheme):
		return errors.New("cloud: invalid instance scheme")
	case i.Weight < 0 || math.IsNaN(i.Weight) || math.IsInf(i.Weight, 0):
		return errors.New("cloud: instance weight must be finite and nonnegative")
	}
	return nil
}

func validAddress(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		// Interface zones are local to the host that supplied the address.
		if ip.Zone() != "" {
			return false
		}
		ip = ip.Unmap()
		return ip.IsGlobalUnicast() || ip.IsLoopback() || ip.IsLinkLocalUnicast()
	}

	// Leave DNS resolution to the client. Reject empty labels, malformed
	// numeric addresses and URLs accidentally used in place of a host.
	host = strings.TrimSuffix(host, ".")
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	numeric := true
	for label := range strings.SplitSeq(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for j := 0; j < len(label); j++ {
			c := label[j]
			if c >= '0' && c <= '9' {
				continue
			}
			if !letter(c) && c != '-' {
				return false
			}
			numeric = false
		}
	}
	return !numeric
}

func validScheme(s string) bool {
	if s == "" {
		return true
	}
	if !letter(s[0]) {
		return false
	}
	for j := 1; j < len(s); j++ {
		c := s[j]
		if !letter(c) && !(c >= '0' && c <= '9') && c != '+' && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func letter(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}
