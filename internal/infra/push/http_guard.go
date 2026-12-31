// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

var pushCgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

func isLoopbackHost(host string) bool {
	h := strings.TrimSuffix(strings.TrimSpace(strings.ToLower(host)), ".")
	if h == "localhost" {
		return true
	}
	addr, err := netip.ParseAddr(strings.Trim(h, "[]"))
	return err == nil && addr.Unmap().IsLoopback()
}

func isBlockedNonLoopbackPushAddr(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	unmapped := addr.Unmap()
	if unmapped.IsLoopback() ||
		unmapped.IsPrivate() ||
		unmapped.IsLinkLocalUnicast() ||
		unmapped.IsLinkLocalMulticast() ||
		unmapped.IsMulticast() ||
		unmapped.IsUnspecified() ||
		pushCgnatPrefix.Contains(unmapped) {
		return true
	}
	if unmapped.Is4() {
		b := unmapped.As4()
		if b[0] == 0 || b[0] >= 240 {
			return true
		}
	}
	return false
}

func isDisallowedPushHostName(host string) bool {
	lower := strings.TrimSuffix(strings.TrimSpace(strings.ToLower(host)), ".")
	for _, suf := range []string{".local", ".internal", ".corp", ".home.arpa", ".lan", ".nip.io", ".sslip.io", ".xip.io"} {
		if lower == strings.TrimPrefix(suf, ".") || strings.HasSuffix(lower, suf) {
			return true
		}
	}
	if addr, err := netip.ParseAddr(strings.Trim(host, "[]")); err == nil {
		if addr.Unmap().IsLoopback() {
			return false
		}
		return isBlockedNonLoopbackPushAddr(addr)
	}
	idx := strings.LastIndexByte(lower, '.')
	lastLabel := lower
	if idx >= 0 {
		lastLabel = lower[idx+1:]
	}
	if lastLabel == "" {
		return true
	}
	if strings.HasPrefix(lastLabel, "0x") && len(lastLabel) > 2 {
		allHex := true
		for i := 2; i < len(lastLabel); i++ {
			c := lastLabel[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				allHex = false
				break
			}
		}
		if allHex {
			return true
		}
	}
	allDigits := true
	for i := 0; i < len(lastLabel); i++ {
		if lastLabel[i] < '0' || lastLabel[i] > '9' {
			allDigits = false
			break
		}
	}
	return allDigits
}

// validatePushEndpointURL requires HTTPS endpoints (allowing HTTP strictly for local loopback test/proxy targets)
// and rejects embedded URL credentials, private/link-local/CGNAT IPs, or empty hosts.
func validatePushEndpointURL(rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return fmt.Errorf("push endpoint url is required")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid push endpoint url: %w", err)
	}
	if u.User != nil {
		return fmt.Errorf("push endpoint url must not embed credentials")
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return fmt.Errorf("push endpoint host is required")
	}
	if isDisallowedPushHostName(host) {
		return fmt.Errorf("push endpoint host %q is not allowed", host)
	}
	switch strings.ToLower(strings.TrimSpace(u.Scheme)) {
	case "https":
		return nil
	case "http":
		if isLoopbackHost(host) {
			return nil
		}
		return fmt.Errorf("push endpoint must use https for non-loopback host %q", host)
	default:
		return fmt.Errorf("unsupported push endpoint scheme %q", u.Scheme)
	}
}

// hardenPushHTTPClient clones base (or creates a default 5s client), enforces DNS-resolved IP SSRF guards
// on non-loopback targets, and blocks all HTTP redirects so auth headers and push secrets cannot leak.
func hardenPushHTTPClient(base *http.Client) *http.Client {
	var cloned http.Client
	if base != nil {
		cloned = *base
	} else {
		cloned.Timeout = 5 * time.Second
	}
	if cloned.Timeout <= 0 {
		cloned.Timeout = 5 * time.Second
	}
	cloned.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	var tr *http.Transport
	switch existing := cloned.Transport.(type) {
	case nil:
		if def, ok := http.DefaultTransport.(*http.Transport); ok {
			tr = def.Clone()
		} else {
			tr = &http.Transport{}
		}
	case *http.Transport:
		tr = existing.Clone()
	}
	if tr != nil {
		origDial := tr.DialContext
		if origDial == nil {
			origDial = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
		}
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, splitErr := net.SplitHostPort(addr)
			if splitErr != nil {
				return nil, fmt.Errorf("invalid push dial address %q: %w", addr, splitErr)
			}
			if isLoopbackHost(host) {
				return origDial(ctx, network, addr)
			}
			if isDisallowedPushHostName(host) {
				return nil, fmt.Errorf("blocked push dial host %q", host)
			}
			if parsed, pErr := netip.ParseAddr(strings.Trim(host, "[]")); pErr == nil {
				if isBlockedNonLoopbackPushAddr(parsed) {
					return nil, fmt.Errorf("blocked push dial ip %s", parsed)
				}
				return origDial(ctx, network, net.JoinHostPort(parsed.Unmap().String(), port))
			}
			addrs, rErr := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
			if rErr != nil {
				return nil, rErr
			}
			if len(addrs) == 0 {
				return nil, fmt.Errorf("push host %q resolved to no addresses", host)
			}
			for _, ip := range addrs {
				if isBlockedNonLoopbackPushAddr(ip) {
					return nil, fmt.Errorf("blocked push host %q resolving to non-public ip %s", host, ip)
				}
			}
			var lastErr error
			for _, ip := range addrs {
				conn, dErr := origDial(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
				if dErr == nil {
					return conn, nil
				}
				lastErr = dErr
			}
			return nil, lastErr
		}
		cloned.Transport = tr
	}
	return &cloned
}
