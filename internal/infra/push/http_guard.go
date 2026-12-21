// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func isLoopbackHost(host string) bool {
	h := strings.TrimSpace(strings.ToLower(host))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(strings.Trim(h, "[]"))
	return ip != nil && ip.IsLoopback()
}

// validatePushEndpointURL requires HTTPS endpoints (allowing HTTP strictly for local loopback test/proxy targets)
// and rejects embedded URL credentials or empty hosts.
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

// hardenPushHTTPClient clones base (or creates a default 5s client) and blocks all HTTP redirects
// so auth headers and push secrets cannot be redirected to unintended targets.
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
	return &cloned
}
