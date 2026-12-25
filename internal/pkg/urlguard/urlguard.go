// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package urlguard validates untrusted external URL fields such as user avatars.
package urlguard

import (
	"fmt"
	"net/netip"
	"net/url"
	"strings"
)

const MaxAvatarURLLength = 512

// ValidateAvatarURL accepts an empty string or an HTTP(S) URL without credentials or control characters.
func ValidateAvatarURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if len(trimmed) > MaxAvatarURLLength {
		return fmt.Errorf("avatar URL exceeds maximum length (%d)", MaxAvatarURLLength)
	}
	for i := 0; i < len(trimmed); i++ {
		b := trimmed[i]
		if b < 0x20 || b == 0x7f {
			return fmt.Errorf("avatar URL contains invalid control character")
		}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid avatar URL")
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "https" && scheme != "http" {
		return fmt.Errorf("avatar URL scheme must be http or https")
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return fmt.Errorf("avatar URL host is required")
	}
	if u.User != nil {
		return fmt.Errorf("avatar URL must not contain credentials")
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		unmapped := addr.Unmap()
		if unmapped.IsLinkLocalUnicast() || unmapped.IsLinkLocalMulticast() || unmapped.IsUnspecified() {
			return fmt.Errorf("avatar URL host is not allowed")
		}
	}
	return nil
}

// SanitizeAvatarURL returns trimmed raw if valid, otherwise an empty string.
func SanitizeAvatarURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || ValidateAvatarURL(trimmed) != nil {
		return ""
	}
	return trimmed
}
