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

const (
	MaxAvatarURLLength = 512
	MaxMediaIDLength   = 64
)

// IsValidMediaID reports whether id has the `m_` prefix, contains only ASCII alphanumerics/underscores,
// and does not exceed MaxMediaIDLength.
func IsValidMediaID(id string) bool {
	if !strings.HasPrefix(id, "m_") || len(id) <= 2 || len(id) > MaxMediaIDLength {
		return false
	}
	for i := 2; i < len(id); i++ {
		c := id[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
		if !isAlphaNum {
			return false
		}
	}
	return true
}

var cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

var blockedDomainSuffixes = []string{
	".localhost",
	".local",
	".internal",
	".corp",
	".home.arpa",
	".lan",
	".nip.io",
	".sslip.io",
	".xip.io",
}

func isBlockedResolvedAddr(addr netip.Addr) bool {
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
		cgnatPrefix.Contains(unmapped) {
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

func hasNonCanonicalNumericIPv4Label(lowerHost string) bool {
	idx := strings.LastIndexByte(lowerHost, '.')
	lastLabel := lowerHost
	if idx >= 0 {
		lastLabel = lowerHost[idx+1:]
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
		c := lastLabel[i]
		if c < '0' || c > '9' {
			allDigits = false
			break
		}
	}
	return allDigits
}

func isBlockedHostDomain(lowerHost string) bool {
	if lowerHost == "localhost" {
		return true
	}
	for _, suf := range blockedDomainSuffixes {
		if lowerHost == strings.TrimPrefix(suf, ".") || strings.HasSuffix(lowerHost, suf) {
			return true
		}
	}
	return false
}

func validateHTTPURL(trimmed, label string) error {
	u, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid %s", label)
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "https" && scheme != "http" {
		return fmt.Errorf("%s scheme must be http or https", label)
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return fmt.Errorf("%s host is required", label)
	}
	if u.User != nil {
		return fmt.Errorf("%s must not contain credentials", label)
	}
	lowerHost := strings.TrimSuffix(strings.ToLower(host), ".")
	if isBlockedHostDomain(lowerHost) {
		return fmt.Errorf("%s host is not allowed", label)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if isBlockedResolvedAddr(addr) {
			return fmt.Errorf("%s host is not allowed", label)
		}
		return nil
	}
	if strings.ContainsRune(host, ':') || hasNonCanonicalNumericIPv4Label(lowerHost) {
		return fmt.Errorf("%s host is not allowed", label)
	}
	return nil
}

// ValidateAvatarURL accepts an empty string, a server-hosted `/media/m_...` path,
// or an HTTP(S) URL without credentials, whitespace, or control characters.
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
		if b <= 0x20 || b == 0x7f {
			return fmt.Errorf("avatar URL contains invalid whitespace or control character")
		}
	}
	if strings.HasPrefix(trimmed, "/media/") {
		mediaID := trimmed[len("/media/"):]
		if !IsValidMediaID(mediaID) {
			return fmt.Errorf("avatar media URL has invalid media ID")
		}
		return nil
	}
	return validateHTTPURL(trimmed, "avatar URL")
}

// ValidateImageURL requires a non-empty `/media/m_...` path or public HTTP(S) URL (<= 512 bytes)
// without whitespace, control characters, path traversal, or embedded credentials.
func ValidateImageURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Errorf("image URL is required")
	}
	if len(trimmed) > MaxAvatarURLLength {
		return fmt.Errorf("image URL exceeds maximum length (%d)", MaxAvatarURLLength)
	}
	for i := 0; i < len(trimmed); i++ {
		b := trimmed[i]
		if b <= 0x20 || b == 0x7f {
			return fmt.Errorf("image URL contains invalid whitespace or control character")
		}
	}
	if strings.HasPrefix(trimmed, "/media/") {
		mediaID := trimmed[len("/media/"):]
		if !IsValidMediaID(mediaID) {
			return fmt.Errorf("image media URL has invalid media ID")
		}
		return nil
	}
	return validateHTTPURL(trimmed, "image URL")
}

// SanitizeAvatarURL returns trimmed raw if valid, otherwise an empty string.
func SanitizeAvatarURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || ValidateAvatarURL(trimmed) != nil {
		return ""
	}
	return trimmed
}
