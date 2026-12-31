// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package urlguard

import (
	"strings"
	"testing"
)

func TestValidateAndSanitizeAvatarURL(t *testing.T) {
	valid := []string{
		"",
		"   ",
		"/media/m_abcdef0123456789",
		"https://cdn.example.com/avatars/u1.png",
	}
	for _, raw := range valid {
		if err := ValidateAvatarURL(raw); err != nil {
			t.Fatalf("ValidateAvatarURL(%q) unexpected err: %v", raw, err)
		}
		if strings.TrimSpace(raw) != "" && SanitizeAvatarURL(raw) != strings.TrimSpace(raw) {
			t.Fatalf("SanitizeAvatarURL(%q) = %q, want trimmed input", raw, SanitizeAvatarURL(raw))
		}
	}

	invalid := []string{
		"javascript:alert(1)",
		"file:///etc/passwd",
		"data:image/png;base64,AAAA",
		"ftp://cdn.example.com/a.png",
		"https:///missing-host.png",
		"http://:8080/empty-hostname.png",
		"http://127.0.0.1:8080/avatar.jpg?v=2",
		"http://[::1]:8080/a.png",
		"http://[::ffff:127.0.0.1]:8080/a.png",
		"http://localhost:8080/a.png",
		"http://sub.localhost/a.png",
		"http://10.0.0.1/a.png",
		"http://172.16.0.1/a.png",
		"http://192.168.1.1/a.png",
		"http://[fc00::1]/a.png",
		"http://224.0.0.1/a.png",
		"http://169.254.169.254/latest/meta-data/",
		"http://[::ffff:169.254.169.254]/latest/meta-data/",
		"http://[fe80::1]/avatar.png",
		"http://0.0.0.0:8080/avatar.png",
		"http://100.64.0.1/avatar.png",
		"http://2130706433/avatar.png",
		"http://0x7f000001/avatar.png",
		"http://0177.0.0.1/avatar.png",
		"http://127.1/avatar.png",
		"https://internal-host.local/avatar.png",
		"https://127.0.0.1.nip.io/avatar.png",
		"https://10-0-0-1.sslip.io/avatar.png",
		"https://user:pass@cdn.example.com/a.png",
		"https://cdn.example.com/a.png\r\nX-Injected: 1",
		"https://cdn.example.com/has space.png",
		"/media/not_prefixed",
		"/media/m_",
		"/media/m_../etc/passwd",
		"/media/m_abc?foo=1",
		"/media/m_" + strings.Repeat("a", MaxMediaIDLength),
		"https://cdn.example.com/" + strings.Repeat("a", MaxAvatarURLLength),
	}
	for _, raw := range invalid {
		if err := ValidateAvatarURL(raw); err == nil {
			t.Fatalf("ValidateAvatarURL(%q) succeeded, want error", raw)
		}
		if got := SanitizeAvatarURL(raw); got != "" {
			t.Fatalf("SanitizeAvatarURL(%q) = %q, want empty", raw, got)
		}
	}

	for _, okImg := range []string{"/media/m_0123456789abcdef", "https://cdn.example.com/pic.webp"} {
		if err := ValidateImageURL(okImg); err != nil {
			t.Fatalf("ValidateImageURL(%q) unexpected err: %v", okImg, err)
		}
	}
	for _, badImg := range []string{
		"",
		"   ",
		"/media/",
		"/media/not_prefixed",
		"/media/../secret",
		"javascript:alert(1)",
		"ftp://x/a.png",
		"http://127.0.0.1:8080/x.png",
		"http://[::1]:8080/a.png",
		"http://localhost:8080/a.png",
		"http://10.0.0.1/a.png",
		"http://172.16.0.1/a.png",
		"http://192.168.1.1/a.png",
	} {
		if err := ValidateImageURL(badImg); err == nil {
			t.Fatalf("ValidateImageURL(%q) succeeded, want error", badImg)
		}
	}
}
