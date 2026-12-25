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
		"https://cdn.example.com/avatars/u1.png",
		"http://127.0.0.1:8080/avatar.jpg?v=2",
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
		"http://169.254.169.254/latest/meta-data/",
		"http://[::ffff:169.254.169.254]/latest/meta-data/",
		"http://[fe80::1]/avatar.png",
		"http://0.0.0.0:8080/avatar.png",
		"https://user:pass@cdn.example.com/a.png",
		"https://cdn.example.com/a.png\r\nX-Injected: 1",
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
}
