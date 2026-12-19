// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package password

import (
	"crypto/md5"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

func TestHashAndVerify(t *testing.T) {
	cases := []struct {
		name  string
		plain string
	}{
		{name: "min_6_bytes", plain: "123456"},
		{name: "standard_password", plain: "Cohavora#2026"},
		{name: "max_72_bytes", plain: strings.Repeat("a", 72)},
		{name: "utf8_within_72_bytes", plain: strings.Repeat("密", 24)}, // 24 * 3 = 72 bytes
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hash, err := Hash(tc.plain)
			if err != nil {
				t.Fatalf("Hash(%q) unexpected error: %v", tc.plain, err)
			}
			if !strings.HasPrefix(hash, "$2a$") && !strings.HasPrefix(hash, "$2b$") && !strings.HasPrefix(hash, "$2y$") {
				t.Fatalf("expected bcrypt hash prefix, got %q", hash)
			}
			if !Verify(hash, tc.plain) {
				t.Fatalf("Verify failed for valid password %q", tc.plain)
			}
			if Verify(hash, tc.plain+"x") {
				t.Fatalf("Verify unexpectedly succeeded for mismatched password")
			}
		})
	}
}

func TestHashLengthBounds(t *testing.T) {
	invalid := []string{
		"",
		"12345",
		"ab中",                    // 2 + 3 = 5 bytes
		"密",                      // 3 bytes
		strings.Repeat("b", 73),  // 73 bytes
		strings.Repeat("密", 25), // 75 bytes
	}

	for _, plain := range invalid {
		if _, err := Hash(plain); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("Hash(len=%d) err=%v, want ArgsError (%d)", len(plain), err, errs.ArgsError)
		}
	}
}

func TestVerifyRejectsNonBcryptAndEmpty(t *testing.T) {
	sum := md5.Sum([]byte("123456"))
	md5Hex := hex.EncodeToString(sum[:])

	if Verify(md5Hex, "123456") {
		t.Fatal("Verify must reject legacy MD5 digest")
	}
	if Verify("", "123456") {
		t.Fatal("Verify must reject empty hash")
	}
	hash, err := Hash("123456")
	if err != nil {
		t.Fatalf("Hash failed: %v", err)
	}
	if Verify(hash, "") {
		t.Fatal("Verify must reject empty plaintext")
	}
	if Verify("not-a-bcrypt-hash", "123456") {
		t.Fatal("Verify must reject malformed hash")
	}
	if Verify(hash, strings.Repeat("a", 73)) {
		t.Fatal("Verify must reject >72 byte plaintext")
	}
}
