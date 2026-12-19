// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package password provides bcrypt password hashing and verification utilities.
package password

import (
	"golang.org/x/crypto/bcrypt"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

const (
	// MinLengthBytes is the minimum allowed plaintext password byte length.
	MinLengthBytes = 6
	// MaxLengthBytes is the maximum bcrypt-accepted plaintext password byte length.
	MaxLengthBytes = 72
)

// Hash generates a bcrypt hash using bcrypt.DefaultCost after validating byte length bounds [6, 72].
func Hash(plain string) (string, error) {
	if len(plain) < MinLengthBytes || len(plain) > MaxLengthBytes {
		return "", errs.ErrArgs.WrapMsg("password length must be between 6 and 72 bytes")
	}
	hashed, err := bcrypt.GenerateFromPassword([]byte(plain), bcrypt.DefaultCost)
	if err != nil {
		return "", errs.WrapMsg(err, "hash password failed")
	}
	return string(hashed), nil
}

// Verify checks whether plain matches the bcrypt hash. Legacy non-bcrypt digests are rejected.
func Verify(hash, plain string) bool {
	if hash == "" || plain == "" || len(plain) > MaxLengthBytes {
		return false
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(plain)) == nil
}
