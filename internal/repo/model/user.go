// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package model defines persistent MongoDB BSON and cache document models.
package model

import (
	"strings"
	"unicode"
)

// Account lifecycle status values stored in the `user` collection.
const (
	UserStatusActive   int32 = 0
	UserStatusDisabled int32 = 1

	GuestUserIDPrefix = "guest_"
)

// IsGuestUserID reports whether userID carries the reserved ephemeral guest prefix.
func IsGuestUserID(userID string) bool {
	trimmed := strings.TrimSpace(userID)
	return strings.HasPrefix(trimmed, GuestUserIDPrefix) && len(trimmed) > len(GuestUserIDPrefix)
}

// User represents a persistent user document in the `user` collection.
type User struct {
	UserID         string   `bson:"user_id" json:"userID"`
	Account        string   `bson:"account" json:"account"`
	Nickname       string   `bson:"nickname" json:"nickname"`
	Password       string   `bson:"password" json:"password"`
	SaltValue      string   `bson:"salt_value" json:"saltValue"`
	EmployeeNo     string   `bson:"employee_no,omitempty" json:"employeeNo,omitempty"`
	Email          string   `bson:"email,omitempty" json:"email,omitempty"`
	Phone          string   `bson:"phone,omitempty" json:"phone,omitempty"`
	JobTitle       string   `bson:"job_title,omitempty" json:"jobTitle,omitempty"`
	Signature      string   `bson:"signature,omitempty" json:"signature,omitempty"`
	AvatarURL      string   `bson:"avatar_url,omitempty" json:"avatarURL,omitempty"`
	PrimaryDeptIDs []string `bson:"primary_dept_ids,omitempty" json:"primaryDeptIDs,omitempty"`
	SearchTokens   []string `bson:"search_tokens,omitempty" json:"searchTokens,omitempty"`
	Status         int32    `bson:"status" json:"status"`
	AuthEpoch      int64    `bson:"auth_epoch,omitempty" json:"authEpoch,omitempty"`
	UpdatedAt      int64    `bson:"updated_at,omitempty" json:"updatedAt,omitempty"`
}

// UserMeta represents a sequence counter document in the `user_meta` collection.
type UserMeta struct {
	ID  string `bson:"_id" json:"id"`
	Seq int64  `bson:"seq" json:"seq"`
}

// TokensForField normalizes a field value to lowercase and splits sub-tokens on non-alphanumeric separators.
func TokensForField(raw string) []string {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if normalized == "" {
		return nil
	}
	seen := make(map[string]struct{}, 8)
	tokens := make([]string, 0, 8)
	appendUnique := func(tok string) {
		if tok == "" {
			return
		}
		if _, exists := seen[tok]; exists {
			return
		}
		seen[tok] = struct{}{}
		tokens = append(tokens, tok)
	}

	appendUnique(normalized)
	parts := strings.FieldsFunc(normalized, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	for _, part := range parts {
		appendUnique(part)
	}
	return tokens
}

// BuildSearchTokens builds normalized lowercase prefix-search tokens for u and optional deptNames.
// It indexes account, nickname (with CJK suffixes for 2..8 rune Han strings), employeeNo, email,
// jobTitle, and deptNames, and never indexes u.UserID.
func BuildSearchTokens(u *User, deptNames ...string) []string {
	if u == nil {
		return nil
	}
	seen := make(map[string]struct{}, 24)
	tokens := make([]string, 0, 24)
	addToken := func(tok string) {
		if tok == "" {
			return
		}
		if _, exists := seen[tok]; exists {
			return
		}
		seen[tok] = struct{}{}
		tokens = append(tokens, tok)
	}
	addField := func(raw string) {
		for _, tok := range TokensForField(raw) {
			addToken(tok)
		}
	}

	addField(u.Account)
	addField(u.Nickname)
	appendCJKSuffixTokens(u.Nickname, addToken)
	addField(u.EmployeeNo)
	addField(u.Email)
	addField(u.JobTitle)
	for _, dept := range deptNames {
		addField(dept)
	}

	if len(tokens) == 0 {
		return nil
	}
	return tokens
}

func appendCJKSuffixTokens(raw string, addToken func(string)) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return
	}
	var hanRun []rune
	flushRun := func() {
		if len(hanRun) >= 2 && len(hanRun) <= 8 {
			for i := 1; i < len(hanRun); i++ {
				addToken(string(hanRun[i:]))
			}
		}
		hanRun = hanRun[:0]
	}
	for _, r := range trimmed {
		if unicode.Is(unicode.Han, r) {
			hanRun = append(hanRun, r)
		} else {
			flushRun()
		}
	}
	flushRun()
}

// LegacyUserIDTokensToStrip returns any obsolete user_id tokens still stored in u.SearchTokens
// while preserving tokens legitimately produced by other indexed fields (such as account).
func LegacyUserIDTokensToStrip(u *User) []string {
	if u == nil || strings.TrimSpace(u.UserID) == "" || len(u.SearchTokens) == 0 {
		return nil
	}
	uidTokens := TokensForField(u.UserID)
	if len(uidTokens) == 0 {
		return nil
	}
	keepSet := make(map[string]struct{}, 16)
	for _, tok := range BuildSearchTokens(u) {
		keepSet[tok] = struct{}{}
	}
	existingSet := make(map[string]struct{}, len(u.SearchTokens))
	for _, tok := range u.SearchTokens {
		existingSet[tok] = struct{}{}
	}

	var strip []string
	seen := make(map[string]struct{}, len(uidTokens))
	for _, tok := range uidTokens {
		if _, ok := existingSet[tok]; !ok {
			continue
		}
		if _, keep := keepSet[tok]; keep {
			continue
		}
		if _, dup := seen[tok]; dup {
			continue
		}
		seen[tok] = struct{}{}
		strip = append(strip, tok)
	}
	return strip
}
