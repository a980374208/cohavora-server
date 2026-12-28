// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package model

import (
	"strings"
	"time"
)

// Session lifecycle states, normalized platforms, mutual-exclusion groups, and revocation reasons.
const (
	SessionStatusActive  = "active"
	SessionStatusRevoked = "revoked"
	SessionStatusExpired = "expired"

	PlatformWindows   = "windows"
	PlatformMacOS     = "macos"
	PlatformLinux     = "linux"
	PlatformAndroid   = "android"
	PlatformIOS       = "ios"
	PlatformHarmonyOS = "harmonyos"
	PlatformWeb       = "web"
	PlatformUnknown   = "unknown"

	PlatformGroupDesktop = "desktop"
	PlatformGroupMobile  = "mobile"
	PlatformGroupWeb     = "web"
	PlatformGroupUnknown = "unknown"

	RevokeReasonDuplicatedLogin = "duplicated_login"
	RevokeReasonLogout          = "logout"
	RevokeReasonPasswordChanged = "password_changed"
	RevokeReasonAccountDisabled = "account_disabled"
	RevokeReasonTokenRevoked    = "token_revoked"
	RevokeReasonReuseDetected   = "reuse_detected"
	RevokeReasonAdminKick       = "admin_kick"
)

// UserSession represents an authenticated device session in `user_sessions`.
type UserSession struct {
	SessionID            string    `bson:"session_id"`
	UserID               string    `bson:"user_id"`
	DeviceID             string    `bson:"device_id"`
	DeviceName           string    `bson:"device_name,omitempty"`
	AppVersion           string    `bson:"app_version,omitempty"`
	Platform             string    `bson:"platform"`
	PlatformGroup        string    `bson:"platform_group"`
	IsGuest              bool      `bson:"is_guest,omitempty"`
	GuestNickname        string    `bson:"guest_nickname,omitempty"`
	LegacySingleToken    bool      `bson:"legacy_single_token,omitempty"`
	RefreshTokenHash     string    `bson:"refresh_token_hash,omitempty"`
	PrevRefreshTokenHash string    `bson:"prev_refresh_token_hash,omitempty"`
	PrevRotatedAtMs      int64     `bson:"prev_rotated_at_ms,omitempty"`
	GraceUntilMs         int64     `bson:"grace_until_ms,omitempty"`
	TokenVersion         int64     `bson:"token_version"`
	CurrentVerAcked      bool      `bson:"current_ver_acked"`
	UnackedRotations     int32     `bson:"unacked_rotations,omitempty"`
	UserAuthEpoch        int64     `bson:"user_auth_epoch"`
	AccessJTI            string    `bson:"access_jti,omitempty"`
	Status               string    `bson:"status"`
	RevokedReason        string    `bson:"revoked_reason,omitempty"`
	RevokedAtMs          int64     `bson:"revoked_at_ms,omitempty"`
	CreatedAtMs          int64     `bson:"created_at_ms"`
	LastActiveAtMs       int64     `bson:"last_active_at_ms"`
	LastIP               string    `bson:"last_ip,omitempty"`
	MaxExpiresAtMs       int64     `bson:"max_expires_at_ms"`
	ExpiresAtMs          int64     `bson:"expires_at_ms"`
	ExpireAt             time.Time `bson:"expire_at"`
}

// NormalizePlatformAndGroup maps client platform identifiers onto strict
// mutual-exclusion platform groups (desktop/mobile/web/unknown).
func NormalizePlatformAndGroup(raw string) (platform string, group string) {
	p := strings.ToLower(strings.TrimSpace(raw))
	switch p {
	case PlatformWindows, "win", "win32", "win64":
		return PlatformWindows, PlatformGroupDesktop
	case PlatformMacOS, "mac", "darwin", "osx":
		return PlatformMacOS, PlatformGroupDesktop
	case PlatformLinux:
		return PlatformLinux, PlatformGroupDesktop
	case PlatformGroupDesktop:
		return PlatformGroupDesktop, PlatformGroupDesktop
	case PlatformAndroid:
		return PlatformAndroid, PlatformGroupMobile
	case PlatformIOS, "iphone", "ipad":
		return PlatformIOS, PlatformGroupMobile
	case PlatformHarmonyOS, "ohos", "harmony", "openharmony":
		return PlatformHarmonyOS, PlatformGroupMobile
	case PlatformGroupMobile:
		return PlatformGroupMobile, PlatformGroupMobile
	case PlatformWeb, "browser":
		return PlatformWeb, PlatformGroupWeb
	default:
		return PlatformUnknown, PlatformGroupUnknown
	}
}

// IsRetiredLegacySession reports whether session metadata belongs to the retired
// single-token auth scheme or lacks required modern device/platform bindings.
func IsRetiredLegacySession(deviceID, platform, platformGroup string, legacySingleToken bool) bool {
	if legacySingleToken {
		return true
	}
	trimmedDeviceID := strings.TrimSpace(deviceID)
	return trimmedDeviceID == "" ||
		strings.HasPrefix(trimmedDeviceID, "legacy_") ||
		strings.EqualFold(strings.TrimSpace(platform), "legacy") ||
		strings.EqualFold(strings.TrimSpace(platformGroup), "legacy")
}
