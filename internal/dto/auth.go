// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

// ChangePasswordReq updates a user's password after verifying the current password.
type ChangePasswordReq struct {
	UserID          string `json:"userID"`
	Password        string `json:"password"`
	CurrentPassword string `json:"currentPassword"`
}

// ChangePasswordResp represents the empty response on password update success.
type ChangePasswordResp struct{}

// SessionDTO describes an active client session returned by login and session listing endpoints.
type SessionDTO struct {
	SessionID      string `json:"sessionID"`
	DeviceID       string `json:"deviceID"`
	DeviceName     string `json:"deviceName,omitempty"`
	AppVersion     string `json:"appVersion,omitempty"`
	Platform       string `json:"platform"`
	PlatformGroup  string `json:"platformGroup"`
	CreatedAtMs    int64  `json:"createdAtMs"`
	LastActiveAtMs int64  `json:"lastActiveAtMs"`
	IsCurrent      bool   `json:"isCurrent"`
	Online         bool   `json:"online"`
}

// LoginWithSessionReq represents POST /user/login input.
type LoginWithSessionReq struct {
	Account    string `json:"account"`
	Password   string `json:"password"`
	DeviceID   string `json:"deviceID"`
	Platform   string `json:"platform,omitempty"`
	DeviceName string `json:"deviceName,omitempty"`
	AppVersion string `json:"appVersion,omitempty"`
	ClientIP   string `json:"clientIP,omitempty"`
}

// GuestLoginReq represents POST /user/guest_login input for ephemeral guest meeting sessions.
type GuestLoginReq struct {
	Nickname   string `json:"nickname"`
	DeviceID   string `json:"deviceID"`
	Platform   string `json:"platform,omitempty"`
	DeviceName string `json:"deviceName,omitempty"`
	AppVersion string `json:"appVersion,omitempty"`
	ClientIP   string `json:"clientIP,omitempty"`
}

// LoginWithSessionResp represents POST /user/login and POST /user/guest_login output.
type LoginWithSessionResp struct {
	UserID                  string       `json:"userID"`
	AccessToken             string       `json:"accessToken"`
	RefreshToken            string       `json:"refreshToken"`
	SessionID               string       `json:"sessionID"`
	Nickname                string       `json:"nickname"`
	IsGuest                 bool         `json:"isGuest,omitempty"`
	TokenVersion            int64        `json:"tokenVersion"`
	AccessTokenExpiresAtMs  int64        `json:"accessTokenExpiresAtMs"`
	RefreshTokenExpiresAtMs int64        `json:"refreshTokenExpiresAtMs,omitempty"`
	ServerTimeMs            int64        `json:"serverTimeMs"`
	ActiveSessions          []SessionDTO `json:"activeSessions,omitempty"`
}

// RefreshTokenReq represents POST /user/refresh_token input.
type RefreshTokenReq struct {
	RefreshToken string `json:"refreshToken"`
	DeviceID     string `json:"deviceID"`
	Platform     string `json:"platform"`
	ClientIP     string `json:"clientIP,omitempty"`
}

// RefreshTokenResp represents POST /user/refresh_token output.
type RefreshTokenResp struct {
	AccessToken             string `json:"accessToken"`
	RefreshToken            string `json:"refreshToken"`
	SessionID               string `json:"sessionID"`
	TokenVersion            int64  `json:"tokenVersion"`
	AccessTokenExpiresAtMs  int64  `json:"accessTokenExpiresAtMs"`
	RefreshTokenExpiresAtMs int64  `json:"refreshTokenExpiresAtMs"`
	ServerTimeMs            int64  `json:"serverTimeMs"`
}

// ValidateAccessTokenReq represents an internal access-token validation request.
type ValidateAccessTokenReq struct {
	Token string `json:"token"`
}

// ValidateAccessTokenResp carries validated token and session identity claims.
type ValidateAccessTokenResp struct {
	UserID        string `json:"userID"`
	SessionID     string `json:"sessionID"`
	DeviceID      string `json:"deviceID"`
	Platform      string `json:"platform"`
	PlatformGroup string `json:"platformGroup"`
	TokenVersion  int64  `json:"tokenVersion"`
	AuthEpoch     int64  `json:"authEpoch"`
	IsGuest       bool   `json:"isGuest,omitempty"`
	Nickname      string `json:"nickname,omitempty"`
}

// LogoutSessionReq represents POST /user/logout input.
type LogoutSessionReq struct {
	UserID    string `json:"userID"`
	SessionID string `json:"sessionID,omitempty"`
}

// LogoutSessionResp represents POST /user/logout output.
type LogoutSessionResp struct {
	Revoked bool `json:"revoked"`
}

// ListUserSessionsReq represents an internal request to list a user's active sessions.
type ListUserSessionsReq struct {
	UserID           string `json:"userID"`
	CurrentSessionID string `json:"currentSessionID,omitempty"`
}

// ListUserSessionsResp represents POST /user/sessions output.
type ListUserSessionsResp struct {
	Sessions []SessionDTO `json:"sessions"`
}

// RevokeSessionReq represents POST /user/revoke_session input.
type RevokeSessionReq struct {
	UserID           string `json:"userID"`
	TargetSessionID  string `json:"sessionID"`
	CurrentSessionID string `json:"currentSessionID,omitempty"`
	Reason           string `json:"reason,omitempty"`
}

// RevokeSessionResp represents POST /user/revoke_session output.
type RevokeSessionResp struct {
	Revoked bool `json:"revoked"`
}

// RevokeAllUserSessionsReq revokes all sessions for a target user.
type RevokeAllUserSessionsReq struct {
	UserID    string `json:"userID"`
	Reason    string `json:"reason,omitempty"`
	BumpEpoch bool   `json:"bumpEpoch,omitempty"`
}

// RevokeAllUserSessionsResp reports how many sessions were revoked.
type RevokeAllUserSessionsResp struct {
	KickedSessions int `json:"kickedSessions"`
}

// SetUserAccountStatusReq updates an account's active/disabled status.
type SetUserAccountStatusReq struct {
	UserID         string `json:"userID"`
	Status         int32  `json:"status"`
	Reason         string `json:"reason,omitempty"`
	OperatorUserID string `json:"-"`
}

// SetUserAccountStatusResp reports account status update and kicked session counts.
type SetUserAccountStatusResp struct {
	Updated        bool `json:"updated"`
	KickedSessions int  `json:"kickedSessions"`
}

// AckSessionVersionReq acknowledges the client's current access token version.
type AckSessionVersionReq struct {
	SessionID    string `json:"sessionID"`
	TokenVersion int64  `json:"tokenVersion"`
}

// AckSessionVersionResp acknowledges session version processing.
type AckSessionVersionResp struct {
	Ok bool `json:"ok"`
}
