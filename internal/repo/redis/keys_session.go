// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

// Session, user epoch, and refresh-grace Redis key prefixes.
const (
	SessionKey             = "om:auth:sess:"
	UserEpochKey           = "om:auth:user_epoch:"
	RefreshGraceKey        = "om:auth:refresh_grace:"
	RefreshLockKey         = "om:auth:refresh_lock:"
	RefreshLoginLockPrefix = "om:auth:refresh_lock:login:"
)

// GetSessionKey returns the Redis key storing cached SessionCacheEntry state for sessionID.
func GetSessionKey(sessionID string) string {
	return SessionKey + sessionID
}

// GetUserEpochKey returns the Redis key storing cached UserEpochEntry state for userID.
func GetUserEpochKey(userID string) string {
	return UserEpochKey + userID
}

// GetRefreshGraceKey returns the Redis key storing encrypted RefreshGracePayload for prevRtHash.
func GetRefreshGraceKey(prevRtHash string) string {
	return RefreshGraceKey + prevRtHash
}

// GetRefreshLockKey returns the Redis lock key serializing concurrent refreshes for sessionID.
func GetRefreshLockKey(sessionID string) string {
	return RefreshLockKey + sessionID
}

// GetRefreshLoginLockKey returns the Redis lock key serializing platform-group login eviction.
func GetRefreshLoginLockKey(userID, platformGroup string) string {
	return RefreshLoginLockPrefix + userID + ":" + platformGroup
}
