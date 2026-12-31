// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import goredis "github.com/redis/go-redis/v9"

const (
	userInfoKeyPrefix              = "cohavora:cache:user:"
	userAccountInfoKeyPrefix       = "cohavora:cache:user_account:"
	generateUserIDKey              = "GENERATE_USER_ID_KEY"
	meetingInfoKeyPrefix           = "cohavora:cache:meeting:"
	generateMeetingIDKey           = "GENERATE_MEETING_ID_KEY"
	orgWriteLockKey                = "om:org:write_lock"
	meetingMetaLockKeyPrefix       = "om:meeting:meta_lock:"
	meetingPatrolLockKey           = "om:meeting:patrol_lock"
	meetingSoloSinceKeyPrefix      = "om:meeting:solo_since:"
	meetingMetaDirtyKeyPrefix      = "om:meeting:meta_dirty:"
	meetingPermDirtyKeyPrefix      = "om:meeting:perm_dirty:"
	meetingPartSessionKeyPrefix    = "om:meeting:participant_session:"
	meetingKickedKeyPrefix         = "om:meeting:kicked:"
	meetingAgentLockKeyPrefix      = "meeting:agent:lock:"
	meetingAgentPendingKeyPrefix   = "meeting:agent:pending:"
	adminTokenKeyPrefix            = "om:admin:token:"
	refreshRateLimitFineKeyPrefix  = "om:rl:refresh:k:"
	refreshRateLimitIPKeyPrefix    = "om:rl:refresh:ip:"
	liveKitAdmissionKeyPrefix      = "om:lk:admission:"
	liveKitWebhookEvtKeyPrefix     = "om:lk:webhook:evt:"
	liveKitWebhookTSKeyPrefix      = "om:lk:webhook:ts:"
	callKeyStandalonePrefix        = "om:call:"
	callKeyClusterHashTagPrefix    = "om:{call}:"
	guildVoiceStateKeyPrefix       = "om:guild:vc_state:"
	userActiveVoiceKeyPrefix       = "om:user:active_vc:"
	guildVoiceChannelLockPrefix    = "om:lock:guild:vc:"
	guildVoiceActiveGuildsKey      = "om:guild:vc_active_guilds"
	guildVoicePatrolLockKey        = "om:lock:guild:vc_patrol"
)

// UserInfoKey returns the Redis cache-aside key for a user record indexed by userID.
func UserInfoKey(userID string) string {
	return userInfoKeyPrefix + userID
}

// UserAccountInfoKey returns the Redis cache-aside key for a user record indexed by account.
func UserAccountInfoKey(account string) string {
	return userAccountInfoKeyPrefix + account
}

// GenerateUserIDKey returns the Redis sequence key used as fallback user ID generator.
func GenerateUserIDKey() string {
	return generateUserIDKey
}

// MeetingInfoKey returns the Redis cache-aside key for a meeting record indexed by meetingID.
func MeetingInfoKey(meetingID string) string {
	return meetingInfoKeyPrefix + meetingID
}

// GenerateMeetingIDKey returns the Redis sequence key for monotonic 9-digit meeting IDs.
func GenerateMeetingIDKey() string {
	return generateMeetingIDKey
}

// OrgWriteLockKey returns the distributed lock key serializing organization writes and WAL recovery.
func OrgWriteLockKey() string {
	return orgWriteLockKey
}

// MeetingMetaLockKey returns the per-room distributed lock key serializing LiveKit room metadata mutations.
func MeetingMetaLockKey(meetingID string) string {
	return meetingMetaLockKeyPrefix + meetingID
}

// MeetingPatrolLockKey returns the distributed lock key for the 60s meeting patrol worker.
func MeetingPatrolLockKey() string {
	return meetingPatrolLockKey
}

// MeetingSoloSinceKey returns the solo-participant grace timer key for direct_call rooms.
func MeetingSoloSinceKey(meetingID string) string {
	return meetingSoloSinceKeyPrefix + meetingID
}

// MeetingMetaDirtyKey marks a room whose LiveKit metadata sync outcome was uncertain and needs patrol reconciliation.
func MeetingMetaDirtyKey(meetingID string) string {
	return meetingMetaDirtyKeyPrefix + meetingID
}

// MeetingPermDirtyKey marks a room whose LiveKit participant media permission sync failed and needs patrol reconciliation.
func MeetingPermDirtyKey(meetingID string) string {
	return meetingPermDirtyKeyPrefix + meetingID
}

// MeetingParticipantSessionKey returns the Redis key binding a room participant to an auth sessionID.
func MeetingParticipantSessionKey(meetingID, userID string) string {
	return meetingPartSessionKeyPrefix + meetingID + ":" + userID
}

// MeetingKickedParticipantKey returns the Redis key marking a participant removed by host/co-host until re-invited.
func MeetingKickedParticipantKey(meetingID, userID string) string {
	return meetingKickedKeyPrefix + meetingID + ":" + userID
}

// MeetingAgentLockKey returns the distributed lock key serializing AI agent claims in a meeting.
func MeetingAgentLockKey(meetingID string) string {
	return meetingAgentLockKeyPrefix + meetingID
}

// MeetingAgentPendingKey returns the short-lived pending AI agent claim key for a meeting.
func MeetingAgentPendingKey(meetingID string) string {
	return meetingAgentPendingKeyPrefix + meetingID
}

// CallKey returns the Redis key for call state (`om:call:<kind>:<id>` or Cluster hash-tagged `om:{call}:<kind>:<id>`).
func CallKey(clustered bool, kind, id string) string {
	if clustered {
		return callKeyClusterHashTagPrefix + kind + ":" + id
	}
	return callKeyStandalonePrefix + kind + ":" + id
}

// CallKeyForClient selects the standalone or Cluster hash-tagged CallKey format based on rdb's client type.
func CallKeyForClient(rdb goredis.UniversalClient, kind, id string) string {
	_, clustered := rdb.(*goredis.ClusterClient)
	return CallKey(clustered, kind, id)
}

// AdminTokenKey returns the isolated admin JWT store key for userID.
func AdminTokenKey(userID string) string {
	return adminTokenKeyPrefix + userID
}

// RefreshRateLimitFineKey returns the per-device/per-token-prefix refresh rate-limiter key.
func RefreshRateLimitFineKey(fineKey string) string {
	return refreshRateLimitFineKeyPrefix + fineKey
}

// RefreshRateLimitIPKey returns the per-IP refresh rate-limiter key.
func RefreshRateLimitIPKey(clientIP string) string {
	return refreshRateLimitIPKeyPrefix + clientIP
}

// LiveKitAdmissionKey returns the LiveKit signaling admission generation key for a room/identity hash.
func LiveKitAdmissionKey(hash string) string {
	return liveKitAdmissionKeyPrefix + hash
}

// LiveKitAdmissionLockKey returns the distributed lock key serializing LiveKit admission checks.
func LiveKitAdmissionLockKey(hash string) string {
	return liveKitAdmissionKeyPrefix + hash + ":lock"
}

// LiveKitWebhookEventKey returns the webhook event deduplication key.
func LiveKitWebhookEventKey(eventID string) string {
	return liveKitWebhookEvtKeyPrefix + eventID
}

// LiveKitWebhookTimestampKey returns the monotonic timestamp guard key for LiveKit participant webhooks.
func LiveKitWebhookTimestampKey(roomName, identity string) string {
	return liveKitWebhookTSKeyPrefix + roomName + ":" + identity
}

// GuildVoiceStateKey returns the Redis hash key caching live voice states for guildID (`om:guild:vc_state:<guildID>`).
func GuildVoiceStateKey(guildID string) string {
	return guildVoiceStateKeyPrefix + guildID
}

// UserActiveVoiceKey returns the Redis string key tracking a user's single active voice channel (`om:user:active_vc:<userID>`).
func UserActiveVoiceKey(userID string) string {
	return userActiveVoiceKeyPrefix + userID
}

// GuildVoiceChannelLockKey returns the distributed lock key serializing voice channel capacity and state transitions (`om:lock:guild:vc:<guildID>:<channelID>`).
func GuildVoiceChannelLockKey(guildID, channelID string) string {
	return guildVoiceChannelLockPrefix + guildID + ":" + channelID
}

// GuildVoiceActiveGuildsKey returns the Redis set key tracking guildIDs with active voice states (`om:guild:vc_active_guilds`).
func GuildVoiceActiveGuildsKey() string {
	return guildVoiceActiveGuildsKey
}

// GuildVoicePatrolLockKey returns the distributed lease lock key for the guild voice patrol worker (`om:lock:guild:vc_patrol`).
func GuildVoicePatrolLockKey() string {
	return guildVoicePatrolLockKey
}
