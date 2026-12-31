// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package repo defines persistence, cache, and transaction boundary contracts.
package repo

import (
	"context"
	"errors"
	"time"

	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// ErrOrgWriteSuperseded indicates an optimistic version conflict or superseded organization write.
var ErrOrgWriteSuperseded = errors.New("organization write was superseded")

type txContextKey struct{}

// MarkInTransaction returns a derived context indicating execution inside an active database transaction.
func MarkInTransaction(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, txContextKey{}, true)
}

// IsInTransaction reports whether ctx executes inside an active database transaction.
func IsInTransaction(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(txContextKey{}).(bool)
	return v
}

// TxRunner executes database operations inside an atomic transaction when supported by the backend.
type TxRunner interface {
	Transaction(ctx context.Context, fn func(ctx context.Context) error) error
}

// StrictTxRunner executes atomic multi-document transactions and consistent snapshot reads.
// MongoDB-backed implementations fail closed instead of downgrading on standalone servers.
type StrictTxRunner interface {
	TransactionStrict(ctx context.Context, fn func(ctx context.Context) error) error
	ReadSnapshot(ctx context.Context, fn func(ctx context.Context) error) error
}

// OrgFenceDB provides database-level CAS fencing and diff-based snapshot replacement
// on the organization tree collections inside an active transaction.
type OrgFenceDB interface {
	ClaimOrgWriteFence(ctx context.Context, expectedVersion int64, checkVersion bool, minVersion int64) (int64, error)
	ReplaceOrgSnapshotFenced(ctx context.Context, depts []*model.OrgDepartment, members []*model.UserDepartmentMember, version int64) error
}

// UserCacheInvalidator applies deferred Redis cache invalidation and epoch sync after a transaction commits.
type UserCacheInvalidator interface {
	InvalidateUsers(ctx context.Context, userIDs, accounts []string)
	SyncUserEpochAfterTx(ctx context.Context, userID, account string, epoch int64)
}

// UserDB defines direct MongoDB persistence operations on the `user` and `user_meta` collections.
type UserDB interface {
	Create(ctx context.Context, users []*model.User) error
	TakeByUserID(ctx context.Context, userID string) (*model.User, error)
	TakeByAccount(ctx context.Context, account string) (*model.User, error)
	TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error)
	Find(ctx context.Context, userIDs []string) ([]*model.User, error)
	FindByAccounts(ctx context.Context, accounts []string) ([]*model.User, error)
	UpdateByMap(ctx context.Context, userID string, args map[string]any) error
	IncrementAuthEpoch(ctx context.Context, userID string) (int64, error)
	UpdateStatusAndBumpEpoch(ctx context.Context, userID string, status int32) (int64, error)
	SearchByPrefix(ctx context.Context, keyword string, deptID string, restrictUserIDs []string, offset, limit int64) ([]*model.User, int64, error)
	ListAll(ctx context.Context, keyword string, offset, limit int64) ([]*model.User, int64, error)
	ListAfterUserID(ctx context.Context, afterUserID string, limit int64) ([]*model.User, error)
	Count(ctx context.Context) (int64, error)
	NextUserID(ctx context.Context) (string, error)
}

// UserCursorScanner streams users in ascending `user_id` index order without offset skip scans.
type UserCursorScanner interface {
	ListAfterUserID(ctx context.Context, afterUserID string, limit int64) ([]*model.User, error)
}

// UserStore combines UserDB with Redis cache-aside user lookups and ID generation fallback.
type UserStore interface {
	Create(ctx context.Context, users []*model.User) error
	FindByUserIDs(ctx context.Context, userIDs []string) ([]*model.User, error)
	FindWithError(ctx context.Context, userIDs []string) ([]*model.User, error)
	GetByAccount(ctx context.Context, account string) (*model.User, error)
	FindByAccounts(ctx context.Context, accounts []string) ([]*model.User, error)
	TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error)
	SearchByPrefix(ctx context.Context, keyword string, deptID string, restrictUserIDs []string, offset, limit int64) ([]*model.User, int64, error)
	ListAll(ctx context.Context, keyword string, offset, limit int64) ([]*model.User, int64, error)
	UpdateProfile(ctx context.Context, userID, account string, fields map[string]any) error
	UpdatePassword(ctx context.Context, userID, account, passwordHash string) (int64, error)
	IncrementAuthEpoch(ctx context.Context, userID, account string) (int64, error)
	UpdateStatusAndBumpEpoch(ctx context.Context, userID, account string, status int32) (int64, error)
	NextUserID(ctx context.Context) (string, error)
}

// MeetingDB defines direct MongoDB persistence operations on the `meeting` and `meeting_meta` collections.
type MeetingDB interface {
	Create(ctx context.Context, meetings []*model.MeetingInfo) error
	Delete(ctx context.Context, meetingID string) error
	Take(ctx context.Context, meetingID string) (*model.MeetingInfo, error)
	TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error)
	FindByMeetingIDs(ctx context.Context, meetingIDs []string) ([]*model.MeetingInfo, error)
	FindByCreatorAndStatus(ctx context.Context, creatorUserID string, statuses []string) ([]*model.MeetingInfo, error)
	FindVisibleMeetings(ctx context.Context, userID string, statuses []string) ([]*model.MeetingInfo, error)
	FindByStatus(ctx context.Context, statuses []string) ([]*model.MeetingInfo, error)
	Update(ctx context.Context, meetingID string, fields map[string]any) error
	UpdateIfStatus(ctx context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error)
	NextMeetingID(ctx context.Context) (string, error)
}

// MeetingConditionalUpdater performs compare-and-set updates guarded by the current meeting status.
type MeetingConditionalUpdater interface {
	UpdateIfStatus(ctx context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error)
}

// MeetingStore combines MeetingDB with Redis cache-aside meeting lookups and meeting ID allocation.
type MeetingStore interface {
	Create(ctx context.Context, meetings []*model.MeetingInfo) error
	Delete(ctx context.Context, meetingID string) error
	TakeWithError(ctx context.Context, meetingID string) (*model.MeetingInfo, error)
	TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error)
	FindByMeetingIDs(ctx context.Context, meetingIDs []string) ([]*model.MeetingInfo, error)
	FindByCreatorAndStatus(ctx context.Context, creatorUserID string, statuses []string) ([]*model.MeetingInfo, error)
	FindVisibleMeetings(ctx context.Context, userID string, statuses []string) ([]*model.MeetingInfo, error)
	FindByStatus(ctx context.Context, statuses []string) ([]*model.MeetingInfo, error)
	Update(ctx context.Context, meetingID string, fields map[string]any) error
	UpdateIfStatus(ctx context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error)
	NextMeetingID(ctx context.Context) (string, error)
}

// ContactDB defines MongoDB persistence operations for organization hierarchy, employee records,
// personal contacts, contact groups, and contact requests.
type ContactDB interface {
	// Organization tree and employee records
	ListDepartments(ctx context.Context) ([]*model.OrgDepartment, int64, error)
	GetDepartment(ctx context.Context, deptID string) (*model.OrgDepartment, error)
	UpsertDepartment(ctx context.Context, dept *model.OrgDepartment) error
	EnsureDepartmentPath(ctx context.Context, slashPath string) ([]*model.OrgDepartment, error)
	SetUserDepartments(ctx context.Context, userID string, deptIDs []string, isLeader bool) error
	ListDepartmentMembers(ctx context.Context, deptID string, offset, limit int64) ([]*model.UserDepartmentMember, int64, error)
	ListAllDepartmentMembers(ctx context.Context) ([]*model.UserDepartmentMember, error)
	ListUserDepartments(ctx context.Context, userID string) ([]*model.UserDepartmentMember, error)
	ListUsersDepartments(ctx context.Context, userIDs []string) (map[string][]*model.UserDepartmentMember, error)
	ReplaceOrgSnapshot(ctx context.Context, depts []*model.OrgDepartment, members []*model.UserDepartmentMember, minVersion int64) (int64, error)
	BumpOrgTreeVersion(ctx context.Context, minVersion int64) (int64, error)
	GetOrgTreeMemberCounts(ctx context.Context) (bool, error)
	SetOrgTreeMemberCounts(ctx context.Context, show bool) error
	GetCrossDepartmentProfileDetails(ctx context.Context) (bool, error)
	SetCrossDepartmentProfileDetails(ctx context.Context, show bool) error
	GetOrgMemberVisibility(ctx context.Context) (string, error)
	SetOrgMemberVisibility(ctx context.Context, visibility string) error
	GetOrgCode(ctx context.Context) (string, error)
	EnsureOrgCode(ctx context.Context) (string, error)
	AllocateDeptCode(ctx context.Context) (string, error)
	AllocateEmployeeNo(ctx context.Context) (string, error)
	CreateEmployeeRecord(ctx context.Context, rec *model.OrgEmployeeRecord) error
	UpdateActiveEmployeeRecord(ctx context.Context, userID, nickname, jobTitle string, deptNames []string) error
	MarkEmployeeRecordRemoved(ctx context.Context, userID string, removedAt int64, reason, removedByUserID, removedByAccount string, lastDeptNames []string) (int64, error)
	ListUserEmployeeRecords(ctx context.Context, userID string) ([]*model.OrgEmployeeRecord, error)
	ListAllEmployeeRecords(ctx context.Context) ([]*model.OrgEmployeeRecord, error)

	// Personal contacts and groups
	ListRelations(ctx context.Context, ownerUserID string, updatedAfterMs int64) ([]*model.ContactRelation, error)
	GetRelation(ctx context.Context, ownerUserID, targetUserID string) (*model.ContactRelation, error)
	EnsurePersonalContact(ctx context.Context, ownerUserID, targetUserID string) (*model.ContactRelation, error)
	UpsertRelation(ctx context.Context, rel *model.ContactRelation) error
	RemoveRelation(ctx context.Context, ownerUserID, targetUserID string) error
	IsBlocked(ctx context.Context, ownerUserID, targetUserID string) (bool, error)
	FindUsersBlockingViewer(ctx context.Context, ownerIDs []string, viewerID string) (map[string]bool, error)
	ListGroups(ctx context.Context, ownerUserID string) ([]*model.ContactGroup, error)
	UpsertGroup(ctx context.Context, group *model.ContactGroup) error
	DeleteGroup(ctx context.Context, ownerUserID, groupID string) error

	// Contact requests
	CreateRequest(ctx context.Context, req *model.ContactRequest) error
	GetRequest(ctx context.Context, requestID string) (*model.ContactRequest, error)
	FindPendingRequest(ctx context.Context, fromUserID, toUserID string) (*model.ContactRequest, error)
	UpdateRequestStatus(ctx context.Context, requestID string, expectedStatus, newStatus int32, handledAt int64) (bool, error)
	ListRequests(ctx context.Context, userID string, limit int64) ([]*model.ContactRequest, error)
}

// PushTokenDB defines MongoDB persistence operations on `push_device_tokens`.
type PushTokenDB interface {
	Upsert(ctx context.Context, rec *model.PushDeviceToken) error
	Delete(ctx context.Context, userID, deviceID, provider string) error
	DeleteByUserID(ctx context.Context, userID string) error
	DeleteByProviderToken(ctx context.Context, provider, token string) error
	FindByUserID(ctx context.Context, userID string) ([]*model.PushDeviceToken, error)
}

// SessionDB defines direct MongoDB persistence operations on `user_sessions`.
type SessionDB interface {
	Create(ctx context.Context, session *model.UserSession) error
	TakeBySessionID(ctx context.Context, sessionID string) (*model.UserSession, error)
	TakeByRefreshHash(ctx context.Context, rtHash string) (*model.UserSession, error)
	TakeByPrevRefreshHash(ctx context.Context, prevRtHash string) (*model.UserSession, error)
	ListActiveByUserID(ctx context.Context, userID string) ([]*model.UserSession, error)
	ListActiveByUserAndGroup(ctx context.Context, userID, platformGroup string) ([]*model.UserSession, error)
	// CASRotateRefresh atomically rotates refresh_token_hash / token_version when token_version matches.
	CASRotateRefresh(ctx context.Context, sessionID string, expectedVersion int64, expectedCurHash string, newHash string, rotatedAtMs int64, graceUntilMs int64, newExpiresAtMs int64, newExpireAt time.Time, newAccessJTI string, unackedRotations int32, userAuthEpoch int64, clientIP string) (*model.UserSession, error)
	MarkCurrentVerAcked(ctx context.Context, sessionID string, tokenVersion int64) error
	RevokeBySessionIDs(ctx context.Context, sessionIDs []string, reason string, revokedAtMs int64, expireAt time.Time) error
	RevokeAllByUserID(ctx context.Context, userID string, reason string, revokedAtMs int64, expireAt time.Time) ([]*model.UserSession, error)
}

// SessionCacheEntry stores hot-path access token validation state in Redis (`om:auth:sess:<sessionID>`).
type SessionCacheEntry struct {
	UserID              string `json:"uid"`
	DeviceID            string `json:"did"`
	Platform            string `json:"plat"`
	PlatformGroup       string `json:"pg"`
	IsGuest             bool   `json:"guest,omitempty"`
	GuestNickname       string `json:"gnick,omitempty"`
	LegacySingleToken   bool   `json:"legacySingleToken,omitempty"`
	TokenVersion        int64  `json:"ver"`
	CurrentVerAcked     bool   `json:"acked"`
	AuthEpoch           int64  `json:"ep"`
	Status              string `json:"status"`
	RevokedReason       string `json:"reason,omitempty"`
	PrevVerGraceUntilMs int64  `json:"prevVerGraceUntilMs,omitempty"`
	ExpiresAtMs         int64  `json:"expMs"`
}

// UserEpochEntry stores cached user credential epoch and status in Redis (`om:auth:user_epoch:<userID>`).
type UserEpochEntry struct {
	AuthEpoch int64 `json:"ep"`
	Status    int32 `json:"status"`
}

// RefreshGracePayload holds encrypted rotation replay data in Redis (`om:auth:refresh_grace:<prevRtHash>`).
type RefreshGracePayload struct {
	AccessToken             string `json:"accessToken"`
	RefreshToken            string `json:"refreshToken"`
	SessionID               string `json:"sessionID"`
	TokenVersion            int64  `json:"tokenVersion"`
	AccessTokenExpiresAtMs  int64  `json:"accessTokenExpiresAtMs"`
	RefreshTokenExpiresAtMs int64  `json:"refreshTokenExpiresAtMs"`
	ServerTimeMs            int64  `json:"serverTimeMs"`
}

// SessionCache defines Redis session validation cache, refresh grace AEAD replay, and lock primitives.
type SessionCache interface {
	SetSessionCache(ctx context.Context, sessionID string, entry *SessionCacheEntry, ttl time.Duration) error
	SetUserEpochCache(ctx context.Context, userID string, entry *UserEpochEntry, ttl time.Duration) error
	SaveRefreshGrace(ctx context.Context, prevRtHash string, payload *RefreshGracePayload, ttl time.Duration) error
	LoadRefreshGrace(ctx context.Context, prevRtHash string) (*RefreshGracePayload, error)
	DeleteRefreshGrace(ctx context.Context, prevRtHash string) error
	AcquireRefreshLock(ctx context.Context, sessionID, lockToken string, ttl time.Duration) (bool, error)
	ReleaseRefreshLock(ctx context.Context, sessionID, lockToken string) error
}

// SessionStore coordinates SessionDB persistence with SessionCache synchronization and locks.
type SessionStore interface {
	Create(ctx context.Context, session *model.UserSession, cacheTTL time.Duration) error
	TakeBySessionID(ctx context.Context, sessionID string) (*model.UserSession, error)
	TakeByRefreshHash(ctx context.Context, rtHash string) (*model.UserSession, error)
	TakeByPrevRefreshHash(ctx context.Context, prevRtHash string) (*model.UserSession, error)
	ListActiveByUserID(ctx context.Context, userID string) ([]*model.UserSession, error)
	ListActiveByUserAndGroup(ctx context.Context, userID, platformGroup string) ([]*model.UserSession, error)
	CASRotateRefresh(ctx context.Context, sessionID string, expectedVersion int64, expectedCurHash string, newHash string, rotatedAtMs int64, graceUntilMs int64, newExpiresAtMs int64, newExpireAt time.Time, newAccessJTI string, unackedRotations int32, userAuthEpoch int64, clientIP string, cacheTTL time.Duration, prevVerGraceMs int64) (*model.UserSession, error)
	MarkCurrentVerAcked(ctx context.Context, sessionID string, tokenVersion int64, entry *SessionCacheEntry, cacheTTL time.Duration) error
	RevokeBySessionIDs(ctx context.Context, userID string, sessionIDs []string, reason string, revokedAtMs int64, expireAt time.Time, tombstoneTTL time.Duration) error
	RevokeAllByUserID(ctx context.Context, userID string, reason string, revokedAtMs int64, expireAt time.Time, tombstoneTTL time.Duration) ([]*model.UserSession, error)
	SyncSessionCache(ctx context.Context, sess *model.UserSession, ttl time.Duration, prevVerGraceUntilMs int64) error
	SyncUserEpochCache(ctx context.Context, userID string, authEpoch int64, status int32, ttl time.Duration) error
	SaveRefreshGrace(ctx context.Context, prevRtHash string, payload *RefreshGracePayload, ttl time.Duration) error
	LoadRefreshGrace(ctx context.Context, prevRtHash string) (*RefreshGracePayload, error)
	DeleteRefreshGrace(ctx context.Context, prevRtHash string) error
	AcquireRefreshLock(ctx context.Context, sessionID, lockToken string, ttl time.Duration) (bool, error)
	ReleaseRefreshLock(ctx context.Context, sessionID, lockToken string) error
}

// GuildDB defines persistence operations for community servers (guilds), roles, channels,
// memberships, invites, user preferences, and channel messages.
type GuildDB interface {
	CreateGuildBundle(ctx context.Context, guild *model.Guild, roles []*model.GuildRole, channels []*model.GuildChannel, ownerMember *model.GuildMember, invite *model.GuildInvite) error
	GetGuild(ctx context.Context, guildID string) (*model.Guild, error)
	GetGuildsByIDs(ctx context.Context, guildIDs []string) ([]*model.Guild, error)
	GuildIDExists(ctx context.Context, guildID string) (bool, error)
	UpdateGuild(ctx context.Context, guildID string, fields map[string]any) (*model.Guild, error)
	DeleteGuildCascade(ctx context.Context, guildID string) error

	CreateInvite(ctx context.Context, invite *model.GuildInvite) error
	GetInviteByCode(ctx context.Context, code string) (*model.GuildInvite, error)
	GetGuildByDefaultInviteCode(ctx context.Context, code string) (*model.Guild, error)

	ListRoles(ctx context.Context, guildID string) ([]*model.GuildRole, error)
	UpsertRole(ctx context.Context, role *model.GuildRole) error
	DeleteRoleAndDetach(ctx context.Context, guildID, roleID string) error

	GetBan(ctx context.Context, guildID, userID string) (*model.GuildBan, error)
	ListBans(ctx context.Context, guildID string) ([]*model.GuildBan, error)
	UpsertBan(ctx context.Context, ban *model.GuildBan) error
	DeleteBan(ctx context.Context, guildID, userID string) (bool, error)

	GetMember(ctx context.Context, guildID, userID string) (*model.GuildMember, error)
	ListGuildMembers(ctx context.Context, guildID string) ([]*model.GuildMember, error)
	ListUserGuildMemberships(ctx context.Context, userID string) ([]*model.GuildMember, error)
	FilterSharedGuildUserIDs(ctx context.Context, guildIDs []string, candidateUserIDs []string) (map[string]struct{}, error)
	AddMember(ctx context.Context, member *model.GuildMember) error
	UpdateMemberRoles(ctx context.Context, guildID, userID string, roleIDs []string, updatedAtMs int64) error
	RemoveMember(ctx context.Context, guildID, userID string) error

	GetChannel(ctx context.Context, guildID, channelID string) (*model.GuildChannel, error)
	ListChannels(ctx context.Context, guildID string) ([]*model.GuildChannel, error)
	CreateChannel(ctx context.Context, ch *model.GuildChannel) error
	UpdateChannel(ctx context.Context, guildID, channelID string, fields map[string]any) (*model.GuildChannel, error)
	UpdateChannelLastPreviewIfSeq(ctx context.Context, guildID, channelID string, expectedSeq int64, preview string) error
	DeleteChannel(ctx context.Context, guildID, channelID string) error
	ClearParentChannel(ctx context.Context, guildID, parentChannelID string) error

	GetGuildPref(ctx context.Context, guildID, userID string) (*model.GuildMemberPref, error)
	ListGuildPrefsByGuild(ctx context.Context, guildID string) (map[string]*model.GuildMemberPref, error)
	ListUserGuildPrefs(ctx context.Context, userID string, guildIDs []string) (map[string]*model.GuildMemberPref, error)
	UpsertGuildPref(ctx context.Context, pref *model.GuildMemberPref) error

	GetChannelPref(ctx context.Context, guildID, channelID, userID string) (*model.GuildChannelPref, error)
	ListUserChannelPrefs(ctx context.Context, guildID, userID string) (map[string]*model.GuildChannelPref, error)
	UpsertChannelPref(ctx context.Context, pref *model.GuildChannelPref) error

	NextChannelMsgSeq(ctx context.Context, guildID, channelID string) (int64, error)
	FindChannelMessageByClientID(ctx context.Context, guildID, channelID, senderUserID, clientMsgID string) (*model.ChannelMessage, error)
	CreateChannelMessageAndTouchChannel(ctx context.Context, msg *model.ChannelMessage, preview string) error
	GetChannelMessage(ctx context.Context, guildID, channelID, messageID string) (*model.ChannelMessage, error)
	ListChannelMessages(ctx context.Context, guildID, channelID string, beforeSeq int64, limit int64, pinnedOnly bool) ([]*model.ChannelMessage, bool, error)
	ToggleChannelMessageReaction(ctx context.Context, guildID, channelID, messageID, emoji, userID string, add bool) (*model.ChannelMessage, error)
	SetChannelMessagePinned(ctx context.Context, guildID, channelID, messageID string, pinned bool) (*model.ChannelMessage, error)
	SoftDeleteChannelMessage(ctx context.Context, guildID, channelID, messageID string) error
	SearchChannelMessages(ctx context.Context, guildID string, allowedChannelIDs []string, keyword string, limit int64) ([]*model.ChannelMessage, error)

	SaveMediaBlob(ctx context.Context, blob *model.MediaBlob) error
	GetMediaBlob(ctx context.Context, mediaID string) (*model.MediaBlob, error)
}

// DirectMessageDB defines persistence operations for 1v1 direct message threads, member states, and messages.
type DirectMessageDB interface {
	GetThread(ctx context.Context, threadID string) (*model.DmThread, error)
	EnsureThread(ctx context.Context, userAID, userBID string, nowMs int64) (*model.DmThread, error)
	GetMemberState(ctx context.Context, threadID, userID string) (*model.DmThreadMemberState, error)
	// UpsertMemberState merges read and visibility cursors and returns the stored state in place.
	UpsertMemberState(ctx context.Context, state *model.DmThreadMemberState) error
	ListUserOpenThreads(ctx context.Context, userID string) ([]*model.DmThread, map[string]*model.DmThreadMemberState, error)
	CountUnreadDmMessages(ctx context.Context, ranges []model.DmUnreadRange) (map[string]int64, error)
	NextDmMsgSeq(ctx context.Context, threadID string) (int64, error)
	FindDmMessageByClientID(ctx context.Context, threadID, senderUserID, clientMsgID string) (*model.DmMessage, error)
	CreateDmMessageAndTouchThread(ctx context.Context, msg *model.DmMessage, preview string) (*model.DmThread, error)
	ListPendingDmMessages(ctx context.Context, afterMessageID string, limit int64) ([]*model.DmMessage, error)
	// CompleteDmIndexing clears a pending marker after delivery acknowledgement or suppression.
	CompleteDmIndexing(ctx context.Context, threadID, messageID string) (bool, error)
	GetDmMessage(ctx context.Context, threadID, messageID string) (*model.DmMessage, error)
	ListDmMessages(ctx context.Context, threadID string, beforeSeq int64, limit int64) ([]*model.DmMessage, bool, error)
}

// GuildVoiceStateStore manages ephemeral real-time voice channel member states
// (`om:guild:vc_state:<guildID>`) and single-account active voice pointers (`om:user:active_vc:<userID>`).
type GuildVoiceStateStore interface {
	JoinVoice(ctx context.Context, state model.VoiceMemberState) (prev *model.VoiceMemberState, channelStates []model.VoiceMemberState, err error)
	UpdateVoiceState(ctx context.Context, guildID, channelID, userID string, fn func(cur *model.VoiceMemberState) error) (*model.VoiceMemberState, error)
	LeaveVoice(ctx context.Context, guildID, channelID, userID string) (*model.VoiceMemberState, bool, error)
	LeaveRoomAll(ctx context.Context, guildID, channelID string) ([]model.VoiceMemberState, error)
	GetVoiceState(ctx context.Context, guildID, userID string) (*model.VoiceMemberState, error)
	GetUserActiveVoice(ctx context.Context, userID string) (*model.ActiveUserVoiceRef, error)
	ListGuildVoiceStates(ctx context.Context, guildID string) ([]model.VoiceMemberState, error)
	ListChannelVoiceStates(ctx context.Context, guildID, channelID string) ([]model.VoiceMemberState, error)
}
