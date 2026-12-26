// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
)

const (
	PresenceOffline   = "offline"
	PresenceOnline    = "online"
	PresenceAway      = "away"
	PresenceInMeeting = "in_meeting"

	PresenceConnTTL        = 45 * time.Second
	PresenceMeetingTTL     = 4 * time.Hour
	PresenceMeetingIdleTTL = 5 * time.Minute

	presenceInMeetingIndexKey = "om:presence:in_meeting_index"

	userJoinLockKeyPrefix   = "om:meeting:user_join_lock:"
	userJoinLockTTL         = 15 * time.Second
	userJoinLockWaitTimeout = 8 * time.Second
	userJoinLockShardCount  = 64
)

var localUserJoinLocks [userJoinLockShardCount]sync.Mutex

type heldUserJoinLocksContextKey struct{}

type heldUserJoinLocks struct {
	users  map[string]struct{}
	shards map[uint32]struct{}
}

// UserJoinLockKey returns the per-user distributed lock key serializing room join/accept operations.
func UserJoinLockKey(userID string) string {
	return userJoinLockKeyPrefix + userID
}

func userJoinLockShard(userID string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(userID))
	return h.Sum32() % userJoinLockShardCount
}

// WithUserJoinLocks acquires distributed and in-process join locks for userIDs in strict
// sorted order (distributed locks by userID first, then deduplicated sorted local shards).
// Lock order across services MUST stay user_join_lock -> withRoomLock.
// Already-held locks recorded in ctx are skipped to keep nested AcceptCall -> CreateDirectCallMeeting reentrant.
func WithUserJoinLocks(
	ctx context.Context,
	rdb goredis.UniversalClient,
	userIDs []string,
	fn func(lockCtx context.Context) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	prev, _ := ctx.Value(heldUserJoinLocksContextKey{}).(*heldUserJoinLocks)
	toLock := make([]string, 0, len(userIDs))
	for _, raw := range userIDs {
		uid := strings.TrimSpace(raw)
		if uid == "" {
			continue
		}
		if prev != nil {
			if _, held := prev.users[uid]; held {
				continue
			}
		}
		toLock = append(toLock, uid)
	}
	slices.Sort(toLock)
	toLock = slices.Compact(toLock)
	if len(toLock) == 0 {
		return fn(ctx)
	}

	releases := make([]func(), 0, len(toLock))
	defer func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}()
	if rdb != nil {
		for _, uid := range toLock {
			lockCtx, cancel := context.WithTimeout(ctx, userJoinLockWaitTimeout)
			release, err := rediskeys.AcquireDistributedLock(
				lockCtx,
				rdb,
				UserJoinLockKey(uid),
				userJoinLockTTL,
				15*time.Millisecond,
			)
			cancel()
			if err != nil {
				return fmt.Errorf("acquire user join lock failed: %w", err)
			}
			releases = append(releases, release)
		}
	}

	shards := make([]uint32, 0, len(toLock))
	for _, uid := range toLock {
		idx := userJoinLockShard(uid)
		if prev != nil {
			if _, held := prev.shards[idx]; held {
				continue
			}
		}
		shards = append(shards, idx)
	}
	slices.Sort(shards)
	shards = slices.Compact(shards)
	for _, idx := range shards {
		localUserJoinLocks[idx].Lock()
	}
	defer func() {
		for i := len(shards) - 1; i >= 0; i-- {
			localUserJoinLocks[shards[i]].Unlock()
		}
	}()

	next := &heldUserJoinLocks{
		users:  make(map[string]struct{}, len(toLock)),
		shards: make(map[uint32]struct{}, len(shards)),
	}
	if prev != nil {
		for uid := range prev.users {
			next.users[uid] = struct{}{}
		}
		for idx := range prev.shards {
			next.shards[idx] = struct{}{}
		}
	}
	for _, uid := range toLock {
		next.users[uid] = struct{}{}
	}
	for _, idx := range shards {
		next.shards[idx] = struct{}{}
	}
	return fn(context.WithValue(ctx, heldUserJoinLocksContextKey{}, next))
}

// MeetingPresenceState classifies the cached active-meeting state of a user.
type MeetingPresenceState int

const (
	// MeetingPresenceUnknown indicates no authoritative active or idle cache entry is available.
	MeetingPresenceUnknown MeetingPresenceState = iota
	// MeetingPresenceInMeeting indicates a cached active meetingID exists for the user.
	MeetingPresenceInMeeting
	// MeetingPresenceConfirmedIdle indicates the user was recently confirmed not to be in any meeting.
	MeetingPresenceConfirmedIdle
)

// PresenceRecord represents the synthesized availability state of a user.
type PresenceRecord struct {
	UserID      string `json:"userID"`
	Status      string `json:"status"` // offline | online | away | in_meeting
	MeetingID   string `json:"meetingID,omitempty"`
	UpdatedAtMs int64  `json:"updatedAtMs"`
}

// TrackedMeetingPresence represents an indexed active meeting presence entry used by patrol reconciliation.
type TrackedMeetingPresence struct {
	UserID    string
	MeetingID string
	UpdatedMs int64
}

var trackedMeetingEpochSeq atomic.Uint64

func nextTrackedMeetingEpoch() string {
	seq := trackedMeetingEpochSeq.Add(1)
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	return fmt.Sprintf("e%x%x", seq, rnd)
}

func formatTrackedMeetingEntry(meetingID string, updatedMs int64) string {
	return fmt.Sprintf("%s|%d", meetingID, updatedMs)
}

func formatTrackedMeetingEntryWithEpoch(meetingID string, updatedMs int64, epoch string) string {
	if epoch == "" {
		return formatTrackedMeetingEntry(meetingID, updatedMs)
	}
	return fmt.Sprintf("%s|%d|%s", meetingID, updatedMs, epoch)
}

func isTrackedMeetingEpoch(s string) bool {
	if len(s) < 2 || s[0] != 'e' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func parseTrackedMeetingEntry(raw string) (meetingID string, updatedMs int64, ok bool) {
	base := raw
	if idx := strings.LastIndex(base, "|"); idx > 0 && idx < len(base)-1 {
		if isTrackedMeetingEpoch(base[idx+1:]) {
			base = base[:idx]
		}
	}
	idx := strings.LastIndex(base, "|")
	if idx <= 0 || idx == len(base)-1 {
		return "", 0, false
	}
	meetingID = base[:idx]
	if meetingID == "" {
		return "", 0, false
	}
	ts, err := strconv.ParseInt(base[idx+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return meetingID, ts, true
}

func presenceConnsKey(userID string) string {
	return "om:presence:conns:" + userID
}

func presenceMeetingKey(userID string) string {
	return "om:presence:meeting:" + userID
}

func presenceMeetingIdleKey(userID string) string {
	return "om:presence:meeting_idle:" + userID
}

func (h *Hub) presenceKey(kind, userID string) string {
	if h != nil && h.rdb != nil {
		if _, clustered := h.rdb.(*goredis.ClusterClient); clustered {
			return "om:presence:{" + hex.EncodeToString([]byte(userID)) + "}:" + kind
		}
	}
	return "om:presence:" + kind + ":" + userID
}

func (h *Hub) userPresenceConnsKey(userID string) string {
	return h.presenceKey("conns", userID)
}

func (h *Hub) userPresenceMeetingKey(userID string) string {
	return h.presenceKey("meeting", userID)
}

func (h *Hub) userPresenceMeetingIdleKey(userID string) string {
	return h.presenceKey("meeting_idle", userID)
}

func (h *Hub) markIdleBypass() {
	if h == nil {
		return
	}
	target := time.Now().Add(PresenceMeetingIdleTTL).UnixNano()
	for {
		cur := h.idleBypassUntil.Load()
		if cur >= target || h.idleBypassUntil.CompareAndSwap(cur, target) {
			return
		}
	}
}

type connPresenceEntry struct {
	GatewayID   string `json:"gatewayId,omitempty"`
	SessionID   string `json:"sessionId,omitempty"`
	ManualState string `json:"manualState"`
	UpdatedMs   int64  `json:"updatedMs"`
}

// SynthesizePresence computes effective presence strictly following the priority:
// InMeeting (highest priority) -> Offline -> Away -> Online.
func SynthesizePresence(userID string, connAlive bool, manualState string, meetingID string, updatedAtMs int64) PresenceRecord {
	rec := PresenceRecord{
		UserID:      userID,
		UpdatedAtMs: updatedAtMs,
	}
	if meetingID != "" {
		rec.Status = PresenceInMeeting
		rec.MeetingID = meetingID
		return rec
	}
	if !connAlive {
		rec.Status = PresenceOffline
		return rec
	}
	if strings.EqualFold(strings.TrimSpace(manualState), PresenceAway) {
		rec.Status = PresenceAway
		return rec
	}
	rec.Status = PresenceOnline
	return rec
}

// SynthesizePresenceFromConns aggregates all active connections for a user.
// Any live connection in "online" state overrides "away" connections; only when
// all live connections are "away" does presence become "away".
func SynthesizePresenceFromConns(userID string, rawEntries map[string]string, meetingID string, nowMs int64) PresenceRecord {
	maxStaleMs := int64((PresenceConnTTL + 10*time.Second) / time.Millisecond)
	alive := false
	effectiveManual := PresenceAway
	for _, raw := range rawEntries {
		var entry connPresenceEntry
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			continue
		}
		if nowMs > 0 && entry.UpdatedMs > 0 && nowMs-entry.UpdatedMs > maxStaleMs {
			continue
		}
		alive = true
		if !strings.EqualFold(strings.TrimSpace(entry.ManualState), PresenceAway) {
			effectiveManual = PresenceOnline
		}
	}
	if !alive {
		effectiveManual = ""
	}
	return SynthesizePresence(userID, alive, effectiveManual, meetingID, nowMs)
}

// OnlineSessionIDsFromConns returns the set of session IDs backed by non-stale WebSocket connections.
func OnlineSessionIDsFromConns(rawEntries map[string]string, nowMs int64) map[string]struct{} {
	maxStaleMs := int64((PresenceConnTTL + 10*time.Second) / time.Millisecond)
	out := make(map[string]struct{})
	for _, raw := range rawEntries {
		var entry connPresenceEntry
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			continue
		}
		if nowMs > 0 && entry.UpdatedMs > 0 && nowMs-entry.UpdatedMs > maxStaleMs {
			continue
		}
		if entry.SessionID != "" {
			out[entry.SessionID] = struct{}{}
		}
	}
	return out
}

// GetOnlineSessionIDs fetches currently live WebSocket session IDs for userID from Redis.
func (h *Hub) GetOnlineSessionIDs(ctx context.Context, userID string) (map[string]struct{}, error) {
	if h == nil || h.rdb == nil || userID == "" {
		return nil, nil
	}
	rawEntries, err := h.rdb.HGetAll(ctx, h.userPresenceConnsKey(userID)).Result()
	if err != nil {
		return nil, err
	}
	return OnlineSessionIDsFromConns(rawEntries, time.Now().UnixMilli()), nil
}

// SetConnectionOnline marks a WebSocket connection online without an explicit session binding.
func (h *Hub) SetConnectionOnline(ctx context.Context, userID, connID, gatewayID, manualState string) (PresenceRecord, error) {
	return h.SetConnectionOnlineWithSession(ctx, userID, connID, gatewayID, "", manualState)
}

// SetConnectionOnlineWithSession marks a WebSocket connection online while binding its auth sessionID.
func (h *Hub) SetConnectionOnlineWithSession(ctx context.Context, userID, connID, gatewayID, sessionID, manualState string) (PresenceRecord, error) {
	now := time.Now().UnixMilli()
	if manualState != PresenceAway {
		manualState = PresenceOnline
	}
	if h == nil || h.rdb == nil {
		return SynthesizePresence(userID, true, manualState, "", now), nil
	}
	raw, _ := json.Marshal(connPresenceEntry{
		GatewayID:   gatewayID,
		SessionID:   strings.TrimSpace(sessionID),
		ManualState: manualState,
		UpdatedMs:   now,
	})
	key := h.userPresenceConnsKey(userID)
	pipe := h.rdb.Pipeline()
	pipe.HSet(ctx, key, connID, string(raw))
	pipe.Expire(ctx, key, PresenceConnTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return PresenceRecord{}, err
	}
	rec, err := h.GetPresence(ctx, userID)
	if err != nil {
		return PresenceRecord{}, err
	}
	_ = h.publishPresence(ctx, rec)
	return rec, nil
}

// RefreshConnection renews a WebSocket connection presence entry without changing its sessionID.
func (h *Hub) RefreshConnection(ctx context.Context, userID, connID, manualState string) (PresenceRecord, bool, error) {
	return h.RefreshConnectionWithSession(ctx, userID, connID, "", manualState)
}

// RefreshConnectionWithSession renews the WebSocket connection presence entry and preserves/updates its sessionID.
func (h *Hub) RefreshConnectionWithSession(ctx context.Context, userID, connID, sessionID, manualState string) (PresenceRecord, bool, error) {
	now := time.Now().UnixMilli()
	if manualState != PresenceAway {
		manualState = PresenceOnline
	}
	if h == nil || h.rdb == nil {
		return SynthesizePresence(userID, true, manualState, "", now), false, nil
	}
	key := h.userPresenceConnsKey(userID)
	prevRaw, err := h.rdb.HGet(ctx, key, connID).Result()
	if err != nil && err != goredis.Nil {
		return PresenceRecord{}, false, err
	}
	var prev connPresenceEntry
	changed := err == goredis.Nil
	if !changed {
		if uErr := json.Unmarshal([]byte(prevRaw), &prev); uErr != nil || prev.ManualState != manualState {
			changed = true
		}
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		sid = prev.SessionID
	}
	nextRaw, _ := json.Marshal(connPresenceEntry{
		GatewayID:   prev.GatewayID,
		SessionID:   sid,
		ManualState: manualState,
		UpdatedMs:   now,
	})
	pipe := h.rdb.Pipeline()
	pipe.HSet(ctx, key, connID, string(nextRaw))
	pipe.Expire(ctx, key, PresenceConnTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return PresenceRecord{}, false, err
	}
	rec, err := h.GetPresence(ctx, userID)
	if err != nil {
		return PresenceRecord{}, false, err
	}
	if rec.Status == PresenceInMeeting && rec.MeetingID != "" {
		h.backfillInMeetingIndex(ctx, userID, rec.MeetingID)
	}
	if changed {
		_ = h.publishPresence(ctx, rec)
	}
	return rec, changed, nil
}

// ClearConnection removes a WebSocket connection entry and broadcasts presence if changed.
func (h *Hub) ClearConnection(ctx context.Context, userID, connID string) error {
	if h == nil || h.rdb == nil || userID == "" || connID == "" {
		return nil
	}
	deleted, err := h.rdb.HDel(ctx, h.userPresenceConnsKey(userID), connID).Result()
	if err != nil {
		return err
	}
	if deleted > 0 {
		rec, err := h.GetPresence(ctx, userID)
		if err == nil {
			_ = h.publishPresence(ctx, rec)
		}
	}
	return nil
}

// SetUserInMeeting sets the in_meeting presence override for userID, clears any idle marker, and publishes the change.
func (h *Hub) SetUserInMeeting(ctx context.Context, userID, meetingID string) error {
	if h == nil || h.rdb == nil || userID == "" || meetingID == "" {
		return nil
	}
	pipe := h.rdb.Pipeline()
	pipe.Set(ctx, h.userPresenceMeetingKey(userID), meetingID, PresenceMeetingTTL)
	pipe.Del(ctx, h.userPresenceMeetingIdleKey(userID))
	if _, err := pipe.Exec(ctx); err != nil {
		if !errors.Is(err, context.Canceled) {
			h.markIdleBypass()
		}
		return err
	}
	entry := formatTrackedMeetingEntryWithEpoch(meetingID, time.Now().UnixMilli(), nextTrackedMeetingEpoch())
	hsetErr := h.rdb.HSet(ctx, presenceInMeetingIndexKey, userID, entry).Err()
	rec, err := h.GetPresence(ctx, userID)
	if err == nil {
		_ = h.publishPresence(ctx, rec)
	}
	if hsetErr != nil {
		return fmt.Errorf("update in_meeting presence index failed: %w", hsetErr)
	}
	return nil
}

// ClearUserInMeetingIdle removes the cached confirmed-idle marker for userID.
func (h *Hub) ClearUserInMeetingIdle(ctx context.Context, userID string) error {
	if h == nil || h.rdb == nil || userID == "" {
		return nil
	}
	if err := h.rdb.Del(ctx, h.userPresenceMeetingIdleKey(userID)).Err(); err != nil {
		if !errors.Is(err, context.Canceled) {
			h.markIdleBypass()
		}
		return err
	}
	return nil
}

// MarkUserMeetingIdle records a short-lived confirmed-idle marker when userID has no active meeting key.
func (h *Hub) MarkUserMeetingIdle(ctx context.Context, userID string) error {
	if h == nil || h.rdb == nil || userID == "" {
		return nil
	}
	cur, err := h.GetUserInMeeting(ctx, userID)
	if err != nil {
		return err
	}
	if cur != "" {
		return nil
	}
	return h.rdb.Set(ctx, h.userPresenceMeetingIdleKey(userID), "1", PresenceMeetingIdleTTL).Err()
}

var clearMeetingScript = goredis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if not cur then
    return 0
end
if ARGV[1] == "" or cur == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

var renewMeetingScript = goredis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if not cur then
    return 0
end
if ARGV[1] == "" or cur == ARGV[1] then
    redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))
    return 1
end
return 0
`)

var clearInMeetingIndexScript = goredis.NewScript(`
local raw = redis.call("HGET", KEYS[1], ARGV[1])
if not raw then
    return 0
end
local mid = string.match(raw, "^(.*)|%d+|e[0-9a-f]+$") or string.match(raw, "^(.*)|%d+$")
if ARGV[2] ~= "" and mid and mid ~= ARGV[2] then
    return 0
end
local expectedRaw = ARGV[3] or ""
if expectedRaw ~= "" then
    if raw == expectedRaw then
        return redis.call("HDEL", KEYS[1], ARGV[1])
    end
    return 0
end
return redis.call("HDEL", KEYS[1], ARGV[1])
`)

func (h *Hub) backfillInMeetingIndex(ctx context.Context, userID, meetingID string) {
	if h == nil || h.rdb == nil || userID == "" || meetingID == "" {
		return
	}
	_ = h.rdb.HSetNX(ctx, presenceInMeetingIndexKey, userID, formatTrackedMeetingEntry(meetingID, 0)).Err()
}

func (h *Hub) clearInMeetingIndex(ctx context.Context, userID, meetingID string) error {
	return h.clearInMeetingIndexIfMatch(ctx, userID, meetingID, "")
}

func (h *Hub) clearInMeetingIndexIfMatch(ctx context.Context, userID, meetingID, expectedRaw string) error {
	if h == nil || h.rdb == nil || userID == "" {
		return nil
	}
	return clearInMeetingIndexScript.Run(ctx, h.rdb, []string{presenceInMeetingIndexKey}, userID, meetingID, expectedRaw).Err()
}

func (h *Hub) snapshotTrackedMeetingIndex(ctx context.Context, userID string) (string, error) {
	if h == nil || h.rdb == nil || userID == "" {
		return "", nil
	}
	raw, err := h.rdb.HGet(ctx, presenceInMeetingIndexKey, userID).Result()
	if err == goredis.Nil {
		return "", nil
	}
	return raw, err
}

func (h *Hub) clearInMeetingIndexAfterDelete(ctx context.Context, userID, meetingID, prevRaw string, prevErr error) {
	if h == nil || h.rdb == nil || userID == "" {
		return
	}
	// Recheck active meeting key after delete so a concurrent same-room re-entry never loses its index.
	if curMeeting, gErr := h.GetUserInMeeting(ctx, userID); gErr != nil || curMeeting != "" {
		return
	}
	if prevErr != nil {
		return
	}
	if prevRaw == "" {
		// No index existed before DEL; only clean a legacy backfill entry, never a fresh epoched re-entry.
		if meetingID != "" {
			_ = h.clearInMeetingIndexIfMatch(ctx, userID, meetingID, formatTrackedMeetingEntry(meetingID, 0))
		}
		return
	}
	if meetingID != "" {
		if prevMid, _, parsed := parseTrackedMeetingEntry(prevRaw); parsed && prevMid != meetingID {
			return
		}
	}
	_ = h.clearInMeetingIndexIfMatch(ctx, userID, meetingID, prevRaw)
}

// RenewUserInMeeting extends the TTL of om:presence:meeting:<userID> only when it still matches meetingID.
func (h *Hub) RenewUserInMeeting(ctx context.Context, userID, meetingID string) (bool, error) {
	if h == nil || h.rdb == nil || userID == "" || meetingID == "" {
		return false, nil
	}
	renewed, err := renewMeetingScript.Run(
		ctx,
		h.rdb,
		[]string{h.userPresenceMeetingKey(userID)},
		meetingID,
		int(PresenceMeetingTTL.Seconds()),
	).Int()
	if err != nil {
		return false, err
	}
	return renewed > 0, nil
}

// ListTrackedInMeetingUsers returns all entries from the single-key in_meeting reconciliation index.
func (h *Hub) ListTrackedInMeetingUsers(ctx context.Context) ([]TrackedMeetingPresence, error) {
	if h == nil || h.rdb == nil {
		return nil, nil
	}
	rawEntries, err := h.rdb.HGetAll(ctx, presenceInMeetingIndexKey).Result()
	if err != nil {
		return nil, err
	}
	out := make([]TrackedMeetingPresence, 0, len(rawEntries))
	for userID, raw := range rawEntries {
		if userID == "" {
			continue
		}
		meetingID, updatedMs, ok := parseTrackedMeetingEntry(raw)
		if !ok {
			out = append(out, TrackedMeetingPresence{
				UserID:    userID,
				MeetingID: "",
				UpdatedMs: 0,
			})
			continue
		}
		out = append(out, TrackedMeetingPresence{
			UserID:    userID,
			MeetingID: meetingID,
			UpdatedMs: updatedMs,
		})
	}
	return out, nil
}

// ListTrackedUsersForMeeting returns all indexed userIDs currently mapped to meetingID.
func (h *Hub) ListTrackedUsersForMeeting(ctx context.Context, meetingID string) ([]string, error) {
	if h == nil || h.rdb == nil || meetingID == "" {
		return nil, nil
	}
	entries, err := h.ListTrackedInMeetingUsers(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, entry := range entries {
		if entry.MeetingID == meetingID {
			out = append(out, entry.UserID)
		}
	}
	return out, nil
}

// ClearTrackedInMeetingIndex removes an orphan index entry when it matches meetingID (or is corrupted).
func (h *Hub) ClearTrackedInMeetingIndex(ctx context.Context, userID, meetingID string) error {
	return h.clearInMeetingIndex(ctx, userID, meetingID)
}

func (h *Hub) clearUserInMeetingCount(ctx context.Context, userID, meetingID string) (int, error) {
	if h == nil || h.rdb == nil || userID == "" {
		return 0, nil
	}
	prevRaw, prevErr := h.snapshotTrackedMeetingIndex(ctx, userID)
	deleted, err := clearMeetingScript.Run(ctx, h.rdb, []string{h.userPresenceMeetingKey(userID)}, meetingID).Int()
	if err != nil {
		return 0, err
	}
	if deleted > 0 {
		h.clearInMeetingIndexAfterDelete(ctx, userID, meetingID, prevRaw, prevErr)
		rec, err := h.GetPresence(ctx, userID)
		if err == nil {
			_ = h.publishPresence(ctx, rec)
		}
	}
	return deleted, nil
}

// ClearUserInMeeting atomically clears the in_meeting key when meetingID is empty or matches the stored value.
func (h *Hub) ClearUserInMeeting(ctx context.Context, userID, meetingID string) error {
	_, err := h.clearUserInMeetingCount(ctx, userID, meetingID)
	return err
}

var clearMeetingAndMarkIdleScript = goredis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if not cur then
    return 0
end
if ARGV[1] == "" or cur == ARGV[1] then
    redis.call("DEL", KEYS[1])
    redis.call("SET", KEYS[2], "1", "EX", tonumber(ARGV[2]))
    return 1
end
return 0
`)

// ClearUserInMeetingAndMarkIdle atomically clears the in_meeting key via CAS and records a
// confirmed-idle marker in a single Redis Lua script when removed.
func (h *Hub) ClearUserInMeetingAndMarkIdle(ctx context.Context, userID, meetingID string) error {
	if h == nil || h.rdb == nil || userID == "" {
		return nil
	}
	prevRaw, prevErr := h.snapshotTrackedMeetingIndex(ctx, userID)
	deleted, err := clearMeetingAndMarkIdleScript.Run(
		ctx,
		h.rdb,
		[]string{h.userPresenceMeetingKey(userID), h.userPresenceMeetingIdleKey(userID)},
		meetingID,
		int(PresenceMeetingIdleTTL.Seconds()),
	).Int()
	if err != nil {
		return err
	}
	if deleted > 0 {
		h.clearInMeetingIndexAfterDelete(ctx, userID, meetingID, prevRaw, prevErr)
		rec, err := h.GetPresence(ctx, userID)
		if err == nil {
			_ = h.publishPresence(ctx, rec)
		}
	}
	return nil
}

// GetUserMeetingState returns the tri-state active meeting presence for userID using single-key pipelined GETs.
func (h *Hub) GetUserMeetingState(ctx context.Context, userID string) (MeetingPresenceState, string, error) {
	if h == nil || h.rdb == nil || userID == "" {
		return MeetingPresenceUnknown, "", nil
	}
	pipe := h.rdb.Pipeline()
	mCmd := pipe.Get(ctx, h.userPresenceMeetingKey(userID))
	iCmd := pipe.Get(ctx, h.userPresenceMeetingIdleKey(userID))
	_, _ = pipe.Exec(ctx)

	mVal, mErr := mCmd.Result()
	if mErr != nil && mErr != goredis.Nil {
		return MeetingPresenceUnknown, "", mErr
	}
	iVal, iErr := iCmd.Result()
	if iErr != nil && iErr != goredis.Nil {
		return MeetingPresenceUnknown, "", iErr
	}
	if mVal != "" {
		return MeetingPresenceInMeeting, mVal, nil
	}
	if iVal != "" && time.Now().UnixNano() >= h.idleBypassUntil.Load() {
		return MeetingPresenceConfirmedIdle, "", nil
	}
	return MeetingPresenceUnknown, "", nil
}

// GetUserInMeeting returns the active meetingID stored in presence for userID, or "".
func (h *Hub) GetUserInMeeting(ctx context.Context, userID string) (string, error) {
	if h == nil || h.rdb == nil || userID == "" {
		return "", nil
	}
	val, err := h.rdb.Get(ctx, h.userPresenceMeetingKey(userID)).Result()
	if err == goredis.Nil {
		return "", nil
	}
	return val, err
}

// GetPresence returns the synthesized PresenceRecord for a single user.
func (h *Hub) GetPresence(ctx context.Context, userID string) (PresenceRecord, error) {
	batch, err := h.GetPresenceBatch(ctx, []string{userID})
	if err != nil {
		return PresenceRecord{}, err
	}
	if rec, ok := batch[userID]; ok {
		return rec, nil
	}
	return SynthesizePresence(userID, false, "", "", time.Now().UnixMilli()), nil
}

// GetPresenceBatch fetches and synthesizes PresenceRecords for all unique non-empty userIDs.
func (h *Hub) GetPresenceBatch(ctx context.Context, userIDs []string) (map[string]PresenceRecord, error) {
	out := make(map[string]PresenceRecord, len(userIDs))
	if len(userIDs) == 0 {
		return out, nil
	}
	now := time.Now().UnixMilli()
	if h == nil || h.rdb == nil {
		for _, id := range userIDs {
			out[id] = SynthesizePresence(id, false, "", "", now)
		}
		return out, nil
	}
	pipe := h.rdb.Pipeline()
	connCmds := make(map[string]*goredis.MapStringStringCmd, len(userIDs))
	meetCmds := make(map[string]*goredis.StringCmd, len(userIDs))
	for _, id := range userIDs {
		if id == "" {
			continue
		}
		if _, dup := connCmds[id]; dup {
			continue
		}
		connCmds[id] = pipe.HGetAll(ctx, h.userPresenceConnsKey(id))
		meetCmds[id] = pipe.Get(ctx, h.userPresenceMeetingKey(id))
	}
	_, _ = pipe.Exec(ctx)
	for id, cCmd := range connCmds {
		cMap, _ := cCmd.Result()
		mID, mErr := meetCmds[id].Result()
		if mErr == goredis.Nil {
			mID = ""
		}
		rec := SynthesizePresenceFromConns(id, cMap, mID, now)
		if rec.Status == PresenceInMeeting && rec.MeetingID != "" {
			h.backfillInMeetingIndex(ctx, id, rec.MeetingID)
		}
		out[id] = rec
	}
	return out, nil
}

func (h *Hub) publishPresence(ctx context.Context, rec PresenceRecord) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return h.rdb.Publish(ctx, PresencePubSubChannel(), raw).Err()
}
