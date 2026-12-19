// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	PresenceOffline   = "offline"
	PresenceOnline    = "online"
	PresenceAway      = "away"
	PresenceInMeeting = "in_meeting"

	PresenceConnTTL    = 45 * time.Second
	PresenceMeetingTTL = 4 * time.Hour
)

// PresenceRecord represents the synthesized availability state of a user.
type PresenceRecord struct {
	UserID      string `json:"userID"`
	Status      string `json:"status"` // offline | online | away | in_meeting
	MeetingID   string `json:"meetingID,omitempty"`
	UpdatedAtMs int64  `json:"updatedAtMs"`
}

func presenceConnsKey(userID string) string {
	return "om:presence:conns:" + userID
}

func presenceMeetingKey(userID string) string {
	return "om:presence:meeting:" + userID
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
	rawEntries, err := h.rdb.HGetAll(ctx, presenceConnsKey(userID)).Result()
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
	key := presenceConnsKey(userID)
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
	key := presenceConnsKey(userID)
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
	// Renew long-meeting presence TTL so meetings exceeding 4h stay in_meeting.
	pipe.Expire(ctx, presenceMeetingKey(userID), PresenceMeetingTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return PresenceRecord{}, false, err
	}
	rec, err := h.GetPresence(ctx, userID)
	if err != nil {
		return PresenceRecord{}, false, err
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
	deleted, err := h.rdb.HDel(ctx, presenceConnsKey(userID), connID).Result()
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

// SetUserInMeeting sets the in_meeting presence override for userID and publishes the change.
func (h *Hub) SetUserInMeeting(ctx context.Context, userID, meetingID string) error {
	if h == nil || h.rdb == nil || userID == "" || meetingID == "" {
		return nil
	}
	if err := h.rdb.Set(ctx, presenceMeetingKey(userID), meetingID, PresenceMeetingTTL).Err(); err != nil {
		return err
	}
	rec, err := h.GetPresence(ctx, userID)
	if err == nil {
		_ = h.publishPresence(ctx, rec)
	}
	return nil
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

// ClearUserInMeeting atomically clears the in_meeting key when meetingID is empty or matches the stored value.
func (h *Hub) ClearUserInMeeting(ctx context.Context, userID, meetingID string) error {
	if h == nil || h.rdb == nil || userID == "" {
		return nil
	}
	deleted, err := clearMeetingScript.Run(ctx, h.rdb, []string{presenceMeetingKey(userID)}, meetingID).Int()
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

// GetUserInMeeting returns the active meetingID stored in presence for userID, or "".
func (h *Hub) GetUserInMeeting(ctx context.Context, userID string) (string, error) {
	if h == nil || h.rdb == nil || userID == "" {
		return "", nil
	}
	val, err := h.rdb.Get(ctx, presenceMeetingKey(userID)).Result()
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
		connCmds[id] = pipe.HGetAll(ctx, presenceConnsKey(id))
		meetCmds[id] = pipe.Get(ctx, presenceMeetingKey(id))
	}
	_, _ = pipe.Exec(ctx)
	for id, cCmd := range connCmds {
		cMap, _ := cCmd.Result()
		mID, mErr := meetCmds[id].Result()
		if mErr == goredis.Nil {
			mID = ""
		}
		out[id] = SynthesizePresenceFromConns(id, cMap, mID, now)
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
