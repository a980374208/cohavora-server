// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	guildVoiceStateTTL      = 24 * time.Hour
	guildVoiceCASMaxRetries = 8
)

var _ repo.GuildVoiceStateStore = (*GuildVoiceStore)(nil)

// luaLeaveVoice atomically verifies cur.channelId == ARGV[2] (when ARGV[2] != "") before deleting ARGV[1] from KEYS[1].
// Returns the removed raw JSON string when deleted, or nil if absent / moved to another channel.
var luaLeaveVoice = goredis.NewScript(`
local raw = redis.call("HGET", KEYS[1], ARGV[1])
if not raw then
    return false
end
local ok, cur = pcall(cjson.decode, raw)
if ok and type(cur) == "table" then
    if ARGV[2] ~= "" and cur.channelId ~= ARGV[2] then
        return false
    end
end
redis.call("HDEL", KEYS[1], ARGV[1])
return raw
`)

// luaClearActiveVoiceCAS atomically deletes om:user:active_vc:<userID> (KEYS[1]) only when it still points
// to ARGV[1]..":"..ARGV[2] (or any channel in guild ARGV[1] when ARGV[2] == "").
var luaClearActiveVoiceCAS = goredis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if not cur then
    return 0
end
if ARGV[2] ~= "" then
    if cur == (ARGV[1] .. ":" .. ARGV[2]) then
        return redis.call("DEL", KEYS[1])
    end
    return 0
end
local prefix = ARGV[1] .. ":"
if string.sub(cur, 1, string.len(prefix)) == prefix then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

// luaCompareAndSetVoiceState atomically updates KEYS[1][ARGV[1]] from expectedRaw (ARGV[2]) to nextRaw (ARGV[4])
// only when the current stored JSON still matches expectedRaw (returning 1).
// Returns 0 when absent or moved to a different channel (cur.channelId ~= ARGV[3]); returns -1 on same-channel concurrent edit.
var luaCompareAndSetVoiceState = goredis.NewScript(`
local curRaw = redis.call("HGET", KEYS[1], ARGV[1])
if not curRaw then
    return 0
end
if curRaw ~= ARGV[2] then
    local ok, cur = pcall(cjson.decode, curRaw)
    if not ok or type(cur) ~= "table" then
        return -1
    end
    if ARGV[3] ~= "" and cur.channelId ~= ARGV[3] then
        return 0
    end
    return -1
end
redis.call("HSET", KEYS[1], ARGV[1], ARGV[4])
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[5]))
return 1
`)

// luaRefreshActiveVoiceCAS extends TTL on om:user:active_vc:<userID> (KEYS[1]) only when it still equals ARGV[1].
var luaRefreshActiveVoiceCAS = goredis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if cur == ARGV[1] then
    redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))
    return 1
end
return 0
`)

// luaLeaveRoomAll atomically scans om:guild:vc_state:<guildID> (KEYS[1]), deletes ONLY entries whose
// channelId == ARGV[1], and returns the array of evicted raw JSON values.
var luaLeaveRoomAll = goredis.NewScript(`
local all = redis.call("HGETALL", KEYS[1])
local evicted = {}
for i = 1, #all, 2 do
    local uid = all[i]
    local raw = all[i + 1]
    local ok, st = pcall(cjson.decode, raw)
    if ok and type(st) == "table" and st.channelId == ARGV[1] then
        redis.call("HDEL", KEYS[1], uid)
        table.insert(evicted, raw)
    end
end
return evicted
`)

// GuildVoiceStore implements repo.GuildVoiceStateStore backed by Redis hashes/keys
// (`om:guild:vc_state:<guildID>` and `om:user:active_vc:<userID>`) with atomic Lua CAS scripts,
// falling back transparently to an in-memory map store when rdb is nil.
type GuildVoiceStore struct {
	rdb goredis.UniversalClient

	mu           sync.RWMutex
	memByGuild   map[string]map[string]model.VoiceMemberState // guildID -> userID -> state
	memUserVoice map[string]model.ActiveUserVoiceRef          // userID -> active ref
}

// NewGuildVoiceStore constructs a GuildVoiceStore backed by rdb or in-memory state when rdb is nil.
func NewGuildVoiceStore(rdb goredis.UniversalClient) *GuildVoiceStore {
	return &GuildVoiceStore{
		rdb:          rdb,
		memByGuild:   make(map[string]map[string]model.VoiceMemberState),
		memUserVoice: make(map[string]model.ActiveUserVoiceRef),
	}
}

func sortVoiceStates(states []model.VoiceMemberState) {
	slices.SortFunc(states, func(a, b model.VoiceMemberState) int {
		if c := cmp.Compare(a.JoinedAtMs, b.JoinedAtMs); c != 0 {
			return c
		}
		return cmp.Compare(a.UserID, b.UserID)
	})
}

func formatActiveVoiceValue(guildID, channelID string) string {
	return guildID + ":" + channelID
}

func parseActiveVoiceValue(raw string) (*model.ActiveUserVoiceRef, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, false
	}
	idx := strings.IndexByte(trimmed, ':')
	if idx <= 0 || idx >= len(trimmed)-1 {
		return nil, false
	}
	gid := strings.TrimSpace(trimmed[:idx])
	cid := strings.TrimSpace(trimmed[idx+1:])
	if gid == "" || cid == "" {
		return nil, false
	}
	return &model.ActiveUserVoiceRef{GuildID: gid, ChannelID: cid}, true
}

// JoinVoice records state as userID's sole active voice session, atomically evicting any
// prior voice session in another channel or guild, and returns (prevEvicted, currentChannelStates, err).
func (s *GuildVoiceStore) JoinVoice(ctx context.Context, state model.VoiceMemberState) (*model.VoiceMemberState, []model.VoiceMemberState, error) {
	state.GuildID = strings.TrimSpace(state.GuildID)
	state.ChannelID = strings.TrimSpace(state.ChannelID)
	state.UserID = strings.TrimSpace(state.UserID)
	if state.GuildID == "" || state.ChannelID == "" || state.UserID == "" {
		return nil, nil, errs.ErrArgs.WrapMsg("guildId, channelId, and userId are required")
	}
	if state.SelfDeafened {
		state.SelfMuted = true
	}
	if state.JoinedAtMs <= 0 {
		state.JoinedAtMs = time.Now().UnixMilli()
	}

	if s.rdb == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.joinVoiceMemLocked(state)
	}

	var prev *model.VoiceMemberState
	activeKey := UserActiveVoiceKey(state.UserID)
	oldRefRaw, err := s.rdb.Get(ctx, activeKey).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, nil, errs.Wrap(err)
	}
	if ref, ok := parseActiveVoiceValue(oldRefRaw); ok {
		if ref.GuildID != state.GuildID || ref.ChannelID != state.ChannelID {
			if ref.GuildID != state.GuildID {
				removedRaw, lErr := luaLeaveVoice.Run(ctx, s.rdb, []string{GuildVoiceStateKey(ref.GuildID)}, state.UserID, ref.ChannelID).Text()
				if lErr == nil && removedRaw != "" {
					var oldState model.VoiceMemberState
					if json.Unmarshal([]byte(removedRaw), &oldState) == nil {
						prev = &oldState
					}
				}
				s.pruneEmptyActiveGuildBestEffort(ctx, ref.GuildID)
			} else {
				// Same guild, different voice channel: HSET below overwrites field `state.UserID` atomically; read previous state for left broadcast.
				oldStateRaw, hErr := s.rdb.HGet(ctx, GuildVoiceStateKey(ref.GuildID), state.UserID).Result()
				if hErr == nil && oldStateRaw != "" {
					var oldState model.VoiceMemberState
					if json.Unmarshal([]byte(oldStateRaw), &oldState) == nil && oldState.ChannelID == ref.ChannelID {
						prev = &oldState
					}
				}
			}
			if prev == nil {
				prev = &model.VoiceMemberState{
					GuildID:   ref.GuildID,
					ChannelID: ref.ChannelID,
					UserID:    state.UserID,
				}
			}
		}
	}

	rawState, err := json.Marshal(state)
	if err != nil {
		return nil, nil, errs.Wrap(err)
	}
	guildKey := GuildVoiceStateKey(state.GuildID)
	pipe := s.rdb.Pipeline()
	pipe.HSet(ctx, guildKey, state.UserID, string(rawState))
	pipe.Expire(ctx, guildKey, guildVoiceStateTTL)
	pipe.SAdd(ctx, GuildVoiceActiveGuildsKey(), state.GuildID)
	pipe.Set(ctx, activeKey, formatActiveVoiceValue(state.GuildID, state.ChannelID), guildVoiceStateTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, nil, errs.Wrap(err)
	}

	channelStates, err := s.listChannelRedis(ctx, state.GuildID, state.ChannelID)
	if err != nil {
		return nil, nil, err
	}
	foundSelf := false
	for _, item := range channelStates {
		if item.UserID == state.UserID {
			foundSelf = true
			break
		}
	}
	if !foundSelf {
		channelStates = append(channelStates, state)
		sortVoiceStates(channelStates)
	}
	return prev, channelStates, nil
}

func (s *GuildVoiceStore) joinVoiceMemLocked(state model.VoiceMemberState) (*model.VoiceMemberState, []model.VoiceMemberState, error) {
	var prev *model.VoiceMemberState
	if ref, exists := s.memUserVoice[state.UserID]; exists {
		if ref.GuildID != state.GuildID || ref.ChannelID != state.ChannelID {
			if gm := s.memByGuild[ref.GuildID]; gm != nil {
				if oldState, ok := gm[state.UserID]; ok {
					cp := oldState
					prev = &cp
					delete(gm, state.UserID)
					if len(gm) == 0 {
						delete(s.memByGuild, ref.GuildID)
					}
				}
			}
			if prev == nil {
				prev = &model.VoiceMemberState{
					GuildID:   ref.GuildID,
					ChannelID: ref.ChannelID,
					UserID:    state.UserID,
				}
			}
		}
	}
	if s.memByGuild[state.GuildID] == nil {
		s.memByGuild[state.GuildID] = make(map[string]model.VoiceMemberState)
	}
	s.memByGuild[state.GuildID][state.UserID] = state
	s.memUserVoice[state.UserID] = model.ActiveUserVoiceRef{
		GuildID:   state.GuildID,
		ChannelID: state.ChannelID,
	}
	out := make([]model.VoiceMemberState, 0, len(s.memByGuild[state.GuildID]))
	for _, st := range s.memByGuild[state.GuildID] {
		if st.ChannelID == state.ChannelID {
			out = append(out, st)
		}
	}
	sortVoiceStates(out)
	return prev, out, nil
}

// UpdateVoiceState atomically mutates an active voice session for (guildID, channelID, userID) via Redis Lua CAS.
func (s *GuildVoiceStore) UpdateVoiceState(
	ctx context.Context,
	guildID, channelID, userID string,
	fn func(cur *model.VoiceMemberState) error,
) (*model.VoiceMemberState, error) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	userID = strings.TrimSpace(userID)
	if guildID == "" || userID == "" || fn == nil {
		return nil, errs.ErrArgs.WrapMsg("guildId and userId are required")
	}

	if s.rdb == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		gm := s.memByGuild[guildID]
		if gm == nil {
			return nil, errs.ErrRecordNotFound.WrapMsg("active voice state not found")
		}
		cur, ok := gm[userID]
		if !ok || (channelID != "" && cur.ChannelID != channelID) {
			return nil, errs.ErrRecordNotFound.WrapMsg("active voice state not found")
		}
		if err := fn(&cur); err != nil {
			return nil, err
		}
		if cur.SelfDeafened {
			cur.SelfMuted = true
		}
		gm[userID] = cur
		cp := cur
		return &cp, nil
	}

	guildKey := GuildVoiceStateKey(guildID)
	ttlSec := int64(guildVoiceStateTTL.Seconds())
	for attempt := 0; attempt < guildVoiceCASMaxRetries; attempt++ {
		raw, err := s.rdb.HGet(ctx, guildKey, userID).Result()
		if err != nil && !errors.Is(err, goredis.Nil) {
			return nil, errs.Wrap(err)
		}
		if raw == "" {
			return nil, errs.ErrRecordNotFound.WrapMsg("active voice state not found")
		}
		var cur model.VoiceMemberState
		if err := json.Unmarshal([]byte(raw), &cur); err != nil {
			return nil, errs.Wrap(err)
		}
		if channelID != "" && cur.ChannelID != channelID {
			return nil, errs.ErrRecordNotFound.WrapMsg("active voice state channel mismatch")
		}
		if err := fn(&cur); err != nil {
			return nil, err
		}
		if cur.SelfDeafened {
			cur.SelfMuted = true
		}
		nextRaw, err := json.Marshal(cur)
		if err != nil {
			return nil, errs.Wrap(err)
		}
		res, err := luaCompareAndSetVoiceState.Run(
			ctx,
			s.rdb,
			[]string{guildKey},
			userID,
			raw,
			channelID,
			string(nextRaw),
			ttlSec,
		).Int64()
		if err != nil {
			return nil, errs.Wrap(err)
		}
		if res == 1 {
			_ = luaRefreshActiveVoiceCAS.Run(
				ctx,
				s.rdb,
				[]string{UserActiveVoiceKey(userID)},
				formatActiveVoiceValue(cur.GuildID, cur.ChannelID),
				ttlSec,
			).Err()
			return &cur, nil
		}
		if res == 0 {
			return nil, errs.ErrRecordNotFound.WrapMsg("active voice state not found or channel changed")
		}
	}
	return nil, errs.ErrInternalServer.WrapMsg("voice state CAS retry budget exhausted")
}

// LeaveVoice atomically removes userID from (guildID, channelID) via Redis Lua CAS only when cur.channelId matches,
// and compare-and-deletes om:user:active_vc:<userID> without clobbering concurrent channel switches.
func (s *GuildVoiceStore) LeaveVoice(ctx context.Context, guildID, channelID, userID string) (*model.VoiceMemberState, bool, error) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	userID = strings.TrimSpace(userID)
	if guildID == "" || userID == "" {
		return nil, false, nil
	}

	if s.rdb == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		gm := s.memByGuild[guildID]
		if gm == nil {
			if ref, ok := s.memUserVoice[userID]; ok && ref.GuildID == guildID && (channelID == "" || ref.ChannelID == channelID) {
				delete(s.memUserVoice, userID)
			}
			return nil, false, nil
		}
		cur, ok := gm[userID]
		if !ok || (channelID != "" && cur.ChannelID != channelID) {
			return nil, false, nil
		}
		delete(gm, userID)
		if len(gm) == 0 {
			delete(s.memByGuild, guildID)
		}
		if ref, hasRef := s.memUserVoice[userID]; hasRef && ref.GuildID == guildID && ref.ChannelID == cur.ChannelID {
			delete(s.memUserVoice, userID)
		}
		cp := cur
		return &cp, true, nil
	}

	removedRaw, err := luaLeaveVoice.Run(ctx, s.rdb, []string{GuildVoiceStateKey(guildID)}, userID, channelID).Text()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, false, errs.Wrap(err)
	}
	if errors.Is(err, goredis.Nil) || removedRaw == "" {
		_ = luaClearActiveVoiceCAS.Run(ctx, s.rdb, []string{UserActiveVoiceKey(userID)}, guildID, channelID).Err()
		s.pruneEmptyActiveGuildBestEffort(ctx, guildID)
		return nil, false, nil
	}
	var removed model.VoiceMemberState
	if uErr := json.Unmarshal([]byte(removedRaw), &removed); uErr != nil {
		removed = model.VoiceMemberState{
			GuildID:   guildID,
			ChannelID: channelID,
			UserID:    userID,
		}
	}
	_ = luaClearActiveVoiceCAS.Run(ctx, s.rdb, []string{UserActiveVoiceKey(userID)}, guildID, removed.ChannelID).Err()
	s.pruneEmptyActiveGuildBestEffort(ctx, guildID)
	return &removed, true, nil
}

// LeaveRoomAll atomically clears all voice states belonging to (guildID, channelID) via Redis Lua CAS.
func (s *GuildVoiceStore) LeaveRoomAll(ctx context.Context, guildID, channelID string) ([]model.VoiceMemberState, error) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	if guildID == "" || channelID == "" {
		return nil, nil
	}

	if s.rdb == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		gm := s.memByGuild[guildID]
		if len(gm) == 0 {
			return nil, nil
		}
		var evicted []model.VoiceMemberState
		for uid, st := range gm {
			if st.ChannelID == channelID {
				evicted = append(evicted, st)
				delete(gm, uid)
				if ref, ok := s.memUserVoice[uid]; ok && ref.GuildID == guildID && ref.ChannelID == channelID {
					delete(s.memUserVoice, uid)
				}
			}
		}
		if len(gm) == 0 {
			delete(s.memByGuild, guildID)
		}
		sortVoiceStates(evicted)
		return evicted, nil
	}

	rawSlice, err := luaLeaveRoomAll.Run(ctx, s.rdb, []string{GuildVoiceStateKey(guildID)}, channelID).StringSlice()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, errs.Wrap(err)
	}
	evicted := make([]model.VoiceMemberState, 0, len(rawSlice))
	for _, raw := range rawSlice {
		var st model.VoiceMemberState
		if json.Unmarshal([]byte(raw), &st) == nil && st.UserID != "" {
			evicted = append(evicted, st)
			_ = luaClearActiveVoiceCAS.Run(ctx, s.rdb, []string{UserActiveVoiceKey(st.UserID)}, guildID, channelID).Err()
		}
	}
	s.pruneEmptyActiveGuildBestEffort(ctx, guildID)
	sortVoiceStates(evicted)
	return evicted, nil
}

func (s *GuildVoiceStore) pruneEmptyActiveGuildBestEffort(ctx context.Context, guildID string) {
	if s == nil || s.rdb == nil || guildID == "" {
		return
	}
	n, err := s.rdb.HLen(ctx, GuildVoiceStateKey(guildID)).Result()
	if err == nil && n == 0 {
		_ = s.rdb.SRem(ctx, GuildVoiceActiveGuildsKey(), guildID).Err()
	}
}

// ListActiveVoiceGuildIDs returns all guildIDs that currently have active voice states.
func (s *GuildVoiceStore) ListActiveVoiceGuildIDs(ctx context.Context) ([]string, error) {
	if s.rdb == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		out := make([]string, 0, len(s.memByGuild))
		for gid, gm := range s.memByGuild {
			if gid != "" && len(gm) > 0 {
				out = append(out, gid)
			}
		}
		slices.Sort(out)
		return out, nil
	}

	members, err := s.rdb.SMembers(ctx, GuildVoiceActiveGuildsKey()).Result()
	if err != nil {
		return nil, errs.Wrap(err)
	}
	out := make([]string, 0, len(members))
	for _, gid := range members {
		if trimmed := strings.TrimSpace(gid); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	slices.Sort(out)
	return out, nil
}

// GetVoiceState returns userID's active voice state in guildID, or (nil, nil) if not in voice in guildID.
func (s *GuildVoiceStore) GetVoiceState(ctx context.Context, guildID, userID string) (*model.VoiceMemberState, error) {
	guildID = strings.TrimSpace(guildID)
	userID = strings.TrimSpace(userID)
	if guildID == "" || userID == "" {
		return nil, nil
	}

	if s.rdb == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		if gm := s.memByGuild[guildID]; gm != nil {
			if st, ok := gm[userID]; ok {
				cp := st
				return &cp, nil
			}
		}
		return nil, nil
	}

	raw, err := s.rdb.HGet(ctx, GuildVoiceStateKey(guildID), userID).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, errs.Wrap(err)
	}
	if raw == "" {
		return nil, nil
	}
	var st model.VoiceMemberState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return nil, errs.Wrap(err)
	}
	return &st, nil
}

// GetUserActiveVoice returns userID's active (guildID, channelID) pointer, or (nil, nil) if idle.
func (s *GuildVoiceStore) GetUserActiveVoice(ctx context.Context, userID string) (*model.ActiveUserVoiceRef, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, nil
	}

	if s.rdb == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		if ref, ok := s.memUserVoice[userID]; ok {
			cp := ref
			return &cp, nil
		}
		return nil, nil
	}

	raw, err := s.rdb.Get(ctx, UserActiveVoiceKey(userID)).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, errs.Wrap(err)
	}
	ref, ok := parseActiveVoiceValue(raw)
	if !ok {
		return nil, nil
	}
	return ref, nil
}

// ListGuildVoiceStates lists all active voice states across all voice channels of guildID.
func (s *GuildVoiceStore) ListGuildVoiceStates(ctx context.Context, guildID string) ([]model.VoiceMemberState, error) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return []model.VoiceMemberState{}, nil
	}

	if s.rdb == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		gm := s.memByGuild[guildID]
		out := make([]model.VoiceMemberState, 0, len(gm))
		for _, st := range gm {
			out = append(out, st)
		}
		sortVoiceStates(out)
		return out, nil
	}

	entries, err := s.rdb.HGetAll(ctx, GuildVoiceStateKey(guildID)).Result()
	if err != nil {
		return nil, errs.Wrap(err)
	}
	out := make([]model.VoiceMemberState, 0, len(entries))
	for _, raw := range entries {
		var st model.VoiceMemberState
		if json.Unmarshal([]byte(raw), &st) == nil && st.UserID != "" {
			out = append(out, st)
		}
	}
	sortVoiceStates(out)
	return out, nil
}

// ListChannelVoiceStates lists all active voice states for a single voice channel in guildID.
func (s *GuildVoiceStore) ListChannelVoiceStates(ctx context.Context, guildID, channelID string) ([]model.VoiceMemberState, error) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	if guildID == "" || channelID == "" {
		return []model.VoiceMemberState{}, nil
	}

	if s.rdb == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		gm := s.memByGuild[guildID]
		out := make([]model.VoiceMemberState, 0)
		for _, st := range gm {
			if st.ChannelID == channelID {
				out = append(out, st)
			}
		}
		sortVoiceStates(out)
		return out, nil
	}

	return s.listChannelRedis(ctx, guildID, channelID)
}

func (s *GuildVoiceStore) listChannelRedis(ctx context.Context, guildID, channelID string) ([]model.VoiceMemberState, error) {
	entries, err := s.rdb.HGetAll(ctx, GuildVoiceStateKey(guildID)).Result()
	if err != nil {
		return nil, errs.Wrap(err)
	}
	out := make([]model.VoiceMemberState, 0)
	for _, raw := range entries {
		var st model.VoiceMemberState
		if json.Unmarshal([]byte(raw), &st) == nil && st.ChannelID == channelID && st.UserID != "" {
			out = append(out, st)
		}
	}
	sortVoiceStates(out)
	return out, nil
}
