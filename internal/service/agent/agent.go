// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package agent implements AI room agent token issuance and status inspection.
package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	// AgentIdentityPrefix identifies LiveKit AI agent participant identities.
	AgentIdentityPrefix = "lk-agent-"

	agentClaimLockTTL    = 5 * time.Second
	agentPendingClaimTTL = 20 * time.Second
	agentTokenTTLSeconds = 15 * 60
	agentIssuedRecordTTL = 25 * time.Minute
	agentIssuedKeyTTL    = 48 * time.Hour
	agentUserRoomsTTL    = 48 * time.Hour
)

var luaReleaseAgentLock = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

// luaRecordIssuedAgent atomically migrates any legacy JSON STRING key to a Redis HASH
// before writing the new issued-agent record and refreshing TTL.
var luaRecordIssuedAgent = goredis.NewScript(`
local t = redis.call("TYPE", KEYS[1]).ok
if t == "string" then
    local raw = redis.call("GET", KEYS[1])
    redis.call("DEL", KEYS[1])
    if raw and raw ~= "" then
        local ok, decoded = pcall(cjson.decode, raw)
        if ok and type(decoded) == "table" then
            local nowUnix = tonumber(ARGV[4]) or 0
            for id, rec in pairs(decoded) do
                if type(id) == "string" and type(rec) == "table" then
                    local exp = tonumber(rec["expiresAtUnix"]) or 0
                    if exp > nowUnix then
                        redis.call("HSET", KEYS[1], id, cjson.encode(rec))
                    end
                end
            end
        end
    end
end
redis.call("HSET", KEYS[1], ARGV[1], ARGV[2])
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[3]))
return 1
`)

// luaDeleteIssuedAgents atomically deletes issued-agent identities from either a Redis HASH
// or a legacy JSON STRING key (migrating remaining unexpired entries to HASH).
var luaDeleteIssuedAgents = goredis.NewScript(`
local t = redis.call("TYPE", KEYS[1]).ok
if t == "none" then
    return 0
end
if t == "string" then
    local raw = redis.call("GET", KEYS[1])
    redis.call("DEL", KEYS[1])
    if raw and raw ~= "" then
        local ok, decoded = pcall(cjson.decode, raw)
        if ok and type(decoded) == "table" then
            local removeSet = {}
            for i = 3, #ARGV do
                removeSet[ARGV[i]] = true
            end
            local nowUnix = tonumber(ARGV[1]) or 0
            local kept = 0
            for id, rec in pairs(decoded) do
                if type(id) == "string" and not removeSet[id] and type(rec) == "table" then
                    local exp = tonumber(rec["expiresAtUnix"]) or 0
                    if exp > nowUnix then
                        redis.call("HSET", KEYS[1], id, cjson.encode(rec))
                        kept = kept + 1
                    end
                end
            end
            if kept > 0 then
                redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))
            end
        end
    end
    return 1
end
if #ARGV >= 3 then
    redis.call("HDEL", KEYS[1], unpack(ARGV, 3))
end
return 1
`)

// MeetingStore provides meeting metadata lookups needed for agent authorization.
type MeetingStore interface {
	TakeWithError(ctx context.Context, meetingID string) (*model.MeetingInfo, error)
}

// UserStore resolves display names for authenticated callers requesting an agent.
type UserStore interface {
	FindByUserIDs(ctx context.Context, userIDs []string) ([]*model.User, error)
}

// AgentTokenOptions mirrors LiveKit agent token signing parameters without importing infra/livekit.
type AgentTokenOptions struct {
	RoomID         string
	AgentIdentity  string
	DisplayName    string
	OwnerUserID    string
	Role           string
	SourceLanguage string
	TargetLanguage string
	TTLSeconds     int64
}

// OnlineAgentInfo describes an active AI agent participant inside a LiveKit room.
type OnlineAgentInfo struct {
	Identity       string
	Name           string
	OwnerUserID    string
	Role           string
	State          string
	TargetLanguage string
}

// AgentRTC defines the narrow LiveKit room operations required by the agent service.
type AgentRTC interface {
	RoomExists(ctx context.Context, roomID string) (string, error)
	GetRoom(ctx context.Context, roomID string) (*lklivekit.Room, error)
	ListParticipants(ctx context.Context, roomID string) ([]*lklivekit.ParticipantInfo, error)
	ListOnlineAgents(ctx context.Context, roomID string) ([]OnlineAgentInfo, error)
	GetAgentJoinToken(ctx context.Context, opts AgentTokenOptions) (token string, liveURL string, expiresAt int64, err error)
	RemoveParticipant(ctx context.Context, roomID, userID string) error
	KickParticipant(ctx context.Context, roomID, identity string) error
}

type pendingAgentClaim struct {
	Info      dto.ExistingAgentInfo `json:"info"`
	ExpiresAt time.Time             `json:"expiresAt"`
}

type issuedAgentRecord struct {
	OwnerUserID   string `json:"ownerUserID"`
	ExpiresAtUnix int64  `json:"expiresAtUnix"`
}

type keyedMutexEntry struct {
	mu   sync.Mutex
	refs int
}

// Service coordinates single-agent room claims, host takeover, and agent status queries.
type Service struct {
	meetings MeetingStore
	users    UserStore
	rtc      AgentRTC
	rdb      goredis.UniversalClient
	log      *zap.Logger
	nowFn    func() time.Time

	lockMu                sync.Mutex
	roomLocks             map[string]*keyedMutexEntry
	pendingClaims         map[string]pendingAgentClaim
	issuedAgents          map[string]map[string]issuedAgentRecord
	trackingDegradedUntil time.Time
}

func (s *Service) now() time.Time {
	if s != nil && s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

// NewService constructs an agent Service with its required and optional dependencies.
func NewService(meetings MeetingStore, users UserStore, rtc AgentRTC, rdb goredis.UniversalClient, log *zap.Logger) *Service {
	if log == nil {
		log = zap.NewNop()
	}
	return &Service{
		meetings:      meetings,
		users:         users,
		rtc:           rtc,
		rdb:           rdb,
		log:           log,
		roomLocks:     make(map[string]*keyedMutexEntry),
		pendingClaims: make(map[string]pendingAgentClaim),
		issuedAgents:  make(map[string]map[string]issuedAgentRecord),
	}
}

func resolveAuthenticatedUserID(ctx context.Context, requested string) (string, error) {
	reqID := strings.TrimSpace(requested)
	if opUserID := strings.TrimSpace(reqctx.FromContext(ctx).UserID); opUserID != "" {
		if reqID != "" && reqID != opUserID {
			return "", errs.ErrMeetingAuthCheck.WrapMsg("userID does not match authenticated token user")
		}
		return opUserID, nil
	}
	return reqID, nil
}

func (s *Service) lockRoomAgent(meetingID string) func() {
	s.lockMu.Lock()
	if s.roomLocks == nil {
		s.roomLocks = make(map[string]*keyedMutexEntry)
	}
	entry, ok := s.roomLocks[meetingID]
	if !ok {
		entry = &keyedMutexEntry{}
		s.roomLocks[meetingID] = entry
	}
	entry.refs++
	s.lockMu.Unlock()

	entry.mu.Lock()
	var once sync.Once
	return func() {
		once.Do(func() {
			entry.mu.Unlock()
			s.lockMu.Lock()
			entry.refs--
			if entry.refs <= 0 && s.roomLocks[meetingID] == entry {
				delete(s.roomLocks, meetingID)
			}
			s.lockMu.Unlock()
		})
	}
}

func (s *Service) acquireDistributedAgentLock(ctx context.Context, meetingID string) (func(), error) {
	if s.rdb == nil {
		return func() {}, nil
	}
	key := "meeting:agent:lock:" + meetingID
	token := randomHex(8)
	ok, err := s.rdb.SetNX(ctx, key, token, agentClaimLockTTL).Result()
	if err != nil {
		logger.FromContext(ctx, s.log).Warn("redis agent lock failed; failing closed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
		)
		return nil, errs.WrapMsg(err, "acquire distributed agent lock failed")
	}
	if !ok {
		return nil, errs.ErrMeetingAgentClaimBusy.WrapMsg("another participant is currently claiming the room agent slot")
	}
	return func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = luaReleaseAgentLock.Run(releaseCtx, s.rdb, []string{key}, token).Err()
	}, nil
}

func pendingAgentRedisKey(meetingID string) string {
	return "meeting:agent:pending:" + meetingID
}

func issuedAgentsRedisKey(meetingID string) string {
	return "meeting:agent:issued:" + meetingID
}

func userAgentRoomsRedisKey(ownerUserID string) string {
	return "om:agent:user_rooms:" + ownerUserID
}

func isWrongTypeError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToUpper(err.Error()), "WRONGTYPE")
}

func (s *Service) getPendingAgentClaim(ctx context.Context, meetingID string) *pendingAgentClaim {
	now := s.now()
	if s.rdb != nil {
		key := pendingAgentRedisKey(meetingID)
		if raw, err := s.rdb.Get(ctx, key).Result(); err == nil && raw != "" {
			var claim pendingAgentClaim
			if json.Unmarshal([]byte(raw), &claim) == nil && claim.ExpiresAt.After(now) {
				return &claim
			}
		}
	}
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if s.pendingClaims == nil {
		return nil
	}
	claim, ok := s.pendingClaims[meetingID]
	if !ok || !claim.ExpiresAt.After(now) {
		delete(s.pendingClaims, meetingID)
		return nil
	}
	cp := claim
	return &cp
}

func (s *Service) collectPendingAgentClaims(ctx context.Context, meetingID string) []pendingAgentClaim {
	var out []pendingAgentClaim
	if s.rdb != nil {
		key := pendingAgentRedisKey(meetingID)
		if raw, err := s.rdb.Get(ctx, key).Result(); err == nil && raw != "" {
			var claim pendingAgentClaim
			if json.Unmarshal([]byte(raw), &claim) == nil {
				out = append(out, claim)
			}
		}
	}
	s.lockMu.Lock()
	if s.pendingClaims != nil {
		if claim, ok := s.pendingClaims[meetingID]; ok {
			out = append(out, claim)
		}
	}
	s.lockMu.Unlock()
	return out
}

func (s *Service) setPendingAgentClaim(ctx context.Context, meetingID string, info dto.ExistingAgentInfo) {
	claim := pendingAgentClaim{
		Info:      info,
		ExpiresAt: s.now().Add(agentPendingClaimTTL),
	}
	s.lockMu.Lock()
	if s.pendingClaims == nil {
		s.pendingClaims = make(map[string]pendingAgentClaim)
	}
	s.pendingClaims[meetingID] = claim
	s.lockMu.Unlock()

	if s.rdb != nil {
		if raw, err := json.Marshal(claim); err == nil {
			_ = s.rdb.Set(ctx, pendingAgentRedisKey(meetingID), string(raw), agentPendingClaimTTL).Err()
		}
	}
}

func (s *Service) clearPendingAgentClaim(ctx context.Context, meetingID string) {
	s.lockMu.Lock()
	if s.pendingClaims != nil {
		delete(s.pendingClaims, meetingID)
	}
	s.lockMu.Unlock()
	if s.rdb != nil {
		_ = s.rdb.Del(ctx, pendingAgentRedisKey(meetingID)).Err()
	}
}

func (s *Service) loadLegacyIssuedAgentsString(ctx context.Context, key string, minExpiresUnix int64) map[string]issuedAgentRecord {
	if s.rdb == nil || key == "" {
		return nil
	}
	raw, err := s.rdb.Get(ctx, key).Result()
	if err != nil || strings.TrimSpace(raw) == "" {
		return nil
	}
	var decoded map[string]issuedAgentRecord
	if json.Unmarshal([]byte(raw), &decoded) != nil || len(decoded) == 0 {
		return nil
	}
	cleaned := make(map[string]issuedAgentRecord, len(decoded))
	for id, rec := range decoded {
		if id == "" {
			continue
		}
		if minExpiresUnix > 0 && (rec.OwnerUserID == "" || rec.ExpiresAtUnix <= minExpiresUnix) {
			continue
		}
		cleaned[id] = rec
	}
	return cleaned
}

func (s *Service) loadAllIssuedAgentsRedisMap(ctx context.Context, meetingID string) map[string]issuedAgentRecord {
	if s.rdb == nil || meetingID == "" {
		return nil
	}
	key := issuedAgentsRedisKey(meetingID)
	rawEntries, err := s.rdb.HGetAll(ctx, key).Result()
	if err != nil {
		if isWrongTypeError(err) {
			return s.loadLegacyIssuedAgentsString(ctx, key, 0)
		}
		return nil
	}
	if len(rawEntries) == 0 {
		return nil
	}
	cleaned := make(map[string]issuedAgentRecord, len(rawEntries))
	for id, raw := range rawEntries {
		if id == "" || strings.TrimSpace(raw) == "" {
			continue
		}
		var rec issuedAgentRecord
		if json.Unmarshal([]byte(raw), &rec) != nil {
			continue
		}
		cleaned[id] = rec
	}
	return cleaned
}

func (s *Service) listRoomIssuedAgents(ctx context.Context, meetingID string) map[string]issuedAgentRecord {
	merged := make(map[string]issuedAgentRecord)
	s.lockMu.Lock()
	if roomMap := s.issuedAgents[meetingID]; roomMap != nil {
		for id, rec := range roomMap {
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			merged[id] = rec
		}
	}
	s.lockMu.Unlock()

	if s.rdb != nil {
		for id, rec := range s.loadAllIssuedAgentsRedisMap(ctx, meetingID) {
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			if cur, ok := merged[id]; ok {
				if rec.ExpiresAtUnix > cur.ExpiresAtUnix {
					cur.ExpiresAtUnix = rec.ExpiresAtUnix
				}
				if cur.OwnerUserID == "" && rec.OwnerUserID != "" {
					cur.OwnerUserID = rec.OwnerUserID
				}
				merged[id] = cur
				continue
			}
			merged[id] = rec
		}
	}
	return merged
}

func (s *Service) clearRoomIssuedAgents(ctx context.Context, meetingID string) {
	if meetingID == "" {
		return
	}
	s.lockMu.Lock()
	if s.issuedAgents != nil {
		delete(s.issuedAgents, meetingID)
	}
	s.lockMu.Unlock()
	if s.rdb != nil {
		if err := s.rdb.Del(ctx, issuedAgentsRedisKey(meetingID)).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("clear room issued agents in redis failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
			)
		}
	}
}

func (s *Service) recordIssuedAgent(ctx context.Context, meetingID, agentIdentity, ownerUserID string, expiresAtUnix int64) {
	meetingID = strings.TrimSpace(meetingID)
	agentIdentity = strings.TrimSpace(agentIdentity)
	ownerUserID = strings.TrimSpace(ownerUserID)
	if meetingID == "" || agentIdentity == "" || ownerUserID == "" {
		return
	}
	nowUnix := s.now().Unix()
	if expiresAtUnix <= nowUnix {
		expiresAtUnix = nowUnix + int64(agentIssuedRecordTTL.Seconds())
	}
	rec := issuedAgentRecord{
		OwnerUserID:   ownerUserID,
		ExpiresAtUnix: expiresAtUnix,
	}

	s.lockMu.Lock()
	if s.issuedAgents == nil {
		s.issuedAgents = make(map[string]map[string]issuedAgentRecord)
	}
	roomMap := s.issuedAgents[meetingID]
	if roomMap == nil {
		roomMap = make(map[string]issuedAgentRecord)
		s.issuedAgents[meetingID] = roomMap
	}
	for id, item := range roomMap {
		if item.ExpiresAtUnix <= nowUnix {
			delete(roomMap, id)
		}
	}
	roomMap[agentIdentity] = rec
	s.lockMu.Unlock()

	if s.rdb != nil {
		key := issuedAgentsRedisKey(meetingID)
		if raw, err := json.Marshal(rec); err == nil {
			if err := luaRecordIssuedAgent.Run(
				ctx,
				s.rdb,
				[]string{key},
				agentIdentity,
				string(raw),
				int64(agentIssuedKeyTTL.Seconds()),
				nowUnix,
			).Err(); err != nil {
				s.markTrackingDegraded()
				logger.FromContext(ctx, s.log).Warn("record issued agent in redis failed; failing open on agent tracking",
					zap.Error(err),
					zap.String("meetingID", meetingID),
					zap.String("agentIdentity", agentIdentity),
				)
			}
		}
		userKey := userAgentRoomsRedisKey(ownerUserID)
		if sErr := s.rdb.SAdd(ctx, userKey, meetingID).Err(); sErr != nil {
			s.markTrackingDegraded()
			logger.FromContext(ctx, s.log).Warn("record user agent room index in redis failed; failing open on agent tracking",
				zap.Error(sErr),
				zap.String("meetingID", meetingID),
				zap.String("ownerUserID", ownerUserID),
			)
		} else {
			_ = s.rdb.Expire(ctx, userKey, agentUserRoomsTTL).Err()
		}
	}
}

func (s *Service) markTrackingDegraded() {
	s.lockMu.Lock()
	until := s.now().Add(agentIssuedKeyTTL)
	if until.After(s.trackingDegradedUntil) {
		s.trackingDegradedUntil = until
	}
	s.lockMu.Unlock()
}

func (s *Service) isTrackingDegraded() bool {
	s.lockMu.Lock()
	degraded := !s.trackingDegradedUntil.IsZero() && s.now().Before(s.trackingDegradedUntil)
	s.lockMu.Unlock()
	return degraded
}

func (s *Service) refreshOnlineAgentTracking(ctx context.Context, meetingID string, agents []OnlineAgentInfo) {
	if s == nil || s.rdb == nil || len(agents) == 0 {
		return
	}
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return
	}
	nowUnix := s.now().Unix()
	key := issuedAgentsRedisKey(meetingID)
	seenOwners := make(map[string]struct{}, len(agents))
	for _, a := range agents {
		id := strings.TrimSpace(a.Identity)
		owner := strings.TrimSpace(a.OwnerUserID)
		if id == "" || owner == "" {
			continue
		}
		rec := issuedAgentRecord{
			OwnerUserID:   owner,
			ExpiresAtUnix: nowUnix + int64(agentIssuedRecordTTL.Seconds()),
		}
		if raw, err := json.Marshal(rec); err == nil {
			if err := luaRecordIssuedAgent.Run(
				ctx,
				s.rdb,
				[]string{key},
				id,
				string(raw),
				int64(agentIssuedKeyTTL.Seconds()),
				nowUnix,
			).Err(); err != nil {
				s.markTrackingDegraded()
			}
		}
		if _, seen := seenOwners[owner]; !seen {
			seenOwners[owner] = struct{}{}
			userKey := userAgentRoomsRedisKey(owner)
			if err := s.rdb.SAdd(ctx, userKey, meetingID).Err(); err != nil {
				s.markTrackingDegraded()
			} else {
				_ = s.rdb.Expire(ctx, userKey, agentUserRoomsTTL).Err()
			}
		}
	}
}

func (s *Service) deleteIssuedAgents(ctx context.Context, meetingID string, identities []string) {
	if meetingID == "" || len(identities) == 0 {
		return
	}
	s.lockMu.Lock()
	if roomMap := s.issuedAgents[meetingID]; roomMap != nil {
		for _, id := range identities {
			delete(roomMap, id)
		}
		if len(roomMap) == 0 {
			delete(s.issuedAgents, meetingID)
		}
	}
	s.lockMu.Unlock()

	if s.rdb != nil {
		key := issuedAgentsRedisKey(meetingID)
		args := make([]any, 0, len(identities)+2)
		args = append(args, s.now().Unix(), int64(agentIssuedKeyTTL.Seconds()))
		for _, id := range identities {
			args = append(args, id)
		}
		if err := luaDeleteIssuedAgents.Run(ctx, s.rdb, []string{key}, args...).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("delete issued agents in redis failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
			)
		}
	}
}

func (s *Service) removeUserAgentRoom(ctx context.Context, ownerUserID, meetingID string) {
	if s == nil || s.rdb == nil {
		return
	}
	ownerUserID = strings.TrimSpace(ownerUserID)
	meetingID = strings.TrimSpace(meetingID)
	if ownerUserID == "" || meetingID == "" {
		return
	}
	_ = s.rdb.SRem(ctx, userAgentRoomsRedisKey(ownerUserID), meetingID).Err()
}

func (s *Service) listIssuedAgentsByOwnerWithExpired(ctx context.Context, meetingID, ownerUserID string) (active []string, expired []string) {
	nowUnix := s.now().Unix()
	seenActive := make(map[string]struct{})
	seenExpired := make(map[string]struct{})
	addRecord := func(id string, rec issuedAgentRecord) {
		if id == "" || ownerUserID == "" || rec.OwnerUserID != ownerUserID {
			return
		}
		if rec.ExpiresAtUnix > nowUnix {
			if _, ok := seenActive[id]; !ok {
				seenActive[id] = struct{}{}
				active = append(active, id)
			}
		} else {
			if _, ok := seenExpired[id]; !ok {
				seenExpired[id] = struct{}{}
				expired = append(expired, id)
			}
		}
	}

	if s.rdb != nil {
		records := s.loadAllIssuedAgentsRedisMap(ctx, meetingID)
		for id, rec := range records {
			addRecord(id, rec)
		}
	}

	s.lockMu.Lock()
	if roomMap := s.issuedAgents[meetingID]; roomMap != nil {
		for id, rec := range roomMap {
			addRecord(id, rec)
		}
	}
	s.lockMu.Unlock()
	return active, expired
}

func (s *Service) listIssuedAgentsByOwner(ctx context.Context, meetingID, ownerUserID string) []string {
	active, _ := s.listIssuedAgentsByOwnerWithExpired(ctx, meetingID, ownerUserID)
	return active
}

// ListUserAgentRooms returns meeting IDs where ownerUserID may have an active, pending,
// or pre-issued AI agent. Callers use this lightweight O(1) per-user index to skip
// cluster-wide room scans for idle users during session cleanup.
func (s *Service) ListUserAgentRooms(ctx context.Context, ownerUserID string) ([]string, error) {
	if s == nil {
		return nil, nil
	}
	ownerUserID = strings.TrimSpace(ownerUserID)
	if ownerUserID == "" {
		return nil, nil
	}

	if s.isTrackingDegraded() {
		return nil, fmt.Errorf("agent room tracking temporarily degraded")
	}

	seen := make(map[string]struct{})
	var rooms []string
	addRoom := func(mID string) {
		mID = strings.TrimSpace(mID)
		if mID == "" {
			return
		}
		if _, ok := seen[mID]; ok {
			return
		}
		seen[mID] = struct{}{}
		rooms = append(rooms, mID)
	}

	if s.rdb != nil {
		members, err := s.rdb.SMembers(ctx, userAgentRoomsRedisKey(ownerUserID)).Result()
		if err != nil {
			return nil, err
		}
		for _, mID := range members {
			addRoom(mID)
		}
	}

	now := s.now()
	s.lockMu.Lock()
	for mID, roomMap := range s.issuedAgents {
		for _, rec := range roomMap {
			if rec.OwnerUserID == ownerUserID {
				addRoom(mID)
				break
			}
		}
	}
	for mID, claim := range s.pendingClaims {
		if claim.ExpiresAt.After(now) && claim.Info.OwnerUserID == ownerUserID {
			addRoom(mID)
		}
	}
	s.lockMu.Unlock()
	return rooms, nil
}

// HasIssuedAgentsForUser reports whether ownerUserID currently has any tracked agent rooms.
func (s *Service) HasIssuedAgentsForUser(ctx context.Context, ownerUserID string) (bool, error) {
	rooms, err := s.ListUserAgentRooms(ctx, ownerUserID)
	if err != nil {
		return false, err
	}
	return len(rooms) > 0, nil
}

func (s *Service) hasTrackedAgentsInRoom(ctx context.Context, meetingID string) (bool, error) {
	if s.isTrackingDegraded() {
		return true, nil
	}
	now := s.now()
	s.lockMu.Lock()
	hasLocal := len(s.issuedAgents[meetingID]) > 0
	if !hasLocal && s.pendingClaims != nil {
		if claim, ok := s.pendingClaims[meetingID]; ok && claim.ExpiresAt.After(now) {
			hasLocal = true
		}
	}
	s.lockMu.Unlock()
	if hasLocal {
		return true, nil
	}
	if s.rdb == nil {
		return true, nil
	}
	issuedCount, err := s.rdb.Exists(ctx, issuedAgentsRedisKey(meetingID)).Result()
	if err != nil {
		return true, err
	}
	if issuedCount > 0 {
		return true, nil
	}
	pendingCount, err := s.rdb.Exists(ctx, pendingAgentRedisKey(meetingID)).Result()
	if err != nil {
		return true, err
	}
	return pendingCount > 0, nil
}

func (s *Service) acquireDistributedAgentLockWithWait(ctx context.Context, meetingID string, maxWait time.Duration) (func(), error) {
	if s.rdb == nil {
		return func() {}, nil
	}
	key := "meeting:agent:lock:" + meetingID
	token := randomHex(8)
	deadline := time.Now().Add(maxWait)
	for {
		ok, err := s.rdb.SetNX(ctx, key, token, agentClaimLockTTL).Result()
		if err != nil {
			return nil, err
		}
		if ok {
			return func() {
				releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_ = luaReleaseAgentLock.Run(releaseCtx, s.rdb, []string{key}, token).Err()
			}, nil
		}
		if time.Now().After(deadline) {
			return nil, errs.ErrMeetingAgentClaimBusy.WrapMsg("timed out waiting for room agent lock")
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Service) withRoomAgentLock(ctx context.Context, meetingID string, maxWait time.Duration, bestEffortOnDistErr bool, fn func(lockErr error) error) error {
	unlockRoom := s.lockRoomAgent(meetingID)
	defer unlockRoom()

	var (
		releaseDistLock func()
		lockErr         error
	)
	if maxWait > 0 {
		releaseDistLock, lockErr = s.acquireDistributedAgentLockWithWait(ctx, meetingID, maxWait)
	} else {
		releaseDistLock, lockErr = s.acquireDistributedAgentLock(ctx, meetingID)
	}
	if lockErr != nil {
		if !bestEffortOnDistErr {
			return lockErr
		}
		logger.FromContext(ctx, s.log).Warn("acquire distributed agent lock during agent revocation failed; proceeding best-effort",
			zap.Error(lockErr),
			zap.String("meetingID", meetingID),
		)
	} else {
		defer releaseDistLock()
	}
	return fn(lockErr)
}

func (s *Service) loadRoomMetadata(ctx context.Context, meetingID string) *dto.MeetingMetadata {
	if s.rtc == nil {
		return nil
	}
	room, err := s.rtc.GetRoom(ctx, meetingID)
	if err != nil || room == nil || strings.TrimSpace(room.Metadata) == "" {
		return nil
	}
	var meta dto.MeetingMetadata
	if err := json.Unmarshal([]byte(room.Metadata), &meta); err != nil {
		return nil
	}
	return &meta
}

func isMeetingHostOrCoHost(meta *dto.MeetingMetadata, dbCreatorUserID, userID string) bool {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return false
	}
	effectiveHost := strings.TrimSpace(dbCreatorUserID)
	var coHosts []string
	if meta != nil && meta.Detail != nil && meta.Detail.Info != nil {
		if meta.Detail.Info.SystemGenerated != nil && effectiveHost == "" {
			effectiveHost = strings.TrimSpace(meta.Detail.Info.SystemGenerated.CreatorUserID)
		}
		if meta.Detail.Info.CreatorDefinedMeeting != nil {
			if h := strings.TrimSpace(meta.Detail.Info.CreatorDefinedMeeting.HostUserID); h != "" {
				effectiveHost = h
			}
			coHosts = meta.Detail.Info.CreatorDefinedMeeting.CoHostUserID
		}
	}
	return (effectiveHost != "" && userID == effectiveHost) || slices.Contains(coHosts, userID)
}

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if errs.ErrRecordNotFound.Is(err) || errs.IsCode(err, errs.RecordNotFoundError) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "room does not exist") ||
		strings.Contains(lower, "participant does not exist") ||
		strings.Contains(lower, "room not found") ||
		strings.Contains(lower, "participant not found")
}

func isDirectCallPeer(info *model.MeetingInfo, userID string) bool {
	userID = strings.TrimSpace(userID)
	if info == nil || info.MeetingType != model.MeetingTypeDirectCall || userID == "" {
		return false
	}
	if info.DirectCallerUserID != "" || info.DirectCalleeUserID != "" {
		return userID == strings.TrimSpace(info.DirectCallerUserID) ||
			userID == strings.TrimSpace(info.DirectCalleeUserID)
	}
	return userID == strings.TrimSpace(info.CreatorUserID) || slices.Contains(info.InviteeUserIDs, userID)
}

func (s *Service) isConnectedNonAgentParticipant(ctx context.Context, meetingID, userID string) (bool, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" || strings.HasPrefix(userID, AgentIdentityPrefix) {
		return false, nil
	}
	if s.rtc == nil {
		return false, errs.ErrInternalServer.WrapMsg("rtc client unavailable")
	}
	participants, err := s.rtc.ListParticipants(ctx, meetingID)
	if err != nil {
		return false, err
	}
	for _, p := range participants {
		if p != nil && p.GetIdentity() == userID && p.GetState() != lklivekit.ParticipantInfo_DISCONNECTED {
			return true, nil
		}
	}
	return false, nil
}

func (s *Service) isActiveMeetingMember(ctx context.Context, meetingID string, _ *dto.MeetingMetadata, _, userID string) (bool, error) {
	return s.isConnectedNonAgentParticipant(ctx, meetingID, userID)
}

// RequestAgentToken claims the single AI agent slot for an active meeting room and signs a LiveKit agent JWT.
func (s *Service) RequestAgentToken(ctx context.Context, req *dto.RequestAgentTokenReq) (*dto.RequestAgentTokenResp, error) {
	resp := &dto.RequestAgentTokenResp{}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return resp, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)

	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return resp, err
	}
	if userID == "" {
		return resp, errs.ErrArgs.WrapMsg("userID is required")
	}

	role := strings.ToLower(strings.TrimSpace(req.Role))
	if role == "" {
		role = "translator"
	}
	if role != "transcriber" && role != "translator" {
		return resp, errs.ErrArgs.WrapMsg("invalid agent role; expected transcriber or translator")
	}

	var dbInfo *model.MeetingInfo
	dbCreatorUserID := ""
	if s.meetings != nil {
		var dErr error
		dbInfo, dErr = s.meetings.TakeWithError(ctx, meetingID)
		if dErr != nil && !isNotFoundError(dErr) {
			return resp, errs.WrapMsg(dErr, "read meeting record failed")
		}
		if dbInfo != nil {
			dbCreatorUserID = dbInfo.CreatorUserID
			if dbInfo.Status == model.MeetingStatusCompleted {
				return resp, errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting has already completed")
			}
			if dbInfo.MeetingType == model.MeetingTypeDirectCall && !isDirectCallPeer(dbInfo, userID) {
				return resp, errs.ErrMeetingAuthCheck.WrapMsg("not authorized to access direct call agent")
			}
		}
	}

	if s.rtc == nil {
		return resp, errs.ErrInternalServer.WrapMsg("rtc client unavailable")
	}
	if _, err := s.rtc.RoomExists(ctx, meetingID); err != nil {
		return resp, errs.ErrRecordNotFound.WrapMsg("active meeting room not found in LiveKit")
	}

	metaData := s.loadRoomMetadata(ctx, meetingID)

	if dbInfo != nil && dbInfo.MeetingType == model.MeetingTypeDirectCall {
		connected, err := s.isConnectedNonAgentParticipant(ctx, meetingID, userID)
		if err != nil {
			return resp, errs.WrapMsg(err, "verify room membership failed")
		}
		if !connected {
			return resp, errs.ErrMeetingAuthCheck.WrapMsg("only active direct call participants can request an agent token")
		}
	} else {
		isHost := isMeetingHostOrCoHost(metaData, dbCreatorUserID, userID)
		if req.ForceTakeover && !isHost {
			return resp, errs.ErrMeetingAuthCheck.WrapMsg("only host or co-host can force takeover the room agent")
		}

		member, err := s.isActiveMeetingMember(ctx, meetingID, metaData, dbCreatorUserID, userID)
		if err != nil {
			return resp, errs.WrapMsg(err, "verify room membership failed")
		}
		if !member {
			return resp, errs.ErrMeetingAuthCheck.WrapMsg("only active meeting participants can request an agent token")
		}
	}

	err = s.withRoomAgentLock(ctx, meetingID, 0, false, func(_ error) error {
		onlineAgents, err := s.rtc.ListOnlineAgents(ctx, meetingID)
		if err != nil {
			return errs.WrapMsg(err, "list online agents failed")
		}

		pending := s.getPendingAgentClaim(ctx, meetingID)
		var existing *dto.ExistingAgentInfo
		if len(onlineAgents) > 0 {
			first := onlineAgents[0]
			existing = &dto.ExistingAgentInfo{
				Identity:       first.Identity,
				Name:           first.Name,
				OwnerUserID:    first.OwnerUserID,
				Role:           first.Role,
				State:          first.State,
				TargetLanguage: first.TargetLanguage,
			}
		} else if pending != nil && pending.Info.OwnerUserID != userID {
			infoCopy := pending.Info
			existing = &infoCopy
		}

		if existing != nil && !req.ForceTakeover {
			resp.MeetingID = meetingID
			resp.Conflict = true
			resp.ExistingAgent = existing
			return nil
		}

		nowUnix := s.now().Unix()
		roomIssued := s.listRoomIssuedAgents(ctx, meetingID)

		staleIDs := make([]string, 0, len(onlineAgents)+len(roomIssued)+1)
		seenIDs := make(map[string]struct{}, len(onlineAgents)+len(roomIssued)+1)
		displacedOwners := make(map[string]struct{})
		hadCallerTracked := false
		addStale := func(id, owner string) {
			id = strings.TrimSpace(id)
			if id == "" {
				return
			}
			if owner = strings.TrimSpace(owner); owner != "" {
				if owner == userID {
					hadCallerTracked = true
				} else {
					displacedOwners[owner] = struct{}{}
				}
			}
			if _, ok := seenIDs[id]; ok {
				return
			}
			seenIDs[id] = struct{}{}
			staleIDs = append(staleIDs, id)
		}
		for _, a := range onlineAgents {
			addStale(a.Identity, a.OwnerUserID)
		}
		if pending != nil {
			addStale(pending.Info.Identity, pending.Info.OwnerUserID)
		}
		var expiredPreIssued []string
		if len(roomIssued) > 0 {
			issuedIDs := make([]string, 0, len(roomIssued))
			for id := range roomIssued {
				issuedIDs = append(issuedIDs, id)
			}
			slices.Sort(issuedIDs)
			for _, id := range issuedIDs {
				rec := roomIssued[id]
				if rec.ExpiresAtUnix > nowUnix {
					addStale(id, rec.OwnerUserID)
				} else {
					if owner := strings.TrimSpace(rec.OwnerUserID); owner != "" {
						if owner == userID {
							hadCallerTracked = true
						} else {
							displacedOwners[owner] = struct{}{}
						}
					}
					if _, ok := seenIDs[id]; !ok {
						expiredPreIssued = append(expiredPreIssued, id)
					}
				}
			}
		}

		var replacedIdentity string
		if len(staleIDs) > 0 || len(expiredPreIssued) > 0 || pending != nil {
			for _, staleID := range staleIDs {
				if kickErr := s.rtc.KickParticipant(ctx, meetingID, staleID); kickErr != nil && !isNotFoundError(kickErr) {
					return errs.WrapMsg(kickErr, "failed to revoke existing room agent during takeover")
				}
				if replacedIdentity == "" {
					replacedIdentity = staleID
				}
			}
			allToDelete := append(append([]string(nil), staleIDs...), expiredPreIssued...)
			if len(allToDelete) > 0 {
				s.deleteIssuedAgents(ctx, meetingID, allToDelete)
			}
			s.clearPendingAgentClaim(ctx, meetingID)
			for dispOwner := range displacedOwners {
				s.removeUserAgentRoom(ctx, dispOwner, meetingID)
			}
		}

		displayName := strings.TrimSpace(req.DisplayName)
		if displayName == "" {
			if s.users != nil {
				if found, uErr := s.users.FindByUserIDs(ctx, []string{userID}); uErr == nil && len(found) > 0 && found[0] != nil {
					if nick := strings.TrimSpace(found[0].Nickname); nick != "" {
						displayName = fmt.Sprintf("AI Agent (%s)", nick)
					}
				}
			}
			if displayName == "" {
				displayName = "AI Agent"
			}
		}

		agentIdentity := fmt.Sprintf("%s%s-%s-%s", AgentIdentityPrefix, role, sanitizeIdentitySegment(userID), randomHex(3))
		token, liveURL, expiresAt, err := s.rtc.GetAgentJoinToken(ctx, AgentTokenOptions{
			RoomID:         meetingID,
			AgentIdentity:  agentIdentity,
			DisplayName:    displayName,
			OwnerUserID:    userID,
			Role:           role,
			SourceLanguage: strings.TrimSpace(req.SourceLanguage),
			TargetLanguage: strings.TrimSpace(req.TargetLanguage),
			TTLSeconds:     agentTokenTTLSeconds,
		})
		if err != nil {
			if hadCallerTracked {
				s.removeUserAgentRoom(ctx, userID, meetingID)
			}
			return err
		}

		s.recordIssuedAgent(ctx, meetingID, agentIdentity, userID, expiresAt)
		s.setPendingAgentClaim(ctx, meetingID, dto.ExistingAgentInfo{
			Identity:       agentIdentity,
			Name:           displayName,
			OwnerUserID:    userID,
			Role:           role,
			State:          "initializing",
			TargetLanguage: strings.TrimSpace(req.TargetLanguage),
		})

		resp.MeetingID = meetingID
		resp.AgentIdentity = agentIdentity
		resp.LiveKit = &dto.LiveKitInfo{
			URL:   liveURL,
			Token: token,
		}
		resp.ExpiresAtSeconds = expiresAt
		resp.ReplacedAgentIdentity = replacedIdentity
		return nil
	})
	if err != nil {
		return resp, err
	}
	return resp, nil
}

// GetAgentStatus returns currently online AI agents in a meeting room for active participants.
func (s *Service) GetAgentStatus(ctx context.Context, req *dto.GetAgentStatusReq) (*dto.GetAgentStatusResp, error) {
	resp := &dto.GetAgentStatusResp{
		Agents: []dto.ExistingAgentInfo{},
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return resp, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	resp.MeetingID = meetingID

	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return resp, err
	}
	if userID == "" {
		return resp, errs.ErrMeetingAuthCheck.WrapMsg("authenticated user is required to query agent status")
	}

	var dbInfo *model.MeetingInfo
	dbCreatorUserID := ""
	if s.meetings != nil {
		var dErr error
		dbInfo, dErr = s.meetings.TakeWithError(ctx, meetingID)
		if dErr != nil && !isNotFoundError(dErr) {
			return resp, errs.WrapMsg(dErr, "read meeting record failed")
		}
		if dbInfo != nil {
			dbCreatorUserID = dbInfo.CreatorUserID
			if dbInfo.MeetingType == model.MeetingTypeDirectCall && !isDirectCallPeer(dbInfo, userID) {
				return resp, errs.ErrMeetingAuthCheck.WrapMsg("not authorized to access direct call agent")
			}
		}
	}
	metaData := s.loadRoomMetadata(ctx, meetingID)
	var member bool
	if dbInfo != nil && dbInfo.MeetingType == model.MeetingTypeDirectCall {
		member, err = s.isConnectedNonAgentParticipant(ctx, meetingID, userID)
	} else {
		member, err = s.isActiveMeetingMember(ctx, meetingID, metaData, dbCreatorUserID, userID)
	}
	if err != nil {
		return resp, errs.WrapMsg(err, "verify room membership failed")
	}
	if !member {
		return resp, errs.ErrMeetingAuthCheck.WrapMsg("only active meeting participants can query agent status")
	}

	agents, err := s.rtc.ListOnlineAgents(ctx, meetingID)
	if err != nil {
		return resp, err
	}
	s.refreshOnlineAgentTracking(ctx, meetingID, agents)
	for _, a := range agents {
		resp.Agents = append(resp.Agents, dto.ExistingAgentInfo{
			Identity:       a.Identity,
			Name:           a.Name,
			OwnerUserID:    a.OwnerUserID,
			Role:           a.Role,
			State:          a.State,
			TargetLanguage: a.TargetLanguage,
		})
	}
	resp.HasOnlineAgent = len(resp.Agents) > 0
	return resp, nil
}

// RevokeUserAgentsInRoom kicks and blocks signaling admission tickets for all live, pending,
// and pre-issued unexpired AI agents owned by ownerUserID in meetingID.
func (s *Service) RevokeUserAgentsInRoom(ctx context.Context, meetingID, ownerUserID string) error {
	if s == nil {
		return nil
	}
	meetingID = strings.TrimSpace(meetingID)
	ownerUserID = strings.TrimSpace(ownerUserID)
	if meetingID == "" || ownerUserID == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	// Fast O(1) pre-check before acquiring room/distributed locks: normal rooms with no
	// tracked issued or pending agents skip lock acquisition and LiveKit RPC entirely.
	hasAgents, checkErr := s.hasTrackedAgentsInRoom(runCtx, meetingID)
	if checkErr == nil && !hasAgents {
		s.removeUserAgentRoom(runCtx, ownerUserID, meetingID)
		return nil
	}

	return s.withRoomAgentLock(runCtx, meetingID, 3*time.Second, true, func(lockErr error) error {
		targetSet := make(map[string]struct{})
		var targets []string
		addTarget := func(id string) {
			id = strings.TrimSpace(id)
			if id == "" {
				return
			}
			if _, exists := targetSet[id]; exists {
				return
			}
			targetSet[id] = struct{}{}
			targets = append(targets, id)
		}

		var firstErr error
		if s.rtc != nil {
			onlineAgents, err := s.rtc.ListOnlineAgents(runCtx, meetingID)
			if err != nil && !isNotFoundError(err) {
				firstErr = err
			}
			for _, a := range onlineAgents {
				if a.OwnerUserID == ownerUserID {
					addTarget(a.Identity)
				}
			}
		}

		activeIssued, expiredIssued := s.listIssuedAgentsByOwnerWithExpired(runCtx, meetingID, ownerUserID)
		for _, id := range activeIssued {
			addTarget(id)
		}

		if pending := s.getPendingAgentClaim(runCtx, meetingID); pending != nil && pending.Info.OwnerUserID == ownerUserID {
			addTarget(pending.Info.Identity)
			s.clearPendingAgentClaim(runCtx, meetingID)
		}

		if len(targets) == 0 {
			if len(expiredIssued) > 0 {
				s.deleteIssuedAgents(runCtx, meetingID, expiredIssued)
			}
			if firstErr == nil && lockErr == nil {
				s.removeUserAgentRoom(runCtx, ownerUserID, meetingID)
			}
			if firstErr != nil {
				return firstErr
			}
			return lockErr
		}

		var revokedIDs []string
		for _, agentID := range targets {
			if s.rtc != nil {
				if err := s.rtc.KickParticipant(runCtx, meetingID, agentID); err != nil && !isNotFoundError(err) {
					if firstErr == nil {
						firstErr = err
					}
					logger.FromContext(runCtx, s.log).Warn("revoke user room agent failed",
						zap.Error(err),
						zap.String("meetingID", meetingID),
						zap.String("ownerUserID", ownerUserID),
						zap.String("agentIdentity", agentID),
					)
					continue
				}
			}
			revokedIDs = append(revokedIDs, agentID)
		}
		if len(expiredIssued) > 0 {
			revokedIDs = append(revokedIDs, expiredIssued...)
		}
		if len(revokedIDs) > 0 {
			s.deleteIssuedAgents(runCtx, meetingID, revokedIDs)
		}
		if firstErr == nil && lockErr == nil {
			s.removeUserAgentRoom(runCtx, ownerUserID, meetingID)
		}
		if firstErr != nil {
			return firstErr
		}
		return lockErr
	})
}

// RevokeRoomAgents kicks and blocks signaling admission tickets for all live, pending,
// and issued (active or expired) AI agents across all owners in meetingID, then removes
// the room's pending claim, issued-agent tracking records, and per-user room indexes.
func (s *Service) RevokeRoomAgents(ctx context.Context, meetingID string) error {
	if s == nil {
		return nil
	}
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	return s.withRoomAgentLock(runCtx, meetingID, 3*time.Second, true, func(lockErr error) error {
		targetSet := make(map[string]struct{})
		var targets []string
		targetOwners := make(map[string]string)
		owners := make(map[string]struct{})
		addRecord := func(id, owner string) {
			owner = strings.TrimSpace(owner)
			if owner != "" {
				owners[owner] = struct{}{}
			}
			id = strings.TrimSpace(id)
			if id == "" {
				return
			}
			if owner != "" && targetOwners[id] == "" {
				targetOwners[id] = owner
			}
			if _, exists := targetSet[id]; exists {
				return
			}
			targetSet[id] = struct{}{}
			targets = append(targets, id)
		}

		for _, claim := range s.collectPendingAgentClaims(runCtx, meetingID) {
			addRecord(claim.Info.Identity, claim.Info.OwnerUserID)
		}
		s.clearPendingAgentClaim(runCtx, meetingID)

		var firstErr error
		if s.rtc != nil {
			onlineAgents, err := s.rtc.ListOnlineAgents(runCtx, meetingID)
			if err != nil && !isNotFoundError(err) {
				firstErr = err
			}
			for _, a := range onlineAgents {
				addRecord(a.Identity, a.OwnerUserID)
			}
		}

		roomIssued := s.listRoomIssuedAgents(runCtx, meetingID)
		if len(roomIssued) > 0 {
			issuedIDs := make([]string, 0, len(roomIssued))
			for id := range roomIssued {
				issuedIDs = append(issuedIDs, id)
			}
			slices.Sort(issuedIDs)
			for _, id := range issuedIDs {
				addRecord(id, roomIssued[id].OwnerUserID)
			}
		}

		var revokedIDs []string
		failedOwners := make(map[string]struct{})
		for _, agentID := range targets {
			if s.rtc != nil {
				if err := s.rtc.KickParticipant(runCtx, meetingID, agentID); err != nil && !isNotFoundError(err) {
					if firstErr == nil {
						firstErr = err
					}
					if owner := targetOwners[agentID]; owner != "" {
						failedOwners[owner] = struct{}{}
					}
					logger.FromContext(runCtx, s.log).Warn("revoke room agent failed",
						zap.Error(err),
						zap.String("meetingID", meetingID),
						zap.String("agentIdentity", agentID),
					)
					continue
				}
			}
			revokedIDs = append(revokedIDs, agentID)
		}

		if len(failedOwners) == 0 && firstErr == nil {
			s.clearRoomIssuedAgents(runCtx, meetingID)
			if lockErr == nil {
				for owner := range owners {
					s.removeUserAgentRoom(runCtx, owner, meetingID)
				}
			}
			return lockErr
		}

		if len(revokedIDs) > 0 {
			s.deleteIssuedAgents(runCtx, meetingID, revokedIDs)
		}
		if lockErr == nil {
			for owner := range owners {
				if _, failed := failedOwners[owner]; !failed {
					s.removeUserAgentRoom(runCtx, owner, meetingID)
				}
			}
		}
		if firstErr != nil {
			return firstErr
		}
		return lockErr
	})
}

func randomHex(numBytes int) string {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}

func sanitizeIdentitySegment(raw string) string {
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		}
		if b.Len() >= 32 {
			break
		}
	}
	if b.Len() == 0 {
		return "user"
	}
	return b.String()
}
