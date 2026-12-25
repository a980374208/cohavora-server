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
	agentPendingClaimTTL = 6 * time.Second
	agentTokenTTLSeconds = 15 * 60
	agentIssuedRecordTTL = 25 * time.Minute
)

var luaReleaseAgentLock = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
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

	lockMu        sync.Mutex
	roomLocks     map[string]*keyedMutexEntry
	pendingClaims map[string]pendingAgentClaim
	issuedAgents  map[string]map[string]issuedAgentRecord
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

func (s *Service) getPendingAgentClaim(ctx context.Context, meetingID string) *pendingAgentClaim {
	now := time.Now()
	if s.rdb != nil {
		key := "meeting:agent:pending:" + meetingID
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

func (s *Service) setPendingAgentClaim(ctx context.Context, meetingID string, info dto.ExistingAgentInfo) {
	claim := pendingAgentClaim{
		Info:      info,
		ExpiresAt: time.Now().Add(agentPendingClaimTTL),
	}
	s.lockMu.Lock()
	if s.pendingClaims == nil {
		s.pendingClaims = make(map[string]pendingAgentClaim)
	}
	s.pendingClaims[meetingID] = claim
	s.lockMu.Unlock()

	if s.rdb != nil {
		if raw, err := json.Marshal(claim); err == nil {
			_ = s.rdb.Set(ctx, "meeting:agent:pending:"+meetingID, string(raw), agentPendingClaimTTL).Err()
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
		_ = s.rdb.Del(ctx, "meeting:agent:pending:"+meetingID).Err()
	}
}

func issuedAgentsRedisKey(meetingID string) string {
	return "meeting:agent:issued:" + meetingID
}

func (s *Service) loadIssuedAgentsRedisMap(ctx context.Context, meetingID string, nowUnix int64) map[string]issuedAgentRecord {
	if s.rdb == nil || meetingID == "" {
		return nil
	}
	raw, err := s.rdb.Get(ctx, issuedAgentsRedisKey(meetingID)).Result()
	if err != nil || strings.TrimSpace(raw) == "" {
		return nil
	}
	var decoded map[string]issuedAgentRecord
	if json.Unmarshal([]byte(raw), &decoded) != nil || len(decoded) == 0 {
		return nil
	}
	cleaned := make(map[string]issuedAgentRecord, len(decoded))
	for id, rec := range decoded {
		if id != "" && rec.OwnerUserID != "" && rec.ExpiresAtUnix > nowUnix {
			cleaned[id] = rec
		}
	}
	return cleaned
}

func (s *Service) saveIssuedAgentsRedisMap(ctx context.Context, meetingID string, records map[string]issuedAgentRecord) {
	if s.rdb == nil || meetingID == "" {
		return
	}
	key := issuedAgentsRedisKey(meetingID)
	if len(records) == 0 {
		_ = s.rdb.Del(ctx, key).Err()
		return
	}
	if raw, err := json.Marshal(records); err == nil {
		_ = s.rdb.Set(ctx, key, string(raw), agentIssuedRecordTTL).Err()
	}
}

func (s *Service) recordIssuedAgent(ctx context.Context, meetingID, agentIdentity, ownerUserID string, expiresAtUnix int64) {
	meetingID = strings.TrimSpace(meetingID)
	agentIdentity = strings.TrimSpace(agentIdentity)
	ownerUserID = strings.TrimSpace(ownerUserID)
	if meetingID == "" || agentIdentity == "" || ownerUserID == "" {
		return
	}
	nowUnix := time.Now().Unix()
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
		records := s.loadIssuedAgentsRedisMap(ctx, meetingID, nowUnix)
		if records == nil {
			records = make(map[string]issuedAgentRecord, 1)
		}
		records[agentIdentity] = rec
		s.saveIssuedAgentsRedisMap(ctx, meetingID, records)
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
		nowUnix := time.Now().Unix()
		records := s.loadIssuedAgentsRedisMap(ctx, meetingID, nowUnix)
		if records != nil {
			for _, id := range identities {
				delete(records, id)
			}
			s.saveIssuedAgentsRedisMap(ctx, meetingID, records)
		}
	}
}

func (s *Service) listIssuedAgentsByOwner(ctx context.Context, meetingID, ownerUserID string) []string {
	nowUnix := time.Now().Unix()
	seen := make(map[string]struct{})
	var out []string

	if s.rdb != nil {
		records := s.loadIssuedAgentsRedisMap(ctx, meetingID, nowUnix)
		for id, rec := range records {
			if rec.OwnerUserID == ownerUserID {
				seen[id] = struct{}{}
				out = append(out, id)
			}
		}
	}

	s.lockMu.Lock()
	if roomMap := s.issuedAgents[meetingID]; roomMap != nil {
		for id, rec := range roomMap {
			if rec.ExpiresAtUnix <= nowUnix {
				delete(roomMap, id)
				continue
			}
			if rec.OwnerUserID == ownerUserID {
				if _, ok := seen[id]; !ok {
					seen[id] = struct{}{}
					out = append(out, id)
				}
			}
		}
		if len(roomMap) == 0 {
			delete(s.issuedAgents, meetingID)
		}
	}
	s.lockMu.Unlock()
	return out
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

	unlockRoom := s.lockRoomAgent(meetingID)
	defer unlockRoom()

	releaseDistLock, err := s.acquireDistributedAgentLock(ctx, meetingID)
	if err != nil {
		return resp, err
	}
	defer releaseDistLock()

	onlineAgents, err := s.rtc.ListOnlineAgents(ctx, meetingID)
	if err != nil {
		return resp, errs.WrapMsg(err, "list online agents failed")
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

	var replacedIdentity string
	if existing != nil && !req.ForceTakeover {
		resp.MeetingID = meetingID
		resp.Conflict = true
		resp.ExistingAgent = existing
		return resp, nil
	}

	if existing != nil || pending != nil {
		staleIDs := make([]string, 0, len(onlineAgents)+1)
		seenIDs := make(map[string]struct{}, len(onlineAgents)+1)
		addStale := func(id string) {
			id = strings.TrimSpace(id)
			if id == "" {
				return
			}
			if _, ok := seenIDs[id]; ok {
				return
			}
			seenIDs[id] = struct{}{}
			staleIDs = append(staleIDs, id)
		}
		for _, a := range onlineAgents {
			addStale(a.Identity)
		}
		if pending != nil {
			addStale(pending.Info.Identity)
		}
		for _, staleID := range staleIDs {
			if kickErr := s.rtc.KickParticipant(ctx, meetingID, staleID); kickErr != nil && !isNotFoundError(kickErr) {
				return resp, errs.WrapMsg(kickErr, "failed to revoke existing room agent during takeover")
			}
			if replacedIdentity == "" {
				replacedIdentity = staleID
			}
		}
		s.deleteIssuedAgents(ctx, meetingID, staleIDs)
		s.clearPendingAgentClaim(ctx, meetingID)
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
		return resp, err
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
	runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	unlockRoom := s.lockRoomAgent(meetingID)
	defer unlockRoom()

	releaseDistLock, lockErr := s.acquireDistributedAgentLockWithWait(runCtx, meetingID, 3*time.Second)
	if lockErr != nil {
		logger.FromContext(runCtx, s.log).Warn("acquire distributed agent lock during agent revocation failed; proceeding best-effort",
			zap.Error(lockErr),
			zap.String("meetingID", meetingID),
			zap.String("ownerUserID", ownerUserID),
		)
	} else {
		defer releaseDistLock()
	}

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

	for _, id := range s.listIssuedAgentsByOwner(runCtx, meetingID, ownerUserID) {
		addTarget(id)
	}

	if pending := s.getPendingAgentClaim(runCtx, meetingID); pending != nil && pending.Info.OwnerUserID == ownerUserID {
		addTarget(pending.Info.Identity)
		s.clearPendingAgentClaim(runCtx, meetingID)
	}

	if len(targets) == 0 {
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
	if len(revokedIDs) > 0 {
		s.deleteIssuedAgents(runCtx, meetingID, revokedIDs)
	}
	if firstErr != nil {
		return firstErr
	}
	return lockErr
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
