// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package meeting

import (
	"context"
	"encoding/json"
	"errors"
	"hash/fnv"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
)

const (
	participantSessionTTL           = 24 * time.Hour
	defaultPatrolInterval           = 60 * time.Second
	defaultMeetingPresenceJoinGrace = 45 * time.Second
	patrolLockTTL                   = 50 * time.Second
	patrolListRoomsTimeout  = 10 * time.Second
	patrolRoomRPCTimeout    = 5 * time.Second
	roomMetaLockTTL         = 15 * time.Second
	roomMetaLockWaitTimeout = 8 * time.Second
	roomLockShardCount      = 64
	directCallSoloGrace     = 120 * time.Second
	directCallSoloKeyTTL    = 10 * time.Minute
	meetingMetaDirtyTTL     = 24 * time.Hour
	maxRoomScanConcurrency  = 8
	maxPermSyncConcurrency  = 8
)

type pendingAcceptedCallClearer interface {
	ClearPendingAcceptedCallForMeeting(ctx context.Context, userID, sessionID, meetingID string) error
}

type trackListMuter interface {
	MuteDisallowedTracks(ctx context.Context, roomID, userID string, tracks []*lklivekit.TrackInfo, allowedSources []lklivekit.TrackSource) error
}

// InviteCoordinator manages meeting invitations, booked invitees, and push token cleanup.
type InviteCoordinator interface {
	CancelPendingMeetingInvite(ctx context.Context, meetingID, userID string) error
	SetMeetingInvitees(ctx context.Context, req *dto.SetMeetingInviteesReq) (*dto.SetMeetingInviteesResp, error)
	GetMeetingInviteesBatch(ctx context.Context, req *dto.GetMeetingInviteesBatchReq) (*dto.GetMeetingInviteesBatchResp, error)
	ClearUserPushTokens(ctx context.Context, userID string)
	ClearUserDevicePushTokens(ctx context.Context, userID string, deviceIDs []string)
}

// UserAgentRevoker revokes live and pre-issued AI room agent tokens owned by a user or across an entire meeting.
type UserAgentRevoker interface {
	RevokeUserAgentsInRoom(ctx context.Context, meetingID, ownerUserID string) error
	RevokeRoomAgents(ctx context.Context, meetingID string) error
}

// Options configures a meeting Service instance.
type Options struct {
	Meetings           repo.MeetingStore
	Users              repo.UserStore
	RTC                livekit.MeetingRTC
	Admission          livekit.RevocableAdmission
	Redis              goredis.UniversalClient
	EventHub           *events.Hub
	Invites            InviteCoordinator
	AgentRevoker         UserAgentRevoker
	OnUserEnteredMeeting func(ctx context.Context, userID string)
	TargetSessionIDsFn   func(context.Context) []string
	TargetDeviceIDsFn  func(context.Context) []string
	Metrics            *metrics.Registry
	Logger             *zap.Logger
	PatrolInterval     time.Duration
	PresenceJoinGrace  time.Duration
}

// Service implements meeting lifecycle, room admission, media moderation, and patrol operations.
type Service struct {
	meetings           repo.MeetingStore
	users              repo.UserStore
	rtc                livekit.MeetingRTC
	admission          livekit.RevocableAdmission
	rdb                goredis.UniversalClient
	eventHub           *events.Hub
	invites            InviteCoordinator
	agentRevoker         UserAgentRevoker
	onUserEnteredMeeting func(ctx context.Context, userID string)
	targetSessionIDsFn   func(context.Context) []string
	targetDeviceIDsFn  func(context.Context) []string
	metrics            *metrics.Registry
	log                *zap.Logger
	catalog            *CatalogService
	patrolInterval     time.Duration
	presenceJoinGrace  time.Duration

	soloMu      sync.Mutex
	soloSince   map[string]int64
	dirtyMetaMu sync.Mutex
	dirtyMeta   map[string]struct{}
	dirtyPermMu sync.Mutex
	dirtyPerm   map[string]struct{}
	memSessMu          sync.RWMutex
	memSessions        map[string]string
	memKicked          map[string]struct{}
	memKickedByMeeting map[string]map[string]struct{}
	patrolMu           sync.Mutex
	roomLocks   [roomLockShardCount]sync.Mutex
}

// NewService constructs a meeting Service from opts.
func NewService(opts Options) *Service {
	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}
	eventHub := opts.EventHub
	if eventHub == nil && opts.Redis != nil {
		eventHub = events.NewHub(opts.Redis)
	}
	admission := opts.Admission
	if admission == nil && opts.RTC != nil {
		if rev, ok := opts.RTC.(livekit.RevocableAdmission); ok {
			admission = rev
		}
	}
	patrolInterval := opts.PatrolInterval
	if patrolInterval <= 0 {
		patrolInterval = defaultPatrolInterval
	}
	presenceJoinGrace := opts.PresenceJoinGrace
	if presenceJoinGrace <= 0 {
		presenceJoinGrace = defaultMeetingPresenceJoinGrace
	}
	return &Service{
		meetings:           opts.Meetings,
		users:              opts.Users,
		rtc:                opts.RTC,
		admission:          admission,
		rdb:                opts.Redis,
		eventHub:           eventHub,
		invites:            opts.Invites,
		agentRevoker:         opts.AgentRevoker,
		onUserEnteredMeeting: opts.OnUserEnteredMeeting,
		targetSessionIDsFn:   opts.TargetSessionIDsFn,
		targetDeviceIDsFn:  opts.TargetDeviceIDsFn,
		metrics:            opts.Metrics,
		log:                log,
		catalog:            NewCatalogService(opts.Meetings, opts.Users, opts.RTC, log),
		patrolInterval:     patrolInterval,
		presenceJoinGrace:  presenceJoinGrace,
		soloSince:          make(map[string]int64),
		dirtyMeta:          make(map[string]struct{}),
		memSessions:        make(map[string]string),
		memKicked:          make(map[string]struct{}),
	}
}

// SetAgentRevoker attaches or replaces the narrow UserAgentRevoker dependency.
func (s *Service) SetAgentRevoker(revoker UserAgentRevoker) {
	if s != nil {
		s.agentRevoker = revoker
	}
}

// SetGuildVoiceEvictor attaches or replaces the callback invoked when a user enters a meeting.
func (s *Service) SetGuildVoiceEvictor(fn func(context.Context, string)) {
	if s != nil {
		s.onUserEnteredMeeting = fn
	}
}

func (s *Service) revokeUserAgentsInRoom(ctx context.Context, meetingID, userID string) {
	if s == nil || s.agentRevoker == nil || strings.TrimSpace(meetingID) == "" || strings.TrimSpace(userID) == "" {
		return
	}
	if err := s.agentRevoker.RevokeUserAgentsInRoom(ctx, meetingID, userID); err != nil {
		logger.FromContext(ctx, s.log).Warn("revoke user room agents failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("userID", userID),
		)
	}
}

func (s *Service) revokeRoomAgents(ctx context.Context, meetingID string) {
	if s == nil || s.agentRevoker == nil || strings.TrimSpace(meetingID) == "" {
		return
	}
	if err := s.agentRevoker.RevokeRoomAgents(ctx, meetingID); err != nil {
		logger.FromContext(ctx, s.log).Warn("revoke room agents failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
		)
	}
}

func (s *Service) ensureMeetings() error {
	if s == nil || s.meetings == nil {
		return errs.ErrInternalServer.WrapMsg("meeting store unavailable")
	}
	return nil
}

func (s *Service) ensureRTC() error {
	if s == nil || s.rtc == nil {
		return errs.ErrInternalServer.WrapMsg("livekit rtc client unavailable")
	}
	return nil
}

func roomLockShardIndex(meetingID string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(meetingID))
	return h.Sum32() % roomLockShardCount
}

// withRoomLock serializes read-modify-write mutations to a room's LiveKit MeetingMetadata
// across both local goroutines and peer stateless monolith instances.
func (s *Service) withRoomLock(ctx context.Context, meetingID string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return fn()
	}

	localMu := &s.roomLocks[roomLockShardIndex(meetingID)]
	localMu.Lock()
	defer localMu.Unlock()

	if s.rdb != nil {
		lockCtx, cancel := context.WithTimeout(ctx, roomMetaLockWaitTimeout)
		release, err := rediskeys.AcquireDistributedLock(
			lockCtx,
			s.rdb,
			rediskeys.MeetingMetaLockKey(meetingID),
			roomMetaLockTTL,
			15*time.Millisecond,
		)
		cancel()
		if err != nil {
			return errs.WrapMsg(err, "acquire meeting room metadata lock failed")
		}
		defer release()
	}
	return fn()
}

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errs.ErrRecordNotFound) || errs.IsCode(err, errs.RecordNotFoundError) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "room does not exist") ||
		strings.Contains(lower, "participant does not exist") ||
		strings.Contains(lower, "track not found") ||
		strings.Contains(lower, "track is not found") ||
		strings.Contains(lower, "room not found") ||
		strings.Contains(lower, "participant not found")
}

func isAgentIdentity(identity string) bool {
	return strings.HasPrefix(strings.TrimSpace(identity), livekit.AgentIdentityPrefix)
}

func filterNonAgentIdentities(ids []string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" || isAgentIdentity(id) {
			continue
		}
		out = append(out, id)
	}
	return out
}

func cleanNonEmpty(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func cleanInvitees(values []string, creatorUserID string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" || v == creatorUserID || model.IsGuestUserID(v) {
			continue
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func (s *Service) withUserJoinLocks(ctx context.Context, userIDs []string, fn func(lockCtx context.Context) error) error {
	if s == nil {
		return fn(ctx)
	}
	return events.WithUserJoinLocks(ctx, s.rdb, userIDs, fn)
}

func (s *Service) clearPendingAcceptedCall(ctx context.Context, userID, sessionID, meetingID string) {
	if s == nil || s.invites == nil || strings.TrimSpace(userID) == "" || strings.TrimSpace(sessionID) == "" {
		return
	}
	clearer, ok := s.invites.(pendingAcceptedCallClearer)
	if !ok {
		return
	}
	if err := clearer.ClearPendingAcceptedCallForMeeting(ctx, userID, sessionID, meetingID); err != nil {
		logger.FromContext(ctx, s.log).Warn("clear pending accepted call failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("userID", userID),
		)
	}
}

func (s *Service) dirtyContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx != nil && ctx.Err() == nil {
		return ctx, func() {}
	}
	return context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
}

func (s *Service) checkUserNotInOtherRoom(ctx context.Context, userID, excludeMeetingID string) error {
	return s.checkUsersNotInOtherRoom(ctx, []string{userID}, excludeMeetingID)
}

// checkUsersNotInOtherRoom verifies none of userIDs is active in a room other than excludeMeetingID.
// When multiple users have cold presence caches, it merges them into a single GetAllRooms listing
// and bounded-concurrency participant scan.
func (s *Service) checkUsersNotInOtherRoom(ctx context.Context, userIDs []string, excludeMeetingID string) error {
	seen := make(map[string]struct{}, len(userIDs))
	unknown := make([]string, 0, len(userIDs))
	for _, raw := range userIDs {
		userID := strings.TrimSpace(raw)
		if userID == "" || isAgentIdentity(userID) {
			continue
		}
		if _, dup := seen[userID]; dup {
			continue
		}
		seen[userID] = struct{}{}

		if s.rtc == nil {
			if s.eventHub != nil {
				cachedRoomID, err := s.eventHub.GetUserInMeeting(ctx, userID)
				if err == nil && cachedRoomID != "" && cachedRoomID != excludeMeetingID && !model.IsGuildVoiceRoomName(cachedRoomID) {
					return errs.ErrMeetingUserLimit.WrapMsg("user is already active in another meeting")
				}
			}
			continue
		}

		if s.eventHub != nil {
			state, cachedRoomID, err := s.eventHub.GetUserMeetingState(ctx, userID)
			if err != nil {
				logger.FromContext(ctx, s.log).Warn("get user meeting presence failed; running room scan recovery",
					zap.Error(err),
					zap.String("userID", userID),
				)
			} else {
				switch state {
				case events.MeetingPresenceConfirmedIdle:
					continue
				case events.MeetingPresenceInMeeting:
					if cachedRoomID == excludeMeetingID {
						continue
					}
					if model.IsGuildVoiceRoomName(cachedRoomID) {
						_ = s.eventHub.ClearUserInMeeting(ctx, userID, cachedRoomID)
						break
					}
					pIDs, pErr := s.rtc.GetParticipantUserIDs(ctx, cachedRoomID)
					if pErr != nil {
						if !isNotFoundError(pErr) {
							return errs.WrapMsg(pErr, "verify user meeting presence failed")
						}
						_ = s.eventHub.ClearUserInMeeting(ctx, userID, cachedRoomID)
					} else if slices.Contains(filterNonAgentIdentities(pIDs), userID) {
						return errs.ErrMeetingUserLimit.WrapMsg("user is already active in another meeting")
					} else {
						_ = s.eventHub.ClearUserInMeeting(ctx, userID, cachedRoomID)
					}
				case events.MeetingPresenceUnknown:
					// Proceed to merged authoritative room scan below.
				}
			}
		}
		unknown = append(unknown, userID)
	}

	if len(unknown) == 0 || s.rtc == nil {
		return nil
	}

	rooms, err := s.rtc.GetAllRooms(ctx)
	if err != nil {
		return errs.WrapMsg(err, "list active livekit rooms failed")
	}

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, maxRoomScanConcurrency)
	var (
		wg          sync.WaitGroup
		mu          sync.Mutex
		foundUserID string
		foundRoomID string
		firstErr    error
	)
	for _, room := range rooms {
		if scanCtx.Err() != nil {
			break
		}
		if room == nil || room.GetName() == "" || room.GetName() == excludeMeetingID || model.IsGuildVoiceRoomName(room.GetName()) {
			continue
		}
		roomName := room.GetName()
		// LiveKit ListRooms can report NumParticipants == 0 while a newly joined
		// participant is already visible via ListParticipants, so recovery scans
		// verify every returned room authoritatively.
		select {
		case <-scanCtx.Done():
		case sem <- struct{}{}:
			wg.Add(1)
			safe.Go(scanCtx, s.log, "meeting.scan_room_participants", nil, func(context.Context) {
				defer wg.Done()
				defer func() { <-sem }()
				if scanCtx.Err() != nil {
					return
				}
				pIDs, pErr := s.rtc.GetParticipantUserIDs(scanCtx, roomName)
				if pErr != nil {
					if isNotFoundError(pErr) {
						return
					}
					mu.Lock()
					if foundUserID == "" && firstErr == nil {
						firstErr = errs.WrapMsg(pErr, "list room participants failed")
						cancel()
					}
					mu.Unlock()
					return
				}
				humans := filterNonAgentIdentities(pIDs)
				for _, target := range unknown {
					if slices.Contains(humans, target) {
						mu.Lock()
						if foundUserID == "" {
							foundUserID = target
							foundRoomID = roomName
							cancel()
						}
						mu.Unlock()
						return
					}
				}
			})
		}
	}
	wg.Wait()

	if foundUserID != "" {
		s.setUserInMeeting(ctx, foundUserID, foundRoomID)
		return errs.ErrMeetingUserLimit.WrapMsg("user is already active in another meeting")
	}
	if firstErr != nil {
		return firstErr
	}
	if excludeMeetingID == "" {
		for _, uid := range unknown {
			s.markUserMeetingIdle(ctx, uid)
		}
	}
	return nil
}

func participantSessionMemKey(meetingID, userID string) string {
	return meetingID + ":" + userID
}

func (s *Service) bindParticipantSessionRequired(ctx context.Context, meetingID, userID, sessionID string) error {
	if s == nil || meetingID == "" || userID == "" {
		return nil
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	if s.rdb != nil {
		if err := s.rdb.Set(ctx, rediskeys.MeetingParticipantSessionKey(meetingID, userID), sessionID, participantSessionTTL).Err(); err != nil {
			return errs.WrapMsg(err, "bind participant session failed")
		}
		return nil
	}
	s.memSessMu.Lock()
	if s.memSessions == nil {
		s.memSessions = make(map[string]string)
	}
	s.memSessions[participantSessionMemKey(meetingID, userID)] = sessionID
	s.memSessMu.Unlock()
	return nil
}

func (s *Service) bindParticipantSession(ctx context.Context, meetingID, userID, sessionID string) {
	if err := s.bindParticipantSessionRequired(ctx, meetingID, userID, sessionID); err != nil {
		logger.FromContext(ctx, s.log).Warn("bind participant session failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("userID", userID),
		)
	}
}

func (s *Service) getParticipantSession(ctx context.Context, meetingID, userID string) (string, error) {
	if s == nil || meetingID == "" || userID == "" {
		return "", nil
	}
	if s.rdb != nil {
		val, err := s.rdb.Get(ctx, rediskeys.MeetingParticipantSessionKey(meetingID, userID)).Result()
		if errors.Is(err, goredis.Nil) {
			return "", nil
		}
		return strings.TrimSpace(val), err
	}
	s.memSessMu.RLock()
	val := s.memSessions[participantSessionMemKey(meetingID, userID)]
	s.memSessMu.RUnlock()
	return strings.TrimSpace(val), nil
}

func (s *Service) clearParticipantSession(ctx context.Context, meetingID, userID string) {
	if s == nil || meetingID == "" || userID == "" {
		return
	}
	if s.rdb != nil {
		if err := s.rdb.Del(ctx, rediskeys.MeetingParticipantSessionKey(meetingID, userID)).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("clear participant session failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
				zap.String("userID", userID),
			)
		}
		return
	}
	s.memSessMu.Lock()
	delete(s.memSessions, participantSessionMemKey(meetingID, userID))
	s.memSessMu.Unlock()
}

func meetingKickedUsersSetKey(meetingID string) string {
	return "om:meeting:kicked_users:" + meetingID
}

const meetingKickedUsersSetTTL = 30 * 24 * time.Hour

func (s *Service) markParticipantKicked(ctx context.Context, meetingID, userID string) error {
	if s == nil || meetingID == "" || userID == "" {
		return nil
	}
	if s.rdb != nil {
		if err := s.rdb.Set(ctx, rediskeys.MeetingKickedParticipantKey(meetingID, userID), "1", participantSessionTTL).Err(); err != nil {
			return errs.WrapMsg(err, "mark participant kicked failed")
		}
		setKey := meetingKickedUsersSetKey(meetingID)
		_ = s.rdb.SAdd(ctx, setKey, userID).Err()
		_ = s.rdb.Expire(ctx, setKey, meetingKickedUsersSetTTL).Err()
		return nil
	}
	s.memSessMu.Lock()
	if s.memKicked == nil {
		s.memKicked = make(map[string]struct{})
	}
	s.memKicked[participantSessionMemKey(meetingID, userID)] = struct{}{}
	if s.memKickedByMeeting == nil {
		s.memKickedByMeeting = make(map[string]map[string]struct{})
	}
	if s.memKickedByMeeting[meetingID] == nil {
		s.memKickedByMeeting[meetingID] = make(map[string]struct{})
	}
	s.memKickedByMeeting[meetingID][userID] = struct{}{}
	s.memSessMu.Unlock()
	return nil
}

func (s *Service) isParticipantKicked(ctx context.Context, meetingID, userID string) (bool, error) {
	if s == nil || meetingID == "" || userID == "" {
		return false, nil
	}
	if s.rdb != nil {
		exists, err := s.rdb.Exists(ctx, rediskeys.MeetingKickedParticipantKey(meetingID, userID)).Result()
		if err != nil {
			return false, errs.WrapMsg(err, "check participant kicked state failed")
		}
		return exists > 0, nil
	}
	s.memSessMu.RLock()
	_, kicked := s.memKicked[participantSessionMemKey(meetingID, userID)]
	s.memSessMu.RUnlock()
	return kicked, nil
}

func (s *Service) clearParticipantKicked(ctx context.Context, meetingID, userID string) {
	if s == nil || meetingID == "" || userID == "" {
		return
	}
	if s.rdb != nil {
		if err := s.rdb.Del(ctx, rediskeys.MeetingKickedParticipantKey(meetingID, userID)).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("clear kicked participant marker failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
				zap.String("userID", userID),
			)
		}
		_ = s.rdb.SRem(ctx, meetingKickedUsersSetKey(meetingID), userID).Err()
	}
	s.memSessMu.Lock()
	delete(s.memKicked, participantSessionMemKey(meetingID, userID))
	if byMeeting := s.memKickedByMeeting[meetingID]; byMeeting != nil {
		delete(byMeeting, userID)
		if len(byMeeting) == 0 {
			delete(s.memKickedByMeeting, meetingID)
		}
	}
	s.memSessMu.Unlock()
}

func (s *Service) clearAllMeetingKickBlocks(ctx context.Context, meetingID string, seedUsers map[string]struct{}) {
	if s == nil || meetingID == "" {
		return
	}
	targets := make(map[string]struct{}, len(seedUsers))
	for uid := range seedUsers {
		if uid != "" {
			targets[uid] = struct{}{}
		}
	}
	if s.rdb != nil {
		if kickedMembers, err := s.rdb.SMembers(ctx, meetingKickedUsersSetKey(meetingID)).Result(); err == nil {
			for _, uid := range kickedMembers {
				if uid != "" {
					targets[uid] = struct{}{}
				}
			}
		}
	}
	s.memSessMu.RLock()
	for uid := range s.memKickedByMeeting[meetingID] {
		if uid != "" {
			targets[uid] = struct{}{}
		}
	}
	s.memSessMu.RUnlock()
	for uid := range targets {
		s.clearParticipantKickedAndAdmissionBlock(ctx, meetingID, uid)
	}
	if s.rdb != nil {
		_ = s.rdb.Del(ctx, meetingKickedUsersSetKey(meetingID)).Err()
	}
}

func (s *Service) clearParticipantKickedAndAdmissionBlock(ctx context.Context, meetingID, userID string) {
	if s == nil || meetingID == "" || userID == "" {
		return
	}
	s.clearParticipantKicked(ctx, meetingID, userID)
	if s.admission != nil {
		if err := s.admission.ClearParticipantBlock(ctx, meetingID, userID); err != nil {
			logger.FromContext(ctx, s.log).Warn("clear participant admission block failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
				zap.String("userID", userID),
			)
		}
	}
}

func (s *Service) requireMatchingDirectCallSession(ctx context.Context, meetingID, userID string) error {
	boundSID, sErr := s.getParticipantSession(ctx, meetingID, userID)
	if sErr != nil {
		return errs.WrapMsg(sErr, "verify direct call session binding failed")
	}
	if boundSID == "" {
		return nil
	}
	ctxSID := strings.TrimSpace(reqctx.FromContext(ctx).SessionID)
	if ctxSID == "" || ctxSID != boundSID {
		return errs.ErrMeetingAuthCheck.WrapMsg("direct call is bound to another session")
	}
	return nil
}

func (s *Service) authorizeDirectCallSession(ctx context.Context, meetingID, userID string, allowRebindWhenUnbound bool) error {
	boundSID, sErr := s.getParticipantSession(ctx, meetingID, userID)
	if sErr != nil {
		return errs.WrapMsg(sErr, "verify direct call session binding failed")
	}
	ctxSID := strings.TrimSpace(reqctx.FromContext(ctx).SessionID)
	if boundSID != "" {
		if ctxSID == "" || ctxSID != boundSID {
			return errs.ErrMeetingAuthCheck.WrapMsg("direct call is bound to another session")
		}
		return s.bindParticipantSessionRequired(ctx, meetingID, userID, ctxSID)
	}
	if !allowRebindWhenUnbound {
		return errs.ErrMeetingAuthCheck.WrapMsg("direct call session binding missing")
	}
	if ctxSID != "" {
		return s.bindParticipantSessionRequired(ctx, meetingID, userID, ctxSID)
	}
	return nil
}

func (s *Service) setUserInMeeting(ctx context.Context, userID, meetingID string) {
	if s == nil || userID == "" || meetingID == "" {
		return
	}
	if s.eventHub != nil {
		if err := s.eventHub.SetUserInMeeting(ctx, userID, meetingID); err != nil {
			logger.FromContext(ctx, s.log).Warn("set user in-meeting presence failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
				zap.String("userID", userID),
			)
		}
	}
	if s.onUserEnteredMeeting != nil {
		s.onUserEnteredMeeting(ctx, userID)
	}
}

func (s *Service) clearUserInMeeting(ctx context.Context, userID, meetingID string) {
	if s == nil || s.eventHub == nil || userID == "" {
		return
	}
	if err := s.eventHub.ClearUserInMeeting(ctx, userID, meetingID); err != nil {
		logger.FromContext(ctx, s.log).Warn("clear user in-meeting presence failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("userID", userID),
		)
	}
}

func (s *Service) clearUserInMeetingAndMarkIdle(ctx context.Context, userID, meetingID string) {
	if s == nil || s.eventHub == nil || userID == "" {
		return
	}
	if err := s.eventHub.ClearUserInMeetingAndMarkIdle(ctx, userID, meetingID); err != nil {
		logger.FromContext(ctx, s.log).Warn("clear user in-meeting presence and mark idle failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("userID", userID),
		)
	}
}

func (s *Service) clearUserInMeetingIdle(ctx context.Context, userID string) {
	if s == nil || s.eventHub == nil || userID == "" {
		return
	}
	if err := s.eventHub.ClearUserInMeetingIdle(ctx, userID); err != nil {
		logger.FromContext(ctx, s.log).Warn("clear user meeting idle marker failed",
			zap.Error(err),
			zap.String("userID", userID),
		)
	}
}

func (s *Service) markUserMeetingIdle(ctx context.Context, userID string) {
	if s == nil || s.eventHub == nil || userID == "" {
		return
	}
	if err := s.eventHub.MarkUserMeetingIdle(ctx, userID); err != nil {
		logger.FromContext(ctx, s.log).Warn("mark user meeting idle failed",
			zap.Error(err),
			zap.String("userID", userID),
		)
	}
}

func (s *Service) markMeetingMetaDirty(ctx context.Context, meetingID string) {
	if s == nil || meetingID == "" {
		return
	}
	s.dirtyMetaMu.Lock()
	if s.dirtyMeta == nil {
		s.dirtyMeta = make(map[string]struct{})
	}
	s.dirtyMeta[meetingID] = struct{}{}
	s.dirtyMetaMu.Unlock()

	if s.rdb != nil {
		if err := s.rdb.Set(ctx, rediskeys.MeetingMetaDirtyKey(meetingID), "1", meetingMetaDirtyTTL).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("mark meeting metadata dirty in redis failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
			)
		}
	}
}

func (s *Service) clearMeetingMetaDirty(ctx context.Context, meetingID string) {
	if s == nil || meetingID == "" {
		return
	}
	s.dirtyMetaMu.Lock()
	if s.dirtyMeta != nil {
		delete(s.dirtyMeta, meetingID)
	}
	s.dirtyMetaMu.Unlock()

	if s.rdb != nil {
		if err := s.rdb.Del(ctx, rediskeys.MeetingMetaDirtyKey(meetingID)).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("clear meeting metadata dirty key in redis failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
			)
		}
	}
}

func (s *Service) isMeetingMetaDirty(ctx context.Context, meetingID string) bool {
	if s == nil || meetingID == "" {
		return false
	}
	if s.rdb != nil {
		n, err := s.rdb.Exists(ctx, rediskeys.MeetingMetaDirtyKey(meetingID)).Result()
		if err == nil && n > 0 {
			return true
		}
	}
	s.dirtyMetaMu.Lock()
	_, ok := s.dirtyMeta[meetingID]
	s.dirtyMetaMu.Unlock()
	return ok
}

func (s *Service) markMeetingPermDirty(ctx context.Context, meetingID string) {
	if s == nil || meetingID == "" {
		return
	}
	s.dirtyPermMu.Lock()
	if s.dirtyPerm == nil {
		s.dirtyPerm = make(map[string]struct{})
	}
	s.dirtyPerm[meetingID] = struct{}{}
	s.dirtyPermMu.Unlock()

	if s.rdb != nil {
		if err := s.rdb.Set(ctx, rediskeys.MeetingPermDirtyKey(meetingID), "1", meetingMetaDirtyTTL).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("mark meeting permission dirty in redis failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
			)
		}
	}
}

func (s *Service) clearMeetingPermDirty(ctx context.Context, meetingID string) {
	if s == nil || meetingID == "" {
		return
	}
	s.dirtyPermMu.Lock()
	if s.dirtyPerm != nil {
		delete(s.dirtyPerm, meetingID)
	}
	s.dirtyPermMu.Unlock()

	if s.rdb != nil {
		if err := s.rdb.Del(ctx, rediskeys.MeetingPermDirtyKey(meetingID)).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("clear meeting permission dirty key in redis failed",
				zap.Error(err),
				zap.String("meetingID", meetingID),
			)
		}
	}
}

func (s *Service) isMeetingPermDirty(ctx context.Context, meetingID string) bool {
	if s == nil || meetingID == "" {
		return false
	}
	if s.rdb != nil {
		n, err := s.rdb.Exists(ctx, rediskeys.MeetingPermDirtyKey(meetingID)).Result()
		if err == nil && n > 0 {
			return true
		}
	}
	s.dirtyPermMu.Lock()
	_, ok := s.dirtyPerm[meetingID]
	s.dirtyPermMu.Unlock()
	return ok
}

func (s *Service) isActiveHumanParticipantInRoom(ctx context.Context, meetingID, userID string) (bool, error) {
	userID = strings.TrimSpace(userID)
	if s == nil || s.rtc == nil || meetingID == "" || userID == "" || strings.HasPrefix(userID, livekit.AgentIdentityPrefix) {
		return false, nil
	}
	participants, err := s.rtc.ListParticipants(ctx, meetingID)
	if err != nil {
		if isNotFoundError(err) {
			return false, nil
		}
		return false, err
	}
	for _, p := range participants {
		if p == nil {
			continue
		}
		if p.GetIdentity() == userID && p.GetState() != lklivekit.ParticipantInfo_DISCONNECTED {
			return true, nil
		}
	}
	return false, nil
}

// syncRoomParticipantsMediaPermissions synchronizes SFU publish permissions (and mutes newly disallowed tracks)
// for connected non-agent participants using bounded concurrency. Callers MUST invoke this OUTSIDE withRoomLock.
// Passing nil meta or info refreshes the latest authoritative DB setting and LiveKit role metadata.
// When targetUserIDs is empty, all connected non-agent participants are reconciled and permDirty is cleared on success.
func (s *Service) syncRoomParticipantsMediaPermissions(
	ctx context.Context,
	meetingID string,
	meta *dto.MeetingMetadata,
	info *model.MeetingInfo,
	targetUserIDs []string,
) bool {
	if s == nil || s.rtc == nil || meetingID == "" {
		return true
	}
	markDirty := func() {
		dirtyCtx, cancel := s.dirtyContext(ctx)
		s.markMeetingPermDirty(dirtyCtx, meetingID)
		cancel()
	}

	if info == nil && s.meetings != nil {
		cur, tErr := s.meetings.TakeWithError(ctx, meetingID)
		if tErr != nil {
			if isNotFoundError(tErr) {
				s.clearMeetingPermDirty(ctx, meetingID)
				return true
			}
			logger.FromContext(ctx, s.log).Warn("read meeting info for SFU permission sync failed; marking dirty",
				zap.Error(tErr),
				zap.String("meetingID", meetingID),
			)
			markDirty()
			return false
		}
		if cur == nil || cur.Status != model.MeetingStatusInProgress {
			s.clearMeetingPermDirty(ctx, meetingID)
			return true
		}
		info = cur
	}
	if meta == nil {
		remote, rErr := s.rtc.GetRoomData(ctx, meetingID)
		if rErr != nil {
			if isNotFoundError(rErr) {
				s.clearMeetingPermDirty(ctx, meetingID)
				return true
			}
			logger.FromContext(ctx, s.log).Warn("read room metadata for SFU permission sync failed; marking dirty",
				zap.Error(rErr),
				zap.String("meetingID", meetingID),
			)
			markDirty()
			return false
		}
		meta = remote
	}

	participants, err := s.rtc.ListParticipants(ctx, meetingID)
	if err != nil {
		if isNotFoundError(err) {
			s.clearMeetingPermDirty(ctx, meetingID)
			return true
		}
		logger.FromContext(ctx, s.log).Warn("list participants for SFU permission sync failed; marking dirty",
			zap.Error(err),
			zap.String("meetingID", meetingID),
		)
		markDirty()
		return false
	}

	var filterSet map[string]struct{}
	if len(targetUserIDs) > 0 {
		filterSet = make(map[string]struct{}, len(targetUserIDs))
		for _, id := range cleanNonEmpty(targetUserIDs) {
			filterSet[id] = struct{}{}
		}
	}

	muter, hasTrackListMuter := s.rtc.(trackListMuter)
	var (
		wg           sync.WaitGroup
		sem          = make(chan struct{}, maxPermSyncConcurrency)
		allConverged atomic.Bool
	)
	allConverged.Store(true)

	for _, p := range participants {
		if p == nil {
			continue
		}
		id := strings.TrimSpace(p.GetIdentity())
		if id == "" || strings.HasPrefix(id, livekit.AgentIdentityPrefix) || p.GetState() == lklivekit.ParticipantInfo_DISCONNECTED {
			continue
		}
		if filterSet != nil {
			if _, ok := filterSet[id]; !ok {
				continue
			}
		}

		grant := buildParticipantMediaGrant(meta, info, id)
		canPublish, _, allowedSources := livekit.EffectiveMediaGrant(grant)
		needPermUpdate := p.GetPermission() == nil || !livekit.MediaPublishGrantMatchesPermission(grant, p.GetPermission())
		needMuteCheck := !canPublish || len(allowedSources) < 4
		if !needPermUpdate && !needMuteCheck {
			continue
		}
		tracks := p.GetTracks()
		sem <- struct{}{}
		wg.Add(1)
		safe.Go(ctx, s.log, "meeting.sync_participant_permissions", nil, func(context.Context) {
			defer wg.Done()
			defer func() { <-sem }()
			if needPermUpdate {
				var lastErr error
				for attempt := 0; attempt < 2; attempt++ {
					lastErr = s.rtc.UpdateParticipantPermission(ctx, meetingID, id, grant)
					if lastErr == nil || isNotFoundError(lastErr) {
						lastErr = nil
						break
					}
				}
				if lastErr != nil {
					allConverged.Store(false)
					logger.FromContext(ctx, s.log).Warn("sync participant SFU permission failed; queuing patrol reconciliation",
						zap.Error(lastErr),
						zap.String("meetingID", meetingID),
						zap.String("userID", id),
					)
					return
				}
			}

			if needMuteCheck {
				var muteErr error
				for attempt := 0; attempt < 2; attempt++ {
					if hasTrackListMuter {
						muteErr = muter.MuteDisallowedTracks(ctx, meetingID, id, tracks, allowedSources)
					} else {
						muteErr = s.rtc.MuteDisallowedParticipantTracks(ctx, meetingID, id, allowedSources)
					}
					if muteErr == nil || isNotFoundError(muteErr) {
						muteErr = nil
						break
					}
				}
				if muteErr != nil {
					allConverged.Store(false)
					logger.FromContext(ctx, s.log).Warn("mute disallowed participant tracks failed; queuing patrol reconciliation",
						zap.Error(muteErr),
						zap.String("meetingID", meetingID),
						zap.String("userID", id),
					)
				}
			}
		})
	}
	wg.Wait()

	if !allConverged.Load() {
		markDirty()
		return false
	}
	if len(targetUserIDs) == 0 {
		s.clearMeetingPermDirty(ctx, meetingID)
	}
	return true
}

func (s *Service) lookupUsersMap(ctx context.Context, userIDs []string) (map[string]*model.User, error) {
	cleanIDs := cleanNonEmpty(userIDs)
	if s == nil || s.users == nil || len(cleanIDs) == 0 {
		return nil, nil
	}
	users, err := s.users.FindByUserIDs(ctx, cleanIDs)
	if err != nil {
		return nil, errs.WrapMsg(err, "lookup users failed")
	}
	out := make(map[string]*model.User, len(users))
	for _, u := range users {
		if u != nil && u.UserID != "" {
			out[u.UserID] = u
		}
	}
	return out, nil
}

func (s *Service) lookupSingleUser(ctx context.Context, userID string) (*model.User, error) {
	if model.IsGuestUserID(userID) {
		rc := reqctx.FromContext(ctx)
		if strings.TrimSpace(rc.UserID) == userID && strings.TrimSpace(rc.Nickname) != "" {
			return &model.User{UserID: userID, Nickname: strings.TrimSpace(rc.Nickname)}, nil
		}
		if s != nil && s.users != nil {
			if m, err := s.lookupUsersMap(ctx, []string{userID}); err == nil {
				if u := m[userID]; u != nil {
					return u, nil
				}
			}
		}
		return &model.User{UserID: userID, Nickname: "Guest"}, nil
	}
	if s == nil || s.users == nil {
		return &model.User{UserID: userID}, nil
	}
	m, err := s.lookupUsersMap(ctx, []string{userID})
	if err != nil {
		return nil, err
	}
	u := m[userID]
	if u == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found", "userID", userID)
	}
	return u, nil
}

func buildParticipantMetaData(u *model.User) *dto.ParticipantMetaData {
	if u == nil {
		return nil
	}
	return &dto.ParticipantMetaData{
		UserInfo: &dto.UserInfo{
			UserID:   u.UserID,
			Nickname: u.Nickname,
			Account:  u.Account,
			FaceURL:  urlguard.SanitizeAvatarURL(u.AvatarURL),
		},
	}
}

func sanitizeDetailForRoomMetadata(detail *dto.MeetingInfoSetting) *dto.MeetingInfoSetting {
	if detail == nil {
		return nil
	}
	cp := *detail
	cp.E2EERequired = cloneBoolPtr(detail.E2EERequired)
	if detail.InviteeUserIDs != nil {
		cp.InviteeUserIDs = append([]string(nil), detail.InviteeUserIDs...)
	}
	if detail.Setting != nil {
		s := *detail.Setting
		cp.Setting = &s
	}
	if detail.RepeatInfo != nil {
		r := *detail.RepeatInfo
		if detail.RepeatInfo.RepeatDaysOfWeek != nil {
			r.RepeatDaysOfWeek = append([]int32(nil), detail.RepeatInfo.RepeatDaysOfWeek...)
		}
		cp.RepeatInfo = &r
	}
	if detail.Info != nil {
		infoCopy := *detail.Info
		if detail.Info.SystemGenerated != nil {
			sys := *detail.Info.SystemGenerated
			infoCopy.SystemGenerated = &sys
		}
		if detail.Info.CreatorDefinedMeeting != nil {
			cd := *detail.Info.CreatorDefinedMeeting
			// Room metadata must never expose the meeting join password.
			cd.Password = ""
			cd.HasPassword = false
			if detail.Info.CreatorDefinedMeeting.CoHostUserID != nil {
				cd.CoHostUserID = append([]string(nil), detail.Info.CreatorDefinedMeeting.CoHostUserID...)
			}
			infoCopy.CreatorDefinedMeeting = &cd
		}
		cp.Info = &infoCopy
	}
	return &cp
}

func parseStoredSetting(raw string) (*dto.MeetingSetting, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if !strings.HasPrefix(trimmed, "{") {
		return nil, errs.WrapMsg(errs.ErrArgs, "invalid stored meeting settings JSON")
	}
	setting := &dto.MeetingSetting{}
	if err := json.Unmarshal([]byte(trimmed), setting); err != nil {
		return nil, errs.WrapMsg(err, "unmarshal stored meeting settings")
	}
	return setting, nil
}

func marshalSettingOrDefault(setting *dto.MeetingSetting) (string, error) {
	if setting == nil {
		setting = &dto.MeetingSetting{}
	}
	raw, err := json.Marshal(setting)
	if err != nil {
		return "", errs.WrapMsg(err, "marshal meeting settings")
	}
	return string(raw), nil
}

func resolveMeetingSetting(meta *dto.MeetingMetadata, dbInfo *model.MeetingInfo) *dto.MeetingSetting {
	if dbInfo != nil {
		if parsed, err := parseStoredSetting(dbInfo.Setting); err == nil && parsed != nil {
			return parsed
		}
	}
	if meta != nil && meta.Detail != nil && meta.Detail.Setting != nil {
		return meta.Detail.Setting
	}
	return nil
}

func roomEntryDefaults(meta *dto.MeetingMetadata, dbInfo *model.MeetingInfo) (camEntry, micEntry bool) {
	setting := resolveMeetingSetting(meta, dbInfo)
	if setting == nil {
		return true, true
	}
	return !setting.DisableCameraOnJoin, !setting.DisableMicrophoneOnJoin
}

func roomParticipantMediaPermissions(meta *dto.MeetingMetadata, dbInfo *model.MeetingInfo) (canEnableCam, canUnmuteMic bool) {
	setting := resolveMeetingSetting(meta, dbInfo)
	if setting == nil {
		return true, true
	}
	return setting.CanParticipantsEnableCamera, setting.CanParticipantsUnmuteMicrophone
}

func findPersonalData(meta *dto.MeetingMetadata, userID string) *dto.PersonalData {
	if meta == nil || userID == "" {
		return nil
	}
	for _, pd := range meta.PersonalData {
		if pd != nil && pd.UserID == userID {
			return pd
		}
	}
	return nil
}

// upsertPersonalSetting updates only non-nil cam/mic tracks on userID's PersonalData entry.
func upsertPersonalSetting(meta *dto.MeetingMetadata, userID string, cam, mic *dto.FlexBool, defaultCam, defaultMic bool) bool {
	if meta == nil || userID == "" {
		return false
	}
	pd := findPersonalData(meta, userID)
	created := false
	if pd == nil {
		pd = &dto.PersonalData{
			UserID: userID,
			PersonalSetting: &dto.PersonalMeetingSetting{
				CameraOnEntry:     defaultCam,
				MicrophoneOnEntry: defaultMic,
			},
		}
		meta.PersonalData = append(meta.PersonalData, pd)
		created = true
	} else if pd.PersonalSetting == nil {
		pd.PersonalSetting = &dto.PersonalMeetingSetting{
			CameraOnEntry:     defaultCam,
			MicrophoneOnEntry: defaultMic,
		}
		created = true
	}

	changed := created
	if cam != nil && pd.PersonalSetting.CameraOnEntry != cam.Value {
		pd.PersonalSetting.CameraOnEntry = cam.Value
		changed = true
	}
	if mic != nil && pd.PersonalSetting.MicrophoneOnEntry != mic.Value {
		pd.PersonalSetting.MicrophoneOnEntry = mic.Value
		changed = true
	}
	return changed
}
