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
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
)

const (
	participantSessionTTL   = 24 * time.Hour
	defaultPatrolInterval   = 60 * time.Second
	patrolLockTTL           = 50 * time.Second
	patrolListRoomsTimeout  = 10 * time.Second
	patrolRoomRPCTimeout    = 5 * time.Second
	roomMetaLockTTL         = 15 * time.Second
	roomMetaLockWaitTimeout = 8 * time.Second
	roomLockShardCount      = 64
	directCallSoloGrace     = 120 * time.Second
	directCallSoloKeyTTL    = 10 * time.Minute
	meetingMetaDirtyTTL     = 24 * time.Hour
)

// InviteCoordinator manages meeting invitations, booked invitees, and push token cleanup.
type InviteCoordinator interface {
	CancelPendingMeetingInvite(ctx context.Context, meetingID, userID string) error
	SetMeetingInvitees(ctx context.Context, req *dto.SetMeetingInviteesReq) (*dto.SetMeetingInviteesResp, error)
	GetMeetingInviteesBatch(ctx context.Context, req *dto.GetMeetingInviteesBatchReq) (*dto.GetMeetingInviteesBatchResp, error)
	ClearUserPushTokens(ctx context.Context, userID string)
	ClearUserDevicePushTokens(ctx context.Context, userID string, deviceIDs []string)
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
	TargetSessionIDsFn func(context.Context) []string
	TargetDeviceIDsFn  func(context.Context) []string
	Metrics            *metrics.Registry
	Logger             *zap.Logger
	PatrolInterval     time.Duration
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
	targetSessionIDsFn func(context.Context) []string
	targetDeviceIDsFn  func(context.Context) []string
	metrics            *metrics.Registry
	log                *zap.Logger
	catalog            *CatalogService
	patrolInterval     time.Duration

	soloMu      sync.Mutex
	soloSince   map[string]int64
	dirtyMetaMu sync.Mutex
	dirtyMeta   map[string]struct{}
	dirtyPermMu sync.Mutex
	dirtyPerm   map[string]struct{}
	memSessMu   sync.RWMutex
	memSessions map[string]string
	memKicked   map[string]struct{}
	patrolMu    sync.Mutex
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
	return &Service{
		meetings:           opts.Meetings,
		users:              opts.Users,
		rtc:                opts.RTC,
		admission:          admission,
		rdb:                opts.Redis,
		eventHub:           eventHub,
		invites:            opts.Invites,
		targetSessionIDsFn: opts.TargetSessionIDsFn,
		targetDeviceIDsFn:  opts.TargetDeviceIDsFn,
		metrics:            opts.Metrics,
		log:                log,
		catalog:            NewCatalogService(opts.Meetings, opts.Users, opts.RTC, log),
		patrolInterval:     patrolInterval,
		soloSince:          make(map[string]int64),
		dirtyMeta:          make(map[string]struct{}),
		memSessions:        make(map[string]string),
		memKicked:          make(map[string]struct{}),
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
		if v == "" || v == creatorUserID {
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

func (s *Service) checkUserNotInOtherRoom(ctx context.Context, userID, excludeMeetingID string) error {
	if isAgentIdentity(userID) {
		return nil
	}
	if s.rtc == nil {
		if s.eventHub != nil {
			cachedRoomID, err := s.eventHub.GetUserInMeeting(ctx, userID)
			if err == nil && cachedRoomID != "" && cachedRoomID != excludeMeetingID {
				return errs.ErrMeetingUserLimit.WrapMsg("user is already active in another meeting")
			}
		}
		return nil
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
				return nil
			case events.MeetingPresenceInMeeting:
				if cachedRoomID == excludeMeetingID {
					return nil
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
				// Proceed to authoritative room scan below.
			}
		}
	}

	rooms, err := s.rtc.GetAllRooms(ctx)
	if err != nil {
		return errs.WrapMsg(err, "list active livekit rooms failed")
	}
	for _, room := range rooms {
		if room == nil || room.GetName() == "" || room.GetName() == excludeMeetingID {
			continue
		}
		// LiveKit ListRooms can report NumParticipants == 0 while a newly joined
		// participant is already visible via ListParticipants, so recovery scans
		// verify every returned room authoritatively.
		pIDs, pErr := s.rtc.GetParticipantUserIDs(ctx, room.GetName())
		if pErr != nil {
			if isNotFoundError(pErr) {
				continue
			}
			return errs.WrapMsg(pErr, "list room participants failed")
		}
		if slices.Contains(filterNonAgentIdentities(pIDs), userID) {
			s.setUserInMeeting(ctx, userID, room.GetName())
			return errs.ErrMeetingUserLimit.WrapMsg("user is already active in another meeting")
		}
	}
	if excludeMeetingID == "" {
		s.markUserMeetingIdle(ctx, userID)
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

func (s *Service) markParticipantKicked(ctx context.Context, meetingID, userID string) error {
	if s == nil || meetingID == "" || userID == "" {
		return nil
	}
	if s.rdb != nil {
		if err := s.rdb.Set(ctx, rediskeys.MeetingKickedParticipantKey(meetingID, userID), "1", participantSessionTTL).Err(); err != nil {
			return errs.WrapMsg(err, "mark participant kicked failed")
		}
		return nil
	}
	s.memSessMu.Lock()
	if s.memKicked == nil {
		s.memKicked = make(map[string]struct{})
	}
	s.memKicked[participantSessionMemKey(meetingID, userID)] = struct{}{}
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
		return
	}
	s.memSessMu.Lock()
	delete(s.memKicked, participantSessionMemKey(meetingID, userID))
	s.memSessMu.Unlock()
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
	if s == nil || s.eventHub == nil || userID == "" || meetingID == "" {
		return
	}
	if err := s.eventHub.SetUserInMeeting(ctx, userID, meetingID); err != nil {
		logger.FromContext(ctx, s.log).Warn("set user in-meeting presence failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("userID", userID),
		)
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
// for connected non-agent participants. When targetUserIDs is empty, all connected non-agent participants are reconciled.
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
		s.markMeetingPermDirty(ctx, meetingID)
		return false
	}

	var filterSet map[string]struct{}
	if len(targetUserIDs) > 0 {
		filterSet = make(map[string]struct{}, len(targetUserIDs))
		for _, id := range cleanNonEmpty(targetUserIDs) {
			filterSet[id] = struct{}{}
		}
	}

	allConverged := true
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
				allConverged = false
				logger.FromContext(ctx, s.log).Warn("sync participant SFU permission failed; queuing patrol reconciliation",
					zap.Error(lastErr),
					zap.String("meetingID", meetingID),
					zap.String("userID", id),
				)
				continue
			}
		}

		if !canPublish || len(allowedSources) < 4 {
			var muteErr error
			for attempt := 0; attempt < 2; attempt++ {
				muteErr = s.rtc.MuteDisallowedParticipantTracks(ctx, meetingID, id, allowedSources)
				if muteErr == nil || isNotFoundError(muteErr) {
					muteErr = nil
					break
				}
			}
			if muteErr != nil {
				allConverged = false
				logger.FromContext(ctx, s.log).Warn("mute disallowed participant tracks failed; queuing patrol reconciliation",
					zap.Error(muteErr),
					zap.String("meetingID", meetingID),
					zap.String("userID", id),
				)
			}
		}
	}

	if !allConverged {
		s.markMeetingPermDirty(ctx, meetingID)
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
			FaceURL:  u.AvatarURL,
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
	if meta != nil && meta.Detail != nil && meta.Detail.Setting != nil {
		return meta.Detail.Setting
	}
	if dbInfo != nil {
		if parsed, err := parseStoredSetting(dbInfo.Setting); err == nil {
			return parsed
		}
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
