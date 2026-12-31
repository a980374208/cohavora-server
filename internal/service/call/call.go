// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package call implements 1v1 call signaling, meeting invitations, E2EE key confirmation,
// LiveKit webhook presence projection, and mobile push wake registration.
package call

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/infra/push"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
)

const (
	callRingingDuration    = 45 * time.Second
	callSessionHardTTL     = 60 * time.Second
	acceptedPendingCallTTL = 30 * time.Second
)

// MeetingStore provides persistent meeting reads and updates for calls and invitees.
type MeetingStore interface {
	TakeWithError(ctx context.Context, meetingID string) (*model.MeetingInfo, error)
	TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error)
	FindByMeetingIDs(ctx context.Context, meetingIDs []string) ([]*model.MeetingInfo, error)
	Update(ctx context.Context, meetingID string, fields map[string]any) error
}

// UserLookup resolves user profile details for caller/callee metadata and LiveKit participant metadata.
type UserLookup interface {
	FindByUserIDs(ctx context.Context, userIDs []string) ([]*model.User, error)
}

// ContactBlockedChecker checks whether a target user has blocked the caller.
type ContactBlockedChecker interface {
	CheckBlocked(ctx context.Context, req *dto.CheckBlockedReq) (*dto.CheckBlockedResp, error)
}

// CallMeetingCreator lazily materializes a meeting room when a direct call is accepted.
type CallMeetingCreator interface {
	CreateImmediateMeeting(ctx context.Context, req *dto.CreateImmediateMeetingReq) (*dto.CreateImmediateMeetingResp, error)
	CreateDirectCallMeeting(ctx context.Context, req *dto.CreateDirectCallMeetingReq) (*dto.CreateDirectCallMeetingResp, error)
}

// RoomOps defines the narrow LiveKit room operations required by call signaling.
type RoomOps interface {
	GetAllRooms(ctx context.Context) ([]*lklivekit.Room, error)
	GetRoom(ctx context.Context, roomID string) (*lklivekit.Room, error)
	ListParticipants(ctx context.Context, roomID string) ([]*lklivekit.ParticipantInfo, error)
	GetParticipantUserIDs(ctx context.Context, roomID string) ([]string, error)
	GetJoinToken(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, isListener bool) (string, string, error)
	GetJoinTokenWithGrant(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, grant livekit.MediaPublishGrant) (string, string, error)
	CloseRoom(ctx context.Context, roomID string) error
}

// CallAdmission issues revocable invitation admission versions and join tokens.
type CallAdmission interface {
	InvitationAdmissionVersion(ctx context.Context, roomID, userID string) (string, error)
	GetInvitedJoinToken(ctx context.Context, roomID, userID string, metadata *dto.ParticipantMetaData, admissionVersion string) (string, string, error)
	GetInvitedJoinTokenWithGrant(ctx context.Context, roomID, userID string, metadata *dto.ParticipantMetaData, admissionVersion string, grant livekit.MediaPublishGrant) (string, string, error)
}

type roleScopedCallAdmission interface {
	InvitationAdmissionVersionForRole(ctx context.Context, roomID, userID string, allowUnblock bool) (string, error)
}

func parseRoomMetadata(room *lklivekit.Room) *dto.MeetingMetadata {
	if room == nil {
		return nil
	}
	raw := strings.TrimSpace(room.GetMetadata())
	if raw == "" {
		return nil
	}
	var meta dto.MeetingMetadata
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		return nil
	}
	return &meta
}

func resolveCallMeetingSetting(meta *dto.MeetingMetadata, info *model.MeetingInfo) *dto.MeetingSetting {
	if meta != nil && meta.Detail != nil && meta.Detail.Setting != nil {
		return meta.Detail.Setting
	}
	if info != nil {
		if rawSetting := strings.TrimSpace(info.Setting); rawSetting != "" && strings.HasPrefix(rawSetting, "{") {
			var parsed dto.MeetingSetting
			if err := json.Unmarshal([]byte(rawSetting), &parsed); err == nil {
				return &parsed
			}
		}
	}
	return nil
}

func isMeetingRoomLocked(meta *dto.MeetingMetadata, info *model.MeetingInfo) bool {
	setting := resolveCallMeetingSetting(meta, info)
	return setting != nil && setting.LockMeeting
}

func computeInvitedMeetingMediaGrant(room *lklivekit.Room, info *model.MeetingInfo, userID string) livekit.MediaPublishGrant {
	userID = strings.TrimSpace(userID)
	meta := parseRoomMetadata(room)
	if isMeetingHostOrCoHost(meta, info, userID) {
		return livekit.FullMediaPublishGrant()
	}

	var setting *dto.MeetingSetting
	if info != nil {
		if rawSetting := strings.TrimSpace(info.Setting); rawSetting != "" && strings.HasPrefix(rawSetting, "{") {
			var parsed dto.MeetingSetting
			if err := json.Unmarshal([]byte(rawSetting), &parsed); err == nil {
				setting = &parsed
			}
		}
	}
	if setting == nil && meta != nil && meta.Detail != nil && meta.Detail.Setting != nil {
		setting = meta.Detail.Setting
	}
	if setting == nil {
		return livekit.FullMediaPublishGrant()
	}
	return livekit.ComputeAttendeeMediaPublishGrant(
		setting.CanParticipantsEnableCamera,
		setting.CanParticipantsUnmuteMicrophone,
		setting.CanParticipantsShareScreen,
	)
}

// Options configures the call Service.
type Options struct {
	Meetings        MeetingStore
	Users           UserLookup
	Contacts        ContactBlockedChecker
	MeetingCreator  CallMeetingCreator
	RTC             RoomOps
	Admission       CallAdmission
	Redis           goredis.UniversalClient
	EventHub        *events.Hub
	PushTokens      repo.PushTokenDB
	PushDispatcher       *push.Dispatcher
	OnUserEnteredMeeting func(ctx context.Context, userID string)
	Logger               *zap.Logger
	RingingDuration time.Duration
}

type webhookSeqMarker struct {
	ts    int64
	event string
}

type pendingAcceptedEntry struct {
	payload     json.RawMessage
	expiresAtMs int64
}

type memCallStore struct {
	mu              sync.Mutex
	sessions        map[string]dto.CallSessionDTO
	active          map[string]string
	pendingAccepted map[string]pendingAcceptedEntry
}

// Service implements 1v1 call signaling, meeting invitations, webhook deduplication, and push registration.
type Service struct {
	meetings       MeetingStore
	users          UserLookup
	contacts       ContactBlockedChecker
	meetingCreator CallMeetingCreator
	rtc            RoomOps
	admission      CallAdmission
	rdb            goredis.UniversalClient
	eventHub       *events.Hub
	pushTokens     repo.PushTokenDB
	pushDispatcher       *push.Dispatcher
	onUserEnteredMeeting func(ctx context.Context, userID string)
	log                  *zap.Logger

	ringingDuration time.Duration
	ctx             context.Context
	cancel          context.CancelFunc

	memCalls   *memCallStore
	memPush    *memPushTokenStore
	webhookMu  sync.Mutex
	seenEvents map[string]int64
	lastTS     map[string]webhookSeqMarker
}

// NewService constructs a call Service from opts.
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
		if a, ok := opts.RTC.(CallAdmission); ok {
			admission = a
		}
	}
	ringing := opts.RingingDuration
	if ringing <= 0 {
		ringing = callRingingDuration
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		meetings:        opts.Meetings,
		users:           opts.Users,
		contacts:        opts.Contacts,
		meetingCreator:  opts.MeetingCreator,
		rtc:             opts.RTC,
		admission:       admission,
		rdb:             opts.Redis,
		eventHub:        eventHub,
		pushTokens:      opts.PushTokens,
		pushDispatcher:       opts.PushDispatcher,
		onUserEnteredMeeting: opts.OnUserEnteredMeeting,
		log:                  log,
		ringingDuration: ringing,
		ctx:             ctx,
		cancel:          cancel,
		memCalls: &memCallStore{
			sessions:        make(map[string]dto.CallSessionDTO),
			active:          make(map[string]string),
			pendingAccepted: make(map[string]pendingAcceptedEntry),
		},
		memPush:    newMemPushTokenStore(),
		seenEvents: make(map[string]int64),
		lastTS:     make(map[string]webhookSeqMarker),
	}
}

// Close cancels background call timeout watchers cleanly.
func (s *Service) Close() {
	if s != nil && s.cancel != nil {
		s.cancel()
	}
}

// SetGuildVoiceEvictor attaches or replaces the callback invoked when a user enters a call.
func (s *Service) SetGuildVoiceEvictor(fn func(context.Context, string)) {
	if s != nil {
		s.onUserEnteredMeeting = fn
	}
}

func (s *Service) baseCtx() context.Context {
	if s != nil && s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

func (s *Service) effectiveRingingDuration() time.Duration {
	if s != nil && s.ringingDuration > 0 {
		return s.ringingDuration
	}
	return callRingingDuration
}

func (s *Service) callRedisKey(kind, id string) string {
	if s != nil && s.rdb != nil {
		if _, clustered := s.rdb.(*goredis.ClusterClient); clustered {
			// A user's busy lock can participate in a call with any other user.
			return "om:{call}:" + kind + ":" + id
		}
	}
	return "om:call:" + kind + ":" + id
}

// Atomic Lua script to start a direct call locking BOTH caller and callee (sorted keys)
// to prevent concurrent glare deadlocks.
var luaStartDirectCall = goredis.NewScript(`
local lock1 = KEYS[1]
local lock2 = KEYS[2]
local sessKey = KEYS[3]
if redis.call("EXISTS", lock1) == 1 or redis.call("EXISTS", lock2) == 1 then
    return 0
end
redis.call("SET", lock1, ARGV[1], "EX", tonumber(ARGV[3]))
redis.call("SET", lock2, ARGV[1], "EX", tonumber(ARGV[3]))
redis.call("SET", sessKey, ARGV[2], "EX", tonumber(ARGV[3]))
return 1
`)

// Atomic Lua script to start a meeting_invite call locking only the callee so a host
// can invite multiple contacts sequentially.
var luaStartInviteCall = goredis.NewScript(`
local calleeLock = KEYS[1]
local sessKey = KEYS[2]
if redis.call("EXISTS", calleeLock) == 1 then
    return 0
end
redis.call("SET", calleeLock, ARGV[1], "EX", tonumber(ARGV[3]))
redis.call("SET", sessKey, ARGV[2], "EX", tonumber(ARGV[3]))
return 1
`)

// Atomic Lua CAS to transition a ringing call to a terminal state and release locks.
var luaTransitionCall = goredis.NewScript(`
local sessKey = KEYS[1]
local raw = redis.call("GET", sessKey)
if not raw then
    return {0, "not_found"}
end
local sess = cjson.decode(raw)
if sess.state ~= ARGV[4] then
    return {0, sess.state}
end
local nowMs = tonumber(ARGV[1])
if sess.mode == "meeting_invite" and sess.e2eeRequired then
    local confirmation = redis.call("GET", KEYS[4])
    local key = confirmation and cjson.decode(confirmation)
    if ARGV[2] == "accepted" then
        if not key or key.step ~= "confirmed" or key.calleeSession ~= ARGV[3] or ARGV[3] == "" then
            return {0, "key_confirmation_required"}
        end
    elseif ARGV[5] == "1" and key and key.calleeSession ~= ARGV[3] then
        return {0, "claimed_by_other_session"}
    end
    redis.call("DEL", KEYS[4])
end
if ARGV[2] == "accepted" and nowMs > tonumber(sess.expiresAtMs) then
    sess.state = "timeout"
    redis.call("SET", sessKey, cjson.encode(sess), "EX", 30)
    if KEYS[2] ~= sessKey and redis.call("GET", KEYS[2]) == sess.callID then redis.call("DEL", KEYS[2]) end
    if redis.call("GET", KEYS[3]) == sess.callID then redis.call("DEL", KEYS[3]) end
    return {0, "timeout"}
end
sess.state = ARGV[2]
if ARGV[2] == "accepted" and ARGV[3] ~= "" then
    sess.acceptedSessionID = ARGV[3]
end
redis.call("SET", sessKey, cjson.encode(sess), "EX", 30)
if KEYS[2] ~= sessKey and redis.call("GET", KEYS[2]) == sess.callID then redis.call("DEL", KEYS[2]) end
if redis.call("GET", KEYS[3]) == sess.callID then redis.call("DEL", KEYS[3]) end
return {1, cjson.encode(sess)}
`)

var luaWebhookCheckTS = goredis.NewScript(`
local key = KEYS[1]
local ts = tonumber(ARGV[1])
local ev = ARGV[2]
local ttl = tonumber(ARGV[3])
local cur = redis.call("GET", key)
if cur then
    local sep = string.find(cur, ":", 1, true)
    local lastTS = tonumber(sep and string.sub(cur, 1, sep - 1) or cur) or 0
    local lastEv = sep and string.sub(cur, sep + 1) or ""
    if ts < lastTS then
        return 0
    end
    if ts == lastTS and lastEv == "participant_left" and ev == "participant_joined" then
        return 0
    end
end
redis.call("SET", key, tostring(ts) .. ":" .. ev, "EX", ttl)
return 1
`)

func getAuthenticatedOpUserID(ctx context.Context) (string, bool) {
	opUserID := strings.TrimSpace(reqctx.FromContext(ctx).UserID)
	if opUserID == "" {
		return "", false
	}
	return opUserID, true
}

func resolveAuthenticatedUserID(ctx context.Context, requested string) (string, error) {
	reqID := strings.TrimSpace(requested)
	if opUserID, ok := getAuthenticatedOpUserID(ctx); ok {
		if reqID != "" && reqID != opUserID {
			return "", errs.ErrMeetingAuthCheck.WrapMsg("userID does not match authenticated token user")
		}
		return opUserID, nil
	}
	return reqID, nil
}

func sessionIDFromContext(ctx context.Context) string {
	return strings.TrimSpace(reqctx.FromContext(ctx).SessionID)
}

func meetingParticipantSessionKey(meetingID, userID string) string {
	return rediskeys.MeetingParticipantSessionKey(meetingID, userID)
}

func (s *Service) recordParticipantSessionRequired(ctx context.Context, meetingID, userID, sessionID string) error {
	if s.rdb == nil || meetingID == "" || userID == "" || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	if err := s.rdb.Set(ctx, meetingParticipantSessionKey(meetingID, userID), strings.TrimSpace(sessionID), 24*time.Hour).Err(); err != nil {
		return errs.WrapMsg(err, "bind invited participant session failed")
	}
	return nil
}

func (s *Service) isKickedParticipant(ctx context.Context, meetingID, userID string) (bool, error) {
	if s.rdb == nil || meetingID == "" || userID == "" {
		return false, nil
	}
	val, err := s.rdb.Get(ctx, rediskeys.MeetingKickedParticipantKey(meetingID, userID)).Result()
	if errors.Is(err, goredis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, errs.WrapMsg(err, "check kicked participant marker failed")
	}
	return strings.TrimSpace(val) != "", nil
}

func (s *Service) clearKickedParticipant(ctx context.Context, meetingID, userID string) {
	if s.rdb == nil || meetingID == "" || userID == "" {
		return
	}
	if err := s.rdb.Del(ctx, rediskeys.MeetingKickedParticipantKey(meetingID, userID)).Err(); err != nil {
		logger.FromContext(ctx, s.log).Warn("clear kicked participant marker on invite accept failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("userID", userID),
		)
	}
}

func (s *Service) clearParticipantSession(ctx context.Context, meetingID, userID string) error {
	if s.rdb == nil || meetingID == "" || userID == "" {
		return nil
	}
	return s.rdb.Del(ctx, meetingParticipantSessionKey(meetingID, userID)).Err()
}

func (s *Service) lookupUsersMap(ctx context.Context, userIDs []string) (map[string]*model.User, error) {
	if s.users == nil || len(userIDs) == 0 {
		return nil, nil
	}
	users, err := s.users.FindByUserIDs(ctx, userIDs)
	if err != nil {
		return nil, err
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
	m, err := s.lookupUsersMap(ctx, []string{userID})
	if err != nil {
		return nil, err
	}
	u := m[userID]
	if u == nil {
		return nil, errs.ErrUserIDNotFound.WrapMsg("user not found")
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

func (s *Service) loadRoomMetadata(ctx context.Context, meetingID string) *dto.MeetingMetadata {
	if s.rtc == nil || meetingID == "" {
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

func isMeetingHostOrCoHost(meta *dto.MeetingMetadata, info *model.MeetingInfo, userID string) bool {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return false
	}
	effectiveHost := ""
	if info != nil {
		effectiveHost = strings.TrimSpace(info.CreatorUserID)
	}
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

var luaAckPendingAcceptedCall = goredis.NewScript(`
local raw = redis.call("GET", KEYS[1])
if not raw then
    return 0
end
local ok, data = pcall(cjson.decode, raw)
if not ok or type(data) ~= "table" then
    return 0
end
local got = ""
if type(data.session) == "table" and type(data.session.callID) == "string" then
    got = data.session.callID
elseif type(data.callID) == "string" then
    got = data.callID
end
if got ~= "" and got == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

var luaClearPendingAcceptedCallForMeeting = goredis.NewScript(`
local raw = redis.call("GET", KEYS[1])
if not raw then
    return 0
end
if ARGV[1] == "" then
    return redis.call("DEL", KEYS[1])
end
local ok, data = pcall(cjson.decode, raw)
if not ok or type(data) ~= "table" then
    return 0
end
local got = ""
if type(data.session) == "table" and type(data.session.meetingID) == "string" then
    got = data.session.meetingID
elseif type(data.liveKit) == "table" and type(data.liveKit.meetingID) == "string" then
    got = data.liveKit.meetingID
end
if got == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

const maxRoomScanConcurrency = 8

func (s *Service) checkUserInMeeting(ctx context.Context, userID string) (bool, error) {
	_, busy, err := s.checkUsersInMeeting(ctx, []string{userID}, "")
	return busy, err
}

func (s *Service) checkUsersInMeeting(ctx context.Context, userIDs []string, excludeMeetingID string) (string, bool, error) {
	seen := make(map[string]struct{}, len(userIDs))
	unknown := make([]string, 0, len(userIDs))
	for _, raw := range userIDs {
		userID := strings.TrimSpace(raw)
		if userID == "" {
			continue
		}
		if _, dup := seen[userID]; dup {
			continue
		}
		seen[userID] = struct{}{}

		if s.eventHub != nil {
			state, cachedRoomID, err := s.eventHub.GetUserMeetingState(ctx, userID)
			if err == nil {
				switch state {
				case events.MeetingPresenceConfirmedIdle:
					continue
				case events.MeetingPresenceInMeeting:
					if excludeMeetingID != "" && cachedRoomID == excludeMeetingID {
						continue
					}
					if model.IsGuildVoiceRoomName(cachedRoomID) {
						_ = s.eventHub.ClearUserInMeeting(ctx, userID, cachedRoomID)
						break
					}
					if s.rtc == nil {
						return userID, true, nil
					}
					pIDs, lErr := s.rtc.GetParticipantUserIDs(ctx, cachedRoomID)
					if lErr != nil {
						if !isNotFoundError(lErr) {
							return userID, true, errs.WrapMsg(lErr, "verify user meeting presence failed")
						}
						_ = s.eventHub.ClearUserInMeeting(ctx, userID, cachedRoomID)
					} else if slices.Contains(pIDs, userID) {
						return userID, true, nil
					} else {
						_ = s.eventHub.ClearUserInMeeting(ctx, userID, cachedRoomID)
					}
				case events.MeetingPresenceUnknown:
					// Proceed to merged room scan below.
				}
			}
		}
		unknown = append(unknown, userID)
	}

	if len(unknown) == 0 || s.rtc == nil {
		return "", false, nil
	}
	rooms, err := s.rtc.GetAllRooms(ctx)
	if err != nil {
		return "", true, err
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
		if room == nil || room.Name == "" || (excludeMeetingID != "" && room.Name == excludeMeetingID) || model.IsGuildVoiceRoomName(room.Name) {
			continue
		}
		roomName := room.Name
		select {
		case <-scanCtx.Done():
		case sem <- struct{}{}:
			wg.Add(1)
			safe.Go(scanCtx, s.log, "call.scan_room_participants", nil, func(context.Context) {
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
						firstErr = errs.WrapMsg(pErr, "get participants failed")
						cancel()
					}
					mu.Unlock()
					return
				}
				for _, target := range unknown {
					if slices.Contains(pIDs, target) {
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
		mu.Lock()
		stop := foundUserID != "" || firstErr != nil
		mu.Unlock()
		if stop {
			break
		}
	}
	wg.Wait()

	if foundUserID != "" {
		if s.eventHub != nil {
			_ = s.eventHub.SetUserInMeeting(ctx, foundUserID, foundRoomID)
		}
		return foundUserID, true, nil
	}
	if firstErr != nil {
		return "", true, firstErr
	}
	if excludeMeetingID == "" && s.eventHub != nil {
		for _, uid := range unknown {
			_ = s.eventHub.MarkUserMeetingIdle(ctx, uid)
		}
	}
	return "", false, nil
}

// StartCall initiates a 1v1 direct call or an in-meeting invitation signaling session.
func (s *Service) StartCall(ctx context.Context, req *dto.StartCallReq) (*dto.StartCallResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	callerID, err := resolveAuthenticatedUserID(ctx, req.CallerUserID)
	if err != nil {
		return nil, err
	}
	calleeID := strings.TrimSpace(req.CalleeUserID)
	if callerID == "" || calleeID == "" || callerID == calleeID {
		return nil, errs.ErrArgs.WrapMsg("invalid callerUserID or calleeUserID")
	}
	if reqctx.FromContext(ctx).IsGuest || model.IsGuestUserID(callerID) || model.IsGuestUserID(calleeID) {
		return nil, errs.ErrCallPermissionDenied.WrapMsg("guest users cannot make or receive calls")
	}
	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		mode = dto.CallModeDirect
	}
	if mode != dto.CallModeDirect && mode != dto.CallModeMeetingInvite {
		return nil, errs.ErrArgs.WrapMsg("unsupported call mode: " + mode)
	}
	mediaType := strings.TrimSpace(req.MediaType)
	if mediaType == "" {
		mediaType = dto.CallMediaVideo
	}
	if mediaType != dto.CallMediaAudio && mediaType != dto.CallMediaVideo {
		mediaType = dto.CallMediaVideo
	}

	if s.contacts != nil {
		if bResp, bErr := s.contacts.CheckBlocked(ctx, &dto.CheckBlockedReq{
			OwnerUserID:  calleeID,
			TargetUserID: callerID,
		}); bErr == nil && bResp != nil && bResp.Blocked {
			return nil, errs.ErrContactBlocked.WrapMsg("callee is unavailable")
		}
	}

	meetingID := strings.TrimSpace(req.MeetingID)
	meetingTitle := ""
	participantCount := 0
	e2eeRequired := req.E2EERequired
	var (
		roomMeta         *dto.MeetingMetadata
		inviteInfo       *model.MeetingInfo
		callerPrivileged bool
	)

	if mode == dto.CallModeDirect {
		busyUserID, busy, cErr := s.checkUsersInMeeting(ctx, []string{calleeID, callerID}, "")
		if cErr != nil {
			return nil, cErr
		}
		if busy {
			if busyUserID == callerID {
				return nil, errs.ErrCallBusy.WrapMsg("caller is already in a meeting")
			}
			return nil, errs.ErrCallBusy.WrapMsg("callee is currently in a meeting")
		}
	} else {
		_, calleeBusy, cErr := s.checkUsersInMeeting(ctx, []string{calleeID}, "")
		if cErr != nil {
			return nil, cErr
		}
		if calleeBusy {
			return nil, errs.ErrCallBusy.WrapMsg("callee is currently in a meeting")
		}
		if meetingID == "" {
			return nil, errs.ErrArgs.WrapMsg("meetingID is required for meeting_invite mode")
		}
		if s.rtc != nil {
			ps, pErr := s.rtc.ListParticipants(ctx, meetingID)
			if pErr != nil {
				return nil, errs.ErrCallNotFound.WrapMsg("active meeting room not found")
			}
			callerPresent := false
			for _, p := range ps {
				if p == nil {
					continue
				}
				if p.Identity == callerID {
					callerPresent = true
				}
				if p.Identity == calleeID {
					return nil, errs.ErrCallBusy.WrapMsg("callee is already in this meeting")
				}
			}
			participantCount = len(ps)
			if !callerPresent {
				return nil, errs.ErrCallPermissionDenied.WrapMsg("caller is not in the target meeting")
			}
			roomMeta = s.loadRoomMetadata(ctx, meetingID)
			if roomMeta != nil &&
				roomMeta.Detail != nil && roomMeta.Detail.Info != nil && roomMeta.Detail.Info.CreatorDefinedMeeting != nil {
				meetingTitle = roomMeta.Detail.Info.CreatorDefinedMeeting.Title
			}
		}
		// Direct calls are strictly 2-party; never allow meeting_invite to expand a direct_call room.
		if s.meetings != nil {
			info, mErr := s.meetings.TakeWithError(ctx, meetingID)
			if mErr != nil {
				return nil, errs.WrapMsg(mErr, "read meeting encryption policy")
			}
			if info == nil {
				return nil, errs.ErrCallNotFound.WrapMsg("meeting not found")
			}
			if info.MeetingType == model.MeetingTypeDirectCall {
				return nil, errs.ErrCallPermissionDenied.WrapMsg("cannot invite additional participants into a direct call")
			}
			if info.E2EERequired == nil {
				return nil, errs.ErrArgs.WrapMsg("meeting encryption policy unavailable")
			}
			if req.E2EERequired != *info.E2EERequired {
				return nil, errs.ErrCallPermissionDenied.WrapMsg("invitation encryption policy must match target meeting")
			}
			e2eeRequired = *info.E2EERequired
			inviteInfo = info
		} else if !e2eeRequired {
			return nil, errs.ErrArgs.WrapMsg("meeting encryption policy unavailable")
		}

		callerPrivileged = isMeetingHostOrCoHost(roomMeta, inviteInfo, callerID)
		if isMeetingRoomLocked(roomMeta, inviteInfo) && !callerPrivileged {
			return nil, errs.ErrCallPermissionDenied.WrapMsg("only host or co-host can invite participants into a locked meeting")
		}
		calleeKicked, kErr := s.isKickedParticipant(ctx, meetingID, calleeID)
		if kErr != nil {
			return nil, kErr
		}
		if calleeKicked && !callerPrivileged {
			return nil, errs.ErrCallPermissionDenied.WrapMsg("only host or co-host can re-invite a removed participant")
		}
	}

	callerSID := sessionIDFromContext(ctx)
	if mode == dto.CallModeMeetingInvite && e2eeRequired {
		if s.rdb == nil || s.rtc == nil || s.meetings == nil ||
			!validInviteKeyMessage(req.KeyOffer) || req.KeyRoomSID == "" || callerSID == "" {
			return nil, errs.ErrCallPermissionDenied.WrapMsg("secure invitation requires key confirmation")
		}
		room, rErr := s.rtc.GetRoom(ctx, meetingID)
		if rErr != nil || room == nil || room.Sid != req.KeyRoomSID {
			return nil, errs.ErrCallNotFound.WrapMsg("meeting instance changed")
		}
		if uErr := s.meetings.Update(ctx, meetingID, map[string]any{"invite_key_confirmation_required": true}); uErr != nil {
			return nil, uErr
		}
	}

	callerNick := callerID
	calleeNick := calleeID
	if uMap, uErr := s.lookupUsersMap(ctx, []string{callerID, calleeID}); uErr == nil {
		if u := uMap[callerID]; u != nil && u.Nickname != "" {
			callerNick = u.Nickname
		}
		if u := uMap[calleeID]; u != nil && u.Nickname != "" {
			calleeNick = u.Nickname
		}
	}

	ringingDur := s.effectiveRingingDuration()
	now := time.Now()
	sess := dto.CallSessionDTO{
		CallID:           "call_" + uuid.New().String()[:12],
		CallerSessionID:  callerSID,
		Mode:             mode,
		MediaType:        mediaType,
		CallerUserID:     callerID,
		CallerNickname:   callerNick,
		CalleeUserID:     calleeID,
		CalleeNickname:   calleeNick,
		MeetingID:        meetingID,
		MeetingTitle:     meetingTitle,
		ParticipantCount: participantCount,
		E2EERequired:     e2eeRequired,
		State:            dto.CallStateRinging,
		CreatedAtMs:      now.UnixMilli(),
		ExpiresAtMs:      now.Add(ringingDur).UnixMilli(),
	}
	if mode == dto.CallModeMeetingInvite && e2eeRequired {
		sess.KeyOffer, sess.KeyRoomSID = req.KeyOffer, req.KeyRoomSID
	}

	if mode == dto.CallModeMeetingInvite && s.admission != nil {
		var (
			version string
			aErr    error
		)
		if scoped, ok := s.admission.(roleScopedCallAdmission); ok {
			version, aErr = scoped.InvitationAdmissionVersionForRole(ctx, meetingID, calleeID, callerPrivileged)
		} else {
			version, aErr = s.admission.InvitationAdmissionVersion(ctx, meetingID, calleeID)
		}
		if aErr != nil {
			return nil, aErr
		}
		if !callerPrivileged && livekit.IsBlockedAdmissionVersion(version) {
			return nil, errs.ErrCallPermissionDenied.WrapMsg("only host or co-host can re-invite a removed participant")
		}
		sess.AdmissionVersion = version
	}
	if err := s.saveNewCallSession(ctx, sess); err != nil {
		return nil, err
	}
	if s.onUserEnteredMeeting != nil {
		s.onUserEnteredMeeting(ctx, callerID)
	}

	publicSess := sess.Public()
	if s.eventHub != nil {
		_ = s.eventHub.PublishEphemeralEvent(ctx, calleeID, events.TypeCallIncoming, publicSess)
	}
	s.dispatchCallWakeAsync(ctx, calleeID, push.WakePayload{
		Type:        push.EventCallIncoming,
		CallID:      sess.CallID,
		ExpiresAtMs: sess.ExpiresAtMs,
		TTLSeconds:  int(ringingDur.Seconds()),
	})

	s.watchCallTimeoutAsync(ctx, sess.CallID, sess.CallerUserID, sess.CalleeUserID, ringingDur)

	return &dto.StartCallResp{Session: publicSess}, nil
}

func (s *Service) saveNewCallSession(ctx context.Context, sess dto.CallSessionDTO) error {
	raw, err := json.Marshal(sess)
	if err != nil {
		return err
	}
	if s.rdb != nil {
		ttlSec := int(callSessionHardTTL.Seconds())
		var ok int
		if sess.Mode == dto.CallModeDirect {
			pair := []string{sess.CallerUserID, sess.CalleeUserID}
			sort.Strings(pair)
			ok, err = luaStartDirectCall.Run(ctx, s.rdb,
				[]string{s.callRedisKey("active", pair[0]), s.callRedisKey("active", pair[1]), s.callRedisKey("session", sess.CallID)},
				sess.CallID, string(raw), ttlSec,
			).Int()
		} else {
			ok, err = luaStartInviteCall.Run(ctx, s.rdb,
				[]string{s.callRedisKey("active", sess.CalleeUserID), s.callRedisKey("session", sess.CallID)},
				sess.CallID, string(raw), ttlSec,
			).Int()
		}
		if err != nil {
			return errs.Wrap(err)
		}
		if ok == 0 {
			return errs.ErrCallBusy.WrapMsg("user is busy with another call")
		}
		return nil
	}

	s.memCalls.mu.Lock()
	defer s.memCalls.mu.Unlock()
	if sess.Mode == dto.CallModeDirect {
		if _, busy := s.memCalls.active[sess.CallerUserID]; busy {
			return errs.ErrCallBusy.WrapMsg("caller is busy with another call")
		}
	}
	if _, busy := s.memCalls.active[sess.CalleeUserID]; busy {
		return errs.ErrCallBusy.WrapMsg("callee is busy with another call")
	}
	if sess.Mode == dto.CallModeDirect {
		s.memCalls.active[sess.CallerUserID] = sess.CallID
	}
	s.memCalls.active[sess.CalleeUserID] = sess.CallID
	s.memCalls.sessions[sess.CallID] = sess
	return nil
}

func (s *Service) transitionCallState(ctx context.Context, callID, targetState string) (*dto.CallSessionDTO, string, error) {
	return s.transitionCallStateFrom(ctx, callID, dto.CallStateRinging, targetState, false)
}

func (s *Service) transitionCallStateFrom(ctx context.Context, callID, fromState, targetState string, calleeReject bool) (*dto.CallSessionDTO, string, error) {
	if s.rdb != nil {
		raw, err := s.rdb.Get(ctx, s.callRedisKey("session", callID)).Result()
		if err == goredis.Nil {
			return nil, "not_found", errs.ErrCallNotFound.WrapMsg("call session not found")
		}
		if err != nil {
			return nil, "", errs.Wrap(err)
		}
		var preview dto.CallSessionDTO
		if err := json.Unmarshal([]byte(raw), &preview); err != nil {
			return nil, "", errs.Wrap(err)
		}
		lock1 := s.callRedisKey("session", callID)
		if preview.Mode == dto.CallModeDirect {
			lock1 = s.callRedisKey("active", preview.CallerUserID)
		}
		lock2 := s.callRedisKey("active", preview.CalleeUserID)
		calleeRejectArg := "0"
		if calleeReject {
			calleeRejectArg = "1"
		}
		res, err := luaTransitionCall.Run(ctx, s.rdb,
			[]string{s.callRedisKey("session", callID), lock1, lock2, s.callRedisKey("key_confirmation", callID)},
			time.Now().UnixMilli(), targetState, sessionIDFromContext(ctx), fromState, calleeRejectArg,
		).Slice()
		if err != nil {
			return nil, "", errs.Wrap(err)
		}
		code, _ := res[0].(int64)
		detail, _ := res[1].(string)
		if code == 0 {
			switch detail {
			case "key_confirmation_required":
				return &preview, detail, errs.ErrCallPermissionDenied.WrapMsg("key confirmation required")
			case "claimed_by_other_session":
				return &preview, detail, errs.ErrCallPermissionDenied.WrapMsg("invitation claimed by a different session")
			case "not_found":
				return nil, detail, errs.ErrCallNotFound.WrapMsg("call session not found")
			default:
				return &preview, detail, errs.ErrCallAlreadyEnded.WrapMsg("call already ended: " + detail)
			}
		}
		var updated dto.CallSessionDTO
		if err := json.Unmarshal([]byte(detail), &updated); err != nil {
			return nil, "", errs.Wrap(err)
		}
		return &updated, updated.State, nil
	}

	s.memCalls.mu.Lock()
	defer s.memCalls.mu.Unlock()
	sess, ok := s.memCalls.sessions[callID]
	if !ok {
		return nil, "not_found", errs.ErrCallNotFound.WrapMsg("call session not found")
	}
	if sess.State != fromState {
		return &sess, sess.State, errs.ErrCallAlreadyEnded.WrapMsg("call already ended: " + sess.State)
	}
	if targetState == dto.CallStateAccepted && sess.Mode == dto.CallModeMeetingInvite && sess.E2EERequired {
		return &sess, "key_confirmation_required", errs.ErrCallPermissionDenied.WrapMsg("key confirmation required")
	}
	if targetState == dto.CallStateAccepted && time.Now().UnixMilli() > sess.ExpiresAtMs {
		sess.State = dto.CallStateTimeout
		s.memCalls.sessions[callID] = sess
		if s.memCalls.active[sess.CallerUserID] == callID {
			delete(s.memCalls.active, sess.CallerUserID)
		}
		if s.memCalls.active[sess.CalleeUserID] == callID {
			delete(s.memCalls.active, sess.CalleeUserID)
		}
		return &sess, sess.State, errs.ErrCallAlreadyEnded.WrapMsg("call timed out")
	}
	sess.State = targetState
	if targetState == dto.CallStateAccepted {
		if sid := sessionIDFromContext(ctx); sid != "" {
			sess.AcceptedSessionID = sid
		}
	}
	s.memCalls.sessions[callID] = sess
	if s.memCalls.active[sess.CallerUserID] == callID {
		delete(s.memCalls.active, sess.CallerUserID)
	}
	if s.memCalls.active[sess.CalleeUserID] == callID {
		delete(s.memCalls.active, sess.CalleeUserID)
	}
	return &sess, sess.State, nil
}

func (s *Service) watchCallTimeoutAsync(ctx context.Context, callID, callerID, calleeID string, d time.Duration) {
	base := context.WithoutCancel(ctx)
	safe.Go(base, s.log, "call-timeout-watch", nil, func(bgCtx context.Context) {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-s.baseCtx().Done():
			return
		case <-timer.C:
		}
		runCtx, cancel := context.WithTimeout(bgCtx, 5*time.Second)
		defer cancel()
		sess, _, err := s.transitionCallState(runCtx, callID, dto.CallStateTimeout)
		if err != nil || sess == nil {
			return
		}
		if s.eventHub != nil {
			pub := sess.Public()
			_ = s.eventHub.PublishEphemeralEvent(runCtx, callerID, events.TypeCallTimeout, pub)
			_ = s.eventHub.PublishEphemeralEvent(runCtx, calleeID, events.TypeCallTimeout, pub)
		}
		s.dispatchCallWakeAsync(runCtx, calleeID, push.WakePayload{
			Type:        push.EventCallTimeout,
			CallID:      sess.CallID,
			ExpiresAtMs: sess.ExpiresAtMs,
			TTLSeconds:  15,
		})
	})
}

// AcceptCall accepts an active incoming call (or advances E2EE invite key confirmation steps)
// and issues LiveKit credentials.
func (s *Service) AcceptCall(ctx context.Context, req *dto.AcceptCallReq) (*dto.AcceptCallResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	callID := strings.TrimSpace(req.CallID)
	calleeID, identityErr := resolveAuthenticatedUserID(ctx, req.CalleeUserID)
	if identityErr != nil {
		return nil, identityErr
	}
	if callID == "" || calleeID == "" {
		return nil, errs.ErrArgs.WrapMsg("callID and calleeUserID are required")
	}

	preview, err := s.getCallSession(ctx, callID)
	if err != nil {
		return nil, err
	}
	if req.KeyStep != "" {
		return s.advanceInviteKeyConfirmation(ctx, preview, calleeID, req)
	}
	if preview.CalleeUserID != calleeID {
		return nil, errs.ErrCallPermissionDenied.WrapMsg("only callee can accept this call")
	}
	if preview.Mode == dto.CallModeMeetingInvite && preview.E2EERequired {
		if err := s.validateInviteKeyRoom(ctx, preview); err != nil {
			return nil, err
		}
	}

	lockUserIDs := []string{preview.CalleeUserID}
	if preview.Mode == dto.CallModeDirect {
		lockUserIDs = []string{preview.CallerUserID, preview.CalleeUserID}
	}

	var (
		sess        *dto.CallSessionDTO
		calleeCreds dto.LiveKitCredentials
		callerCreds *dto.LiveKitCredentials
	)
	handledSID := sessionIDFromContext(ctx)

	if err := events.WithUserJoinLocks(ctx, s.rdb, lockUserIDs, func(lockCtx context.Context) error {
		var tErr error
		sess, _, tErr = s.transitionCallState(lockCtx, callID, dto.CallStateAccepted)
		if tErr != nil {
			return tErr
		}

		if sess.Mode == dto.CallModeDirect {
			busyUserID, busy, bErr := s.checkUsersInMeeting(lockCtx, []string{sess.CallerUserID, sess.CalleeUserID}, "")
			if bErr != nil {
				s.notifyAcceptCallFailure(lockCtx, sess, "", false)
				return bErr
			}
			if busy {
				s.notifyAcceptCallFailure(lockCtx, sess, "", false)
				if busyUserID == sess.CallerUserID {
					return errs.ErrCallBusy.WrapMsg("caller is already in a meeting")
				}
				return errs.ErrCallBusy.WrapMsg("callee is currently in a meeting")
			}
			if s.meetingCreator == nil {
				s.notifyAcceptCallFailure(lockCtx, sess, "", false)
				return errs.ErrInternalServer.WrapMsg("call meeting creator unavailable")
			}
			e2ee := sess.E2EERequired
			directTitle := buildDirectCallTitle(sess.CallerNickname, sess.CalleeNickname)
			createReq := &dto.CreateDirectCallMeetingReq{
				CallID:          sess.CallID,
				CallerUserID:    sess.CallerUserID,
				CallerSessionID: sess.CallerSessionID,
				CalleeUserID:    sess.CalleeUserID,
				CalleeSessionID: handledSID,
				Title:           directTitle,
				ScheduledTime:   time.Now().Unix(),
				MeetingDuration: 3600,
				Setting: &dto.MeetingSetting{
					CanParticipantsEnableCamera:     true,
					CanParticipantsUnmuteMicrophone: true,
					CanParticipantsShareScreen:      true,
					DisableCameraOnJoin:             sess.MediaType == dto.CallMediaAudio,
					DisableMicrophoneOnJoin:         false,
				},
				E2EERequired: &e2ee,
			}
			createResp, cErr := s.meetingCreator.CreateDirectCallMeeting(lockCtx, createReq)
			if cErr != nil {
				s.notifyAcceptCallFailure(lockCtx, sess, "", false)
				return cErr
			}
			if createResp == nil || strings.TrimSpace(createResp.MeetingID) == "" ||
				createResp.CallerLiveKit == nil || createResp.CalleeLiveKit == nil {
				rollbackMeetingID := ""
				if createResp != nil {
					rollbackMeetingID = strings.TrimSpace(createResp.MeetingID)
				}
				s.notifyAcceptCallFailure(lockCtx, sess, rollbackMeetingID, rollbackMeetingID != "")
				return errs.ErrInternalServer.WrapMsg("invalid direct call meeting response")
			}
			meetingID := strings.TrimSpace(createResp.MeetingID)
			sess.MeetingID = meetingID
			sess.MeetingTitle = directTitle
			calleeCreds = dto.LiveKitCredentials{
				URL:       createResp.CalleeLiveKit.URL,
				Token:     createResp.CalleeLiveKit.Token,
				MeetingID: meetingID,
			}
			callerCreds = &dto.LiveKitCredentials{
				URL:       createResp.CallerLiveKit.URL,
				Token:     createResp.CallerLiveKit.Token,
				MeetingID: meetingID,
			}
			return nil
		}

		if s.rtc == nil {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return errs.ErrInternalServer.WrapMsg("rtc client unavailable")
		}
		_, busy, bErr := s.checkUsersInMeeting(lockCtx, []string{sess.CalleeUserID}, sess.MeetingID)
		if bErr != nil {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return bErr
		}
		if busy {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return errs.ErrCallBusy.WrapMsg("callee is currently in another meeting")
		}
		var meetingInfo *model.MeetingInfo
		if s.meetings != nil {
			info, mErr := s.meetings.TakeWithError(lockCtx, sess.MeetingID)
			if mErr != nil || info == nil || info.Status == model.MeetingStatusCompleted {
				s.notifyAcceptCallFailure(lockCtx, sess, "", false)
				return errs.ErrCallNotFound.WrapMsg("target meeting is no longer active")
			}
			if info.MeetingType == model.MeetingTypeDirectCall {
				s.notifyAcceptCallFailure(lockCtx, sess, "", false)
				return errs.ErrCallPermissionDenied.WrapMsg("cannot accept meeting invite into a direct call")
			}
			meetingInfo = info
		}
		if _, pErr := s.rtc.ListParticipants(lockCtx, sess.MeetingID); pErr != nil {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return errs.ErrCallNotFound.WrapMsg("active meeting room not found")
		}
		room, _ := s.rtc.GetRoom(lockCtx, sess.MeetingID)
		liveMeta := parseRoomMetadata(room)
		callerPrivileged := isMeetingHostOrCoHost(liveMeta, meetingInfo, sess.CallerUserID)
		if isMeetingRoomLocked(liveMeta, meetingInfo) && !callerPrivileged {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return errs.ErrCallPermissionDenied.WrapMsg("meeting is locked")
		}
		calleeKicked, kErr := s.isKickedParticipant(lockCtx, sess.MeetingID, sess.CalleeUserID)
		if kErr != nil {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return kErr
		}
		if (calleeKicked || livekit.IsBlockedAdmissionVersion(sess.AdmissionVersion)) && !callerPrivileged {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return errs.ErrCallPermissionDenied.WrapMsg("only host or co-host can unblock a removed participant")
		}

		mediaGrant := computeInvitedMeetingMediaGrant(room, meetingInfo, sess.CalleeUserID)
		calleeUser, uErr := s.lookupSingleUser(lockCtx, sess.CalleeUserID)
		if uErr != nil {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return errs.WrapMsg(uErr, "get callee user info failed")
		}
		participant := buildParticipantMetaData(calleeUser)
		if s.eventHub != nil {
			_ = s.eventHub.ClearUserInMeetingIdle(lockCtx, sess.CalleeUserID)
		}
		var calleeToken, liveURL string
		var tokErr error
		if s.admission != nil {
			calleeToken, liveURL, tokErr = s.admission.GetInvitedJoinTokenWithGrant(lockCtx, sess.MeetingID, sess.CalleeUserID, participant, sess.AdmissionVersion, mediaGrant)
		} else {
			calleeToken, liveURL, tokErr = s.rtc.GetJoinTokenWithGrant(lockCtx, sess.MeetingID, sess.CalleeUserID, participant, mediaGrant)
		}
		if tokErr != nil {
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return errs.WrapMsg(tokErr, "issue invite join token failed")
		}
		if bindErr := s.recordParticipantSessionRequired(lockCtx, sess.MeetingID, sess.CalleeUserID, handledSID); bindErr != nil {
			if evictor, ok := s.admission.(interface {
				EvictParticipantSession(context.Context, string, string) error
			}); ok {
				_ = evictor.EvictParticipantSession(context.WithoutCancel(lockCtx), sess.MeetingID, sess.CalleeUserID)
			}
			s.notifyAcceptCallFailure(lockCtx, sess, "", false)
			return bindErr
		}
		if callerPrivileged {
			s.clearKickedParticipant(lockCtx, sess.MeetingID, sess.CalleeUserID)
		}
		if s.eventHub != nil {
			_ = s.eventHub.SetUserInMeeting(lockCtx, sess.CalleeUserID, sess.MeetingID)
		}
		calleeCreds = dto.LiveKitCredentials{
			URL:       liveURL,
			Token:     calleeToken,
			MeetingID: sess.MeetingID,
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if s.onUserEnteredMeeting != nil {
		s.onUserEnteredMeeting(ctx, sess.CalleeUserID)
		if sess.Mode == dto.CallModeDirect && sess.CallerUserID != "" {
			s.onUserEnteredMeeting(ctx, sess.CallerUserID)
		}
	}

	publicSess := sess.Public()
	callerAcceptedPayload := map[string]any{
		"session": publicSess,
	}
	if callerCreds != nil {
		callerAcceptedPayload["liveKit"] = callerCreds
	}
	callerSID := strings.TrimSpace(sess.CallerSessionID)
	if callerSID != "" {
		s.storePendingAcceptedCall(ctx, sess.CallerUserID, callerSID, callerAcceptedPayload)
	}
	if s.eventHub != nil {
		if callerSID != "" {
			_ = s.eventHub.PublishEphemeralEventToSessions(ctx, sess.CallerUserID, []string{callerSID}, events.TypeCallAccepted, callerAcceptedPayload)
			_ = s.eventHub.PublishEphemeralEventExcludingSessions(ctx, sess.CallerUserID, []string{callerSID}, events.TypeCallHandledElsewhere, map[string]any{
				"callID":           sess.CallID,
				"action":           "accepted",
				"handledSessionID": callerSID,
			})
		} else {
			_ = s.eventHub.PublishEphemeralEvent(ctx, sess.CallerUserID, events.TypeCallAccepted, callerAcceptedPayload)
		}
		calleeHandledPayload := map[string]any{
			"callID":           sess.CallID,
			"action":           "accepted",
			"handledSessionID": handledSID,
		}
		if sess.Mode != dto.CallModeDirect {
			calleeHandledPayload["meetingID"] = sess.MeetingID
		}
		if handledSID != "" {
			_ = s.eventHub.PublishEphemeralEventExcludingSessions(ctx, sess.CalleeUserID, []string{handledSID}, events.TypeCallHandledElsewhere, calleeHandledPayload)
		} else {
			_ = s.eventHub.PublishEphemeralEvent(ctx, sess.CalleeUserID, events.TypeCallHandledElsewhere, calleeHandledPayload)
		}
	}
	s.dispatchCallWakeAsync(ctx, sess.CalleeUserID, push.WakePayload{
		Type:        push.EventCallEnded,
		CallID:      sess.CallID,
		ExpiresAtMs: sess.ExpiresAtMs,
		TTLSeconds:  15,
	})

	return &dto.AcceptCallResp{
		Session: publicSess,
		LiveKit: &calleeCreds,
	}, nil
}

// RejectCall rejects or reports busy/timeout for an incoming call by the callee.
func (s *Service) RejectCall(ctx context.Context, req *dto.RejectCallReq) (*dto.RejectCallResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	callID := strings.TrimSpace(req.CallID)
	calleeID, identityErr := resolveAuthenticatedUserID(ctx, req.CalleeUserID)
	if identityErr != nil {
		return nil, identityErr
	}
	if callID == "" || calleeID == "" {
		return nil, errs.ErrArgs.WrapMsg("callID and calleeUserID are required")
	}
	preview, err := s.getCallSession(ctx, callID)
	if err != nil {
		return nil, err
	}
	if preview.CalleeUserID != calleeID {
		return nil, errs.ErrCallPermissionDenied.WrapMsg("only callee can reject this call")
	}
	targetState := dto.CallStateRejected
	switch strings.ToLower(strings.TrimSpace(req.Reason)) {
	case dto.CallStateBusy:
		targetState = dto.CallStateBusy
	case dto.CallStateTimeout:
		targetState = dto.CallStateTimeout
	}
	sess, state, err := s.transitionCallStateFrom(ctx, callID, dto.CallStateRinging, targetState, true)
	if err != nil {
		return nil, err
	}
	if s.eventHub != nil {
		_ = s.eventHub.PublishEphemeralEvent(ctx, sess.CallerUserID, events.TypeCallRejected, sess.Public())
		_ = s.eventHub.PublishEphemeralEvent(ctx, sess.CalleeUserID, events.TypeCallHandledElsewhere, map[string]any{
			"callID":           sess.CallID,
			"action":           "rejected",
			"handledSessionID": sessionIDFromContext(ctx),
			"meetingID":        sess.MeetingID,
		})
	}
	s.dispatchCallWakeAsync(ctx, sess.CalleeUserID, push.WakePayload{
		Type:        push.EventCallEnded,
		CallID:      sess.CallID,
		ExpiresAtMs: sess.ExpiresAtMs,
		TTLSeconds:  15,
	})
	return &dto.RejectCallResp{CallID: callID, State: state}, nil
}

// CancelCall cancels or times out an outgoing call by the caller.
func (s *Service) CancelCall(ctx context.Context, req *dto.CancelCallReq) (*dto.CancelCallResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	callID := strings.TrimSpace(req.CallID)
	callerID, identityErr := resolveAuthenticatedUserID(ctx, req.CallerUserID)
	if identityErr != nil {
		return nil, identityErr
	}
	if callID == "" || callerID == "" {
		return nil, errs.ErrArgs.WrapMsg("callID and callerUserID are required")
	}
	preview, err := s.getCallSession(ctx, callID)
	if err != nil {
		return nil, err
	}
	if preview.CallerUserID != callerID {
		return nil, errs.ErrCallPermissionDenied.WrapMsg("only caller can cancel this call")
	}
	targetState := dto.CallStateCancelled
	if strings.EqualFold(strings.TrimSpace(req.Reason), dto.CallStateTimeout) {
		targetState = dto.CallStateTimeout
	}
	sess, state, err := s.transitionCallState(ctx, callID, targetState)
	if err != nil {
		return nil, err
	}
	if s.eventHub != nil {
		evtType := events.TypeCallCancelled
		if targetState == dto.CallStateTimeout {
			evtType = events.TypeCallTimeout
		}
		_ = s.eventHub.PublishEphemeralEvent(ctx, sess.CalleeUserID, evtType, sess.Public())
	}
	wakeType := push.EventCallCancelled
	if targetState == dto.CallStateTimeout {
		wakeType = push.EventCallTimeout
	}
	s.dispatchCallWakeAsync(ctx, sess.CalleeUserID, push.WakePayload{
		Type:        wakeType,
		CallID:      sess.CallID,
		ExpiresAtMs: sess.ExpiresAtMs,
		TTLSeconds:  15,
	})
	return &dto.CancelCallResp{CallID: callID, State: state}, nil
}

// GetActiveIncomingCall returns the currently ringing incoming call for the caller if unexpired.
func (s *Service) GetActiveIncomingCall(ctx context.Context, req *dto.GetActiveIncomingCallReq) (*dto.GetActiveIncomingCallResp, error) {
	if req == nil {
		return &dto.GetActiveIncomingCallResp{}, nil
	}
	userID, identityErr := resolveAuthenticatedUserID(ctx, req.UserID)
	if identityErr != nil {
		return nil, identityErr
	}
	if userID == "" {
		return &dto.GetActiveIncomingCallResp{}, nil
	}
	var callID string
	if s.rdb != nil {
		val, err := s.rdb.Get(ctx, s.callRedisKey("active", userID)).Result()
		if err != nil && err != goredis.Nil {
			return nil, err
		}
		if val == "" {
			return &dto.GetActiveIncomingCallResp{}, nil
		}
		callID = val
	} else {
		s.memCalls.mu.Lock()
		callID = s.memCalls.active[userID]
		s.memCalls.mu.Unlock()
		if callID == "" {
			return &dto.GetActiveIncomingCallResp{}, nil
		}
	}
	sess, err := s.getCallSession(ctx, callID)
	if err != nil && !errs.ErrCallNotFound.Is(err) {
		return nil, err
	}
	if sess == nil {
		return &dto.GetActiveIncomingCallResp{}, nil
	}
	if sess.CalleeUserID != userID || sess.State != dto.CallStateRinging || time.Now().UnixMilli() > sess.ExpiresAtMs {
		return &dto.GetActiveIncomingCallResp{}, nil
	}
	publicSess := sess.Public()
	return &dto.GetActiveIncomingCallResp{Session: &publicSess}, nil
}

func (s *Service) storePendingAcceptedCall(ctx context.Context, userID, sessionID string, payload map[string]any) {
	if s == nil || userID == "" || sessionID == "" || payload == nil {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	keySuffix := userID + ":" + sessionID
	if s.rdb != nil {
		if err := s.rdb.Set(ctx, s.callRedisKey("accepted_pending", keySuffix), string(raw), acceptedPendingCallTTL).Err(); err != nil {
			logger.FromContext(ctx, s.log).Warn("store pending accepted call failed",
				zap.Error(err),
				zap.String("userID", userID),
			)
		}
		return
	}
	s.memCalls.mu.Lock()
	if s.memCalls.pendingAccepted == nil {
		s.memCalls.pendingAccepted = make(map[string]pendingAcceptedEntry)
	}
	s.memCalls.pendingAccepted[keySuffix] = pendingAcceptedEntry{
		payload:     json.RawMessage(raw),
		expiresAtMs: time.Now().Add(acceptedPendingCallTTL).UnixMilli(),
	}
	s.memCalls.mu.Unlock()
}

func extractPendingAcceptedFields(raw json.RawMessage) (callID, meetingID string) {
	var envelope struct {
		CallID  string `json:"callID"`
		Session *struct {
			CallID    string `json:"callID"`
			MeetingID string `json:"meetingID"`
		} `json:"session"`
		LiveKit *struct {
			MeetingID string `json:"meetingID"`
		} `json:"liveKit"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return "", ""
	}
	callID = strings.TrimSpace(envelope.CallID)
	if envelope.Session != nil {
		if sid := strings.TrimSpace(envelope.Session.CallID); sid != "" {
			callID = sid
		}
		meetingID = strings.TrimSpace(envelope.Session.MeetingID)
	}
	if meetingID == "" && envelope.LiveKit != nil {
		meetingID = strings.TrimSpace(envelope.LiveKit.MeetingID)
	}
	return callID, meetingID
}

// PeekPendingAcceptedCall reads (without deleting) a short-lived accepted call credential payload
// bound strictly to (userID, sessionID) for caller WebSocket flash-disconnect recovery.
// If the referenced meeting is no longer In-Progress, the stale entry is removed via CAS and nil is returned.
func (s *Service) PeekPendingAcceptedCall(ctx context.Context, userID, sessionID string) (json.RawMessage, error) {
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if s == nil || userID == "" || sessionID == "" {
		return nil, nil
	}
	keySuffix := userID + ":" + sessionID
	var payload json.RawMessage
	if s.rdb != nil {
		raw, err := s.rdb.Get(ctx, s.callRedisKey("accepted_pending", keySuffix)).Result()
		if errors.Is(err, goredis.Nil) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(raw) == "" {
			return nil, nil
		}
		payload = json.RawMessage(raw)
	} else {
		nowMs := time.Now().UnixMilli()
		s.memCalls.mu.Lock()
		entry, ok := s.memCalls.pendingAccepted[keySuffix]
		if !ok {
			s.memCalls.mu.Unlock()
			return nil, nil
		}
		if entry.expiresAtMs > 0 && nowMs > entry.expiresAtMs {
			delete(s.memCalls.pendingAccepted, keySuffix)
			s.memCalls.mu.Unlock()
			return nil, nil
		}
		payload = append(json.RawMessage(nil), entry.payload...)
		s.memCalls.mu.Unlock()
	}

	callID, meetingID := extractPendingAcceptedFields(payload)
	if meetingID != "" && s.meetings != nil {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			if isNotFoundError(err) {
				_ = s.AckPendingAcceptedCall(ctx, userID, sessionID, callID)
				return nil, nil
			}
			return nil, err
		}
		if info == nil || info.Status != model.MeetingStatusInProgress {
			_ = s.AckPendingAcceptedCall(ctx, userID, sessionID, callID)
			return nil, nil
		}
	}
	return payload, nil
}

// AckPendingAcceptedCall atomically deletes the pending accepted call payload bound to
// (userID, sessionID) only when its stored callID matches callID.
func (s *Service) AckPendingAcceptedCall(ctx context.Context, userID, sessionID, callID string) error {
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	callID = strings.TrimSpace(callID)
	if s == nil || userID == "" || sessionID == "" || callID == "" {
		return nil
	}
	keySuffix := userID + ":" + sessionID
	if s.rdb != nil {
		return luaAckPendingAcceptedCall.Run(
			ctx,
			s.rdb,
			[]string{s.callRedisKey("accepted_pending", keySuffix)},
			callID,
		).Err()
	}
	nowMs := time.Now().UnixMilli()
	s.memCalls.mu.Lock()
	defer s.memCalls.mu.Unlock()
	entry, ok := s.memCalls.pendingAccepted[keySuffix]
	if !ok {
		return nil
	}
	if entry.expiresAtMs > 0 && nowMs > entry.expiresAtMs {
		delete(s.memCalls.pendingAccepted, keySuffix)
		return nil
	}
	gotCallID, _ := extractPendingAcceptedFields(entry.payload)
	if gotCallID != "" && gotCallID == callID {
		delete(s.memCalls.pendingAccepted, keySuffix)
	}
	return nil
}

// ClearPendingAcceptedCallForMeeting proactively deletes a pending accepted call payload
// for (userID, sessionID) if it targets meetingID (or unconditionally when meetingID is empty).
func (s *Service) ClearPendingAcceptedCallForMeeting(ctx context.Context, userID, sessionID, meetingID string) error {
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	meetingID = strings.TrimSpace(meetingID)
	if s == nil || userID == "" || sessionID == "" {
		return nil
	}
	keySuffix := userID + ":" + sessionID
	if s.rdb != nil {
		return luaClearPendingAcceptedCallForMeeting.Run(
			ctx,
			s.rdb,
			[]string{s.callRedisKey("accepted_pending", keySuffix)},
			meetingID,
		).Err()
	}
	s.memCalls.mu.Lock()
	defer s.memCalls.mu.Unlock()
	entry, ok := s.memCalls.pendingAccepted[keySuffix]
	if !ok {
		return nil
	}
	_, gotMeetingID := extractPendingAcceptedFields(entry.payload)
	if meetingID == "" || gotMeetingID == meetingID {
		delete(s.memCalls.pendingAccepted, keySuffix)
	}
	return nil
}

// CancelPendingMeetingInvite cancels any active ringing meeting_invite for userID into meetingID.
func (s *Service) CancelPendingMeetingInvite(ctx context.Context, meetingID, userID string) error {
	incoming, err := s.GetActiveIncomingCall(ctx, &dto.GetActiveIncomingCallReq{UserID: userID})
	if err != nil {
		return err
	}
	if incoming != nil && incoming.Session != nil && incoming.Session.Mode == dto.CallModeMeetingInvite && incoming.Session.MeetingID == meetingID {
		_, _, err = s.transitionCallState(ctx, incoming.Session.CallID, dto.CallStateCancelled)
		if err != nil && !errs.ErrCallAlreadyEnded.Is(err) && !errs.ErrCallNotFound.Is(err) {
			return err
		}
	}
	return nil
}

func (s *Service) getCallSession(ctx context.Context, callID string) (*dto.CallSessionDTO, error) {
	if s.rdb != nil {
		raw, err := s.rdb.Get(ctx, s.callRedisKey("session", callID)).Result()
		if err == goredis.Nil {
			return nil, errs.ErrCallNotFound.WrapMsg("call session not found")
		}
		if err != nil {
			return nil, errs.Wrap(err)
		}
		var sess dto.CallSessionDTO
		if err := json.Unmarshal([]byte(raw), &sess); err != nil {
			return nil, errs.Wrap(err)
		}
		return &sess, nil
	}
	s.memCalls.mu.Lock()
	defer s.memCalls.mu.Unlock()
	sess, ok := s.memCalls.sessions[callID]
	if !ok {
		return nil, errs.ErrCallNotFound.WrapMsg("call session not found")
	}
	return &sess, nil
}

// SetMeetingInvitees updates booked meeting invitees and emits durable inbox notifications for newly added invitees.
func (s *Service) SetMeetingInvitees(ctx context.Context, req *dto.SetMeetingInviteesReq) (*dto.SetMeetingInviteesResp, error) {
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	opUserID, identityErr := resolveAuthenticatedUserID(ctx, req.OperatorUserID)
	if identityErr != nil {
		return nil, identityErr
	}
	if s.meetings == nil {
		return nil, errs.ErrInternalServer.WrapMsg("meeting storage unavailable")
	}
	info, err := s.meetings.TakeWithError(ctx, meetingID)
	if err != nil {
		return nil, err
	}
	if info.MeetingType == model.MeetingTypeDirectCall {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("direct call invitees cannot be modified")
	}
	if opUserID != "" && info.CreatorUserID != opUserID {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("only creator can manage meeting invitees")
	}

	seen := make(map[string]struct{}, len(req.InviteeUserIDs))
	cleaned := make([]string, 0, len(req.InviteeUserIDs))
	prevSet := make(map[string]struct{}, len(info.InviteeUserIDs))
	for _, id := range info.InviteeUserIDs {
		prevSet[id] = struct{}{}
	}
	for _, id := range req.InviteeUserIDs {
		id = strings.TrimSpace(id)
		if id == "" || id == info.CreatorUserID {
			continue
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			cleaned = append(cleaned, id)
		}
	}
	if err := s.meetings.Update(ctx, meetingID, map[string]any{
		"invitee_user_ids": cleaned,
	}); err != nil {
		return nil, err
	}
	if s.eventHub != nil {
		title := req.MeetingTitle
		if title == "" {
			title = info.Title
		}
		sched := req.ScheduledTime
		if sched == 0 {
			sched = info.ScheduledTime
		}
		for _, uid := range cleaned {
			if _, existed := prevSet[uid]; !existed {
				_, _ = s.eventHub.PublishDurableEvent(ctx, uid, events.TypeMeetingInvited, map[string]any{
					"meetingID":     meetingID,
					"title":         title,
					"creatorUserID": info.CreatorUserID,
					"scheduledTime": sched,
				})
			}
		}
	}
	return &dto.SetMeetingInviteesResp{
		MeetingID:      meetingID,
		InviteeUserIDs: cleaned,
	}, nil
}

// GetMeetingInviteesBatch fetches invitee lists for authorized host/co-host meetings.
func (s *Service) GetMeetingInviteesBatch(ctx context.Context, req *dto.GetMeetingInviteesBatchReq) (*dto.GetMeetingInviteesBatchResp, error) {
	if req == nil || len(req.MeetingIDs) == 0 || s.meetings == nil {
		return &dto.GetMeetingInviteesBatchResp{Invitees: map[string][]string{}}, nil
	}
	out := make(map[string][]string, len(req.MeetingIDs))
	userID, ok := getAuthenticatedOpUserID(ctx)
	if !ok || userID == "" {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("authenticated user required")
	}
	meetings, err := s.meetings.FindByMeetingIDs(ctx, req.MeetingIDs)
	if err != nil {
		return nil, err
	}
	for _, m := range meetings {
		if m == nil || m.MeetingType == model.MeetingTypeDirectCall {
			continue
		}
		if len(m.InviteeUserIDs) > 0 {
			if m.CreatorUserID != userID {
				meta := s.loadRoomMetadata(ctx, m.MeetingID)
				if !isMeetingHostOrCoHost(meta, m, userID) {
					continue
				}
			}
			out[m.MeetingID] = append([]string(nil), m.InviteeUserIDs...)
		}
	}
	return &dto.GetMeetingInviteesBatchResp{Invitees: out}, nil
}

func (s *Service) notifyAcceptCallFailure(ctx context.Context, sess *dto.CallSessionDTO, meetingID string, closeDirectRoom bool) {
	if sess == nil {
		return
	}
	base := context.WithoutCancel(ctx)
	compCtx, cancel := context.WithTimeout(base, 5*time.Second)
	defer cancel()
	log := logger.FromContext(compCtx, s.log)
	if _, _, err := s.transitionCallStateFrom(compCtx, sess.CallID, dto.CallStateAccepted, dto.CallStateCancelled, false); err != nil {
		log.Warn("persist failed call acceptance", zap.Error(err), zap.String("callID", sess.CallID))
	}
	if closeDirectRoom && meetingID != "" {
		if s.rtc != nil {
			_ = s.rtc.CloseRoom(compCtx, meetingID)
		}
		if s.meetings != nil {
			_ = s.meetings.Update(compCtx, meetingID, map[string]any{
				"status": model.MeetingStatusCompleted,
			})
		}
		if s.eventHub != nil {
			_ = s.eventHub.ClearUserInMeeting(compCtx, sess.CallerUserID, meetingID)
		}
		_ = s.clearParticipantSession(compCtx, meetingID, sess.CallerUserID)
	}
	if s.rdb != nil {
		_ = s.rdb.Del(compCtx, s.callRedisKey("caller_session", sess.CallID)).Err()
	}
	failed := sess.Public()
	failed.State = dto.CallStateCancelled
	if s.eventHub != nil {
		_ = s.eventHub.PublishEphemeralEvent(compCtx, sess.CallerUserID, events.TypeCallCancelled, &failed)
	}
	s.dispatchCallWakeAsync(compCtx, sess.CalleeUserID, push.WakePayload{
		Type:        push.EventCallEnded,
		CallID:      sess.CallID,
		ExpiresAtMs: sess.ExpiresAtMs,
		TTLSeconds:  15,
	})
}

func (s *Service) allowWebhookEvent(ctx context.Context, eventID, eventName, roomName, identity string, createdAt int64) bool {
	if eventID != "" {
		if s.rdb != nil {
			ok, err := s.rdb.SetNX(ctx, "om:lk:webhook:evt:"+eventID, "1", 5*time.Minute).Result()
			if err == nil && !ok {
				return false
			}
		} else {
			nowMs := time.Now().UnixMilli()
			s.webhookMu.Lock()
			if s.seenEvents == nil {
				s.seenEvents = make(map[string]int64)
			}
			if exp, ok := s.seenEvents[eventID]; ok && exp > nowMs {
				s.webhookMu.Unlock()
				return false
			}
			if len(s.seenEvents) >= 2048 {
				for k, v := range s.seenEvents {
					if v <= nowMs {
						delete(s.seenEvents, k)
					}
				}
			}
			s.seenEvents[eventID] = nowMs + int64((5*time.Minute)/time.Millisecond)
			s.webhookMu.Unlock()
		}
	}
	if createdAt > 0 && roomName != "" && (eventName == "participant_joined" || eventName == "participant_left") && identity != "" {
		scopeKey := roomName + ":" + identity
		if s.rdb != nil {
			ok, err := luaWebhookCheckTS.Run(ctx, s.rdb, []string{"om:lk:webhook:ts:" + scopeKey}, createdAt, eventName, 600).Int()
			if err == nil && ok == 0 {
				return false
			}
		} else {
			s.webhookMu.Lock()
			if s.lastTS == nil {
				s.lastTS = make(map[string]webhookSeqMarker)
			}
			if prev, ok := s.lastTS[scopeKey]; ok {
				if createdAt < prev.ts || (createdAt == prev.ts && prev.event == "participant_left" && eventName == "participant_joined") {
					s.webhookMu.Unlock()
					return false
				}
			}
			if len(s.lastTS) >= 4096 {
				clear(s.lastTS)
			}
			s.lastTS[scopeKey] = webhookSeqMarker{ts: createdAt, event: eventName}
			s.webhookMu.Unlock()
		}
	}
	return true
}

func (s *Service) rollbackWebhookEventDedup(ctx context.Context, eventID string) {
	if eventID == "" {
		return
	}
	if s.rdb != nil {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_ = s.rdb.Del(delCtx, "om:lk:webhook:evt:"+eventID).Err()
		cancel()
		return
	}
	s.webhookMu.Lock()
	if s.seenEvents != nil {
		delete(s.seenEvents, eventID)
	}
	s.webhookMu.Unlock()
}

// HandleLiveKitWebhookEvent deduplicates LiveKit room/participant events, ignores AI agents,
// and updates Redis presence overrides.
func (s *Service) HandleLiveKitWebhookEvent(ctx context.Context, req *dto.LiveKitWebhookEventReq) (*dto.LiveKitWebhookEventResp, error) {
	if s.eventHub == nil || req == nil {
		return &dto.LiveKitWebhookEventResp{Handled: false}, nil
	}
	eventID := strings.TrimSpace(req.EventID)
	eventName := strings.TrimSpace(req.Event)
	roomName := strings.TrimSpace(req.RoomName)
	identity := strings.TrimSpace(req.ParticipantIdentity)
	kind := strings.ToUpper(strings.TrimSpace(req.ParticipantKind))
	if strings.Contains(kind, "AGENT") ||
		strings.HasPrefix(identity, "lk-agent-") ||
		strings.HasPrefix(identity, "agent-") ||
		strings.HasPrefix(identity, "agent_") ||
		strings.HasPrefix(identity, "bot_") {
		return &dto.LiveKitWebhookEventResp{Handled: true}, nil
	}
	if model.IsGuildVoiceRoomName(roomName) {
		return &dto.LiveKitWebhookEventResp{Handled: true}, nil
	}
	if !s.allowWebhookEvent(ctx, eventID, eventName, roomName, identity, req.CreatedAt) {
		return &dto.LiveKitWebhookEventResp{Handled: true}, nil
	}
	switch eventName {
	case "participant_joined":
		if identity != "" && roomName != "" {
			if s.meetings != nil {
				info, err := s.meetings.TakeWithError(ctx, roomName)
				if err != nil {
					if isNotFoundError(err) {
						logger.FromContext(ctx, s.log).Debug("livekit webhook participant_joined ignored for missing meeting",
							zap.String("room", roomName),
							zap.String("userID", identity),
						)
						return &dto.LiveKitWebhookEventResp{Handled: true}, nil
					}
					s.rollbackWebhookEventDedup(ctx, eventID)
					return nil, err
				}
				if info == nil || info.Status == model.MeetingStatusCompleted {
					logger.FromContext(ctx, s.log).Debug("livekit webhook participant_joined ignored for completed meeting",
						zap.String("room", roomName),
						zap.String("userID", identity),
					)
					return &dto.LiveKitWebhookEventResp{Handled: true}, nil
				}
			}
			if err := s.eventHub.SetUserInMeeting(ctx, identity, roomName); err != nil {
				s.rollbackWebhookEventDedup(ctx, eventID)
				return nil, err
			}
		}
		return &dto.LiveKitWebhookEventResp{Handled: true}, nil
	case "participant_left":
		if identity != "" {
			if err := s.eventHub.ClearUserInMeetingAndMarkIdle(ctx, identity, roomName); err != nil {
				s.rollbackWebhookEventDedup(ctx, eventID)
				return nil, err
			}
		}
		return &dto.LiveKitWebhookEventResp{Handled: true}, nil
	case "room_finished":
		if roomName != "" {
			seenUsers := make(map[string]struct{})
			var cleanupErr error
			clearUser := func(uid string) {
				uid = strings.TrimSpace(uid)
				if uid == "" {
					return
				}
				if _, dup := seenUsers[uid]; dup {
					return
				}
				seenUsers[uid] = struct{}{}
				if cErr := s.eventHub.ClearUserInMeetingAndMarkIdle(ctx, uid, roomName); cErr != nil && cleanupErr == nil {
					cleanupErr = cErr
				}
			}
			if s.meetings != nil {
				info, err := s.meetings.TakeWithError(ctx, roomName)
				if err != nil {
					if !isNotFoundError(err) {
						s.rollbackWebhookEventDedup(ctx, eventID)
						return nil, err
					}
				} else if info != nil {
					clearUser(info.CreatorUserID)
					clearUser(info.DirectCallerUserID)
					clearUser(info.DirectCalleeUserID)
					for _, uid := range info.InviteeUserIDs {
						clearUser(uid)
					}
				}
			}
			if s.eventHub != nil {
				trackedUsers, tErr := s.eventHub.ListTrackedUsersForMeeting(ctx, roomName)
				if tErr != nil {
					if cleanupErr == nil {
						cleanupErr = tErr
					}
				} else {
					for _, uid := range trackedUsers {
						clearUser(uid)
					}
				}
			}
			if cleanupErr != nil {
				s.rollbackWebhookEventDedup(ctx, eventID)
				return nil, cleanupErr
			}
		}
		logger.FromContext(ctx, s.log).Debug("livekit webhook room_finished processed", zap.String("room", roomName))
		return &dto.LiveKitWebhookEventResp{Handled: true}, nil
	default:
		return &dto.LiveKitWebhookEventResp{Handled: false}, nil
	}
}

func buildDirectCallTitle(callerName, calleeName string) string {
	callerName = strings.TrimSpace(callerName)
	calleeName = strings.TrimSpace(calleeName)
	if callerName == "" {
		return "Quick Call"
	}
	if calleeName == "" {
		return callerName + "'s Call"
	}
	return callerName + " & " + calleeName
}
