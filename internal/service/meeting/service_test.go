// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package meeting

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	lklivekit "github.com/livekit/protocol/livekit"
	"github.com/prometheus/client_golang/prometheus/testutil"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
	agentsvc "github.com/a980374208/cohavora-server/internal/service/agent"
	"github.com/a980374208/cohavora-server/internal/service/auth"
	"github.com/a980374208/cohavora-server/internal/service/call"
	"github.com/a980374208/cohavora-server/internal/wire/meetingnotify"
)

var (
	_ auth.MeetingCleaner     = (*Service)(nil)
	_ call.CallMeetingCreator = (*Service)(nil)
	_ InviteCoordinator       = (*call.Service)(nil)
	_ userAgentRoomIndexer    = (*agentsvc.Service)(nil)
)

// --- In-memory test doubles ---

type fakeMeetingStore struct {
	mu          sync.Mutex
	items       map[string]*model.MeetingInfo
	seq         int64
	createErr   error
	updateErr   error
	deleteErr   error
	findVisErr  error
	nextIDErr   error
	createdSeqs []string
}

func newFakeMeetingStore() *fakeMeetingStore {
	return &fakeMeetingStore{
		items: make(map[string]*model.MeetingInfo),
	}
}

func cloneMeetingInfo(m *model.MeetingInfo) *model.MeetingInfo {
	if m == nil {
		return nil
	}
	cp := *m
	cp.E2EERequired = cloneBoolPtr(m.E2EERequired)
	if m.RepeatDayOfWeek != nil {
		cp.RepeatDayOfWeek = append([]int32(nil), m.RepeatDayOfWeek...)
	}
	if m.InviteeUserIDs != nil {
		cp.InviteeUserIDs = append([]string(nil), m.InviteeUserIDs...)
	}
	return &cp
}

func (f *fakeMeetingStore) Create(_ context.Context, meetings []*model.MeetingInfo) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return f.createErr
	}
	for _, m := range meetings {
		if m == nil || m.MeetingID == "" {
			return errs.ErrArgs.WrapMsg("meeting_id required")
		}
		if _, dup := f.items[m.MeetingID]; dup {
			return errs.ErrDuplicateKey.WrapMsg("duplicate meeting_id")
		}
		f.items[m.MeetingID] = cloneMeetingInfo(m)
		f.createdSeqs = append(f.createdSeqs, m.MeetingID)
	}
	return nil
}

func (f *fakeMeetingStore) Delete(_ context.Context, meetingID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteErr != nil {
		return f.deleteErr
	}
	delete(f.items, meetingID)
	return nil
}

func (f *fakeMeetingStore) TakeWithError(_ context.Context, meetingID string) (*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.items[meetingID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	return cloneMeetingInfo(m), nil
}

func (f *fakeMeetingStore) TakeCatalog(_ context.Context, meetingID string) (*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.items[meetingID]
	if !ok || m.MeetingType == model.MeetingTypeDirectCall {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	return cloneMeetingInfo(m), nil
}

func (f *fakeMeetingStore) FindByMeetingIDs(_ context.Context, meetingIDs []string) ([]*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*model.MeetingInfo
	for _, id := range meetingIDs {
		if m, ok := f.items[id]; ok {
			out = append(out, cloneMeetingInfo(m))
		}
	}
	return out, nil
}

func (f *fakeMeetingStore) FindByCreatorAndStatus(_ context.Context, creatorUserID string, statuses []string) ([]*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*model.MeetingInfo
	for _, m := range f.items {
		if m.MeetingType == model.MeetingTypeDirectCall || m.CreatorUserID != creatorUserID {
			continue
		}
		if len(statuses) > 0 && !slices.Contains(statuses, m.Status) {
			continue
		}
		out = append(out, cloneMeetingInfo(m))
	}
	return out, nil
}

func (f *fakeMeetingStore) FindVisibleMeetings(_ context.Context, userID string, statuses []string) ([]*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.findVisErr != nil {
		return nil, f.findVisErr
	}
	var out []*model.MeetingInfo
	for _, m := range f.items {
		if m.MeetingType == model.MeetingTypeDirectCall {
			continue
		}
		if m.CreatorUserID != userID && !slices.Contains(m.InviteeUserIDs, userID) {
			continue
		}
		if len(statuses) > 0 && !slices.Contains(statuses, m.Status) {
			continue
		}
		out = append(out, cloneMeetingInfo(m))
	}
	return out, nil
}

func (f *fakeMeetingStore) FindByStatus(_ context.Context, statuses []string) ([]*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*model.MeetingInfo
	for _, m := range f.items {
		if len(statuses) > 0 && !slices.Contains(statuses, m.Status) {
			continue
		}
		out = append(out, cloneMeetingInfo(m))
	}
	return out, nil
}

func (f *fakeMeetingStore) Update(_ context.Context, meetingID string, fields map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updateErr != nil {
		return f.updateErr
	}
	m, ok := f.items[meetingID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	for k, v := range fields {
		switch k {
		case "title":
			m.Title, _ = v.(string)
		case "scheduled_time":
			m.ScheduledTime, _ = v.(int64)
		case "meeting_duration":
			m.MeetingDuration, _ = v.(int64)
		case "password":
			m.Password, _ = v.(string)
		case "time_zone":
			m.TimeZone, _ = v.(string)
		case "status":
			m.Status, _ = v.(string)
		case "start_time":
			m.StartTime, _ = v.(int64)
		case "end_date":
			m.EndDate, _ = v.(int64)
		case "repeat_times":
			m.RepeatTimes, _ = v.(int32)
		case "repeat_type":
			m.RepeatType, _ = v.(string)
		case "uint_type":
			m.UintType, _ = v.(string)
		case "interval":
			m.Interval, _ = v.(int32)
		case "repeat_day_of_week":
			m.RepeatDayOfWeek, _ = v.([]int32)
		case "setting":
			m.Setting, _ = v.(string)
		case "invitee_user_ids":
			m.InviteeUserIDs, _ = v.([]string)
		case "meeting_type":
			m.MeetingType, _ = v.(string)
		}
	}
	return nil
}

func (f *fakeMeetingStore) UpdateIfStatus(ctx context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error) {
	f.mu.Lock()
	if f.updateErr != nil {
		err := f.updateErr
		f.mu.Unlock()
		return false, err
	}
	m, ok := f.items[meetingID]
	if !ok || m.Status != expectedStatus {
		f.mu.Unlock()
		return false, nil
	}
	f.mu.Unlock()
	if err := f.Update(ctx, meetingID, fields); err != nil {
		return false, err
	}
	return true, nil
}

func (f *fakeMeetingStore) NextMeetingID(_ context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextIDErr != nil {
		return "", f.nextIDErr
	}
	f.seq++
	return fmt.Sprintf("%09d", f.seq), nil
}

type fakeUserStore struct {
	mu    sync.Mutex
	users map[string]*model.User
}

func newFakeUserStore(users ...*model.User) *fakeUserStore {
	m := make(map[string]*model.User, len(users))
	for _, u := range users {
		if u != nil {
			m[u.UserID] = u
		}
	}
	return &fakeUserStore{users: m}
}

func (f *fakeUserStore) Create(_ context.Context, users []*model.User) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, u := range users {
		f.users[u.UserID] = u
	}
	return nil
}

func (f *fakeUserStore) FindByUserIDs(_ context.Context, userIDs []string) ([]*model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*model.User, 0, len(userIDs))
	for _, id := range userIDs {
		if u, ok := f.users[id]; ok {
			cp := *u
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (f *fakeUserStore) FindWithError(ctx context.Context, userIDs []string) ([]*model.User, error) {
	return f.FindByUserIDs(ctx, userIDs)
}
func (f *fakeUserStore) GetByAccount(_ context.Context, _ string) (*model.User, error) {
	return nil, errs.ErrRecordNotFound
}
func (f *fakeUserStore) FindByAccounts(_ context.Context, _ []string) ([]*model.User, error) {
	return nil, nil
}
func (f *fakeUserStore) TakeByExactIdentifier(_ context.Context, _ string) (*model.User, error) {
	return nil, errs.ErrRecordNotFound
}
func (f *fakeUserStore) SearchByPrefix(_ context.Context, _, _ string, _ []string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}
func (f *fakeUserStore) ListAll(_ context.Context, _ string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}
func (f *fakeUserStore) UpdateProfile(_ context.Context, _, _ string, _ map[string]any) error {
	return nil
}
func (f *fakeUserStore) UpdatePassword(_ context.Context, _, _, _ string) (int64, error) {
	return 0, nil
}
func (f *fakeUserStore) IncrementAuthEpoch(_ context.Context, _, _ string) (int64, error) {
	return 0, nil
}
func (f *fakeUserStore) UpdateStatusAndBumpEpoch(_ context.Context, _, _ string, _ int32) (int64, error) {
	return 0, nil
}
func (f *fakeUserStore) NextUserID(_ context.Context) (string, error) { return "00000001", nil }

type toggleCall struct {
	RoomID    string
	UserID    string
	MediaType string
	Mute      bool
}

type sentRoomDataCall struct {
	RoomID  string
	UserIDs *[]string
	Notify  *meetingnotify.NotifyMeetingData
	RawWire []byte
}

type fakeRoomState struct {
	sid               string
	meta              *dto.MeetingMetadata
	participants      map[string]*dto.ParticipantMetaData
	participantStates map[string]lklivekit.ParticipantInfo_State
	participantPerms  map[string]*lklivekit.ParticipantPermission
}

type issuedGrantCall struct {
	RoomID   string
	Identity string
	Grant    livekit.MediaPublishGrant
	ViaCreate bool
}

type permUpdateCall struct {
	RoomID string
	UserID string
	Grant  livekit.MediaPublishGrant
}

type mutedDisallowedCall struct {
	RoomID         string
	UserID         string
	AllowedSources []lklivekit.TrackSource
}

type fakeMeetingRTC struct {
	mu              sync.Mutex
	rooms           map[string]*fakeRoomState
	toggleCalls     []toggleCall
	toggleErrs      map[string]error // key: userID + ":" + mediaType or userID
	sentData        []sentRoomDataCall
	issuedGrants    []issuedGrantCall
	permUpdates     []permUpdateCall
	mutedDisallowed []mutedDisallowedCall
	updatePermErrs  map[string]error
	updatePermFails map[string]int
	closedRooms     []string
	removedUsers    []string // roomID + ":" + userID
	kickedUsers     []string // roomID + ":" + userID
	evictedUsers    []string // roomID + ":" + userID
	clearedBlocks   []string // roomID + ":" + userID
	kickErrs        map[string]error
	removeErrs      map[string]error
	createRoomErr        error
	joinTokenErr         error
	getAllErr            error
	roomExistsErr        error
	roomExistsCalls      int
	getAllRoomsCalls     int
	onRoomExists         func(roomID string)
	onGetAllRooms        func()
	onGetParticipants    func(roomID string)
	updateMetaErr        error
	updateMetaFailTimes  int
	updateMetaHook       func(info *dto.MeetingMetadata) error
	getParticipantsCalls       int
	getParticipantsErr         error
	getParticipantsErrByRoom   map[string]error
	getRoomDataErr             error
	updateMetaCount            int
	laggingParticipantCountMap map[string]bool
}

func newFakeMeetingRTC() *fakeMeetingRTC {
	return &fakeMeetingRTC{
		rooms:                      make(map[string]*fakeRoomState),
		toggleErrs:                 make(map[string]error),
		updatePermErrs:             make(map[string]error),
		updatePermFails:            make(map[string]int),
		kickErrs:                   make(map[string]error),
		removeErrs:                 make(map[string]error),
		laggingParticipantCountMap: make(map[string]bool),
	}
}

func (f *fakeMeetingRTC) seedRoom(roomID string, meta *dto.MeetingMetadata, participantIDs ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := &fakeRoomState{
		sid:               "RM_" + roomID,
		meta:              meta,
		participants:      make(map[string]*dto.ParticipantMetaData, len(participantIDs)),
		participantStates: make(map[string]lklivekit.ParticipantInfo_State, len(participantIDs)),
		participantPerms:  make(map[string]*lklivekit.ParticipantPermission, len(participantIDs)),
	}
	for _, id := range participantIDs {
		st.participants[id] = &dto.ParticipantMetaData{
			UserInfo: &dto.UserInfo{UserID: id, Nickname: "Nick_" + id},
		}
		st.participantStates[id] = lklivekit.ParticipantInfo_ACTIVE
	}
	f.rooms[roomID] = st
}

func (f *fakeMeetingRTC) GetJoinToken(_ context.Context, roomID, identity string, _ *dto.ParticipantMetaData, _ bool) (string, string, error) {
	f.mu.Lock()
	err := f.joinTokenErr
	f.mu.Unlock()
	if err != nil {
		return "", "", err
	}
	return "tok_" + roomID + "_" + identity, "ws://lk.test:17880", nil
}

func (f *fakeMeetingRTC) GetJoinTokenWithGrant(_ context.Context, roomID, identity string, _ *dto.ParticipantMetaData, grant livekit.MediaPublishGrant) (string, string, error) {
	f.mu.Lock()
	err := f.joinTokenErr
	if err == nil {
		f.issuedGrants = append(f.issuedGrants, issuedGrantCall{
			RoomID:   roomID,
			Identity: identity,
			Grant:    grant,
		})
	}
	f.mu.Unlock()
	if err != nil {
		return "", "", err
	}
	return "tok_" + roomID + "_" + identity, "ws://lk.test:17880", nil
}

func (f *fakeMeetingRTC) GetAgentJoinToken(_ context.Context, opts livekit.AgentTokenOptions) (string, string, int64, error) {
	return "agent_tok_" + opts.AgentIdentity, "ws://lk.test:17880", time.Now().Add(time.Hour).Unix(), nil
}

func (f *fakeMeetingRTC) ListOnlineAgents(_ context.Context, _ string) ([]livekit.OnlineAgentInfo, error) {
	return nil, nil
}

func (f *fakeMeetingRTC) CreateRoom(_ context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, participantMeta *dto.ParticipantMetaData) (string, string, string, error) {
	return f.CreateRoomWithGrant(context.Background(), roomID, identity, roomMeta, participantMeta, livekit.FullMediaPublishGrant())
}

func (f *fakeMeetingRTC) CreateRoomWithGrant(_ context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, participantMeta *dto.ParticipantMetaData, grant livekit.MediaPublishGrant) (string, string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createRoomErr != nil {
		return "", "", "", f.createRoomErr
	}
	st := &fakeRoomState{
		sid:               "RM_" + roomID,
		meta:              roomMeta,
		participants:      map[string]*dto.ParticipantMetaData{identity: participantMeta},
		participantStates: map[string]lklivekit.ParticipantInfo_State{identity: lklivekit.ParticipantInfo_ACTIVE},
		participantPerms:  make(map[string]*lklivekit.ParticipantPermission),
	}
	f.rooms[roomID] = st
	f.issuedGrants = append(f.issuedGrants, issuedGrantCall{
		RoomID:    roomID,
		Identity:  identity,
		Grant:     grant,
		ViaCreate: true,
	})
	return st.sid, "tok_" + roomID + "_" + identity, "ws://lk.test:17880", nil
}

func (f *fakeMeetingRTC) GetRoomData(_ context.Context, roomID string) (*dto.MeetingMetadata, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getRoomDataErr != nil {
		return nil, f.getRoomDataErr
	}
	st, ok := f.rooms[roomID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	raw, _ := json.Marshal(st.meta)
	var cp dto.MeetingMetadata
	_ = json.Unmarshal(raw, &cp)
	return &cp, nil
}

func (f *fakeMeetingRTC) GetAllRooms(_ context.Context) ([]*lklivekit.Room, error) {
	f.mu.Lock()
	f.getAllRoomsCalls++
	if f.getAllErr != nil {
		err := f.getAllErr
		f.mu.Unlock()
		return nil, err
	}
	hook := f.onGetAllRooms
	out := make([]*lklivekit.Room, 0, len(f.rooms))
	for name, st := range f.rooms {
		raw, _ := json.Marshal(st.meta)
		count := uint32(len(st.participants))
		if f.laggingParticipantCountMap[name] {
			count = 0
		}
		out = append(out, &lklivekit.Room{
			Sid:             st.sid,
			Name:            name,
			Metadata:        string(raw),
			NumParticipants: count,
		})
	}
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return out, nil
}

func (f *fakeMeetingRTC) GetRoom(_ context.Context, roomID string) (*lklivekit.Room, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.rooms[roomID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	raw, _ := json.Marshal(st.meta)
	return &lklivekit.Room{Sid: st.sid, Name: roomID, Metadata: string(raw)}, nil
}

func (f *fakeMeetingRTC) RoomExists(_ context.Context, roomID string) (string, error) {
	f.mu.Lock()
	f.roomExistsCalls++
	hook := f.onRoomExists
	f.mu.Unlock()
	if hook != nil {
		hook(roomID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.roomExistsErr != nil {
		return "", f.roomExistsErr
	}
	st, ok := f.rooms[roomID]
	if !ok {
		return "", errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	return st.sid, nil
}

func (f *fakeMeetingRTC) overwriteRoomMeta(roomID string, info *dto.MeetingMetadata) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.rooms[roomID]
	if !ok {
		return
	}
	raw, _ := json.Marshal(info)
	var cp dto.MeetingMetadata
	_ = json.Unmarshal(raw, &cp)
	st.meta = &cp
}

func (f *fakeMeetingRTC) UpdateMetadata(_ context.Context, info *dto.MeetingMetadata) error {
	f.mu.Lock()
	hook := f.updateMetaHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(info); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updateMetaFailTimes > 0 {
		f.updateMetaFailTimes--
		if f.updateMetaErr != nil {
			return f.updateMetaErr
		}
		return errors.New("transient metadata sync failure")
	}
	if f.updateMetaErr != nil {
		return f.updateMetaErr
	}
	if info == nil || info.Detail == nil || info.Detail.Info == nil || info.Detail.Info.SystemGenerated == nil {
		return errs.ErrArgs.WrapMsg("missing meetingID")
	}
	roomID := info.Detail.Info.SystemGenerated.MeetingID
	st, ok := f.rooms[roomID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	raw, _ := json.Marshal(info)
	var cp dto.MeetingMetadata
	_ = json.Unmarshal(raw, &cp)
	st.meta = &cp
	f.updateMetaCount++
	return nil
}

func (f *fakeMeetingRTC) CloseRoom(_ context.Context, roomID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closedRooms = append(f.closedRooms, roomID)
	if _, ok := f.rooms[roomID]; !ok {
		return errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	delete(f.rooms, roomID)
	return nil
}

func (f *fakeMeetingRTC) RemoveParticipant(_ context.Context, roomID, userID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.removeErrs[userID]; ok {
		return err
	}
	st, ok := f.rooms[roomID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	if _, exists := st.participants[userID]; !exists {
		return errs.ErrRecordNotFound.WrapMsg("participant does not exist")
	}
	delete(st.participants, userID)
	f.removedUsers = append(f.removedUsers, roomID+":"+userID)
	return nil
}

func (f *fakeMeetingRTC) KickParticipant(_ context.Context, roomID, identity string) error {
	f.mu.Lock()
	if err, ok := f.kickErrs[identity]; ok {
		f.mu.Unlock()
		return err
	}
	f.kickedUsers = append(f.kickedUsers, roomID+":"+identity)
	f.mu.Unlock()
	return f.RemoveParticipant(context.Background(), roomID, identity)
}

func (f *fakeMeetingRTC) EvictParticipantSession(_ context.Context, roomID, identity string) error {
	f.mu.Lock()
	f.evictedUsers = append(f.evictedUsers, roomID+":"+identity)
	f.mu.Unlock()
	if err := f.RemoveParticipant(context.Background(), roomID, identity); err != nil && !isNotFoundError(err) {
		return err
	}
	return nil
}

func (f *fakeMeetingRTC) ClearParticipantBlock(_ context.Context, roomID, identity string) error {
	f.mu.Lock()
	f.clearedBlocks = append(f.clearedBlocks, roomID+":"+identity)
	f.mu.Unlock()
	return nil
}

func (f *fakeMeetingRTC) InvitationAdmissionVersion(_ context.Context, _, _ string) (string, error) {
	return "v1", nil
}

func (f *fakeMeetingRTC) GetInvitedJoinToken(_ context.Context, roomID, identity string, meta *dto.ParticipantMetaData, _ string) (string, string, error) {
	return f.GetJoinToken(context.Background(), roomID, identity, meta, false)
}

func (f *fakeMeetingRTC) GetInvitedJoinTokenWithGrant(_ context.Context, roomID, identity string, meta *dto.ParticipantMetaData, _ string, grant livekit.MediaPublishGrant) (string, string, error) {
	return f.GetJoinTokenWithGrant(context.Background(), roomID, identity, meta, grant)
}

func (f *fakeMeetingRTC) UpdateParticipantPermission(_ context.Context, roomID, userID string, grant livekit.MediaPublishGrant) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.updatePermFails[userID]; n > 0 {
		f.updatePermFails[userID] = n - 1
		if err := f.updatePermErrs[userID]; err != nil {
			return err
		}
		return errors.New("transient permission update failure")
	}
	if err := f.updatePermErrs[userID]; err != nil {
		return err
	}
	st, ok := f.rooms[roomID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	if _, exists := st.participants[userID]; !exists {
		return errs.ErrRecordNotFound.WrapMsg("participant does not exist")
	}
	canPublish, canPublishData, sources := livekit.EffectiveMediaGrant(grant)
	if st.participantPerms == nil {
		st.participantPerms = make(map[string]*lklivekit.ParticipantPermission)
	}
	st.participantPerms[userID] = &lklivekit.ParticipantPermission{
		CanSubscribe:      true,
		CanPublish:        canPublish,
		CanPublishData:    canPublishData,
		CanPublishSources: sources,
		CanUpdateMetadata: false,
	}
	f.permUpdates = append(f.permUpdates, permUpdateCall{RoomID: roomID, UserID: userID, Grant: grant})
	return nil
}

func (f *fakeMeetingRTC) MuteDisallowedParticipantTracks(_ context.Context, roomID, userID string, allowedSources []lklivekit.TrackSource) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutedDisallowed = append(f.mutedDisallowed, mutedDisallowedCall{
		RoomID:         roomID,
		UserID:         userID,
		AllowedSources: append([]lklivekit.TrackSource(nil), allowedSources...),
	})
	return nil
}

func (f *fakeMeetingRTC) ToggleMediaStream(_ context.Context, roomID, userID, mediaType string, mute bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.toggleCalls = append(f.toggleCalls, toggleCall{
		RoomID:    roomID,
		UserID:    userID,
		MediaType: mediaType,
		Mute:      mute,
	})
	if err, ok := f.toggleErrs[userID+":"+mediaType]; ok {
		return err
	}
	if err, ok := f.toggleErrs[userID]; ok {
		return err
	}
	return nil
}

func (f *fakeMeetingRTC) SendRoomData(_ context.Context, roomID string, userIDs *[]string, notify *meetingnotify.NotifyMeetingData) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var targets *[]string
	if userIDs != nil {
		cp := append([]string(nil), (*userIDs)...)
		targets = &cp
	}
	raw, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(notify)
	cloned := proto.Clone(notify).(*meetingnotify.NotifyMeetingData)
	f.sentData = append(f.sentData, sentRoomDataCall{
		RoomID:  roomID,
		UserIDs: targets,
		Notify:  cloned,
		RawWire: raw,
	})
	return nil
}

func (f *fakeMeetingRTC) ListParticipants(_ context.Context, roomID string) ([]*lklivekit.ParticipantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.rooms[roomID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	out := make([]*lklivekit.ParticipantInfo, 0, len(st.participants))
	for id := range st.participants {
		state := lklivekit.ParticipantInfo_ACTIVE
		if st.participantStates != nil {
			if s, ok := st.participantStates[id]; ok {
				state = s
			}
		}
		var perm *lklivekit.ParticipantPermission
		if st.participantPerms != nil {
			perm = st.participantPerms[id]
		}
		out = append(out, &lklivekit.ParticipantInfo{
			Identity:   id,
			State:      state,
			Permission: perm,
		})
	}
	return out, nil
}

func (f *fakeMeetingRTC) GetParticipantUserIDs(_ context.Context, roomID string) ([]string, error) {
	f.mu.Lock()
	f.getParticipantsCalls++
	hook := f.onGetParticipants
	err := f.getParticipantsErr
	if err == nil && f.getParticipantsErrByRoom != nil {
		err = f.getParticipantsErrByRoom[roomID]
	}
	var out []string
	var missing bool
	if err == nil {
		st, ok := f.rooms[roomID]
		if !ok {
			missing = true
		} else {
			out = make([]string, 0, len(st.participants))
			for id := range st.participants {
				out = append(out, id)
			}
		}
	}
	f.mu.Unlock()
	if hook != nil {
		hook(roomID)
	}
	if err != nil {
		return nil, err
	}
	if missing {
		return nil, errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	return out, nil
}

func (f *fakeMeetingRTC) UpdateParticipantData(_ context.Context, data *dto.ParticipantMetaData, roomID, userID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.rooms[roomID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	if _, exists := st.participants[userID]; !exists {
		return errs.ErrRecordNotFound.WrapMsg("participant does not exist")
	}
	cp := *data
	if data.UserInfo != nil {
		u := *data.UserInfo
		cp.UserInfo = &u
	}
	st.participants[userID] = &cp
	return nil
}

func (f *fakeMeetingRTC) GetParticipantMetaData(_ context.Context, roomID, userID string) (*dto.ParticipantMetaData, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.rooms[roomID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("room does not exist")
	}
	pm, exists := st.participants[userID]
	if !exists {
		return nil, errs.ErrRecordNotFound.WrapMsg("participant does not exist")
	}
	cp := *pm
	if pm.UserInfo != nil {
		u := *pm.UserInfo
		cp.UserInfo = &u
	}
	return &cp, nil
}

type fakeInvites struct {
	mu                 sync.Mutex
	meetings           *fakeMeetingStore
	canceledInvites    []string // meetingID + ":" + userID
	setInviteesCalls   []*dto.SetMeetingInviteesReq
	batchResult        map[string][]string
	clearedAllUsers    []string
	clearedDeviceCalls []string // userID + ":" + joined(deviceIDs)
}

func (f *fakeInvites) CancelPendingMeetingInvite(_ context.Context, meetingID, userID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.canceledInvites = append(f.canceledInvites, meetingID+":"+userID)
	return nil
}

func (f *fakeInvites) SetMeetingInvitees(ctx context.Context, req *dto.SetMeetingInviteesReq) (*dto.SetMeetingInviteesResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setInviteesCalls = append(f.setInviteesCalls, req)
	if f.meetings != nil {
		_ = f.meetings.Update(ctx, req.MeetingID, map[string]any{"invitee_user_ids": append([]string(nil), req.InviteeUserIDs...)})
	}
	return &dto.SetMeetingInviteesResp{
		MeetingID:      req.MeetingID,
		InviteeUserIDs: append([]string(nil), req.InviteeUserIDs...),
	}, nil
}

func (f *fakeInvites) GetMeetingInviteesBatch(_ context.Context, req *dto.GetMeetingInviteesBatchReq) (*dto.GetMeetingInviteesBatchResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string][]string)
	for _, id := range req.MeetingIDs {
		if invs, ok := f.batchResult[id]; ok {
			out[id] = append([]string(nil), invs...)
		}
	}
	return &dto.GetMeetingInviteesBatchResp{Invitees: out}, nil
}

func (f *fakeInvites) ClearUserPushTokens(_ context.Context, userID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clearedAllUsers = append(f.clearedAllUsers, userID)
}

func (f *fakeInvites) ClearUserDevicePushTokens(_ context.Context, userID string, deviceIDs []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clearedDeviceCalls = append(f.clearedDeviceCalls, userID+":"+strings.Join(deviceIDs, ","))
}

// memMeetingRedis is an in-memory UniversalClient supporting Get, Set, SetNX, Del, Eval/EvalSha, Publish, and Pipeline.
type memMeetingRedis struct {
	goredis.UniversalClient
	mu      sync.Mutex
	kv      map[string]string
	hashes  map[string]map[string]string
	sets    map[string]map[string]struct{}
	ttls    map[string]time.Duration
	pubLog  []string
	setErr  error
	setNXFn func(key string)
}

func newMemMeetingRedis() *memMeetingRedis {
	return &memMeetingRedis{
		kv:     make(map[string]string),
		hashes: make(map[string]map[string]string),
		sets:   make(map[string]map[string]struct{}),
		ttls:   make(map[string]time.Duration),
	}
}

func (m *memMeetingRedis) HSet(_ context.Context, key string, values ...any) *goredis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.hashes[key] == nil {
		m.hashes[key] = make(map[string]string)
	}
	var added int64
	for i := 0; i+1 < len(values); i += 2 {
		f := fmt.Sprint(values[i])
		v := fmt.Sprint(values[i+1])
		if _, exists := m.hashes[key][f]; !exists {
			added++
		}
		m.hashes[key][f] = v
	}
	return goredis.NewIntResult(added, nil)
}

func (m *memMeetingRedis) HSetNX(_ context.Context, key, field string, value any) *goredis.BoolCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.hashes[key] == nil {
		m.hashes[key] = make(map[string]string)
	}
	if _, exists := m.hashes[key][field]; exists {
		return goredis.NewBoolResult(false, nil)
	}
	m.hashes[key][field] = fmt.Sprint(value)
	return goredis.NewBoolResult(true, nil)
}

func (m *memMeetingRedis) HGet(_ context.Context, key, field string) *goredis.StringCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if h := m.hashes[key]; h != nil {
		if v, exists := h[field]; exists {
			return goredis.NewStringResult(v, nil)
		}
	}
	return goredis.NewStringResult("", goredis.Nil)
}

func (m *memMeetingRedis) HDel(_ context.Context, key string, fields ...string) *goredis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.hashes[key]
	if h == nil {
		return goredis.NewIntResult(0, nil)
	}
	var n int64
	for _, f := range fields {
		if _, exists := h[f]; exists {
			delete(h, f)
			n++
		}
	}
	if len(h) == 0 {
		delete(m.hashes, key)
		delete(m.ttls, key)
	}
	return goredis.NewIntResult(n, nil)
}

func (m *memMeetingRedis) HGetAll(_ context.Context, key string) *goredis.MapStringStringCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]string)
	for k, v := range m.hashes[key] {
		out[k] = v
	}
	return goredis.NewMapStringStringResult(out, nil)
}

func (m *memMeetingRedis) SAdd(_ context.Context, key string, members ...any) *goredis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sets == nil {
		m.sets = make(map[string]map[string]struct{})
	}
	if m.sets[key] == nil {
		m.sets[key] = make(map[string]struct{})
	}
	var added int64
	for _, item := range members {
		s := fmt.Sprint(item)
		if _, exists := m.sets[key][s]; !exists {
			m.sets[key][s] = struct{}{}
			added++
		}
	}
	return goredis.NewIntResult(added, nil)
}

func (m *memMeetingRedis) SRem(_ context.Context, key string, members ...any) *goredis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.sets[key]
	if st == nil {
		return goredis.NewIntResult(0, nil)
	}
	var removed int64
	for _, item := range members {
		s := fmt.Sprint(item)
		if _, exists := st[s]; exists {
			delete(st, s)
			removed++
		}
	}
	if len(st) == 0 {
		delete(m.sets, key)
		delete(m.ttls, key)
	}
	return goredis.NewIntResult(removed, nil)
}

func (m *memMeetingRedis) SMembers(_ context.Context, key string) *goredis.StringSliceCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.sets[key]
	out := make([]string, 0, len(st))
	for item := range st {
		out = append(out, item)
	}
	return goredis.NewStringSliceResult(out, nil)
}

func (m *memMeetingRedis) Expire(_ context.Context, key string, expiration time.Duration) *goredis.BoolCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.kv[key]; !ok {
		if len(m.hashes[key]) == 0 && len(m.sets[key]) == 0 {
			return goredis.NewBoolResult(false, nil)
		}
	}
	m.ttls[key] = expiration
	return goredis.NewBoolResult(true, nil)
}

func (m *memMeetingRedis) Get(_ context.Context, key string) *goredis.StringCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.kv[key]
	if !ok {
		return goredis.NewStringResult("", goredis.Nil)
	}
	return goredis.NewStringResult(v, nil)
}

func (m *memMeetingRedis) Set(_ context.Context, key string, value any, expiration time.Duration) *goredis.StatusCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.setErr != nil {
		return goredis.NewStatusResult("", m.setErr)
	}
	m.kv[key] = fmt.Sprint(value)
	m.ttls[key] = expiration
	return goredis.NewStatusResult("OK", nil)
}

func (m *memMeetingRedis) SetNX(_ context.Context, key string, value any, expiration time.Duration) *goredis.BoolCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.setNXFn != nil {
		m.setNXFn(key)
	}
	if _, exists := m.kv[key]; exists {
		return goredis.NewBoolResult(false, nil)
	}
	m.kv[key] = fmt.Sprint(value)
	m.ttls[key] = expiration
	return goredis.NewBoolResult(true, nil)
}

func (m *memMeetingRedis) Del(_ context.Context, keys ...string) *goredis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, k := range keys {
		deleted := false
		if _, ok := m.kv[k]; ok {
			delete(m.kv, k)
			deleted = true
		}
		if _, ok := m.hashes[k]; ok {
			delete(m.hashes, k)
			deleted = true
		}
		if _, ok := m.sets[k]; ok {
			delete(m.sets, k)
			deleted = true
		}
		if deleted {
			delete(m.ttls, k)
			n++
		}
	}
	return goredis.NewIntResult(n, nil)
}

func (m *memMeetingRedis) Exists(_ context.Context, keys ...string) *goredis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, k := range keys {
		if _, ok := m.kv[k]; ok {
			n++
			continue
		}
		if len(m.hashes[k]) > 0 {
			n++
			continue
		}
		if len(m.sets[k]) > 0 {
			n++
		}
	}
	return goredis.NewIntResult(n, nil)
}

type fakeRedisErr string

func (e fakeRedisErr) Error() string { return string(e) }
func (fakeRedisErr) RedisError()     {}

func (m *memMeetingRedis) EvalSha(_ context.Context, _ string, _ []string, _ ...any) *goredis.Cmd {
	return goredis.NewCmdResult(nil, fakeRedisErr("NOSCRIPT No matching script"))
}

func (m *memMeetingRedis) Eval(_ context.Context, script string, keys []string, args ...any) *goredis.Cmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(keys) == 3 && len(args) >= 3 && strings.Contains(script, "local sessKey = KEYS[3]") {
		if _, busy1 := m.kv[keys[0]]; busy1 {
			return goredis.NewCmdResult(int64(0), nil)
		}
		if _, busy2 := m.kv[keys[1]]; busy2 {
			return goredis.NewCmdResult(int64(0), nil)
		}
		ttlSec, _ := strconv.ParseInt(fmt.Sprint(args[2]), 10, 64)
		m.kv[keys[0]] = fmt.Sprint(args[0])
		m.kv[keys[1]] = fmt.Sprint(args[0])
		m.kv[keys[2]] = fmt.Sprint(args[1])
		if ttlSec > 0 {
			d := time.Duration(ttlSec) * time.Second
			m.ttls[keys[0]], m.ttls[keys[1]], m.ttls[keys[2]] = d, d, d
		}
		return goredis.NewCmdResult(int64(1), nil)
	}
	if len(keys) == 2 && len(args) >= 3 && strings.Contains(script, "local calleeLock = KEYS[1]") {
		if _, busy := m.kv[keys[0]]; busy {
			return goredis.NewCmdResult(int64(0), nil)
		}
		ttlSec, _ := strconv.ParseInt(fmt.Sprint(args[2]), 10, 64)
		m.kv[keys[0]] = fmt.Sprint(args[0])
		m.kv[keys[1]] = fmt.Sprint(args[1])
		if ttlSec > 0 {
			d := time.Duration(ttlSec) * time.Second
			m.ttls[keys[0]], m.ttls[keys[1]] = d, d
		}
		return goredis.NewCmdResult(int64(1), nil)
	}
	if len(keys) >= 3 && len(args) >= 4 && strings.Contains(script, "sess.acceptedSessionID") {
		raw, ok := m.kv[keys[0]]
		if !ok {
			return goredis.NewCmdResult([]any{int64(0), "not_found"}, nil)
		}
		var sess map[string]any
		if err := json.Unmarshal([]byte(raw), &sess); err != nil {
			return goredis.NewCmdResult([]any{int64(0), "decode_error"}, nil)
		}
		if curState, _ := sess["state"].(string); curState != fmt.Sprint(args[3]) {
			return goredis.NewCmdResult([]any{int64(0), curState}, nil)
		}
		targetState := fmt.Sprint(args[1])
		sessIDArg := fmt.Sprint(args[2])
		callID, _ := sess["callID"].(string)
		sess["state"] = targetState
		if targetState == "accepted" && sessIDArg != "" {
			sess["acceptedSessionID"] = sessIDArg
		}
		encoded, _ := json.Marshal(sess)
		m.kv[keys[0]] = string(encoded)
		m.ttls[keys[0]] = 30 * time.Second
		if keys[1] != keys[0] && m.kv[keys[1]] == callID {
			delete(m.kv, keys[1])
			delete(m.ttls, keys[1])
		}
		if m.kv[keys[2]] == callID {
			delete(m.kv, keys[2])
			delete(m.ttls, keys[2])
		}
		return goredis.NewCmdResult([]any{int64(1), string(encoded)}, nil)
	}
	if len(keys) == 2 && len(args) >= 1 && strings.Contains(script, "redis.call(\"SET\", KEYS[2], \"1\"") {
		cur, ok := m.kv[keys[0]]
		if !ok {
			return goredis.NewCmdResult(int64(0), nil)
		}
		arg := fmt.Sprint(args[0])
		if arg != "" && cur != arg {
			return goredis.NewCmdResult(int64(0), nil)
		}
		delete(m.kv, keys[0])
		delete(m.ttls, keys[0])
		m.kv[keys[1]] = "1"
		if len(args) >= 2 {
			sec, _ := strconv.ParseInt(fmt.Sprint(args[1]), 10, 64)
			if sec > 0 {
				m.ttls[keys[1]] = time.Duration(sec) * time.Second
			}
		}
		return goredis.NewCmdResult(int64(1), nil)
	}
	if len(keys) == 1 && len(args) >= 2 && strings.Contains(script, `redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))`) {
		cur, ok := m.kv[keys[0]]
		if !ok {
			return goredis.NewCmdResult(int64(0), nil)
		}
		target := fmt.Sprint(args[0])
		if target == "" || cur == target {
			sec, _ := strconv.ParseInt(fmt.Sprint(args[1]), 10, 64)
			m.ttls[keys[0]] = time.Duration(sec) * time.Second
			return goredis.NewCmdResult(int64(1), nil)
		}
		return goredis.NewCmdResult(int64(0), nil)
	}
	if len(keys) == 1 && len(args) >= 2 && strings.Contains(script, `redis.call("HDEL", KEYS[1], ARGV[1])`) {
		h := m.hashes[keys[0]]
		field := fmt.Sprint(args[0])
		raw, ok := h[field]
		if !ok {
			return goredis.NewCmdResult(int64(0), nil)
		}
		expected := fmt.Sprint(args[1])
		base := raw
		if tailIdx := strings.LastIndex(base, "|"); tailIdx > 0 && tailIdx < len(base)-1 {
			tail := base[tailIdx+1:]
			if len(tail) >= 2 && tail[0] == 'e' {
				isHex := true
				for i := 1; i < len(tail); i++ {
					c := tail[i]
					if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
						isHex = false
						break
					}
				}
				if isHex {
					base = base[:tailIdx]
				}
			}
		}
		idx := strings.LastIndex(base, "|")
		mid := ""
		parsed := false
		if idx > 0 && idx < len(base)-1 {
			if _, perr := strconv.ParseInt(base[idx+1:], 10, 64); perr == nil {
				mid = base[:idx]
				parsed = true
			}
		}
		if expected != "" && parsed && mid != expected {
			return goredis.NewCmdResult(int64(0), nil)
		}
		if len(args) >= 3 {
			expectedRaw := fmt.Sprint(args[2])
			if expectedRaw != "" && raw != expectedRaw {
				return goredis.NewCmdResult(int64(0), nil)
			}
		}
		delete(h, field)
		return goredis.NewCmdResult(int64(1), nil)
	}
	if len(keys) == 1 && len(args) >= 1 {
		cur, ok := m.kv[keys[0]]
		if !ok {
			return goredis.NewCmdResult(int64(0), nil)
		}
		arg := fmt.Sprint(args[0])
		if strings.Contains(script, "data.session.callID") {
			var data map[string]any
			if err := json.Unmarshal([]byte(cur), &data); err != nil {
				return goredis.NewCmdResult(int64(0), nil)
			}
			got := ""
			if sess, ok := data["session"].(map[string]any); ok {
				got, _ = sess["callID"].(string)
			}
			if got == "" {
				got, _ = data["callID"].(string)
			}
			if got != "" && got == arg {
				delete(m.kv, keys[0])
				delete(m.ttls, keys[0])
				return goredis.NewCmdResult(int64(1), nil)
			}
			return goredis.NewCmdResult(int64(0), nil)
		}
		if strings.Contains(script, "data.session.meetingID") {
			if arg == "" {
				delete(m.kv, keys[0])
				delete(m.ttls, keys[0])
				return goredis.NewCmdResult(int64(1), nil)
			}
			var data map[string]any
			if err := json.Unmarshal([]byte(cur), &data); err != nil {
				return goredis.NewCmdResult(int64(0), nil)
			}
			got := ""
			if sess, ok := data["session"].(map[string]any); ok {
				got, _ = sess["meetingID"].(string)
			}
			if got == "" {
				if lk, ok := data["liveKit"].(map[string]any); ok {
					got, _ = lk["meetingID"].(string)
				}
			}
			if got == arg {
				delete(m.kv, keys[0])
				delete(m.ttls, keys[0])
				return goredis.NewCmdResult(int64(1), nil)
			}
			return goredis.NewCmdResult(int64(0), nil)
		}
		if arg != "" && cur != arg {
			return goredis.NewCmdResult(int64(0), nil)
		}
		if strings.Contains(script, "PEXPIRE") && len(args) >= 2 {
			ms, _ := strconv.ParseInt(fmt.Sprint(args[1]), 10, 64)
			m.ttls[keys[0]] = time.Duration(ms) * time.Millisecond
			return goredis.NewCmdResult(int64(1), nil)
		}
		delete(m.kv, keys[0])
		delete(m.ttls, keys[0])
		return goredis.NewCmdResult(int64(1), nil)
	}
	return goredis.NewCmdResult(int64(0), nil)
}

func (m *memMeetingRedis) Publish(_ context.Context, channel string, message any) *goredis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pubLog = append(m.pubLog, channel+":"+fmt.Sprint(message))
	return goredis.NewIntResult(1, nil)
}

func (m *memMeetingRedis) Pipeline() goredis.Pipeliner {
	return &memMeetingPipeline{parent: m}
}

type memMeetingPipeline struct {
	goredis.Pipeliner
	parent *memMeetingRedis
	cmds   []func()
}

func (p *memMeetingPipeline) HGetAll(_ context.Context, key string) *goredis.MapStringStringCmd {
	cmd := goredis.NewMapStringStringResult(map[string]string{}, nil)
	p.cmds = append(p.cmds, func() {
		p.parent.mu.Lock()
		out := make(map[string]string)
		for k, v := range p.parent.hashes[key] {
			out[k] = v
		}
		p.parent.mu.Unlock()
		cmd.SetVal(out)
	})
	return cmd
}

func (p *memMeetingPipeline) Get(_ context.Context, key string) *goredis.StringCmd {
	cmd := &goredis.StringCmd{}
	p.cmds = append(p.cmds, func() {
		p.parent.mu.Lock()
		v, ok := p.parent.kv[key]
		p.parent.mu.Unlock()
		if ok {
			cmd.SetVal(v)
		} else {
			cmd.SetErr(goredis.Nil)
		}
	})
	return cmd
}

func (p *memMeetingPipeline) Set(_ context.Context, key string, value any, expiration time.Duration) *goredis.StatusCmd {
	cmd := goredis.NewStatusResult("OK", nil)
	p.cmds = append(p.cmds, func() {
		p.parent.mu.Lock()
		p.parent.kv[key] = fmt.Sprint(value)
		p.parent.ttls[key] = expiration
		p.parent.mu.Unlock()
	})
	return cmd
}

func (p *memMeetingPipeline) Del(_ context.Context, keys ...string) *goredis.IntCmd {
	cmd := &goredis.IntCmd{}
	copied := append([]string(nil), keys...)
	p.cmds = append(p.cmds, func() {
		p.parent.mu.Lock()
		var n int64
		for _, k := range copied {
			if _, ok := p.parent.kv[k]; ok {
				delete(p.parent.kv, k)
				delete(p.parent.ttls, k)
				n++
			}
		}
		p.parent.mu.Unlock()
		cmd.SetVal(n)
	})
	return cmd
}

func (p *memMeetingPipeline) Exec(_ context.Context) ([]goredis.Cmder, error) {
	for _, fn := range p.cmds {
		fn()
	}
	return nil, nil
}

func ctxWithUserAndSession(userID, sessionID string) context.Context {
	return reqctx.WithContext(context.Background(), reqctx.RequestContext{
		OperationID: "op_test",
		UserID:      userID,
		SessionID:   sessionID,
	})
}

func newTestMeetingEnv(t *testing.T) (*Service, *fakeMeetingStore, *fakeUserStore, *fakeMeetingRTC, *memMeetingRedis, *fakeInvites, *metrics.Registry) {
	t.Helper()
	meetings := newFakeMeetingStore()
	users := newFakeUserStore(
		&model.User{UserID: "host", Nickname: "HostUser", Account: "host_acc"},
		&model.User{UserID: "cohost", Nickname: "CoHostUser", Account: "cohost_acc"},
		&model.User{UserID: "member", Nickname: "MemberUser", Account: "member_acc"},
		&model.User{UserID: "outsider", Nickname: "OutsiderUser", Account: "outsider_acc"},
	)
	rtc := newFakeMeetingRTC()
	rdb := newMemMeetingRedis()
	inv := &fakeInvites{meetings: meetings}
	reg := metrics.NewRegistry()

	svc := NewService(Options{
		Meetings:           meetings,
		Users:              users,
		RTC:                rtc,
		Admission:          rtc,
		Redis:              rdb,
		EventHub:           events.NewHub(rdb),
		Invites:            inv,
		TargetSessionIDsFn: targetSessionsFromTestCtx,
		TargetDeviceIDsFn:  targetDevicesFromTestCtx,
		Metrics:            reg,
	})
	return svc, meetings, users, rtc, rdb, inv, reg
}

type testTargetSessKey struct{}
type testTargetDevKey struct{}

func withTestTargetSessions(ctx context.Context, sids []string) context.Context {
	return context.WithValue(ctx, testTargetSessKey{}, sids)
}
func targetSessionsFromTestCtx(ctx context.Context) []string {
	v, _ := ctx.Value(testTargetSessKey{}).([]string)
	return v
}
func withTestTargetDevices(ctx context.Context, dids []string) context.Context {
	return context.WithValue(ctx, testTargetDevKey{}, dids)
}
func targetDevicesFromTestCtx(ctx context.Context) []string {
	v, _ := ctx.Value(testTargetDevKey{}).([]string)
	return v
}

// --- Required Named Tests ---

func TestPartialStreamOperationDoesNotMuteUnspecifiedTrack(t *testing.T) {
	// 8 sub-cases: 4 single-track SetPersonalMeetingSettings + 4 single-track OperateRoomAllStream.
	// Verifies unspecified track is NEVER toggled/muted, PersonalData preserves it,
	// and emitted StreamOperateData protobuf leaves unspecified BoolValue nil on the wire.
	type streamCase struct {
		name        string
		isRoomAll   bool
		disallow    bool
		cam         *dto.FlexBool
		mic         *dto.FlexBool
		wantCalls   int
		wantTrack   string
		wantMute    bool
		wantWireHex string
	}

	cases := []streamCase{
		{
			name:        "personal_cam_false_leaves_mic_untouched",
			isRoomAll:   false,
			cam:         dto.BoolPtr(false),
			mic:         nil,
			wantCalls:   1,
			wantTrack:   livekit.VideoTrack,
			wantMute:    true,
			wantWireHex: "0a04686f7374120c0a0a0a066d656d6265721200",
		},
		{
			name:        "personal_cam_true_requests_without_sfu_unmute",
			isRoomAll:   false,
			cam:         dto.BoolPtr(true),
			mic:         nil,
			wantCalls:   0,
			wantWireHex: "0a04686f7374120e0a0c0a066d656d62657212020801",
		},
		{
			name:        "personal_mic_false_leaves_cam_untouched",
			isRoomAll:   false,
			cam:         nil,
			mic:         dto.BoolPtr(false),
			wantCalls:   1,
			wantTrack:   livekit.AudioTrack,
			wantMute:    true,
			wantWireHex: "0a04686f7374120c0a0a0a066d656d6265721a00",
		},
		{
			name:        "personal_mic_true_requests_without_sfu_unmute",
			isRoomAll:   false,
			cam:         nil,
			mic:         dto.BoolPtr(true),
			wantCalls:   0,
			wantWireHex: "0a04686f7374120e0a0c0a066d656d6265721a020801",
		},
		{
			name:        "personal_room_disallows_cam_enforces_mute",
			isRoomAll:   false,
			disallow:    true,
			cam:         dto.BoolPtr(true),
			mic:         nil,
			wantCalls:   1,
			wantTrack:   livekit.VideoTrack,
			wantMute:    true,
			wantWireHex: "0a04686f7374120e0a0c0a066d656d62657212020801",
		},
		{
			name:        "personal_room_disallows_mic_enforces_mute",
			isRoomAll:   false,
			disallow:    true,
			cam:         nil,
			mic:         dto.BoolPtr(true),
			wantCalls:   1,
			wantTrack:   livekit.AudioTrack,
			wantMute:    true,
			wantWireHex: "0a04686f7374120e0a0c0a066d656d6265721a020801",
		},
		{
			name:        "room_all_cam_false_leaves_mic_untouched",
			isRoomAll:   true,
			cam:         dto.BoolPtr(false),
			mic:         nil,
			wantCalls:   1,
			wantTrack:   livekit.VideoTrack,
			wantMute:    true,
			wantWireHex: "0a04686f7374120c0a0a0a066d656d6265721200",
		},
		{
			name:        "room_all_cam_true_requests_without_sfu_unmute",
			isRoomAll:   true,
			cam:         dto.BoolPtr(true),
			mic:         nil,
			wantCalls:   0,
			wantWireHex: "0a04686f7374120e0a0c0a066d656d62657212020801",
		},
		{
			name:        "room_all_mic_false_leaves_cam_untouched",
			isRoomAll:   true,
			cam:         nil,
			mic:         dto.BoolPtr(false),
			wantCalls:   1,
			wantTrack:   livekit.AudioTrack,
			wantMute:    true,
			wantWireHex: "0a04686f7374120c0a0a0a066d656d6265721a00",
		},
		{
			name:        "room_all_mic_true_requests_without_sfu_unmute",
			isRoomAll:   true,
			cam:         nil,
			mic:         dto.BoolPtr(true),
			wantCalls:   0,
			wantWireHex: "0a04686f7374120e0a0c0a066d656d6265721a020801",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
			const meetingID = "000000101"

			// Room defaults intentionally disable both on join so any inference bug would overwrite preserved true values.
			settingRaw, _ := json.Marshal(&dto.MeetingSetting{
				DisableCameraOnJoin:             true,
				DisableMicrophoneOnJoin:         true,
				CanParticipantsEnableCamera:     !tc.disallow,
				CanParticipantsUnmuteMicrophone: !tc.disallow,
			})
			_ = meetings.Create(context.Background(), []*model.MeetingInfo{{
				MeetingID:     meetingID,
				CreatorUserID: "host",
				Status:        model.MeetingStatusInProgress,
				Setting:       string(settingRaw),
			}})

			rtc.seedRoom(meetingID, &dto.MeetingMetadata{
				Detail: &dto.MeetingInfoSetting{
					Info: &dto.MeetingInfo{
						SystemGenerated: &dto.SystemGeneratedMeetingInfo{
							MeetingID:     meetingID,
							CreatorUserID: "host",
							Status:        model.MeetingStatusInProgress,
						},
						CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{
							HostUserID: "host",
						},
					},
					Setting: &dto.MeetingSetting{
						DisableCameraOnJoin:             true,
						DisableMicrophoneOnJoin:         true,
						CanParticipantsEnableCamera:     !tc.disallow,
						CanParticipantsUnmuteMicrophone: !tc.disallow,
					},
				},
				PersonalData: []*dto.PersonalData{
					{
						UserID: "member",
						PersonalSetting: &dto.PersonalMeetingSetting{
							CameraOnEntry:     true,
							MicrophoneOnEntry: true,
						},
					},
				},
			}, "host", "member", livekit.AgentIdentityPrefix+"translator-host-abc")

			hostCtx := ctxWithUserAndSession("host", "sess_host")
			if tc.isRoomAll {
				_, err := svc.OperateRoomAllStream(hostCtx, &dto.OperateRoomAllStreamReq{
					MeetingID:         meetingID,
					OperatorUserID:    "host",
					CameraOnEntry:     tc.cam,
					MicrophoneOnEntry: tc.mic,
				})
				if err != nil {
					t.Fatalf("OperateRoomAllStream failed: %v", err)
				}
			} else {
				_, err := svc.SetPersonalMeetingSettings(hostCtx, &dto.SetPersonalMeetingSettingsReq{
					MeetingID:         meetingID,
					UserID:            "member",
					CameraOnEntry:     tc.cam,
					MicrophoneOnEntry: tc.mic,
				})
				if err != nil {
					t.Fatalf("SetPersonalMeetingSettings failed: %v", err)
				}
			}

			if len(rtc.toggleCalls) != tc.wantCalls {
				t.Fatalf("expected %d ToggleMediaStream call(s), got %d: %+v", tc.wantCalls, len(rtc.toggleCalls), rtc.toggleCalls)
			}
			if tc.wantCalls == 1 {
				gotToggle := rtc.toggleCalls[0]
				if gotToggle.UserID != "member" || gotToggle.MediaType != tc.wantTrack || gotToggle.Mute != tc.wantMute {
					t.Fatalf("unexpected toggle call: %+v", gotToggle)
				}
			}

			// Verify PersonalData preserves the unspecified track (remains true).
			metaAfter, err := rtc.GetRoomData(context.Background(), meetingID)
			if err != nil {
				t.Fatal(err)
			}
			pd := findPersonalData(metaAfter, "member")
			if pd == nil || pd.PersonalSetting == nil {
				t.Fatalf("missing member PersonalData")
			}
			if tc.cam == nil && !pd.PersonalSetting.CameraOnEntry {
				t.Fatalf("unspecified CameraOnEntry was unexpectedly mutated to false")
			}
			if tc.mic == nil && !pd.PersonalSetting.MicrophoneOnEntry {
				t.Fatalf("unspecified MicrophoneOnEntry was unexpectedly mutated to false")
			}

			// Verify emitted protobuf payload and deterministic wire hex.
			if len(rtc.sentData) != 1 {
				t.Fatalf("expected 1 SendRoomData call, got %d", len(rtc.sentData))
			}
			sent := rtc.sentData[0]
			if sent.UserIDs == nil || len(*sent.UserIDs) != 1 || (*sent.UserIDs)[0] != "member" {
				t.Fatalf("unexpected notify targets: %+v", sent.UserIDs)
			}
			op := sent.Notify.GetStreamOperateData().GetOperation()[0]
			if tc.cam == nil && op.CameraOnEntry != nil {
				t.Fatalf("expected nil CameraOnEntry on wire, got %+v", op.CameraOnEntry)
			}
			if tc.mic == nil && op.MicrophoneOnEntry != nil {
				t.Fatalf("expected nil MicrophoneOnEntry on wire, got %+v", op.MicrophoneOnEntry)
			}
			gotHex := hex.EncodeToString(sent.RawWire)
			if gotHex != tc.wantWireHex {
				t.Fatalf("wire hex = %s, want %s", gotHex, tc.wantWireHex)
			}
		})
	}

	// Verify self-operation skips notification, and unauthorized caller gets 200003.
	t.Run("self_skips_notify_and_unauthorized_rejected", func(t *testing.T) {
		svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
		const meetingID = "000000102"
		_ = meetings.Create(context.Background(), []*model.MeetingInfo{{
			MeetingID:     meetingID,
			CreatorUserID: "host",
			Status:        model.MeetingStatusInProgress,
		}})
		rtc.seedRoom(meetingID, &dto.MeetingMetadata{
			Detail: &dto.MeetingInfoSetting{
				Info: &dto.MeetingInfo{
					SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: meetingID, CreatorUserID: "host"},
					CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host"},
				},
			},
		}, "host", "member")

		if _, err := svc.SetPersonalMeetingSettings(ctxWithUserAndSession("member", "s1"), &dto.SetPersonalMeetingSettingsReq{
			MeetingID:     meetingID,
			UserID:        "member",
			CameraOnEntry: dto.BoolPtr(false),
		}); err != nil {
			t.Fatalf("self SetPersonalMeetingSettings failed: %v", err)
		}
		if len(rtc.sentData) != 0 {
			t.Fatalf("expected no room notify on self change, got %d", len(rtc.sentData))
		}

		_, err := svc.SetPersonalMeetingSettings(ctxWithUserAndSession("outsider", "s2"), &dto.SetPersonalMeetingSettingsReq{
			MeetingID:     meetingID,
			UserID:        "member",
			CameraOnEntry: dto.BoolPtr(false),
		})
		if !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("expected 200003 for unauthorized personal setting change, got %v", err)
		}
	})

	// Verify StreamNotExistUserIDList vs FailedUserIDList separation in OperateRoomAllStream.
	t.Run("operate_all_separates_not_exist_vs_failed", func(t *testing.T) {
		svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
		const meetingID = "000000103"
		_ = meetings.Create(context.Background(), []*model.MeetingInfo{{
			MeetingID:     meetingID,
			CreatorUserID: "host",
			Status:        model.MeetingStatusInProgress,
		}})
		rtc.seedRoom(meetingID, &dto.MeetingMetadata{
			Detail: &dto.MeetingInfoSetting{
				Info: &dto.MeetingInfo{
					SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: meetingID, CreatorUserID: "host"},
					CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host"},
				},
			},
		}, "host", "member", "outsider")
		rtc.toggleErrs["member:"+livekit.AudioTrack] = errs.ErrRecordNotFound.WrapMsg("track not found")
		rtc.toggleErrs["outsider:"+livekit.AudioTrack] = errors.New("sfu timeout")

		resp, err := svc.OperateRoomAllStream(ctxWithUserAndSession("host", "s1"), &dto.OperateRoomAllStreamReq{
			MeetingID:         meetingID,
			OperatorUserID:    "host",
			MicrophoneOnEntry: dto.BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("OperateRoomAllStream failed: %v", err)
		}
		if !slices.Equal(resp.StreamNotExistUserIDList, []string{"member"}) {
			t.Fatalf("StreamNotExistUserIDList = %v, want [member]", resp.StreamNotExistUserIDList)
		}
		if !slices.Equal(resp.FailedUserIDList, []string{"outsider"}) {
			t.Fatalf("FailedUserIDList = %v, want [outsider]", resp.FailedUserIDList)
		}
	})
}

func TestEndMeetingRejectsMissingOrInvalidEndType(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := ctxWithUserAndSession("host", "sess_h")

	const mID = "000000201"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:       mID,
		CreatorUserID:   "host",
		Status:          model.MeetingStatusInProgress,
		ScheduledTime:   1760000000,
		MeetingDuration: 3600,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host"},
			},
		},
	}, "host", "member")
	_ = rdb.Set(ctx, "om:presence:meeting:member", mID, time.Hour)
	_ = rdb.Set(ctx, rediskeys.MeetingParticipantSessionKey(mID, "member"), "sess_m", time.Hour)

	for _, bad := range []*dto.FlexInt32{nil, dto.Int32Ptr(-1), dto.Int32Ptr(2), dto.Int32Ptr(99)} {
		_, err := svc.EndMeeting(ctx, &dto.EndMeetingReq{
			MeetingID: mID,
			UserID:    "host",
			EndType:   bad,
		})
		if !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("EndType=%+v: expected 1001 ArgsError, got %v", bad, err)
		}
	}

	// Non-host/co-host gets 200003.
	if _, err := svc.EndMeeting(ctxWithUserAndSession("outsider", "s_o"), &dto.EndMeetingReq{
		MeetingID: mID,
		UserID:    "outsider",
		EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 for outsider, got %v", err)
	}

	// EndType=1 on non-recurring marks Completed, closes room, and clears presence/session.
	if _, err := svc.EndMeeting(ctx, &dto.EndMeetingReq{
		MeetingID: mID,
		UserID:    "host",
		EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
	}); err != nil {
		t.Fatalf("EndMeeting(1) failed: %v", err)
	}
	stored, _ := meetings.TakeWithError(ctx, mID)
	if stored.Status != model.MeetingStatusCompleted {
		t.Fatalf("status = %q, want Completed", stored.Status)
	}
	if _, err := rtc.RoomExists(ctx, mID); err == nil {
		t.Fatalf("expected LiveKit room closed")
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:member").Result(); val != "" {
		t.Fatalf("expected member presence cleared, got %q", val)
	}
	if val, _ := rdb.Get(ctx, rediskeys.MeetingParticipantSessionKey(mID, "member")).Result(); val != "" {
		t.Fatalf("expected member session binding cleared, got %q", val)
	}

	// EndType=1 on recurring Daily meeting advances ScheduledTime and keeps Scheduled.
	const mRec = "000000202"
	currentStart := time.Now().Unix()
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:       mRec,
		CreatorUserID:   "host",
		Status:          model.MeetingStatusInProgress,
		ScheduledTime:   currentStart,
		MeetingDuration: 1800,
		RepeatType:      "Daily",
		RepeatTimes:     2,
		TimeZone:        "UTC",
	}})
	if _, err := svc.EndMeeting(ctx, &dto.EndMeetingReq{
		MeetingID: mRec,
		UserID:    "host",
		EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
	}); err != nil {
		t.Fatalf("EndMeeting(1) recurring failed: %v", err)
	}
	recStored, _ := meetings.TakeWithError(ctx, mRec)
	if recStored.Status != model.MeetingStatusScheduled || recStored.ScheduledTime != currentStart+86400 || recStored.RepeatTimes != 1 {
		t.Fatalf("unexpected recurring update: %+v", recStored)
	}

	// EndType=0 cancels and deletes DB record.
	if _, err := svc.EndMeeting(ctx, &dto.EndMeetingReq{
		MeetingID: mRec,
		UserID:    "host",
		EndType:   dto.Int32Ptr(dto.MeetingEndCancel),
	}); err != nil {
		t.Fatalf("EndMeeting(0) failed: %v", err)
	}
	if _, err := meetings.TakeWithError(ctx, mRec); !errs.ErrRecordNotFound.Is(err) {
		t.Fatalf("expected deleted meeting record, got err=%v", err)
	}
}

func TestUpdateMeetingPreservesUnknownSettingKeys(t *testing.T) {
	svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
	ctx := ctxWithUserAndSession("host", "s1")

	const mID = "000000301"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		Title:         "Initial Title",
		CreatorUserID: "host",
		Password:      "secret123",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"canParticipantsEnableCamera":true,"lockMeeting":false,"futureNested":{"tier":"pro"},"futureFlag":42}`,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host", Title: "Initial Title"},
			},
		},
	}, "host")

	if _, err := svc.UpdateMeeting(ctx, &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		Title:          dto.StringPtr("Updated Title"),
		LockMeeting:    dto.BoolPtr(true),
		InviteeUserIDs: []string{"member"},
	}); err != nil {
		t.Fatalf("UpdateMeeting failed: %v", err)
	}

	updated, _ := meetings.TakeWithError(ctx, mID)
	if updated.Title != "Updated Title" {
		t.Fatalf("Title = %q, want Updated Title", updated.Title)
	}
	var rawMap map[string]any
	if err := json.Unmarshal([]byte(updated.Setting), &rawMap); err != nil {
		t.Fatal(err)
	}
	if rawMap["lockMeeting"] != true || rawMap["canParticipantsEnableCamera"] != true {
		t.Fatalf("unexpected setting flags: %+v", rawMap)
	}
	if rawMap["futureFlag"] != float64(42) {
		t.Fatalf("lost unknown futureFlag key: %+v", rawMap)
	}
	nested, ok := rawMap["futureNested"].(map[string]any)
	if !ok || nested["tier"] != "pro" {
		t.Fatalf("lost unknown futureNested key: %+v", rawMap)
	}
	if !slices.Equal(updated.InviteeUserIDs, []string{"member"}) {
		t.Fatalf("InviteeUserIDs = %v, want [member]", updated.InviteeUserIDs)
	}

	// Verify LiveKit metadata synced with password scrubbed.
	liveMeta, _ := rtc.GetRoomData(ctx, mID)
	if liveMeta.Detail.Info.CreatorDefinedMeeting.Title != "Updated Title" ||
		liveMeta.Detail.Info.CreatorDefinedMeeting.Password != "" ||
		!liveMeta.Detail.Setting.LockMeeting {
		t.Fatalf("unexpected synced LiveKit metadata: %+v", liveMeta.Detail)
	}

	// Explicit empty inviteeUserIDs clears invitees; omitted (nil) leaves them untouched.
	if _, err := svc.UpdateMeeting(ctx, &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
	}); err != nil {
		t.Fatal(err)
	}
	unchanged, _ := meetings.TakeWithError(ctx, mID)
	if !slices.Equal(unchanged.InviteeUserIDs, []string{"member"}) {
		t.Fatalf("nil InviteeUserIDs unexpectedly cleared invitees: %v", unchanged.InviteeUserIDs)
	}

	if _, err := svc.UpdateMeeting(ctx, &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		InviteeUserIDs: []string{},
	}); err != nil {
		t.Fatal(err)
	}
	cleared, _ := meetings.TakeWithError(ctx, mID)
	if len(cleared.InviteeUserIDs) != 0 {
		t.Fatalf("explicit empty InviteeUserIDs did not clear invitees: %v", cleared.InviteeUserIDs)
	}

	// Unauthorized & Completed checks.
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("outsider", "s2"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "outsider",
		Title:          dto.StringPtr("Hack"),
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 for outsider update, got %v", err)
	}

	_ = meetings.Update(ctx, mID, map[string]any{"status": model.MeetingStatusCompleted})
	if _, err := svc.UpdateMeeting(ctx, &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		Title:          dto.StringPtr("Too Late"),
	}); !errs.IsCode(err, errs.MeetingCompleteError) {
		t.Fatalf("expected 200004 for completed update, got %v", err)
	}
}

func TestGetMeetingRedactsPasswordAndHidesUnauthorized(t *testing.T) {
	svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	const mID = "000000401"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:      mID,
		Title:          "Board Sync",
		CreatorUserID:  "host",
		Password:       "topsecret",
		Status:         model.MeetingStatusInProgress,
		InviteeUserIDs: []string{"member"},
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated: &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{
					HostUserID:   "host",
					CoHostUserID: []string{"cohost"},
				},
			},
		},
	}, "host", "cohost")

	// Creator/host sees password and HasPassword=true.
	hostResp, err := svc.GetMeeting(ctxWithUserAndSession("host", "s1"), &dto.GetMeetingReq{UserID: "host", MeetingID: mID})
	if err != nil {
		t.Fatalf("host GetMeeting failed: %v", err)
	}
	if hostResp.MeetingDetail.Info.CreatorDefinedMeeting.Password != "topsecret" || !hostResp.MeetingDetail.Info.CreatorDefinedMeeting.HasPassword {
		t.Fatalf("expected host to keep password and HasPassword=true, got %+v", hostResp.MeetingDetail.Info.CreatorDefinedMeeting)
	}

	// Co-host can view, password redacted while HasPassword stays true.
	coResp, err := svc.GetMeeting(ctxWithUserAndSession("cohost", "s2"), &dto.GetMeetingReq{UserID: "cohost", MeetingID: mID})
	if err != nil {
		t.Fatalf("cohost GetMeeting failed: %v", err)
	}
	if coResp.MeetingDetail.Info.CreatorDefinedMeeting.Password != "" || !coResp.MeetingDetail.Info.CreatorDefinedMeeting.HasPassword {
		t.Fatalf("expected cohost password redacted with HasPassword=true, got %+v", coResp.MeetingDetail.Info.CreatorDefinedMeeting)
	}

	// Invitee can view, password redacted while HasPassword stays true.
	invResp, err := svc.GetMeeting(ctxWithUserAndSession("member", "s3"), &dto.GetMeetingReq{UserID: "member", MeetingID: mID})
	if err != nil {
		t.Fatalf("invitee GetMeeting failed: %v", err)
	}
	if invResp.MeetingDetail.Info.CreatorDefinedMeeting.Password != "" || !invResp.MeetingDetail.Info.CreatorDefinedMeeting.HasPassword {
		t.Fatalf("expected invitee password redacted with HasPassword=true, got %+v", invResp.MeetingDetail.Info.CreatorDefinedMeeting)
	}

	// Passwordless meeting keeps HasPassword=false.
	const noPwdID = "000000402"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:      noPwdID,
		Title:          "Open Sync",
		CreatorUserID:  "host",
		Password:       "",
		Status:         model.MeetingStatusScheduled,
		InviteeUserIDs: []string{"member"},
	}})
	openInvResp, err := svc.GetMeeting(ctxWithUserAndSession("member", "s3"), &dto.GetMeetingReq{UserID: "member", MeetingID: noPwdID})
	if err != nil {
		t.Fatalf("invitee GetMeeting(noPwd) failed: %v", err)
	}
	if openInvResp.MeetingDetail.Info.CreatorDefinedMeeting.Password != "" || openInvResp.MeetingDetail.Info.CreatorDefinedMeeting.HasPassword {
		t.Fatalf("expected passwordless meeting HasPassword=false, got %+v", openInvResp.MeetingDetail.Info.CreatorDefinedMeeting)
	}

	// Outsider hidden as 1004 RecordNotFoundError.
	if _, err := svc.GetMeeting(ctxWithUserAndSession("outsider", "s4"), &dto.GetMeetingReq{UserID: "outsider", MeetingID: mID}); !errs.IsCode(err, errs.RecordNotFoundError) {
		t.Fatalf("expected 1004 for unauthorized caller, got %v", err)
	}
}

func TestCleanPreviousMeetingsSessionScoped(t *testing.T) {
	svc, _, _, rtc, rdb, inv, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	const room1 = "000000501"
	const room2 = "000000502"
	rtc.seedRoom(room1, &dto.MeetingMetadata{}, "member", "host")
	rtc.seedRoom(room2, &dto.MeetingMetadata{}, "member", "cohost")
	_ = rdb.Set(ctx, rediskeys.MeetingParticipantSessionKey(room1, "member"), "sess_mobile", 24*time.Hour)
	_ = rdb.Set(ctx, rediskeys.MeetingParticipantSessionKey(room2, "member"), "sess_desktop", 24*time.Hour)
	_ = rdb.Set(ctx, "om:presence:meeting:member", room2, 4*time.Hour)

	scopedCtx := withTestTargetSessions(withTestTargetDevices(ctx, []string{"dev_mobile"}), []string{"sess_mobile"})
	if err := svc.CleanPreviousMeetings(scopedCtx, &dto.CleanPreviousMeetingsReq{
		UserID:     "member",
		ReasonCode: dto.KickOffDuplicatedLogin,
		Reason:     "Duplicated Login",
	}); err != nil {
		t.Fatalf("CleanPreviousMeetings scoped failed: %v", err)
	}

	if !slices.Equal(inv.clearedDeviceCalls, []string{"member:dev_mobile"}) {
		t.Fatalf("clearedDeviceCalls = %v, want [member:dev_mobile]", inv.clearedDeviceCalls)
	}
	if len(inv.clearedAllUsers) != 0 {
		t.Fatalf("expected ClearUserPushTokens NOT called on scoped cleanup, got %v", inv.clearedAllUsers)
	}
	if !slices.Equal(rtc.evictedUsers, []string{room1 + ":member"}) {
		t.Fatalf("evictedUsers = %v, want [%s:member]", rtc.evictedUsers, room1)
	}
	if len(rtc.kickedUsers) != 0 {
		t.Fatalf("session-scoped cleanup must evict without setting host kick block, got kickedUsers=%v", rtc.kickedUsers)
	}
	if len(rtc.sentData) != 1 || rtc.sentData[0].RoomID != room1 {
		t.Fatalf("unexpected kick notifications: %+v", rtc.sentData)
	}
	kick := rtc.sentData[0].Notify.GetKickOffMeetingData()
	if kick == nil || kick.ReasonCode == nil || *kick.ReasonCode != meetingnotify.KickOffReason_DuplicatedLogin || kick.Reason != "Duplicated Login" {
		t.Fatalf("unexpected KickOffMeetingData: %+v", kick)
	}
	// Verify room2 session binding and presence in room2 remain untouched.
	if val, _ := rdb.Get(ctx, rediskeys.MeetingParticipantSessionKey(room2, "member")).Result(); val != "sess_desktop" {
		t.Fatalf("room2 session binding unexpectedly altered: %q", val)
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:member").Result(); val != room2 {
		t.Fatalf("presence in room2 unexpectedly cleared: %q", val)
	}

	// Unbounded cleanup kicks remaining room2, clears all push tokens, and clears presence.
	if err := svc.CleanPreviousMeetings(ctx, &dto.CleanPreviousMeetingsReq{
		UserID:     "member",
		ReasonCode: dto.KickOffLogout,
		Reason:     "Logout",
	}); err != nil {
		t.Fatalf("CleanPreviousMeetings unbounded failed: %v", err)
	}
	if !slices.Equal(inv.clearedAllUsers, []string{"member"}) {
		t.Fatalf("clearedAllUsers = %v, want [member]", inv.clearedAllUsers)
	}
	if !slices.Contains(rtc.evictedUsers, room2+":member") {
		t.Fatalf("expected room2:member evicted on unbounded cleanup, got %v", rtc.evictedUsers)
	}
	if len(rtc.kickedUsers) != 0 {
		t.Fatalf("unbounded logout cleanup must evict without setting host kick block, got kickedUsers=%v", rtc.kickedUsers)
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:member").Result(); val != "" {
		t.Fatalf("expected member presence cleared, got %q", val)
	}
}

func TestPatrolOnceExpiredScheduledAndDirectCallSoloGrace(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	now := time.Now().Unix()

	const (
		schedExpired = "000000601"
		schedFuture  = "000000602"
		missingLive  = "000000603"
		directSolo   = "000000604"
		directDual   = "000000605"
	)

	_ = meetings.Create(ctx, []*model.MeetingInfo{
		{MeetingID: schedExpired, CreatorUserID: "host", Status: model.MeetingStatusScheduled, ScheduledTime: now - 7200, MeetingDuration: 3600},
		{MeetingID: schedFuture, CreatorUserID: "host", Status: model.MeetingStatusScheduled, ScheduledTime: now + 3600, MeetingDuration: 3600},
		{MeetingID: missingLive, CreatorUserID: "host", Status: model.MeetingStatusInProgress, StartTime: now - 100},
		{MeetingID: directSolo, MeetingType: model.MeetingTypeDirectCall, CreatorUserID: "host", InviteeUserIDs: []string{"member"}, Status: model.MeetingStatusInProgress, StartTime: now - 300},
		{MeetingID: directDual, MeetingType: model.MeetingTypeDirectCall, CreatorUserID: "cohost", InviteeUserIDs: []string{"outsider"}, Status: model.MeetingStatusInProgress, StartTime: now - 300},
	})
	rtc.seedRoom(directSolo, &dto.MeetingMetadata{}, "host", livekit.AgentIdentityPrefix+"transcriber-host-1")
	rtc.seedRoom(directDual, &dto.MeetingMetadata{}, "cohost", "outsider")
	_ = rdb.Set(ctx, "om:presence:meeting:host", directSolo, 4*time.Hour)
	_ = rdb.Set(ctx, rediskeys.MeetingSoloSinceKey(directDual), strconv.FormatInt(now-500, 10), 10*time.Minute)

	// 1. Pre-existing patrol lock causes PatrolOnce to skip without changing state.
	_ = rdb.Set(ctx, rediskeys.MeetingPatrolLockKey(), "1", 50*time.Second)
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce locked failed: %v", err)
	}
	if m, _ := meetings.TakeWithError(ctx, schedExpired); m.Status != model.MeetingStatusScheduled {
		t.Fatalf("expected patrol skipped under lock, got status %q", m.Status)
	}
	_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey())

	// 2. First real patrol completes schedExpired + missingLive, starts solo_since on directSolo (not closed yet), clears solo_since on directDual.
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce pass 1 failed: %v", err)
	}
	if rdb.ttls[rediskeys.MeetingPatrolLockKey()] != patrolLockTTL {
		t.Fatalf("patrol lock TTL = %v, want %v", rdb.ttls[rediskeys.MeetingPatrolLockKey()], patrolLockTTL)
	}
	if m, _ := meetings.TakeWithError(ctx, schedExpired); m.Status != model.MeetingStatusCompleted {
		t.Fatalf("schedExpired status = %q, want Completed", m.Status)
	}
	if m, _ := meetings.TakeWithError(ctx, schedFuture); m.Status != model.MeetingStatusScheduled {
		t.Fatalf("schedFuture status = %q, want Scheduled", m.Status)
	}
	if m, _ := meetings.TakeWithError(ctx, missingLive); m.Status != model.MeetingStatusCompleted {
		t.Fatalf("missingLive status = %q, want Completed", m.Status)
	}
	if _, err := rtc.RoomExists(ctx, directSolo); err != nil {
		t.Fatalf("directSolo should remain open during initial solo grace: %v", err)
	}
	if rdb.ttls[rediskeys.MeetingSoloSinceKey(directSolo)] != directCallSoloKeyTTL {
		t.Fatalf("solo_since TTL = %v, want %v", rdb.ttls[rediskeys.MeetingSoloSinceKey(directSolo)], directCallSoloKeyTTL)
	}
	if _, ok := rdb.kv[rediskeys.MeetingSoloSinceKey(directDual)]; ok {
		t.Fatalf("expected solo_since cleared on 2-participant directDual")
	}

	// 3. Simulate 125s elapsed on directSolo and release patrol lock -> second patrol closes directSolo.
	_ = rdb.Set(ctx, rediskeys.MeetingSoloSinceKey(directSolo), strconv.FormatInt(now-125, 10), directCallSoloKeyTTL)
	_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey())
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce pass 2 failed: %v", err)
	}
	if _, err := rtc.RoomExists(ctx, directSolo); err == nil {
		t.Fatalf("expected directSolo room closed after 120s solo grace")
	}
	if m, _ := meetings.TakeWithError(ctx, directSolo); m.Status != model.MeetingStatusCompleted {
		t.Fatalf("directSolo status = %q, want Completed", m.Status)
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); val != "" {
		t.Fatalf("expected host presence cleared after directSolo closure, got %q", val)
	}
	if _, ok := rdb.kv[rediskeys.MeetingSoloSinceKey(directSolo)]; ok {
		t.Fatalf("expected solo_since deleted after closure")
	}
}

// --- Additional Comprehensive Coverage Tests ---

func TestBookMeetingAndGetMeetingsFlow(t *testing.T) {
	svc, meetings, _, rtc, rdb, inv, reg := newTestMeetingEnv(t)
	ctx := ctxWithUserAndSession("host", "sess_host")

	e2ee := true
	bookResp, err := svc.BookMeeting(ctx, &dto.BookMeetingReq{
		CreatorUserID: "host",
		CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
			Title:           "Arch Review",
			ScheduledTime:   time.Now().Add(time.Hour).Unix(),
			MeetingDuration: 3600,
			Password:        "joinpwd",
			TimeZone:        "Asia/Shanghai",
		},
		Setting: &dto.MeetingSetting{
			CanParticipantsEnableCamera: true,
		},
		RepeatInfo: &dto.MeetingRepeatInfo{
			RepeatType:       "Custom",
			UintType:         "Week",
			Interval:         1,
			RepeatDaysOfWeek: []int32{5, 1},
		},
		E2EERequired:   &e2ee,
		InviteeUserIDs: []string{"member", "host", "member"},
	})
	if err != nil {
		t.Fatalf("BookMeeting failed: %v", err)
	}
	if bookResp.Detail == nil || bookResp.Detail.Info == nil || bookResp.Detail.Info.SystemGenerated == nil {
		t.Fatalf("missing booked meeting detail: %+v", bookResp)
	}
	bookedID := bookResp.Detail.Info.SystemGenerated.MeetingID
	if bookedID != "000000001" {
		t.Fatalf("MeetingID = %q, want 000000001", bookedID)
	}
	if bookResp.E2EERequired == nil || !*bookResp.E2EERequired {
		t.Fatalf("expected E2EERequired=true")
	}
	if !slices.Equal(bookResp.Detail.InviteeUserIDs, []string{"member"}) {
		t.Fatalf("InviteeUserIDs = %v, want [member]", bookResp.Detail.InviteeUserIDs)
	}
	if len(inv.setInviteesCalls) != 1 {
		t.Fatalf("expected SetMeetingInvitees called once, got %d", len(inv.setInviteesCalls))
	}

	// Verify metric incremented via Prometheus handler scrape or testutil.
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "meeting_created_counter 1") {
		t.Fatalf("unexpected metrics body: %s", rec.Body.String())
	}
	_ = testutil.ToFloat64

	// Create an In-Progress meeting hosted by host via transferred metadata (creator=cohost, host=host)
	// to verify GetMeetings deduplication, hosted room projection, batch invitees merge, and password redaction.
	const liveID = "000000099"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     liveID,
		Title:         "Transferred Live",
		CreatorUserID: "cohost",
		Password:      "livepwd",
		Status:        model.MeetingStatusInProgress,
	}})
	rtc.seedRoom(liveID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: liveID, CreatorUserID: "cohost", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host"},
			},
		},
	}, "host")
	inv.batchResult = map[string][]string{
		liveID: {"outsider"},
	}

	hostMeetings, err := svc.GetMeetings(ctx, &dto.GetMeetingsReq{UserID: "host"})
	if err != nil {
		t.Fatalf("GetMeetings(host) failed: %v", err)
	}
	if len(hostMeetings.MeetingDetails) != 2 {
		t.Fatalf("got %d meetings for host, want 2", len(hostMeetings.MeetingDetails))
	}
	if hostMeetings.MeetingDetails[0].Info.CreatorDefinedMeeting.Password != "livepwd" || !hostMeetings.MeetingDetails[0].Info.CreatorDefinedMeeting.HasPassword {
		t.Fatalf("expected host to keep livepwd and HasPassword=true")
	}
	if !slices.Equal(hostMeetings.MeetingDetails[0].InviteeUserIDs, []string{"outsider"}) {
		t.Fatalf("expected merged batch invitees [outsider], got %v", hostMeetings.MeetingDetails[0].InviteeUserIDs)
	}

	// Member sees booked meeting with password redacted and HasPassword=true.
	memberMeetings, err := svc.GetMeetings(ctxWithUserAndSession("member", "s_m"), &dto.GetMeetingsReq{
		UserID: "member",
		Status: []string{model.MeetingStatusScheduled},
	})
	if err != nil {
		t.Fatalf("GetMeetings(member) failed: %v", err)
	}
	if len(memberMeetings.MeetingDetails) != 1 || memberMeetings.MeetingDetails[0].Info.CreatorDefinedMeeting.Password != "" || !memberMeetings.MeetingDetails[0].Info.CreatorDefinedMeeting.HasPassword {
		t.Fatalf("expected 1 meeting with redacted password and HasPassword=true, got %+v", memberMeetings.MeetingDetails)
	}

	// Outsider with no meetings receives non-nil empty slice.
	emptyMeetings, err := svc.GetMeetings(ctxWithUserAndSession("outsider", "s_o"), &dto.GetMeetingsReq{
		UserID: "outsider",
		Status: []string{model.MeetingStatusCompleted},
	})
	if err != nil || emptyMeetings.MeetingDetails == nil || len(emptyMeetings.MeetingDetails) != 0 {
		t.Fatalf("expected non-nil empty slice, got %#v err=%v", emptyMeetings, err)
	}

	// Once booked meeting starts (In-Progress) and appoints "co2" as Co-Host, both invitee "member"
	// and Co-Host "co2" must see the In-Progress meeting in GetMeetings, while ex-creator "cohost"
	// on liveID (who transferred host to "host", is not an invitee, and left the room) does not see liveID.
	_ = meetings.Update(ctx, bookedID, map[string]any{"status": model.MeetingStatusInProgress})
	rtc.seedRoom(bookedID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: bookedID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host", CoHostUserID: []string{"co2"}},
			},
		},
	}, "host", "co2")
	memberLive, err := svc.GetMeetings(ctxWithUserAndSession("member", "s_m"), &dto.GetMeetingsReq{UserID: "member"})
	if err != nil || len(memberLive.MeetingDetails) != 1 || memberLive.MeetingDetails[0].Info.SystemGenerated.MeetingID != bookedID {
		t.Fatalf("expected invitee member to see In-Progress booked meeting, got %+v err=%v", memberLive, err)
	}
	co2Live, err := svc.GetMeetings(ctxWithUserAndSession("co2", "s_co2"), &dto.GetMeetingsReq{UserID: "co2"})
	if err != nil || len(co2Live.MeetingDetails) != 1 || co2Live.MeetingDetails[0].Info.SystemGenerated.MeetingID != bookedID {
		t.Fatalf("expected co-host co2 to see In-Progress booked meeting, got %+v err=%v", co2Live, err)
	}
	exCreatorLive, err := svc.GetMeetings(ctxWithUserAndSession("cohost", "s_ex"), &dto.GetMeetingsReq{UserID: "cohost"})
	if err != nil || len(exCreatorLive.MeetingDetails) != 0 {
		t.Fatalf("expected transferred ex-creator outside room/invitees not to see liveID, got %+v err=%v", exCreatorLive, err)
	}
	_ = rdb
}

func TestCreateImmediateMeetingLifecycleAndRollback(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := ctxWithUserAndSession("host", "sess_h1")

	// Room containing ONLY an AI agent for host must NOT trigger 200001 conflict.
	rtc.seedRoom("999000111", &dto.MeetingMetadata{}, livekit.AgentIdentityPrefix+"host")

	e2eeFalse := false
	resp, err := svc.CreateImmediateMeeting(ctx, &dto.CreateImmediateMeetingReq{
		CreatorUserID: "host",
		CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
			Title:    "Quick Sync",
			Password: "room_password",
		},
		Setting: &dto.MeetingSetting{
			DisableCameraOnJoin:     true,
			DisableMicrophoneOnJoin: false,
		},
		E2EERequired: &e2eeFalse,
	})
	if err != nil {
		t.Fatalf("CreateImmediateMeeting failed: %v", err)
	}
	mID := resp.Detail.Info.SystemGenerated.MeetingID
	if resp.LiveKit == nil || resp.LiveKit.Token == "" || resp.E2EERequired == nil || *resp.E2EERequired {
		t.Fatalf("unexpected CreateImmediateMeetingResp: %+v", resp)
	}

	// Verify LiveKit metadata initialized PersonalData from !Disable*OnJoin and scrubbed password.
	meta, _ := rtc.GetRoomData(ctx, mID)
	if meta.Detail.Info.CreatorDefinedMeeting.Password != "" {
		t.Fatalf("room metadata leaked password: %q", meta.Detail.Info.CreatorDefinedMeeting.Password)
	}
	pd := findPersonalData(meta, "host")
	if pd == nil || pd.PersonalSetting.CameraOnEntry || !pd.PersonalSetting.MicrophoneOnEntry {
		t.Fatalf("unexpected PersonalData init: %+v", pd)
	}

	// Verify participant_session (24h) and presence bound.
	if sid, _ := rdb.Get(ctx, rediskeys.MeetingParticipantSessionKey(mID, "host")).Result(); sid != "sess_h1" {
		t.Fatalf("participant session = %q, want sess_h1", sid)
	}
	if rdb.ttls[rediskeys.MeetingParticipantSessionKey(mID, "host")] != 24*time.Hour {
		t.Fatalf("participant session TTL = %v, want 24h", rdb.ttls[rediskeys.MeetingParticipantSessionKey(mID, "host")])
	}
	if pres, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); pres != mID {
		t.Fatalf("presence = %q, want %q", pres, mID)
	}

	// Creating a second immediate meeting while already active returns 200001.
	if _, err := svc.CreateImmediateMeeting(ctx, &dto.CreateImmediateMeetingReq{CreatorUserID: "host"}); !errs.IsCode(err, errs.MeetingUserLimitError) {
		t.Fatalf("expected 200001 when already active in room, got %v", err)
	}

	// Verify DB create failure aborts before touching LiveKit rooms (preventing active room destruction on sequence collision).
	meetings.createErr = errors.New("mongo write failed")
	if _, err := svc.CreateImmediateMeeting(ctxWithUserAndSession("member", "s_m"), &dto.CreateImmediateMeetingReq{
		CreatorUserID: "member",
	}); err == nil {
		t.Fatalf("expected CreateImmediateMeeting failure on DB error")
	}
	if len(rtc.closedRooms) != 0 {
		t.Fatalf("expected zero LiveKit rooms closed on pre-RTC DB create failure, got %v", rtc.closedRooms)
	}
	meetings.createErr = nil

	// Verify RTC CreateRoom failure rolls back the inserted meeting record in DB.
	beforeCount := len(meetings.createdSeqs)
	rtc.createRoomErr = errors.New("livekit sfu unavailable")
	if _, err := svc.CreateImmediateMeeting(ctxWithUserAndSession("member", "s_m"), &dto.CreateImmediateMeetingReq{
		CreatorUserID: "member",
	}); err == nil {
		t.Fatalf("expected CreateImmediateMeeting failure on RTC CreateRoom error")
	}
	rtc.createRoomErr = nil
	if len(meetings.createdSeqs) != beforeCount+1 {
		t.Fatalf("expected DB Create to run before RTC CreateRoom")
	}
	rolledBackID := meetings.createdSeqs[len(meetings.createdSeqs)-1]
	if _, err := meetings.TakeWithError(ctx, rolledBackID); !errs.IsCode(err, errs.RecordNotFoundError) {
		t.Fatalf("expected rolled-back meeting %s to be deleted from DB, got err=%v", rolledBackID, err)
	}
}

func TestJoinMeetingAndGetMeetingTokenFlows(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	// 1. Scheduled meeting with early join disabled -> member rejected (200003); creator succeeds and starts room.
	const mEarlyOff = "000000701"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mEarlyOff,
		Title:         "Locked Early",
		CreatorUserID: "host",
		Password:      "p123",
		Status:        model.MeetingStatusScheduled,
		Setting:       `{"canParticipantJoinMeetingEarly":false}`,
	}})

	if _, err := svc.JoinMeeting(ctxWithUserAndSession("member", "sm"), &dto.JoinMeetingReq{
		MeetingID: mEarlyOff, UserID: "member", Password: "wrong",
	}); !errs.IsCode(err, errs.MeetingPasswordError) {
		t.Fatalf("expected 200002 wrong password, got %v", err)
	}
	if _, err := svc.JoinMeeting(ctxWithUserAndSession("member", "sm"), &dto.JoinMeetingReq{
		MeetingID: mEarlyOff, UserID: "member", Password: "p123",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 when early join disabled, got %v", err)
	}

	if resp, err := svc.JoinMeeting(ctxWithUserAndSession("host", "sh"), &dto.JoinMeetingReq{
		MeetingID: mEarlyOff, UserID: "host", Password: "p123",
	}); err != nil || resp.LiveKit == nil || resp.LiveKit.Token == "" {
		t.Fatalf("creator JoinMeeting failed: %v %+v", err, resp)
	}
	if stored, _ := meetings.TakeWithError(ctx, mEarlyOff); stored.Status != model.MeetingStatusInProgress {
		t.Fatalf("expected meeting marked In-Progress, got %q", stored.Status)
	}

	// 2. Lock meeting blocks new outsider (200003), allows already-in-room or co-host, and blocks user in another room (200001).
	meta, _ := rtc.GetRoomData(ctx, mEarlyOff)
	meta.Detail.Setting.LockMeeting = true
	meta.Detail.Info.CreatorDefinedMeeting.CoHostUserID = []string{"cohost"}
	_ = rtc.UpdateMetadata(ctx, meta)
	_ = meetings.Update(ctx, mEarlyOff, map[string]any{"setting": `{"canParticipantJoinMeetingEarly":false,"lockMeeting":true}`})

	if _, err := svc.JoinMeeting(ctxWithUserAndSession("outsider", "so"), &dto.JoinMeetingReq{
		MeetingID: mEarlyOff, UserID: "outsider", Password: "p123",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 on locked meeting for outsider, got %v", err)
	}
	if _, err := svc.JoinMeeting(ctxWithUserAndSession("cohost", "sc"), &dto.JoinMeetingReq{
		MeetingID: mEarlyOff, UserID: "cohost", Password: "p123",
	}); err != nil {
		t.Fatalf("expected cohost allowed into locked meeting, got %v", err)
	}
	// Simulate client connecting to LiveKit SFU with the issued join token.
	rtc.mu.Lock()
	rtc.rooms[mEarlyOff].participants["cohost"] = &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{UserID: "cohost"}}
	rtc.mu.Unlock()

	// Co-host trying to join a DIFFERENT meeting gets 200001.
	const mOther = "000000702"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mOther,
		CreatorUserID: "member",
		Status:        model.MeetingStatusScheduled,
		Setting:       `{"canParticipantJoinMeetingEarly":true}`,
	}})
	if _, err := svc.JoinMeeting(ctxWithUserAndSession("cohost", "sc"), &dto.JoinMeetingReq{
		MeetingID: mOther, UserID: "cohost",
	}); !errs.IsCode(err, errs.MeetingUserLimitError) {
		t.Fatalf("expected 200001 for user already in another room, got %v", err)
	}

	// Early join allowed creates mOther room for outsider.
	if _, err := svc.JoinMeeting(ctxWithUserAndSession("outsider", "so"), &dto.JoinMeetingReq{
		MeetingID: mOther, UserID: "outsider",
	}); err != nil {
		t.Fatalf("early join allowed failed: %v", err)
	}

	// Completed meeting rejected with 200004.
	const mDone = "000000703"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mDone,
		CreatorUserID: "host",
		Status:        model.MeetingStatusCompleted,
	}})
	if _, err := svc.JoinMeeting(ctxWithUserAndSession("host", "sh"), &dto.JoinMeetingReq{
		MeetingID: mDone, UserID: "host",
	}); !errs.IsCode(err, errs.MeetingCompleteError) {
		t.Fatalf("expected 200004 for completed meeting, got %v", err)
	}

	// 3. GetMeetingToken checks all 4 authorization paths + mismatch/non-In-Progress rejection.
	if _, err := svc.GetMeetingToken(ctxWithUserAndSession("outsider", "so"), &dto.GetMeetingTokenReq{
		MeetingID: mEarlyOff, UserID: "outsider",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 for unauthorized GetMeetingToken, got %v", err)
	}
	// Session binding match vs mismatch vs ctx without session (outsider no longer active in mOther).
	_ = rdb.Del(ctx, "om:presence:meeting:outsider")
	delete(rtc.rooms[mOther].participants, "outsider")
	_ = rdb.Set(ctx, rediskeys.MeetingParticipantSessionKey(mEarlyOff, "outsider"), "sess_bound", time.Hour)
	if _, err := svc.GetMeetingToken(ctxWithUserAndSession("outsider", "sess_wrong"), &dto.GetMeetingTokenReq{
		MeetingID: mEarlyOff, UserID: "outsider",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 on mismatched session binding, got %v", err)
	}
	if resp, err := svc.GetMeetingToken(ctxWithUserAndSession("outsider", "sess_bound"), &dto.GetMeetingTokenReq{
		MeetingID: mEarlyOff, UserID: "outsider",
	}); err != nil || resp.LiveKit.Token == "" {
		t.Fatalf("expected matching session binding allowed, got %v", err)
	}
	if resp, err := svc.GetMeetingToken(context.Background(), &dto.GetMeetingTokenReq{
		MeetingID: mEarlyOff, UserID: "outsider",
	}); err != nil || resp.LiveKit.Token == "" {
		t.Fatalf("expected non-empty binding allowed when session omitted from ctx, got %v", err)
	}
	// Unjoined invitee is NOT allowed to bypass JoinMeeting (password/lock) via GetMeetingToken; must join first.
	_ = meetings.Update(ctx, mEarlyOff, map[string]any{"invitee_user_ids": []string{"member"}})
	if _, err := svc.GetMeetingToken(ctxWithUserAndSession("member", "sm"), &dto.GetMeetingTokenReq{
		MeetingID: mEarlyOff, UserID: "member",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected unjoined invitee rejected with 200003 on GetMeetingToken, got %v", err)
	}
	if _, err := svc.JoinMeeting(ctxWithUserAndSession("member", "sm"), &dto.JoinMeetingReq{
		MeetingID: mEarlyOff, UserID: "member", Password: "p123",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected unjoined invitee rejected on locked JoinMeeting, got %v", err)
	}
	meta.Detail.Setting.LockMeeting = false
	_ = rtc.UpdateMetadata(ctx, meta)
	_ = meetings.Update(ctx, mEarlyOff, map[string]any{"setting": `{"canParticipantJoinMeetingEarly":false,"lockMeeting":false}`})
	if _, err := svc.JoinMeeting(ctxWithUserAndSession("member", "sm"), &dto.JoinMeetingReq{
		MeetingID: mEarlyOff, UserID: "member", Password: "p123",
	}); err != nil {
		t.Fatalf("invitee JoinMeeting with valid password failed: %v", err)
	}
	if resp, err := svc.GetMeetingToken(ctxWithUserAndSession("member", "sm"), &dto.GetMeetingTokenReq{
		MeetingID: mEarlyOff, UserID: "member",
	}); err != nil || resp.MeetingID != mEarlyOff {
		t.Fatalf("expected admitted invitee with bound session allowed on GetMeetingToken, got (%+v, %v)", resp, err)
	}
	if _, err := svc.GetMeetingToken(ctxWithUserAndSession("member", "sm_other"), &dto.GetMeetingTokenReq{
		MeetingID: mEarlyOff, UserID: "member",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected sibling session of admitted invitee rejected with 200003 on GetMeetingToken, got %v", err)
	}
}

func TestTokenRefreshRechecksHostConnection(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mid = "000000803"
	if err := meetings.Create(ctx, []*model.MeetingInfo{{MeetingID: mid, CreatorUserID: "host", Status: model.MeetingStatusInProgress}}); err != nil {
		t.Fatal(err)
	}
	key := rediskeys.MeetingParticipantSessionKey(mid, "host")
	_ = rdb.Set(ctx, key, "current", time.Hour)
	meta := &dto.MeetingMetadata{Detail: &dto.MeetingInfoSetting{Info: &dto.MeetingInfo{
		SystemGenerated: &dto.SystemGeneratedMeetingInfo{MeetingID: mid, CreatorUserID: "host"},
		CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host"},
	}}}
	rtc.seedRoom(mid, meta)
	rtc.onGetParticipants = func(roomID string) {
		// The original ticket connects after the first participant snapshot.
		rtc.onGetParticipants = nil
		rtc.seedRoom(roomID, meta, "host")
	}
	_, err := svc.GetMeetingToken(ctxWithUserAndSession("host", "other"), &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "host"})
	if !errs.IsCode(err, errs.MeetingAuthCheckError) || rdb.Get(ctx, key).Val() != "current" || rtc.getParticipantsCalls < 2 {
		t.Fatalf("expected late connection to preserve current host session, got %v", err)
	}
}

func TestLateLeavePreservesNewSession(t *testing.T) {
	svc, meetings, _, rtc, rdb, inv, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mid = "000000802"
	if err := meetings.Create(ctx, []*model.MeetingInfo{{MeetingID: mid, CreatorUserID: "host", Status: model.MeetingStatusInProgress}}); err != nil {
		t.Fatal(err)
	}
	rtc.seedRoom(mid, nil, "member")
	key := rediskeys.MeetingParticipantSessionKey(mid, "member")
	_ = rdb.Set(ctx, key, "old", time.Hour)
	_ = rdb.Set(ctx, "om:presence:meeting:member", mid, time.Hour)
	// A competing join finishes just before Leave obtains the user lock.
	rdb.setNXFn = func(k string) {
		if k == events.UserJoinLockKey("member") {
			rdb.kv[key] = "new"
		}
	}
	for _, sid := range []string{"old", ""} {
		_, err := svc.LeaveMeeting(ctxWithUserAndSession("member", sid), &dto.LeaveMeetingReq{MeetingID: mid, UserID: "member"})
		if !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("unexpected leave result for session %q: %v", sid, err)
		}
		if rdb.Get(ctx, key).Val() != "new" || rdb.Get(ctx, "om:presence:meeting:member").Val() != mid ||
			len(inv.canceledInvites) != 0 || len(rtc.removedUsers) != 0 {
			t.Fatal("late leave changed the current participant")
		}
	}
}

func TestLeaveModifyNicknameRemoveAndHostTransfer(t *testing.T) {
	svc, meetings, _, rtc, rdb, inv, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	const mID = "000000801"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		CreatorUserID: "host",
		Status:        model.MeetingStatusInProgress,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated: &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{
					HostUserID:   "host",
					CoHostUserID: []string{"cohost"},
				},
			},
		},
	}, "host", "cohost", "member", "outsider")
	_ = rdb.Set(ctx, rediskeys.MeetingParticipantSessionKey(mID, "outsider"), "s_out", time.Hour)
	_ = rdb.Set(ctx, "om:presence:meeting:outsider", mID, time.Hour)

	// LeaveMeeting cleans session, invite, presence, and removes from LiveKit (and tolerates repeat leave).
	if _, err := svc.LeaveMeeting(ctxWithUserAndSession("outsider", "s_out"), &dto.LeaveMeetingReq{
		MeetingID: mID, UserID: "outsider",
	}); err != nil {
		t.Fatalf("LeaveMeeting failed: %v", err)
	}
	if _, err := svc.LeaveMeeting(ctxWithUserAndSession("outsider", "s_out"), &dto.LeaveMeetingReq{
		MeetingID: mID, UserID: "outsider",
	}); err != nil {
		t.Fatalf("idempotent LeaveMeeting failed: %v", err)
	}
	if !slices.Contains(inv.canceledInvites, mID+":outsider") {
		t.Fatalf("expected pending invite canceled on LeaveMeeting")
	}

	// ModifyMeetingParticipantNickName: empty nickname -> 1001; outsider -> 200003; self -> ok.
	if _, err := svc.ModifyMeetingParticipantNickName(ctxWithUserAndSession("member", "sm"), &dto.ModifyMeetingParticipantNickNameReq{
		MeetingID: mID, UserID: "member", ParticipantUserID: "member", Nickname: "   ",
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected 1001 for empty nickname, got %v", err)
	}
	if _, err := svc.ModifyMeetingParticipantNickName(ctxWithUserAndSession("member", "sm"), &dto.ModifyMeetingParticipantNickNameReq{
		MeetingID: mID, UserID: "member", ParticipantUserID: "host", Nickname: "Renamed",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 when non-host modifies another participant, got %v", err)
	}
	if _, err := svc.ModifyMeetingParticipantNickName(ctxWithUserAndSession("member", "sm"), &dto.ModifyMeetingParticipantNickNameReq{
		MeetingID: mID, UserID: "member", ParticipantUserID: "member", Nickname: "NewMemberNick",
	}); err != nil {
		t.Fatalf("self ModifyMeetingParticipantNickName failed: %v", err)
	}
	pm, _ := rtc.GetParticipantMetaData(ctx, mID, "member")
	if pm.UserInfo.Nickname != "NewMemberNick" {
		t.Fatalf("participant nickname = %q, want NewMemberNick", pm.UserInfo.Nickname)
	}

	// SetMeetingHostInfo: non-host rejected (200003); current host adds co-host, cancels co-host, transfers host.
	if _, err := svc.SetMeetingHostInfo(ctxWithUserAndSession("cohost", "sc"), &dto.SetMeetingHostInfoReq{
		MeetingID: mID, UserID: "cohost", HostUserID: dto.StringPtr("cohost"),
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 when cohost attempts SetMeetingHostInfo, got %v", err)
	}

	if _, err := svc.SetMeetingHostInfo(ctxWithUserAndSession("host", "sh"), &dto.SetMeetingHostInfoReq{
		MeetingID:     mID,
		UserID:        "host",
		CoHostUserIDs: []string{"member"}, // adds member, cancels cohost
	}); err != nil {
		t.Fatalf("SetMeetingHostInfo cohost update failed: %v", err)
	}
	if _, err := svc.SetMeetingHostInfo(ctxWithUserAndSession("host", "sh"), &dto.SetMeetingHostInfoReq{
		MeetingID:  mID,
		UserID:     "host",
		HostUserID: dto.StringPtr("member"),
	}); err != nil {
		t.Fatalf("SetMeetingHostInfo host transfer failed: %v", err)
	}

	var gotHostEvents []string
	for _, s := range rtc.sentData {
		if mh := s.Notify.GetMeetingHostData(); mh != nil {
			gotHostEvents = append(gotHostEvents, mh.UserID+":"+mh.HostType+":"+mh.OperatorNickname)
		}
	}
	if !slices.Contains(gotHostEvents, "member:coHost:HostUser") ||
		!slices.Contains(gotHostEvents, "cohost:cancelCoHost:HostUser") ||
		!slices.Contains(gotHostEvents, "member:host:HostUser") {
		t.Fatalf("unexpected MeetingHostData events: %v", gotHostEvents)
	}

	// RemoveMeetingParticipants: new host (member) kicks cohost (success) and missing outsider (failed).
	_ = rdb.Set(ctx, rediskeys.MeetingParticipantSessionKey(mID, "cohost"), "sc", time.Hour)
	_ = rdb.Set(ctx, "om:presence:meeting:cohost", mID, time.Hour)
	remResp, err := svc.RemoveMeetingParticipants(ctxWithUserAndSession("member", "sm"), &dto.RemoveMeetingParticipantsReq{
		MeetingID:          mID,
		UserID:             "member",
		ParticipantUserIDs: []string{"cohost", "outsider"},
	})
	if err != nil {
		t.Fatalf("RemoveMeetingParticipants failed: %v", err)
	}
	if !slices.Equal(remResp.SuccessUserIDList, []string{"cohost"}) || !slices.Equal(remResp.FailedUserIDList, []string{"outsider"}) {
		t.Fatalf("unexpected remove result: %+v", remResp)
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:cohost").Result(); val != "" {
		t.Fatalf("expected cohost presence cleared on removal, got %q", val)
	}
}

func TestGetPersonalMeetingSettingsAndRunStatusPatrol(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	const mID = "000000901"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		CreatorUserID: "host",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"disableCameraOnJoin":true,"disableMicrophoneOnJoin":false}`,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host", CoHostUserID: []string{"cohost"}},
			},
			Setting: &dto.MeetingSetting{
				DisableCameraOnJoin:     true,
				DisableMicrophoneOnJoin: false,
			},
		},
	}, "host", "cohost", "member")

	// Default personal settings reflect room entry defaults (!DisableCameraOnJoin, !DisableMicrophoneOnJoin).
	defResp, err := svc.GetPersonalMeetingSettings(ctxWithUserAndSession("member", "sm"), &dto.GetPersonalMeetingSettingsReq{
		MeetingID: mID, UserID: "member",
	})
	if err != nil {
		t.Fatalf("GetPersonalMeetingSettings failed: %v", err)
	}
	if defResp.Setting.CameraOnEntry || !defResp.Setting.MicrophoneOnEntry {
		t.Fatalf("unexpected default personal setting: %+v", defResp.Setting)
	}

	// Host mutates member camera to true; co-host can read it; outsider is rejected with 200003.
	if _, err := svc.SetPersonalMeetingSettings(ctxWithUserAndSession("host", "sh"), &dto.SetPersonalMeetingSettingsReq{
		MeetingID: mID, UserID: "member", CameraOnEntry: dto.BoolPtr(true),
	}); err != nil {
		t.Fatal(err)
	}
	coRead, err := svc.GetPersonalMeetingSettings(ctxWithUserAndSession("cohost", "sc"), &dto.GetPersonalMeetingSettingsReq{
		MeetingID: mID, UserID: "member",
	})
	if err != nil || !coRead.Setting.CameraOnEntry || !coRead.Setting.MicrophoneOnEntry {
		t.Fatalf("cohost read personal setting = %+v, err=%v", coRead, err)
	}
	if _, err := svc.GetPersonalMeetingSettings(ctxWithUserAndSession("outsider", "so"), &dto.GetPersonalMeetingSettingsReq{
		MeetingID: mID, UserID: "member",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 for outsider GetPersonalMeetingSettings, got %v", err)
	}

	// Verify RunStatusPatrol executes PatrolOnce on tick and exits promptly when canceled.
	expiredID := "000000902"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:       expiredID,
		CreatorUserID:   "host",
		Status:          model.MeetingStatusScheduled,
		ScheduledTime:   time.Now().Unix() - 1000,
		MeetingDuration: 100,
	}})
	patrolSvc := NewService(Options{
		Meetings:       meetings,
		RTC:            rtc,
		Redis:          rdb,
		PatrolInterval: 15 * time.Millisecond,
	})
	pCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		patrolSvc.RunStatusPatrol(pCtx)
		close(done)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if m, _ := meetings.TakeWithError(ctx, expiredID); m != nil && m.Status == model.MeetingStatusCompleted {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("RunStatusPatrol did not stop after cancel")
	}
	if m, _ := meetings.TakeWithError(ctx, expiredID); m.Status != model.MeetingStatusCompleted {
		t.Fatalf("expected expired scheduled meeting completed by RunStatusPatrol, got %q", m.Status)
	}
}

func TestConcurrentRoomMetadataMutationsPreserveAllUpdates(t *testing.T) {
	_, meetings, users, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mID = "000000950"

	for i := 1; i <= 12; i++ {
		uid := fmt.Sprintf("u%02d", i)
		_ = users.Create(ctx, []*model.User{{UserID: uid, Account: uid, Nickname: "Nick-" + uid}})
	}

	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		CreatorUserID: "host",
		Title:         "Initial Title",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"disableCameraOnJoin":false,"disableMicrophoneOnJoin":false,"canParticipantsEnableCamera":true,"canParticipantsUnmuteMicrophone":true}`,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "Initial Title", HostUserID: "host"},
			},
			Setting: &dto.MeetingSetting{
				CanParticipantsEnableCamera:     true,
				CanParticipantsUnmuteMicrophone: true,
			},
		},
	}, "host", "cohost")

	// Simulate 2 separate stateless monolith instances sharing the same Redis, DB, and LiveKit room.
	svcA := NewService(Options{Meetings: meetings, Users: users, RTC: rtc, Redis: rdb})
	svcB := NewService(Options{Meetings: meetings, Users: users, RTC: rtc, Redis: rdb})

	var wg sync.WaitGroup
	errsCh := make(chan error, 20)

	// 12 concurrent joiners alternating across svcA and svcB.
	for i := 1; i <= 12; i++ {
		wg.Add(1)
		uid := fmt.Sprintf("u%02d", i)
		inst := svcA
		if i%2 == 0 {
			inst = svcB
		}
		go func() {
			defer wg.Done()
			if _, err := inst.JoinMeeting(ctxWithUserAndSession(uid, "sess-"+uid), &dto.JoinMeetingReq{
				MeetingID: mID,
				UserID:    uid,
			}); err != nil {
				errsCh <- fmt.Errorf("JoinMeeting(%s): %w", uid, err)
			}
		}()
	}

	// Concurrent UpdateMeeting + SetMeetingHostInfo + SetPersonalMeetingSettings on the same room.
	wg.Add(2)
	go func() {
		defer wg.Done()
		if _, err := svcA.UpdateMeeting(ctxWithUserAndSession("host", "sh"), &dto.UpdateMeetingReq{
			MeetingID:      mID,
			UpdatingUserID: "host",
			Title:          dto.StringPtr("Concurrent Updated Title"),
		}); err != nil {
			errsCh <- fmt.Errorf("UpdateMeeting: %w", err)
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := svcB.SetMeetingHostInfo(ctxWithUserAndSession("host", "sh"), &dto.SetMeetingHostInfoReq{
			MeetingID:     mID,
			UserID:        "host",
			CoHostUserIDs: []string{"cohost"},
		}); err != nil {
			errsCh <- fmt.Errorf("SetMeetingHostInfo: %w", err)
		}
	}()

	wg.Wait()
	close(errsCh)
	for err := range errsCh {
		t.Fatal(err)
	}

	meta, err := rtc.GetRoomData(ctx, mID)
	if err != nil {
		t.Fatalf("GetRoomData failed: %v", err)
	}
	if meta.Detail.Info.CreatorDefinedMeeting.Title != "Concurrent Updated Title" {
		t.Fatalf("expected updated room title preserved, got %q", meta.Detail.Info.CreatorDefinedMeeting.Title)
	}
	if !slices.Equal(meta.Detail.Info.CreatorDefinedMeeting.CoHostUserID, []string{"cohost"}) {
		t.Fatalf("expected co-host assignment preserved, got %v", meta.Detail.Info.CreatorDefinedMeeting.CoHostUserID)
	}
	for i := 1; i <= 12; i++ {
		uid := fmt.Sprintf("u%02d", i)
		if findPersonalData(meta, uid) == nil {
			t.Fatalf("lost PersonalData entry for concurrent joiner %s", uid)
		}
	}
	if _, locked := rdb.kv[rediskeys.MeetingMetaLockKey(mID)]; locked {
		t.Fatalf("expected room metadata lock released after concurrent mutations")
	}
}

func TestRecurringScheduleLimits(t *testing.T) {
	start := time.Date(2026, time.January, 30, 9, 0, 0, 0, time.UTC) // Friday
	for _, tc := range []struct {
		name, kind string
		times      int32
		end        int64
		days       int
	}{
		{"open daily", "Daily", 0, 0, 1},
		{"open weekly", "Weekly", 0, 0, 7},
		{"skip weekend", "WeekDay", 0, 0, 3},
		{"shorter month", "Monthly", 0, 0, 29},
		{"one time", "None", 0, 0, 0},
		{"empty type", "", 0, 0, 0},
		{"last occurrence", "Daily", 1, 0, 0},
		{"limited count", "Daily", 2, 0, 1},
		{"inclusive end", "Daily", 0, start.AddDate(0, 0, 1).Unix(), 1},
		{"before next", "Daily", 0, start.Add(time.Hour).Unix(), 0},
		{"both limits", "Daily", 1, start.AddDate(0, 0, 2).Unix(), 0},
		{"unknown", "FutureRule", 0, 0, 0},
		{"negative count", "Daily", -1, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &model.MeetingInfo{ScheduledTime: start.Unix(), RepeatType: tc.kind, RepeatTimes: tc.times, EndDate: tc.end}
			next, rem, ok := nextRecurringScheduledTime(info, start, time.UTC)
			fields := advanceOrCompleteMeetingFields(info, start.Add(time.Hour))
			if tc.days == 0 {
				if ok || fields["status"] != model.MeetingStatusCompleted {
					t.Fatalf("unexpected continuation: %d %v", next, fields)
				}
				return
			}
			want := start.AddDate(0, 0, tc.days).Unix()
			if !ok || next != want || rem != max(0, tc.times-1) ||
				fields["status"] != model.MeetingStatusScheduled || fields["scheduled_time"] != want {
				t.Fatalf("next=%d remaining=%d fields=%v want next=%d", next, rem, fields, want)
			}
		})
	}
}

func TestRecurringBacklogSkipsExpiredOccurrences(t *testing.T) {
	start := time.Date(2025, time.January, 1, 9, 0, 0, 0, time.UTC)
	now := start.AddDate(0, 0, 500).Add(time.Hour)
	info := &model.MeetingInfo{ScheduledTime: start.Unix(), RepeatType: "Daily", RepeatTimes: 503}
	fields := advanceOrCompleteMeetingFields(info, now)
	if fields["status"] != model.MeetingStatusScheduled || fields["scheduled_time"] != start.AddDate(0, 0, 501).Unix() ||
		fields["repeat_times"] != int32(2) {
		t.Fatalf("incorrect catchup: %v", fields)
	}
	for _, expired := range []model.MeetingInfo{
		{ScheduledTime: start.Unix(), RepeatType: "Daily", RepeatTimes: 401},
		{ScheduledTime: start.Unix(), RepeatType: "Daily", EndDate: start.AddDate(0, 0, 400).Unix()},
	} {
		if f := advanceOrCompleteMeetingFields(&expired, now); f["status"] != model.MeetingStatusCompleted {
			t.Fatalf("expired meeting made joinable: %v", f)
		}
	}
}

func TestRecurringLocalTimeAndOpenCustomRule(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, time.March, 7, 9, 30, 0, 0, loc)
	info := &model.MeetingInfo{ScheduledTime: start.Unix(), TimeZone: loc.String(), RepeatType: "Daily", MeetingDuration: 3600}
	if fields := advanceOrCompleteMeetingFields(info, start); fields["scheduled_time"] != start.Add(23*time.Hour).Unix() {
		t.Fatalf("missed daylight saving transition: %v", fields)
	}
	info.RepeatType, info.UintType, info.Interval = "Custom", "Day", 2
	if fields := advanceOrCompleteMeetingFields(info, start); fields["scheduled_time"] != start.AddDate(0, 0, 2).Unix() {
		t.Fatalf("open custom day rule: %v", fields)
	}
}

func TestEndMeetingOpenDailySkipsExpiredNextDay(t *testing.T) {
	svc, meetings, _, _, _, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	start := time.Now().Add(-26 * time.Hour).Unix()
	const id = "000000982"
	if err := meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID: id, CreatorUserID: "host", Status: model.MeetingStatusInProgress,
		ScheduledTime: start, MeetingDuration: 3600, RepeatType: "Daily", TimeZone: "UTC",
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.EndMeeting(ctx, &dto.EndMeetingReq{
		MeetingID: id, UserID: "host", EndType: dto.Int32Ptr(dto.MeetingEndNormal),
	}); err != nil {
		t.Fatal(err)
	}
	got, err := meetings.TakeWithError(ctx, id)
	if err != nil || got.Status != model.MeetingStatusScheduled || got.ScheduledTime != start+2*86400 || got.RepeatTimes != 0 {
		t.Fatalf("bad open-ended meeting after close: %+v %v", got, err)
	}
}

func TestPatrolOnceAdvancesRecurringMeetingsAndReleasesLockOnError(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	now := time.Now().Unix()

	const (
		recurActive    = "000000961"
		recurExhausted = "000000962"
	)
	_ = meetings.Create(ctx, []*model.MeetingInfo{
		{
			MeetingID:       recurActive,
			CreatorUserID:   "host",
			Status:          model.MeetingStatusScheduled,
			ScheduledTime:   now - 7200,
			MeetingDuration: 3600,
			RepeatType:      "Daily",
			RepeatTimes:     4,
			TimeZone:        "UTC",
		},
		{
			MeetingID:       recurExhausted,
			CreatorUserID:   "host",
			Status:          model.MeetingStatusScheduled,
			ScheduledTime:   now - 3*86400,
			MeetingDuration: 3600,
			RepeatType:      "Daily",
			RepeatTimes:     2,
			TimeZone:        "UTC",
		},
	})

	// 1. Transient LiveKit GetAllRooms error releases patrol lock immediately so a peer instance can retry.
	rtc.mu.Lock()
	rtc.getAllErr = errors.New("sfu temporarily unavailable")
	rtc.mu.Unlock()
	if err := svc.PatrolOnce(ctx); err == nil {
		t.Fatalf("expected PatrolOnce error when GetAllRooms fails")
	}
	if _, held := rdb.kv[rediskeys.MeetingPatrolLockKey()]; held {
		t.Fatalf("expected patrol lock released immediately after failed sweep")
	}

	// 2. Retry succeeds immediately without manual lock deletion; recurring series with remaining occurrences advances instead of completing.
	rtc.mu.Lock()
	rtc.getAllErr = nil
	rtc.mu.Unlock()
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce retry failed: %v", err)
	}

	mActive, err := meetings.TakeWithError(ctx, recurActive)
	if err != nil {
		t.Fatal(err)
	}
	if mActive.Status != model.MeetingStatusScheduled || mActive.ScheduledTime <= now || mActive.RepeatTimes != 3 {
		t.Fatalf("expected recurring meeting advanced to future Scheduled occurrence with repeat_times=3, got status=%s sched=%d rem=%d",
			mActive.Status, mActive.ScheduledTime, mActive.RepeatTimes)
	}

	mExhausted, err := meetings.TakeWithError(ctx, recurExhausted)
	if err != nil {
		t.Fatal(err)
	}
	if mExhausted.Status != model.MeetingStatusCompleted {
		t.Fatalf("expected exhausted recurring series marked Completed, got %s", mExhausted.Status)
	}
}

func TestPatrolOnceDoesNotCompleteMeetingCreatedAfterSnapshot(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const raceID = "000000971"

	// Simulate a meeting inserted and its LiveKit room created right after PatrolOnce snapshots GetAllRooms().
	injected := false
	rtc.onGetAllRooms = func() {
		if injected {
			return
		}
		injected = true
		_ = meetings.Create(ctx, []*model.MeetingInfo{{
			MeetingID:     raceID,
			CreatorUserID: "host",
			Title:         "Freshly Created Meeting",
			Status:        model.MeetingStatusInProgress,
			StartTime:     time.Now().Unix(),
		}})
		rtc.seedRoom(raceID, &dto.MeetingMetadata{}, "host")
		_ = rdb.Set(ctx, "om:presence:meeting:host", raceID, 4*time.Hour)
	}

	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce failed: %v", err)
	}
	if _, err := rtc.RoomExists(ctx, raceID); err != nil {
		t.Fatalf("expected newly created LiveKit room to remain active, got err=%v", err)
	}
	if m, err := meetings.TakeWithError(ctx, raceID); err != nil || m.Status != model.MeetingStatusInProgress {
		t.Fatalf("expected race meeting to stay In-Progress, got %+v err=%v", m, err)
	}
	if pres, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); pres != raceID {
		t.Fatalf("expected host presence preserved, got %q", pres)
	}

	// Transient RoomExists error on a snapshot-missing meeting must skip completion instead of falsely ending it.
	const staleID = "000000972"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     staleID,
		CreatorUserID: "cohost",
		Status:        model.MeetingStatusInProgress,
		StartTime:     time.Now().Unix(),
	}})
	rtc.onGetAllRooms = nil
	rtc.roomExistsErr = errors.New("sfu temporary network blip")
	rtc.mu.Lock()
	callsBefore := rtc.roomExistsCalls
	rtc.mu.Unlock()
	_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey()).Err()
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce transient RoomExists error unexpected: %v", err)
	}
	rtc.mu.Lock()
	callsAfter := rtc.roomExistsCalls
	rtc.mu.Unlock()
	if callsAfter <= callsBefore {
		t.Fatalf("expected second PatrolOnce to actually execute RoomExists check (%d -> %d)", callsBefore, callsAfter)
	}
	if m, err := meetings.TakeWithError(ctx, staleID); err != nil || m.Status != model.MeetingStatusInProgress {
		t.Fatalf("expected meeting spared on transient RoomExists failure, got %+v err=%v", m, err)
	}
}

func TestUpdateMeetingRejectsNonCreatorInviteesWithoutPartialWrite(t *testing.T) {
	svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mID = "000000973"

	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:      mID,
		CreatorUserID:  "host",
		Title:          "original",
		Status:         model.MeetingStatusInProgress,
		InviteeUserIDs: []string{"member"},
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "original", HostUserID: "new_host", CoHostUserID: []string{"cohost"}},
			},
		},
	}, "host", "new_host", "cohost")

	// 1. Demoted ex-host creator ("host") cannot update meeting or end meeting after host transfer.
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("host", "sh"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		Title:          dto.StringPtr("changed"),
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 for demoted ex-creator UpdateMeeting, got %v", err)
	}
	if _, err := svc.EndMeeting(ctxWithUserAndSession("host", "sh"), &dto.EndMeetingReq{
		MeetingID: mID,
		UserID:    "host",
		EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 for demoted ex-creator EndMeeting, got %v", err)
	}

	// 2. Co-host tries to update both title and inviteeUserIDs -> must reject 200003 with zero DB/LiveKit mutation.
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("cohost", "sc"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "cohost",
		Title:          dto.StringPtr("changed"),
		InviteeUserIDs: []string{"outsider"},
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected 200003 MeetingAuthCheckError, got %v", err)
	}

	m, err := meetings.TakeWithError(ctx, mID)
	if err != nil {
		t.Fatal(err)
	}
	if m.Title != "original" || !slices.Equal(m.InviteeUserIDs, []string{"member"}) {
		t.Fatalf("partial DB write detected: title=%q invitees=%v", m.Title, m.InviteeUserIDs)
	}
	liveMeta, err := rtc.GetRoomData(ctx, mID)
	if err != nil {
		t.Fatal(err)
	}
	if liveMeta.Detail.Info.CreatorDefinedMeeting.Title != "original" {
		t.Fatalf("LiveKit title changed unexpectedly: %q", liveMeta.Detail.Info.CreatorDefinedMeeting.Title)
	}

	// 3. Current transferred dynamic host ("new_host") CAN manage inviteeUserIDs.
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("new_host", "snh"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "new_host",
		Title:          dto.StringPtr("updated_by_new_host"),
		InviteeUserIDs: []string{"member", "outsider"},
	}); err != nil {
		t.Fatalf("expected current dynamic host to update invitees, got %v", err)
	}
}

func TestUpdateMeetingRollsBackDBOnLiveKitMetadataFailure(t *testing.T) {
	svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mID = "000000974"

	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		CreatorUserID: "host",
		Title:         "original",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"lockMeeting":false}`,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "original", HostUserID: "host"},
			},
			Setting: &dto.MeetingSetting{LockMeeting: false},
		},
	}, "host")

	// Persistent metadata sync failure -> error returned, DB rolled back to original, LiveKit untouched.
	rtc.updateMetaErr = errors.New("sfu metadata rpc failed")
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("host", "sh"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		Title:          dto.StringPtr("second"),
		LockMeeting:    dto.BoolPtr(true),
	}); err == nil {
		t.Fatalf("expected UpdateMeeting error when LiveKit metadata sync persistently fails")
	}
	m, _ := meetings.TakeWithError(ctx, mID)
	if m.Title != "original" || !strings.Contains(m.Setting, `"lockMeeting":false`) {
		t.Fatalf("expected DB rolled back after metadata sync failure, got title=%q setting=%q", m.Title, m.Setting)
	}
	liveMeta, _ := rtc.GetRoomData(ctx, mID)
	if liveMeta.Detail.Info.CreatorDefinedMeeting.Title != "original" || liveMeta.Detail.Setting.LockMeeting {
		t.Fatalf("expected LiveKit metadata unchanged after failure, got %+v", liveMeta.Detail)
	}

	// Single transient failure recovers on retry and keeps DB and LiveKit in sync.
	rtc.updateMetaFailTimes = 1
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("host", "sh"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		Title:          dto.StringPtr("retried"),
		LockMeeting:    dto.BoolPtr(true),
	}); err == nil {
		t.Fatalf("expected error when updateMetaErr remains set on attempt 2")
	}
	rtc.updateMetaErr = nil
	rtc.updateMetaFailTimes = 1
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("host", "sh"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		Title:          dto.StringPtr("retried"),
		LockMeeting:    dto.BoolPtr(true),
	}); err != nil {
		t.Fatalf("expected UpdateMeeting to succeed after transient retry, got %v", err)
	}
	m2, _ := meetings.TakeWithError(ctx, mID)
	liveMeta2, _ := rtc.GetRoomData(ctx, mID)
	if m2.Title != "retried" || liveMeta2.Detail.Info.CreatorDefinedMeeting.Title != "retried" || !liveMeta2.Detail.Setting.LockMeeting {
		t.Fatalf("expected DB and LiveKit synced after retry: db=%q live=%q lock=%v",
			m2.Title, liveMeta2.Detail.Info.CreatorDefinedMeeting.Title, liveMeta2.Detail.Setting.LockMeeting)
	}
}

func TestCheckUserNotInOtherRoomSkipsEmptyRoomsAndPreservesPresenceOnRPCError(t *testing.T) {
	svc, _, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	rtc.seedRoom("empty_room", &dto.MeetingMetadata{})
	rtc.seedRoom("active_room", &dto.MeetingMetadata{}, "member")

	// 1. Cold cache (Unknown) performs authoritative scan across returned rooms and caches ConfirmedIdle for O(1) follow-up.
	if err := svc.checkUserNotInOtherRoom(ctx, "host", ""); err != nil {
		t.Fatalf("expected host not in any room on cold cache, got %v", err)
	}
	rtc.mu.Lock()
	allCalls, partCalls := rtc.getAllRoomsCalls, rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if allCalls != 1 || partCalls != 2 {
		t.Fatalf("expected cold-cache scan to verify both returned rooms (all=1, part=2), got all=%d part=%d", allCalls, partCalls)
	}
	if err := svc.checkUserNotInOtherRoom(ctx, "host", ""); err != nil {
		t.Fatalf("expected host not in any room on ConfirmedIdle cache, got %v", err)
	}
	rtc.mu.Lock()
	allCalls, partCalls = rtc.getAllRoomsCalls, rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if allCalls != 1 || partCalls != 2 {
		t.Fatalf("expected ConfirmedIdle O(1) fast path with 0 extra LiveKit RPCs, got all=%d part=%d", allCalls, partCalls)
	}

	// 2. Healthy eventHub with cached hit verifies only the cached room (1 RPC, 0 GetAllRooms).
	rtc.mu.Lock()
	rtc.getAllRoomsCalls = 0
	rtc.getParticipantsCalls = 0
	rtc.mu.Unlock()
	rtc.seedRoom("host_room", &dto.MeetingMetadata{}, "host")
	_ = rdb.Set(ctx, "om:presence:meeting:host", "host_room", time.Hour)
	if err := svc.checkUserNotInOtherRoom(ctx, "host", "other_room"); !errs.IsCode(err, errs.MeetingUserLimitError) {
		t.Fatalf("expected MeetingUserLimitError on cached room hit, got %v", err)
	}
	rtc.mu.Lock()
	allCalls, partCalls = rtc.getAllRoomsCalls, rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if allCalls != 0 || partCalls != 1 {
		t.Fatalf("expected cached hit to make 0 GetAllRooms and 1 GetParticipantUserIDs, got all=%d part=%d", allCalls, partCalls)
	}

	// 3. Cached presence encountering transient RPC error must NOT be cleared and must fail-close.
	rtc.mu.Lock()
	rtc.getParticipantsErr = errors.New("sfu timeout")
	rtc.mu.Unlock()
	if err := svc.checkUserNotInOtherRoom(ctx, "host", "other_room"); err == nil {
		t.Fatalf("expected checkUserNotInOtherRoom to fail-close on transient RPC error")
	}
	if pres, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); pres != "host_room" {
		t.Fatalf("expected cached presence preserved on transient RPC error, got %q", pres)
	}

	// 4a. Stale cached presence cleared triggers authoritative recovery scan across returned rooms and heals presence.
	rtc.mu.Lock()
	rtc.getParticipantsErr = nil
	delete(rtc.rooms, "host_room")
	rtc.rooms["active_room"].participants["host"] = &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{UserID: "host"}}
	rtc.getAllRoomsCalls = 0
	rtc.getParticipantsCalls = 0
	rtc.mu.Unlock()
	_ = rdb.Set(ctx, "om:presence:meeting:host", "stale_missing_room", time.Hour)
	if err := svc.checkUserNotInOtherRoom(ctx, "host", "other_room"); !errs.IsCode(err, errs.MeetingUserLimitError) {
		t.Fatalf("expected anomaly recovery to detect host in active_room, got %v", err)
	}
	rtc.mu.Lock()
	allCalls, partCalls = rtc.getAllRoomsCalls, rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if allCalls != 1 || (partCalls != 2 && partCalls != 3) {
		t.Fatalf("expected stale cache check (1) + room scan (1..2 depending on map order) = 2..3 part calls & 1 GetAllRooms, got all=%d part=%d", allCalls, partCalls)
	}
	if pres, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); pres != "active_room" {
		t.Fatalf("expected anomaly recovery to heal presence to active_room, got %q", pres)
	}

	// 4b. When eventHub is nil, scan verifies both returned rooms authoritatively.
	origHub := svc.eventHub
	svc.eventHub = nil
	defer func() { svc.eventHub = origHub }()
	rtc.mu.Lock()
	delete(rtc.rooms["active_room"].participants, "host")
	rtc.getAllRoomsCalls = 0
	rtc.getParticipantsCalls = 0
	rtc.mu.Unlock()
	if err := svc.checkUserNotInOtherRoom(ctx, "host", ""); err != nil {
		t.Fatalf("expected host not in any room with eventHub=nil, got %v", err)
	}
	rtc.mu.Lock()
	allCalls, partCalls = rtc.getAllRoomsCalls, rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if allCalls != 1 || partCalls != 2 {
		t.Fatalf("expected eventHub=nil scan to verify both returned rooms (all=1, part=2), got all=%d part=%d", allCalls, partCalls)
	}
}

func TestCheckUserNotInOtherRoomDetectsParticipantWhenListRoomsReportsZeroCount(t *testing.T) {
	svc, _, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	rtc.seedRoom("active_room", &dto.MeetingMetadata{}, "host")
	rtc.mu.Lock()
	rtc.laggingParticipantCountMap["active_room"] = true
	rtc.mu.Unlock()
	_ = rdb.Set(ctx, "om:presence:meeting:host", "active_room", time.Hour)
	if err := rdb.Del(ctx, "om:presence:meeting:host").Err(); err != nil {
		t.Fatal(err)
	}

	if err := svc.checkUserNotInOtherRoom(ctx, "host", "other_room"); !errs.IsCode(err, errs.MeetingUserLimitError) {
		t.Fatalf("expected MeetingUserLimitError when ListRooms lags NumParticipants at 0, got %v", err)
	}
	if pres, err := rdb.Get(ctx, "om:presence:meeting:host").Result(); err != nil || pres != "active_room" {
		t.Fatalf("expected presence healed to active_room, got %q err=%v", pres, err)
	}
}

func TestJoinMeetingCannotReopenMeetingEndedConcurrently(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mID = "000000975"

	// Part A: EndMeeting holds withRoomLock while JoinMeeting passes pre-lock check.
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		CreatorUserID: "host",
		Title:         "Concurrent End/Join",
		Status:        model.MeetingStatusInProgress,
		StartTime:     time.Now().Unix(),
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "Concurrent End/Join", HostUserID: "host"},
			},
		},
	}, "host")

	endInsideLock := make(chan struct{})
	releaseEnd := make(chan struct{})
	var once sync.Once
	rtc.onGetParticipants = func(roomID string) {
		if roomID == mID {
			once.Do(func() {
				close(endInsideLock)
				<-releaseEnd
			})
		}
	}

	endDone := make(chan error, 1)
	go func() {
		_, err := svc.EndMeeting(ctxWithUserAndSession("host", "sh"), &dto.EndMeetingReq{
			MeetingID: mID,
			UserID:    "host",
			EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
		})
		endDone <- err
	}()
	<-endInsideLock

	joinDone := make(chan error, 1)
	go func() {
		_, err := svc.JoinMeeting(ctxWithUserAndSession("host", "sh2"), &dto.JoinMeetingReq{
			MeetingID: mID,
			UserID:    "host",
		})
		joinDone <- err
	}()
	time.Sleep(40 * time.Millisecond)
	close(releaseEnd)

	if err := <-endDone; err != nil {
		t.Fatalf("EndMeeting failed: %v", err)
	}
	if err := <-joinDone; !errs.IsCode(err, errs.MeetingCompleteError) {
		t.Fatalf("expected JoinMeeting rejected with MeetingCompleteError, got %v", err)
	}
	if m, err := meetings.TakeWithError(ctx, mID); err != nil || m.Status != model.MeetingStatusCompleted {
		t.Fatalf("expected meeting to remain Completed, got %+v err=%v", m, err)
	}
	if _, err := rtc.RoomExists(ctx, mID); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected LiveKit room not recreated, got err=%v", err)
	}
	if pres, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); pres != "" {
		t.Fatalf("expected host presence cleared and not restored by late JoinMeeting, got %q", pres)
	}

	// Part B: Missing-room branch also re-reads DB status under withRoomLock.
	const mID2 = "000000975b"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID2,
		CreatorUserID: "host",
		Title:         "No Room Race",
		Status:        model.MeetingStatusInProgress,
		StartTime:     time.Now().Unix(),
	}})
	localMu := &svc.roomLocks[roomLockShardIndex(mID2)]
	localMu.Lock()
	joinDone2 := make(chan error, 1)
	go func() {
		_, err := svc.JoinMeeting(ctxWithUserAndSession("host", "sh3"), &dto.JoinMeetingReq{
			MeetingID: mID2,
			UserID:    "host",
		})
		joinDone2 <- err
	}()
	time.Sleep(40 * time.Millisecond)
	_ = meetings.Update(ctx, mID2, map[string]any{"status": model.MeetingStatusCompleted})
	localMu.Unlock()

	if err := <-joinDone2; !errs.IsCode(err, errs.MeetingCompleteError) {
		t.Fatalf("expected missing-room JoinMeeting rejected after concurrent completion, got %v", err)
	}
	if _, err := rtc.RoomExists(ctx, mID2); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected missing-room JoinMeeting not to create room, got err=%v", err)
	}
}

func TestPatrolDirectCallAbortsCloseWhenSecondParticipantRejoins(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mID = "000000976"

	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:      mID,
		CreatorUserID:  "host",
		InviteeUserIDs: []string{"member"},
		MeetingType:    model.MeetingTypeDirectCall,
		Status:         model.MeetingStatusInProgress,
		StartTime:      time.Now().Add(-5 * time.Minute).Unix(),
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{}, "host")
	soloKey := rediskeys.MeetingSoloSinceKey(mID)
	_ = rdb.Set(ctx, soloKey, strconv.FormatInt(time.Now().Add(-180*time.Second).Unix(), 10), 10*time.Minute)

	rejoined := false
	rtc.onGetParticipants = func(roomID string) {
		if roomID != mID || rejoined {
			return
		}
		rejoined = true
		rtc.mu.Lock()
		if st, ok := rtc.rooms[mID]; ok {
			st.participants["member"] = &dto.ParticipantMetaData{
				UserInfo: &dto.UserInfo{UserID: "member", Nickname: "Nick_member"},
			}
		}
		rtc.mu.Unlock()
	}

	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce failed: %v", err)
	}
	if _, err := rtc.RoomExists(ctx, mID); err != nil {
		t.Fatalf("expected direct_call room preserved after second participant rejoined, got err=%v", err)
	}
	if m, err := meetings.TakeWithError(ctx, mID); err != nil || m.Status != model.MeetingStatusInProgress {
		t.Fatalf("expected direct_call to stay In-Progress, got %+v err=%v", m, err)
	}
	if len(rtc.closedRooms) != 0 {
		t.Fatalf("expected no rooms closed, got %v", rtc.closedRooms)
	}
	if val, err := rdb.Get(ctx, soloKey).Result(); err == nil || val != "" {
		t.Fatalf("expected solo_since cleared after rejoin, got val=%q err=%v", val, err)
	}
	rtc.mu.Lock()
	calls := rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if calls < 2 {
		t.Fatalf("expected lock-held recheck of participants (>=2 calls), got %d", calls)
	}
}

func TestUpdateMeetingMetadataTimeoutReconcilesAndEndpointNotFoundRollsBack(t *testing.T) {
	svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mID = "000000977"

	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		CreatorUserID: "host",
		Title:         "original",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"lockMeeting":false}`,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "original", HostUserID: "host"},
			},
			Setting: &dto.MeetingSetting{LockMeeting: false},
		},
	}, "host")

	// Case 1: UpdateMetadata applied remotely, then timed out -> read-back confirms match, returns nil, no rollback.
	rtc.updateMetaHook = func(info *dto.MeetingMetadata) error {
		rtc.overwriteRoomMeta(mID, info)
		return context.DeadlineExceeded
	}
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("host", "sh"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		Title:          dto.StringPtr("applied"),
		LockMeeting:    dto.BoolPtr(true),
	}); err != nil {
		t.Fatalf("expected UpdateMeeting to reconcile timeout when remote already matched, got %v", err)
	}
	m, _ := meetings.TakeWithError(ctx, mID)
	liveMeta, _ := rtc.GetRoomData(ctx, mID)
	if m.Title != "applied" || liveMeta.Detail.Info.CreatorDefinedMeeting.Title != "applied" || !liveMeta.Detail.Setting.LockMeeting {
		t.Fatalf("expected DB and LiveKit reconciled to 'applied', got db=%q live=%q lock=%v",
			m.Title, liveMeta.Detail.Info.CreatorDefinedMeeting.Title, liveMeta.Detail.Setting.LockMeeting)
	}

	// Case 2: Generic "endpoint not found" is NOT treated as room-not-found -> rolls back DB and returns error.
	rtc.updateMetaHook = func(_ *dto.MeetingMetadata) error {
		return errors.New("endpoint not found")
	}
	if _, err := svc.UpdateMeeting(ctxWithUserAndSession("host", "sh"), &dto.UpdateMeetingReq{
		MeetingID:      mID,
		UpdatingUserID: "host",
		Title:          dto.StringPtr("should-rollback"),
	}); err == nil {
		t.Fatalf("expected UpdateMeeting error on endpoint not found")
	}
	m2, _ := meetings.TakeWithError(ctx, mID)
	liveMeta2, _ := rtc.GetRoomData(ctx, mID)
	if m2.Title != "applied" || liveMeta2.Detail.Info.CreatorDefinedMeeting.Title != "applied" {
		t.Fatalf("expected DB rolled back to 'applied' on endpoint not found, got db=%q live=%q",
			m2.Title, liveMeta2.Detail.Info.CreatorDefinedMeeting.Title)
	}
}

func TestJoinMeetingCannotAdvanceRecurringNextOccurrenceAfterConcurrentEnd(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mID = "000000978"
	day1 := time.Now().Unix()
	day2 := day1 + 86400

	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:       mID,
		CreatorUserID:   "host",
		Title:           "Daily Standup",
		Status:          model.MeetingStatusInProgress,
		ScheduledTime:   day1,
		MeetingDuration: 1800,
		StartTime:       day1,
		RepeatType:      "Daily",
		RepeatTimes:     3,
		TimeZone:        "UTC",
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "Daily Standup", HostUserID: "host"},
			},
		},
	}, "host")

	endInsideLock := make(chan struct{})
	releaseEnd := make(chan struct{})
	var once sync.Once
	rtc.onGetParticipants = func(roomID string) {
		if roomID == mID {
			once.Do(func() {
				close(endInsideLock)
				<-releaseEnd
			})
		}
	}

	endDone := make(chan error, 1)
	go func() {
		_, err := svc.EndMeeting(ctxWithUserAndSession("host", "sh"), &dto.EndMeetingReq{
			MeetingID: mID,
			UserID:    "host",
			EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
		})
		endDone <- err
	}()
	<-endInsideLock

	joinDone := make(chan error, 1)
	go func() {
		_, err := svc.JoinMeeting(ctxWithUserAndSession("host", "sh2"), &dto.JoinMeetingReq{
			MeetingID: mID,
			UserID:    "host",
		})
		joinDone <- err
	}()
	time.Sleep(40 * time.Millisecond)
	close(releaseEnd)

	if err := <-endDone; err != nil {
		t.Fatalf("EndMeeting recurring failed: %v", err)
	}
	if err := <-joinDone; !errs.IsCode(err, errs.MeetingCompleteError) {
		t.Fatalf("expected late recurring JoinMeeting rejected with MeetingCompleteError, got %v", err)
	}
	got, err := meetings.TakeWithError(ctx, mID)
	if err != nil || got.Status != model.MeetingStatusScheduled || got.ScheduledTime != day2 || got.RepeatTimes != 2 {
		t.Fatalf("expected next occurrence untouched (Scheduled, day2, repeat=2), got %+v err=%v", got, err)
	}
	if _, err := rtc.RoomExists(ctx, mID); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected LiveKit room not recreated for next occurrence, got err=%v", err)
	}
	if pres, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); pres != "" {
		t.Fatalf("expected host presence cleared after recurring end, got %q", pres)
	}
}

func TestEndMeetingRecurringDuplicateNormalEndIsIdempotent(t *testing.T) {
	svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	const mRec = "000000979"
	day1 := time.Now().Unix()
	day2 := day1 + 86400

	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:       mRec,
		CreatorUserID:   "host",
		Title:           "Recurring Idempotency",
		Status:          model.MeetingStatusInProgress,
		ScheduledTime:   day1,
		MeetingDuration: 1800,
		StartTime:       day1,
		RepeatType:      "Daily",
		RepeatTimes:     3,
		TimeZone:        "UTC",
	}})
	rtc.seedRoom(mRec, &dto.MeetingMetadata{}, "host")

	// Concurrent double EndMeeting(Normal) must advance only once.
	var wg sync.WaitGroup
	errsCh := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := svc.EndMeeting(ctxWithUserAndSession("host", fmt.Sprintf("s%d", idx)), &dto.EndMeetingReq{
				MeetingID: mRec,
				UserID:    "host",
				EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
			})
			errsCh <- err
		}(i)
	}
	wg.Wait()
	close(errsCh)
	for err := range errsCh {
		if err != nil {
			t.Fatalf("concurrent EndMeeting(Normal) failed: %v", err)
		}
	}
	got, err := meetings.TakeWithError(ctx, mRec)
	if err != nil || got.Status != model.MeetingStatusScheduled || got.ScheduledTime != day2 || got.RepeatTimes != 2 {
		t.Fatalf("expected single occurrence advance after concurrent double end, got %+v err=%v", got, err)
	}

	// Sequential duplicate EndMeeting(Normal) while Scheduled with no room must also be idempotent.
	if _, err := svc.EndMeeting(ctxWithUserAndSession("host", "s2"), &dto.EndMeetingReq{
		MeetingID: mRec,
		UserID:    "host",
		EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
	}); err != nil {
		t.Fatalf("duplicate sequential EndMeeting(Normal) failed: %v", err)
	}
	got2, err := meetings.TakeWithError(ctx, mRec)
	if err != nil || got2.Status != model.MeetingStatusScheduled || got2.ScheduledTime != day2 || got2.RepeatTimes != 2 {
		t.Fatalf("expected next occurrence preserved on duplicate end, got %+v err=%v", got2, err)
	}

	// Completed non-recurring meeting duplicate EndMeeting(Normal) is idempotent.
	const mDone = "000000979b"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mDone,
		CreatorUserID: "host",
		Title:         "Already Completed",
		Status:        model.MeetingStatusCompleted,
	}})
	if _, err := svc.EndMeeting(ctxWithUserAndSession("host", "s3"), &dto.EndMeetingReq{
		MeetingID: mDone,
		UserID:    "host",
		EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
	}); err != nil {
		t.Fatalf("duplicate EndMeeting(Normal) on Completed meeting failed: %v", err)
	}
	doneAfter, _ := meetings.TakeWithError(ctx, mDone)
	if doneAfter.Status != model.MeetingStatusCompleted {
		t.Fatalf("expected Completed meeting unchanged, got %+v", doneAfter)
	}
}

func TestCheckUserNotInOtherRoomRecoversWhenRedisPresenceDeleted(t *testing.T) {
	svc, meetings, _, _, rdb, _, _ := newTestMeetingEnv(t)
	hostCtx := ctxWithUserAndSession("host", "sh")

	respA, err := svc.CreateImmediateMeeting(hostCtx, &dto.CreateImmediateMeetingReq{
		CreatorUserID: "host",
		CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
			Title: "Meeting A",
		},
	})
	if err != nil {
		t.Fatalf("create Meeting A failed: %v", err)
	}
	meetingAID := respA.Detail.Info.SystemGenerated.MeetingID

	if _, err := svc.CreateImmediateMeeting(hostCtx, &dto.CreateImmediateMeetingReq{
		CreatorUserID: "host",
		CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
			Title: "Meeting B blocked",
		},
	}); !errs.IsCode(err, errs.MeetingUserLimitError) {
		t.Fatalf("expected Meeting B rejected with MeetingUserLimitError, got %v", err)
	}

	// Delete only the Redis active-meeting key while the user remains in LiveKit room A.
	if err := rdb.Del(context.Background(), "om:presence:meeting:host").Err(); err != nil {
		t.Fatalf("del presence key failed: %v", err)
	}
	if _, err := svc.CreateImmediateMeeting(hostCtx, &dto.CreateImmediateMeetingReq{
		CreatorUserID: "host",
		CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
			Title: "Meeting B after key loss",
		},
	}); !errs.IsCode(err, errs.MeetingUserLimitError) {
		t.Fatalf("expected Meeting B still rejected after Redis key loss, got %v", err)
	}
	if healed, _ := rdb.Get(context.Background(), "om:presence:meeting:host").Result(); healed != meetingAID {
		t.Fatalf("expected presence healed to %q, got %q", meetingAID, healed)
	}
	if list, err := meetings.FindByStatus(context.Background(), []string{model.MeetingStatusInProgress}); err != nil || len(list) != 1 {
		t.Fatalf("expected only Meeting A in progress, got len=%d err=%v", len(list), err)
	}
}

func TestUpdateMeetingMetadataUncertainPreservesDBAndReconcilesInPatrol(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	runSubcase := func(t *testing.T, mID string, remoteAppliedBeforeTimeout bool) {
		t.Helper()
		_ = meetings.Create(ctx, []*model.MeetingInfo{{
			MeetingID:     mID,
			CreatorUserID: "host",
			Title:         "old",
			Status:        model.MeetingStatusInProgress,
			Setting:       `{"lockMeeting":false}`,
		}})
		rtc.seedRoom(mID, &dto.MeetingMetadata{
			Detail: &dto.MeetingInfoSetting{
				Info: &dto.MeetingInfo{
					SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
					CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "old", HostUserID: "host"},
				},
				Setting: &dto.MeetingSetting{LockMeeting: false},
			},
		}, "host")

		rtc.mu.Lock()
		rtc.getRoomDataErr = nil
		rtc.updateMetaHook = func(info *dto.MeetingMetadata) error {
			if remoteAppliedBeforeTimeout {
				rtc.overwriteRoomMeta(mID, info)
			}
			rtc.mu.Lock()
			rtc.getRoomDataErr = context.DeadlineExceeded
			rtc.mu.Unlock()
			return context.DeadlineExceeded
		}
		rtc.mu.Unlock()

		if _, err := svc.UpdateMeeting(ctxWithUserAndSession("host", "sh"), &dto.UpdateMeetingReq{
			MeetingID:      mID,
			UpdatingUserID: "host",
			Title:          dto.StringPtr("new"),
		}); err == nil {
			t.Fatalf("expected error on uncertain metadata sync")
		}
		m, _ := meetings.TakeWithError(ctx, mID)
		if m.Title != "new" {
			t.Fatalf("expected DB kept at 'new' when read-back failed, got %q", m.Title)
		}
		if !svc.isMeetingMetaDirty(ctx, mID) {
			t.Fatalf("expected dirty marker set after uncertain metadata sync")
		}
		if _, err := rdb.Get(ctx, rediskeys.MeetingMetaDirtyKey(mID)).Result(); err != nil {
			t.Fatalf("expected dirty marker persisted in Redis, got err=%v", err)
		}

		// Restore RPC availability and clear patrol cooldown key if any.
		rtc.mu.Lock()
		rtc.updateMetaHook = nil
		rtc.getRoomDataErr = nil
		rtc.mu.Unlock()
		_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey()).Err()

		if err := svc.PatrolOnce(ctx); err != nil {
			t.Fatalf("PatrolOnce reconcile failed: %v", err)
		}
		liveMeta, err := rtc.GetRoomData(ctx, mID)
		if err != nil {
			t.Fatalf("GetRoomData after patrol failed: %v", err)
		}
		if liveMeta.Detail.Info.CreatorDefinedMeeting.Title != "new" {
			t.Fatalf("expected LiveKit title reconciled to 'new', got %q", liveMeta.Detail.Info.CreatorDefinedMeeting.Title)
		}
		if svc.isMeetingMetaDirty(ctx, mID) {
			t.Fatalf("expected dirty marker cleared after patrol reconcile")
		}
	}

	t.Run("RemoteAppliedButReadBackTimedOut", func(t *testing.T) {
		runSubcase(t, "000000980a", true)
	})
	t.Run("RemoteUnchangedAndReadBackTimedOut", func(t *testing.T) {
		runSubcase(t, "000000980b", false)
	})
}

func TestDirectCallAtomicCreationAndFullEndpointIsolation(t *testing.T) {
	ctx := context.Background()

	// 1. Failure compensation: callee GetJoinToken error rolls back room, DB, bindings, and leaves no in_meeting presence.
	t.Run("RollbackOnCalleeTokenError", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		rtc.joinTokenErr = errors.New("livekit callee token error")

		_, err := svc.CreateDirectCallMeeting(ctx, &dto.CreateDirectCallMeetingReq{
			CallID:          "call_fail_tok",
			CallerUserID:    "host",
			CallerSessionID: "sess_host_1",
			CalleeUserID:    "member",
			CalleeSessionID: "sess_member_1",
			Title:           "Direct Fail Token",
		})
		if err == nil {
			t.Fatal("expected CreateDirectCallMeeting to fail on callee token error")
		}
		if len(rtc.closedRooms) != 1 {
			t.Fatalf("expected newly created LiveKit room closed on rollback, got %v", rtc.closedRooms)
		}
		if len(meetings.items) != 0 {
			t.Fatalf("expected DB record deleted on rollback, got %d items", len(meetings.items))
		}
		if v, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); v != "" {
			t.Fatalf("expected no host in_meeting presence on rollback, got %q", v)
		}
		if v, _ := rdb.Get(ctx, "om:presence:meeting:member").Result(); v != "" {
			t.Fatalf("expected no member in_meeting presence on rollback, got %q", v)
		}
	})

	// 2. Failure compensation: Redis session bind error rolls back room, DB, and leaves no presence.
	t.Run("RollbackOnSessionBindError", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		rdb.setErr = errors.New("redis unavailable")

		_, err := svc.CreateDirectCallMeeting(ctx, &dto.CreateDirectCallMeetingReq{
			CallID:          "call_fail_bind",
			CallerUserID:    "host",
			CallerSessionID: "sess_host_1",
			CalleeUserID:    "member",
			CalleeSessionID: "sess_member_1",
			Title:           "Direct Fail Bind",
		})
		if err == nil {
			t.Fatal("expected CreateDirectCallMeeting to fail on session bind Redis error")
		}
		if len(rtc.closedRooms) != 1 {
			t.Fatalf("expected LiveKit room closed on bind rollback, got %v", rtc.closedRooms)
		}
		if len(meetings.items) != 0 {
			t.Fatalf("expected DB record deleted on bind rollback, got %d items", len(meetings.items))
		}
		if v, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); v != "" {
			t.Fatalf("expected no presence persisted on bind rollback, got %q", v)
		}
	})

	// 3. Full-endpoint isolation & session binding enforcement for direct_call rooms.
	t.Run("FullEndpointIsolationAndSessionBinding", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)

		resp, err := svc.CreateDirectCallMeeting(ctx, &dto.CreateDirectCallMeetingReq{
			CallID:          "call_ok_1",
			CallerUserID:    "host",
			CallerSessionID: "sess_host_1",
			CalleeUserID:    "member",
			CalleeSessionID: "sess_member_1",
			Title:           "1v1 Private Call",
		})
		if err != nil {
			t.Fatalf("CreateDirectCallMeeting failed: %v", err)
		}
		mid := resp.MeetingID
		if mid == "" || resp.CallerLiveKit == nil || resp.CalleeLiveKit == nil {
			t.Fatalf("unexpected CreateDirectCallMeeting resp: %+v", resp)
		}

		stored, err := meetings.TakeWithError(ctx, mid)
		if err != nil {
			t.Fatalf("TakeWithError failed: %v", err)
		}
		if stored.MeetingType != model.MeetingTypeDirectCall ||
			stored.DirectCallID != "call_ok_1" ||
			stored.DirectCallerUserID != "host" ||
			stored.DirectCalleeUserID != "member" {
			t.Fatalf("direct_call immutable fields not persisted: %+v", stored)
		}
		// Seed member into LiveKit room participants as if callee connected.
		rtc.mu.Lock()
		rtc.rooms[mid].participants["member"] = &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{UserID: "member", Nickname: "MemberUser"}}
		rtc.mu.Unlock()

		hostCtx := ctxWithUserAndSession("host", "sess_host_1")
		hostOtherCtx := ctxWithUserAndSession("host", "sess_host_other")
		memberCtx := ctxWithUserAndSession("member", "sess_member_1")
		memberOtherCtx := ctxWithUserAndSession("member", "sess_member_other")
		outsiderCtx := ctxWithUserAndSession("outsider", "sess_outsider_1")

		// Outsider rejected across ALL meeting endpoints.
		if _, err := svc.JoinMeeting(outsiderCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "outsider"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider JoinMeeting err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.GetMeetingToken(outsiderCtx, &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "outsider"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider GetMeetingToken err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.GetMeeting(outsiderCtx, &dto.GetMeetingReq{MeetingID: mid, UserID: "outsider"}); err == nil {
			t.Fatal("outsider GetMeeting must be rejected")
		}
		if _, err := svc.UpdateMeeting(outsiderCtx, &dto.UpdateMeetingReq{MeetingID: mid, UpdatingUserID: "outsider", Title: dto.StringPtr("hacked")}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider UpdateMeeting err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.LeaveMeeting(outsiderCtx, &dto.LeaveMeetingReq{MeetingID: mid, UserID: "outsider"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider LeaveMeeting err = %v, want MeetingAuthCheckError", err)
		}
		normalEnd := &dto.FlexInt32{Value: dto.MeetingEndNormal}
		if _, err := svc.EndMeeting(outsiderCtx, &dto.EndMeetingReq{MeetingID: mid, UserID: "outsider", EndType: normalEnd}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider EndMeeting err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.GetPersonalMeetingSettings(outsiderCtx, &dto.GetPersonalMeetingSettingsReq{MeetingID: mid, UserID: "outsider"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider GetPersonalMeetingSettings err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.SetPersonalMeetingSettings(outsiderCtx, &dto.SetPersonalMeetingSettingsReq{MeetingID: mid, UserID: "outsider", MicrophoneOnEntry: dto.BoolPtr(false)}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider SetPersonalMeetingSettings err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.OperateRoomAllStream(outsiderCtx, &dto.OperateRoomAllStreamReq{MeetingID: mid, OperatorUserID: "outsider", MicrophoneOnEntry: dto.BoolPtr(false)}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider OperateRoomAllStream err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.ModifyMeetingParticipantNickName(outsiderCtx, &dto.ModifyMeetingParticipantNickNameReq{MeetingID: mid, UserID: "outsider", ParticipantUserID: "outsider", Nickname: "Evil"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider ModifyMeetingParticipantNickName err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.RemoveMeetingParticipants(outsiderCtx, &dto.RemoveMeetingParticipantsReq{MeetingID: mid, UserID: "outsider", ParticipantUserIDs: []string{"member"}}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider RemoveMeetingParticipants err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.SetMeetingHostInfo(outsiderCtx, &dto.SetMeetingHostInfoReq{MeetingID: mid, UserID: "outsider", HostUserID: dto.StringPtr("outsider")}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("outsider SetMeetingHostInfo err = %v, want MeetingAuthCheckError", err)
		}

		// Same user on a DIFFERENT session must be rejected across direct_call endpoints.
		if _, err := svc.GetMeetingToken(hostOtherCtx, &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "host"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("mismatched session GetMeetingToken err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.JoinMeeting(memberOtherCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "member"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("mismatched session JoinMeeting err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.GetPersonalMeetingSettings(hostOtherCtx, &dto.GetPersonalMeetingSettingsReq{MeetingID: mid, UserID: "host"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("mismatched session GetPersonalMeetingSettings err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.SetPersonalMeetingSettings(hostOtherCtx, &dto.SetPersonalMeetingSettingsReq{MeetingID: mid, UserID: "host", MicrophoneOnEntry: dto.BoolPtr(false)}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("mismatched session SetPersonalMeetingSettings err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.ModifyMeetingParticipantNickName(memberOtherCtx, &dto.ModifyMeetingParticipantNickNameReq{MeetingID: mid, UserID: "member", ParticipantUserID: "member", Nickname: "Other"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("mismatched session ModifyMeetingParticipantNickName err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.LeaveMeeting(memberOtherCtx, &dto.LeaveMeetingReq{MeetingID: mid, UserID: "member"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("mismatched session LeaveMeeting err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.EndMeeting(hostOtherCtx, &dto.EndMeetingReq{MeetingID: mid, UserID: "host", EndType: normalEnd}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("mismatched session EndMeeting err = %v, want MeetingAuthCheckError", err)
		}

		// Fixed peers cannot invoke prohibited management endpoints or mutate the other peer's settings/nickname.
		if _, err := svc.UpdateMeeting(hostCtx, &dto.UpdateMeetingReq{MeetingID: mid, UpdatingUserID: "host", Title: dto.StringPtr("Renamed")}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("peer UpdateMeeting err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.SetMeetingHostInfo(hostCtx, &dto.SetMeetingHostInfoReq{MeetingID: mid, UserID: "host", HostUserID: dto.StringPtr("member")}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("peer SetMeetingHostInfo err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.RemoveMeetingParticipants(hostCtx, &dto.RemoveMeetingParticipantsReq{MeetingID: mid, UserID: "host", ParticipantUserIDs: []string{"member"}}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("peer RemoveMeetingParticipants err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.OperateRoomAllStream(hostCtx, &dto.OperateRoomAllStreamReq{MeetingID: mid, OperatorUserID: "host", MicrophoneOnEntry: dto.BoolPtr(false)}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("peer OperateRoomAllStream err = %v, want MeetingAuthCheckError", err)
		}
		cancelType := &dto.FlexInt32{Value: dto.MeetingEndCancel}
		if _, err := svc.EndMeeting(hostCtx, &dto.EndMeetingReq{MeetingID: mid, UserID: "host", EndType: cancelType}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("peer EndMeeting(Cancel) err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.SetPersonalMeetingSettings(hostCtx, &dto.SetPersonalMeetingSettingsReq{MeetingID: mid, UserID: "member", MicrophoneOnEntry: dto.BoolPtr(false)}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("peer editing other peer settings err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.ModifyMeetingParticipantNickName(hostCtx, &dto.ModifyMeetingParticipantNickNameReq{MeetingID: mid, UserID: "host", ParticipantUserID: "member", Nickname: "RenamedPeer"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("peer renaming other peer err = %v, want MeetingAuthCheckError", err)
		}

		// Fixed peers with matching SessionID succeed on token renewal, self personal settings, self rename, and normal end.
		if tokResp, err := svc.GetMeetingToken(hostCtx, &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "host"}); err != nil || tokResp.LiveKit == nil || tokResp.LiveKit.Token == "" {
			t.Fatalf("matching caller GetMeetingToken failed: resp=%+v err=%v", tokResp, err)
		}
		if tokResp, err := svc.GetMeetingToken(memberCtx, &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "member"}); err != nil || tokResp.LiveKit == nil || tokResp.LiveKit.Token == "" {
			t.Fatalf("matching callee GetMeetingToken failed: resp=%+v err=%v", tokResp, err)
		}
		if _, err := svc.GetPersonalMeetingSettings(memberCtx, &dto.GetPersonalMeetingSettingsReq{MeetingID: mid, UserID: "member"}); err != nil {
			t.Fatalf("matching callee GetPersonalMeetingSettings failed: %v", err)
		}
		if _, err := svc.SetPersonalMeetingSettings(memberCtx, &dto.SetPersonalMeetingSettingsReq{MeetingID: mid, UserID: "member", MicrophoneOnEntry: dto.BoolPtr(false)}); err != nil {
			t.Fatalf("matching callee SetPersonalMeetingSettings failed: %v", err)
		}
		if _, err := svc.ModifyMeetingParticipantNickName(memberCtx, &dto.ModifyMeetingParticipantNickNameReq{MeetingID: mid, UserID: "member", ParticipantUserID: "member", Nickname: "MemberSelf"}); err != nil {
			t.Fatalf("matching callee self ModifyMeetingParticipantNickName failed: %v", err)
		}
		if _, err := svc.EndMeeting(memberCtx, &dto.EndMeetingReq{MeetingID: mid, UserID: "member", EndType: normalEnd}); err != nil {
			t.Fatalf("matching callee normal EndMeeting failed: %v", err)
		}

		// Closed direct_call room cannot be recreated via JoinMeeting and both peers' presence/session bindings are cleaned.
		if _, err := svc.JoinMeeting(hostCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "host"}); !errs.IsCode(err, errs.MeetingCompleteError) {
			t.Fatalf("closed direct_call JoinMeeting err = %v, want MeetingCompleteError", err)
		}
		if v, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); v != "" {
			t.Fatalf("expected host presence cleared after EndMeeting, got %q", v)
		}
		if v, _ := rdb.Get(ctx, "om:presence:meeting:member").Result(); v != "" {
			t.Fatalf("expected member presence cleared after EndMeeting, got %q", v)
		}
		if v, _ := rdb.Get(ctx, rediskeys.MeetingParticipantSessionKey(mid, "host")).Result(); v != "" {
			t.Fatalf("expected host session binding cleared, got %q", v)
		}
		if v, _ := rdb.Get(ctx, rediskeys.MeetingParticipantSessionKey(mid, "member")).Result(); v != "" {
			t.Fatalf("expected member session binding cleared, got %q", v)
		}
	})
}

func TestStage2AdmissionKickReconnectAndSessionRevocation(t *testing.T) {
	ctx := context.Background()

	t.Run("reliable session binding fails closed and rolls back room creation", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		rdb.setErr = errors.New("redis write failed") // force Redis Set failures on bindParticipantSessionRequired

		if _, err := svc.CreateImmediateMeeting(ctxWithUserAndSession("host", "s_host"), &dto.CreateImmediateMeetingReq{
			CreatorUserID: "host",
			CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
				Title: "FailBindRoom",
			},
			E2EERequired: boolPtr(false),
		}); err == nil {
			t.Fatal("expected CreateImmediateMeeting to fail when session binding fails")
		}
		if len(rtc.rooms) != 0 {
			t.Fatalf("expected LiveKit room rolled back on bind failure, remaining=%d", len(rtc.rooms))
		}
		if len(meetings.items) != 0 {
			t.Fatalf("expected Mongo meeting rolled back on bind failure, remaining=%d", len(meetings.items))
		}
	})

	t.Run("locked same-session reconnect, kick strips personalData and blocks re-entry until reinvited", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		// Run without RevocableAdmission to prove meeting-service kicked guard enforces block even without signal proxy.
		svc.admission = nil

		hostCtx := ctxWithUserAndSession("host", "s_host")
		memberCtx := ctxWithUserAndSession("member", "s_member")
		memberOtherCtx := ctxWithUserAndSession("member", "s_member_other")

		created, err := svc.CreateImmediateMeeting(hostCtx, &dto.CreateImmediateMeetingReq{
			CreatorUserID: "host",
			CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
				Title:    "Stage2 Lock Kick",
				Password: "pw1234",
			},
			E2EERequired: boolPtr(false),
		})
		if err != nil {
			t.Fatalf("CreateImmediateMeeting failed: %v", err)
		}
		mid := created.Detail.Info.SystemGenerated.MeetingID
		_ = meetings.Update(ctx, mid, map[string]any{"invitee_user_ids": []string{"member"}})

		// Member joins with valid password (not yet in LiveKit participants map, simulates pending connect).
		if _, err := svc.JoinMeeting(memberCtx, &dto.JoinMeetingReq{
			MeetingID: mid, UserID: "member", Password: "pw1234",
		}); err != nil {
			t.Fatalf("member JoinMeeting failed: %v", err)
		}

		// Lock the meeting while member is not yet connected (or briefly dropped) in LiveKit.
		if _, err := svc.UpdateMeeting(hostCtx, &dto.UpdateMeetingReq{
			MeetingID:      mid,
			UpdatingUserID: "host",
			LockMeeting:    dto.BoolPtr(true),
		}); err != nil {
			t.Fatalf("LockMeeting failed: %v", err)
		}

		// Same bound session can reconnect via GetMeetingToken AND JoinMeeting while locked.
		if resp, err := svc.GetMeetingToken(memberCtx, &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "member"}); err != nil || resp.LiveKit.Token == "" {
			t.Fatalf("same-session reconnect GetMeetingToken while locked failed: (%+v, %v)", resp, err)
		}
		if _, err := svc.JoinMeeting(memberCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "member", Password: "pw1234"}); err != nil {
			t.Fatalf("same-session reconnect JoinMeeting while locked failed: %v", err)
		}
		// Sibling session of member is rejected on both GetMeetingToken and locked JoinMeeting.
		if _, err := svc.GetMeetingToken(memberOtherCtx, &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "member"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("expected sibling session GetMeetingToken rejected with 200003, got %v", err)
		}
		if _, err := svc.JoinMeeting(memberOtherCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "member", Password: "pw1234"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("expected sibling session locked JoinMeeting rejected with 200003, got %v", err)
		}

		// Simulate member connected in LiveKit, then host kicks member.
		rtc.rooms[mid].participants["member"] = &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{UserID: "member", Nickname: "Member"}}
		remResp, err := svc.RemoveMeetingParticipants(hostCtx, &dto.RemoveMeetingParticipantsReq{
			MeetingID:          mid,
			UserID:             "host",
			ParticipantUserIDs: []string{"member"},
		})
		if err != nil || !slices.Contains(remResp.SuccessUserIDList, "member") {
			t.Fatalf("RemoveMeetingParticipants failed: resp=%+v err=%v", remResp, err)
		}

		// Verify PersonalData entry for kicked member was stripped from room metadata.
		metaAfterKick, err := rtc.GetRoomData(ctx, mid)
		if err != nil {
			t.Fatalf("GetRoomData failed: %v", err)
		}
		if findPersonalData(metaAfterKick, "member") != nil {
			t.Fatalf("expected PersonalData for kicked member to be stripped, still present: %+v", metaAfterKick.PersonalData)
		}

		// Unlock meeting: kicked member STILL cannot re-enter via JoinMeeting or GetMeetingToken or inspect GetMeeting!
		if _, err := svc.UpdateMeeting(hostCtx, &dto.UpdateMeetingReq{
			MeetingID:      mid,
			UpdatingUserID: "host",
			LockMeeting:    dto.BoolPtr(false),
		}); err != nil {
			t.Fatalf("unlock UpdateMeeting failed: %v", err)
		}
		if _, err := svc.JoinMeeting(memberCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "member", Password: "pw1234"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("expected kicked member JoinMeeting rejected even when unlocked, got %v", err)
		}
		if _, err := svc.GetMeetingToken(memberCtx, &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "member"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("expected kicked member GetMeetingToken rejected, got %v", err)
		}
		if _, err := svc.GetMeeting(memberCtx, &dto.GetMeetingReq{MeetingID: mid, UserID: "member"}); !errs.IsCode(err, errs.RecordNotFoundError) {
			t.Fatalf("expected kicked invitee GetMeeting masked with RecordNotFound, got %v", err)
		}

		// Re-attach RevocableAdmission and verify explicit creator re-invite via UpdateMeeting clears kick block & admission block.
		svc.admission = rtc
		if _, err := svc.UpdateMeeting(hostCtx, &dto.UpdateMeetingReq{
			MeetingID:      mid,
			UpdatingUserID: "host",
			InviteeUserIDs: []string{"member"},
		}); err != nil {
			t.Fatalf("re-invite UpdateMeeting failed: %v", err)
		}
		if !slices.Contains(rtc.clearedBlocks, mid+":member") {
			t.Fatalf("expected ClearParticipantBlock called on re-invite, got %v", rtc.clearedBlocks)
		}
		if _, err := svc.JoinMeeting(memberCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "member", Password: "pw1234"}); err != nil {
			t.Fatalf("expected re-invited member JoinMeeting allowed, got %v", err)
		}
		if _, err := meetings.TakeWithError(ctx, mid); err != nil {
			t.Fatalf("meeting lookup failed: %v", err)
		}
		if v, _ := rdb.Get(ctx, rediskeys.MeetingKickedParticipantKey(mid, "member")).Result(); v != "" {
			t.Fatalf("expected kicked marker cleared after re-invite, got %q", v)
		}
	})

	t.Run("CleanPreviousMeetings evicts pending-connect bound sessions without marking host-kicked", func(t *testing.T) {
		svc, _, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		hostCtx := ctxWithUserAndSession("host", "s_host")
		memberCtx := ctxWithUserAndSession("member", "s_pending")

		created, err := svc.CreateImmediateMeeting(hostCtx, &dto.CreateImmediateMeetingReq{
			CreatorUserID: "host",
			CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
				Title: "Pending Evict Room",
			},
			E2EERequired: boolPtr(false),
		})
		if err != nil {
			t.Fatalf("CreateImmediateMeeting failed: %v", err)
		}
		mid := created.Detail.Info.SystemGenerated.MeetingID

		// Member calls JoinMeeting (session bound + presence set), NOT yet connected to LiveKit participants map.
		if _, err := svc.JoinMeeting(memberCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "member"}); err != nil {
			t.Fatalf("member JoinMeeting failed: %v", err)
		}

		// Revoke all sessions (e.g. password reset / logout) while member is still pending LiveKit connect.
		if err := svc.CleanPreviousMeetings(ctx, &dto.CleanPreviousMeetingsReq{
			UserID: "member",
			Reason: "password_changed",
		}); err != nil {
			t.Fatalf("CleanPreviousMeetings failed: %v", err)
		}
		if !slices.Contains(rtc.evictedUsers, mid+":member") {
			t.Fatalf("expected EvictParticipantSession called for pending-connect session, got evicted=%v kicked=%v", rtc.evictedUsers, rtc.kickedUsers)
		}
		if slices.Contains(rtc.kickedUsers, mid+":member") {
			t.Fatalf("CleanPreviousMeetings must NOT call host KickParticipant, got kicked=%v", rtc.kickedUsers)
		}
		if v, _ := rdb.Get(ctx, rediskeys.MeetingParticipantSessionKey(mid, "member")).Result(); v != "" {
			t.Fatalf("expected pending participant session binding cleared, got %q", v)
		}
		if _, err := svc.GetMeetingToken(memberCtx, &dto.GetMeetingTokenReq{MeetingID: mid, UserID: "member"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("expected revoked pending session GetMeetingToken rejected with 200003, got %v", err)
		}
		// Fresh session after re-login CAN legitimately JoinMeeting (not falsely marked host-kicked).
		if _, err := svc.JoinMeeting(ctxWithUserAndSession("member", "s_new_login"), &dto.JoinMeetingReq{MeetingID: mid, UserID: "member"}); err != nil {
			t.Fatalf("expected fresh login JoinMeeting allowed after logout/password reset, got %v", err)
		}
	})
}

func TestStage4RoleMatrixHostTransferValidationAndSFUPermissions(t *testing.T) {
	ctx := context.Background()

	t.Run("S4-01 host transfer and co-host target validation plus role matrix enforcement", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		const mID = "000004010"
		settingJSON, _ := json.Marshal(&dto.MeetingSetting{
			CanParticipantsEnableCamera:     true,
			CanParticipantsUnmuteMicrophone: true,
			CanParticipantsShareScreen:      true,
		})
		_ = meetings.Create(ctx, []*model.MeetingInfo{{
			MeetingID:     mID,
			CreatorUserID: "creator",
			Status:        model.MeetingStatusInProgress,
			Setting:       string(settingJSON),
		}})
		meta := &dto.MeetingMetadata{
			Detail: &dto.MeetingInfoSetting{
				Info: &dto.MeetingInfo{
					SystemGenerated: &dto.SystemGeneratedMeetingInfo{
						MeetingID:     mID,
						CreatorUserID: "creator",
						Status:        model.MeetingStatusInProgress,
					},
					CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{
						Title:        "Stage4 Role Matrix",
						HostUserID:   "creator",
						CoHostUserID: []string{"co1", "co2"},
					},
				},
				Setting: &dto.MeetingSetting{
					CanParticipantsEnableCamera:     true,
					CanParticipantsUnmuteMicrophone: true,
					CanParticipantsShareScreen:      true,
				},
			},
		}
		rtc.seedRoom(mID, meta, "creator", "co1", "co2", "att1", "disconnected_u", "lk-agent-translator-1")
		rtc.rooms[mID].participantStates["disconnected_u"] = lklivekit.ParticipantInfo_DISCONNECTED
		_ = rdb.Set(ctx, rediskeys.MeetingKickedParticipantKey(mID, "kicked_u"), "1", time.Hour)

		hostCtx := ctxWithUserAndSession("creator", "s_creator")
		co1Ctx := ctxWithUserAndSession("co1", "s_co1")
		attCtx := ctxWithUserAndSession("att1", "s_att1")

		// 1. SetMeetingHostInfo rejects empty, absent, disconnected, kicked, and agent targets.
		if _, err := svc.SetMeetingHostInfo(hostCtx, &dto.SetMeetingHostInfoReq{
			MeetingID: mID, UserID: "creator", HostUserID: dto.StringPtr("   "),
		}); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("empty host transfer err = %v, want ArgsError", err)
		}
		for _, badTarget := range []string{"outsider", "disconnected_u", "kicked_u", "lk-agent-translator-1"} {
			if _, err := svc.SetMeetingHostInfo(hostCtx, &dto.SetMeetingHostInfoReq{
				MeetingID: mID, UserID: "creator", HostUserID: dto.StringPtr(badTarget),
			}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
				t.Fatalf("transfer host to %q err = %v, want MeetingAuthCheckError", badTarget, err)
			}
			if _, err := svc.SetMeetingHostInfo(hostCtx, &dto.SetMeetingHostInfoReq{
				MeetingID: mID, UserID: "creator", CoHostUserIDs: []string{badTarget},
			}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
				t.Fatalf("assign co-host %q err = %v, want MeetingAuthCheckError", badTarget, err)
			}
		}

		// 2. Co-host can moderate attendee, CANNOT moderate host or another co-host, CANNOT end meeting.
		if _, err := svc.SetPersonalMeetingSettings(co1Ctx, &dto.SetPersonalMeetingSettingsReq{
			MeetingID: mID, UserID: "att1", MicrophoneOnEntry: dto.BoolPtr(false),
		}); err != nil {
			t.Fatalf("co-host mute attendee failed: %v", err)
		}
		if _, err := svc.SetPersonalMeetingSettings(co1Ctx, &dto.SetPersonalMeetingSettingsReq{
			MeetingID: mID, UserID: "co2", MicrophoneOnEntry: dto.BoolPtr(false),
		}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("co-host mute co-host err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.SetPersonalMeetingSettings(co1Ctx, &dto.SetPersonalMeetingSettingsReq{
			MeetingID: mID, UserID: "creator", MicrophoneOnEntry: dto.BoolPtr(false),
		}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("co-host mute host err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.ModifyMeetingParticipantNickName(co1Ctx, &dto.ModifyMeetingParticipantNickNameReq{
			MeetingID: mID, UserID: "co1", ParticipantUserID: "co2", Nickname: "BlockedRename",
		}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("co-host rename co-host err = %v, want MeetingAuthCheckError", err)
		}
		remCo, err := svc.RemoveMeetingParticipants(co1Ctx, &dto.RemoveMeetingParticipantsReq{
			MeetingID: mID, UserID: "co1", ParticipantUserIDs: []string{"creator", "co2", "att1"},
		})
		if err != nil {
			t.Fatalf("co-host RemoveMeetingParticipants failed: %v", err)
		}
		if !slices.Equal(remCo.SuccessUserIDList, []string{"att1"}) ||
			!slices.Contains(remCo.FailedUserIDList, "creator") ||
			!slices.Contains(remCo.FailedUserIDList, "co2") {
			t.Fatalf("unexpected co-host remove result: %+v", remCo)
		}
		// Re-add att1 for OperateRoomAllStream test
		rtc.rooms[mID].participants["att1"] = &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{UserID: "att1"}}
		rtc.rooms[mID].participantStates["att1"] = lklivekit.ParticipantInfo_ACTIVE
		rtc.toggleCalls = nil
		if _, err := svc.OperateRoomAllStream(co1Ctx, &dto.OperateRoomAllStreamReq{
			MeetingID: mID, OperatorUserID: "co1", MicrophoneOnEntry: dto.BoolPtr(false),
		}); err != nil {
			t.Fatalf("co-host OperateRoomAllStream failed: %v", err)
		}
		for _, tc := range rtc.toggleCalls {
			if tc.UserID == "creator" || tc.UserID == "co2" || tc.UserID == "co1" {
				t.Fatalf("co-host OperateRoomAllStream must only target attendees, muted %q", tc.UserID)
			}
		}
		if _, err := svc.EndMeeting(co1Ctx, &dto.EndMeetingReq{
			MeetingID: mID, UserID: "co1", EndType: dto.Int32Ptr(dto.MeetingEndNormal),
		}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("co-host EndMeeting err = %v, want MeetingAuthCheckError", err)
		}

		// 3. After transferring host to co1, ex-host creator cannot mute/kick new host co1, while creator can still EndMeeting.
		if _, err := svc.SetMeetingHostInfo(hostCtx, &dto.SetMeetingHostInfoReq{
			MeetingID: mID, UserID: "creator", HostUserID: dto.StringPtr("co1"),
		}); err != nil {
			t.Fatalf("valid host transfer to active co1 failed: %v", err)
		}
		if _, err := svc.SetPersonalMeetingSettings(hostCtx, &dto.SetPersonalMeetingSettingsReq{
			MeetingID: mID, UserID: "co1", MicrophoneOnEntry: dto.BoolPtr(false),
		}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("ex-host creator mute new host err = %v, want MeetingAuthCheckError", err)
		}
		if _, err := svc.RemoveMeetingParticipants(hostCtx, &dto.RemoveMeetingParticipantsReq{
			MeetingID: mID, UserID: "creator", ParticipantUserIDs: []string{"co1"},
		}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("ex-host creator remove new host err = %v, want MeetingAuthCheckError", err)
		}
		// Attendee self-unmute rejected when room prohibits it
		if _, err := svc.SetPersonalMeetingSettings(attCtx, &dto.SetPersonalMeetingSettingsReq{
			MeetingID: mID, UserID: "att1", MicrophoneOnEntry: dto.BoolPtr(false),
		}); err != nil {
			t.Fatalf("attendee self mute failed: %v", err)
		}
	})

	t.Run("S4-03 SFU media grants across join, early-join, reconnect, update, host transfer, and patrol", func(t *testing.T) {
		svc, meetings, _, rtc, _, _, _ := newTestMeetingEnv(t)
		const mID = "000004030"
		// Early-join scheduled meeting with DisableCameraOnJoin=true (entry default) but CanParticipants*=true/false mix.
		settingJSON, _ := json.Marshal(&dto.MeetingSetting{
			CanParticipantsEnableCamera:     false,
			CanParticipantsUnmuteMicrophone: true,
			CanParticipantsShareScreen:      false,
			DisableCameraOnJoin:             true,
			DisableMicrophoneOnJoin:         true,
			CanParticipantJoinMeetingEarly:  true,
		})
		_ = meetings.Create(ctx, []*model.MeetingInfo{{
			MeetingID:     mID,
			CreatorUserID: "host",
			Status:        model.MeetingStatusScheduled,
			Setting:       string(settingJSON),
		}})

		hostCtx := ctxWithUserAndSession("host", "s_host")
		attCtx := ctxWithUserAndSession("member", "s_member")

		// 1. Early-joining attendee triggers CreateRoomWithGrant -> MUST get attendee grant (MICROPHONE only), NOT full host grant!
		if _, err := svc.JoinMeeting(attCtx, &dto.JoinMeetingReq{MeetingID: mID, UserID: "member"}); err != nil {
			t.Fatalf("early-join attendee failed: %v", err)
		}
		if len(rtc.issuedGrants) != 1 || !rtc.issuedGrants[0].ViaCreate {
			t.Fatalf("expected 1 CreateRoomWithGrant call, got %+v", rtc.issuedGrants)
		}
		canPub, canData, srcs := livekit.EffectiveMediaGrant(rtc.issuedGrants[0].Grant)
		if !canPub || !canData || !slices.Equal(srcs, []lklivekit.TrackSource{lklivekit.TrackSource_MICROPHONE}) {
			t.Fatalf("early-join attendee grant = (pub=%v, data=%v, srcs=%v), want (true, true, [MICROPHONE])", canPub, canData, srcs)
		}

		// 2. Host joins existing room -> gets full 4 sources.
		if _, err := svc.JoinMeeting(hostCtx, &dto.JoinMeetingReq{MeetingID: mID, UserID: "host"}); err != nil {
			t.Fatalf("host JoinMeeting failed: %v", err)
		}
		rtc.rooms[mID].participants["host"] = &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{UserID: "host"}}
		rtc.rooms[mID].participantStates["host"] = lklivekit.ParticipantInfo_ACTIVE
		hostCanPub, _, hostSrcs := livekit.EffectiveMediaGrant(rtc.issuedGrants[len(rtc.issuedGrants)-1].Grant)
		if !hostCanPub || len(hostSrcs) != 4 {
			t.Fatalf("host grant = (pub=%v, srcs=%v), want 4 sources", hostCanPub, hostSrcs)
		}

		// 3. UpdateMeeting disables attendee mic too (0 sources) -> UpdateParticipantPermission(CanPublish=false) + MuteDisallowedParticipantTracks!
		rtc.permUpdates = nil
		rtc.mutedDisallowed = nil
		if _, err := svc.UpdateMeeting(hostCtx, &dto.UpdateMeetingReq{
			MeetingID:                       mID,
			UpdatingUserID:                  "host",
			CanParticipantsUnmuteMicrophone: dto.BoolPtr(false),
		}); err != nil {
			t.Fatalf("UpdateMeeting failed: %v", err)
		}
		var sawAttZero bool
		for _, upd := range rtc.permUpdates {
			if upd.UserID == "member" {
				p, d, s := livekit.EffectiveMediaGrant(upd.Grant)
				if !p && d && len(s) == 0 {
					sawAttZero = true
				}
			}
		}
		if !sawAttZero {
			t.Fatalf("expected UpdateParticipantPermission(CanPublish=false, Data=true) for member, got %+v", rtc.permUpdates)
		}
		if len(rtc.mutedDisallowed) == 0 || rtc.mutedDisallowed[0].UserID != "member" {
			t.Fatalf("expected MuteDisallowedParticipantTracks for member, got %+v", rtc.mutedDisallowed)
		}

		// 4. Reconnect GetMeetingToken reflects current 0-source restriction.
		if _, err := svc.GetMeetingToken(attCtx, &dto.GetMeetingTokenReq{MeetingID: mID, UserID: "member"}); err != nil {
			t.Fatalf("member reconnect GetMeetingToken failed: %v", err)
		}
		reCanPub, reCanData, _ := livekit.EffectiveMediaGrant(rtc.issuedGrants[len(rtc.issuedGrants)-1].Grant)
		if reCanPub || !reCanData {
			t.Fatalf("reconnect token grant = (pub=%v, data=%v), want (false, true)", reCanPub, reCanData)
		}

		// 5. Promote member to co-host -> dynamic upgrade to 4 sources; then revoke co-host -> dynamic downgrade to 0 sources!
		rtc.permUpdates = nil
		if _, err := svc.SetMeetingHostInfo(hostCtx, &dto.SetMeetingHostInfoReq{
			MeetingID: mID, UserID: "host", CoHostUserIDs: []string{"member"},
		}); err != nil {
			t.Fatalf("promote member to co-host failed: %v", err)
		}
		if len(rtc.permUpdates) == 0 {
			t.Fatalf("expected dynamic permission upgrade on co-host promotion")
		}
		upPub, _, upSrcs := livekit.EffectiveMediaGrant(rtc.permUpdates[len(rtc.permUpdates)-1].Grant)
		if !upPub || len(upSrcs) != 4 {
			t.Fatalf("co-host promoted grant = (pub=%v, srcs=%v), want 4 sources", upPub, upSrcs)
		}

		// 6. Transient sync failure on co-host dismissal marks perm dirty, and PatrolOnce reconciles & clears dirty!
		rtc.updatePermFails["member"] = 2 // exhaust both immediate retry attempts
		rtc.permUpdates = nil
		if _, err := svc.SetMeetingHostInfo(hostCtx, &dto.SetMeetingHostInfoReq{
			MeetingID: mID, UserID: "host", CoHostUserIDs: []string{},
		}); err != nil {
			t.Fatalf("demote co-host failed: %v", err)
		}
		if !svc.isMeetingPermDirty(ctx, mID) {
			t.Fatal("expected meeting perm dirty flag set after UpdateParticipantPermission failure")
		}
		if err := svc.PatrolOnce(ctx); err != nil {
			t.Fatalf("PatrolOnce failed: %v", err)
		}
		if svc.isMeetingPermDirty(ctx, mID) {
			t.Fatal("expected PatrolOnce to reconcile permissions and clear dirty flag")
		}
		if p := rtc.rooms[mID].participantPerms["member"]; p == nil || p.GetCanPublish() || !p.GetCanPublishData() {
			t.Fatalf("expected reconciled member perm (CanPublish=false, Data=true), got %+v", p)
		}
	})
}

func TestMeetingPasswordPolicyValidation(t *testing.T) {
	svc, _, _, _, _, _, _ := newTestMeetingEnv(t)
	ctx := ctxWithUserAndSession("host", "sess_pw")

	badPasswords := []string{
		"123",
		" 1234",
		"1234 ",
		"ab\x00cd",
		"ab\ncd",
		strings.Repeat("x", 65),
	}
	for _, bad := range badPasswords {
		if _, err := svc.BookMeeting(ctx, &dto.BookMeetingReq{
			CreatorUserID: "host",
			CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
				Title:           "Bad PW",
				Password:        bad,
				ScheduledTime:   time.Now().Add(time.Hour).Unix(),
				MeetingDuration: 1800,
			},
		}); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("BookMeeting(%q) err=%v, want ArgsError", bad, err)
		}
		if _, err := svc.CreateImmediateMeeting(ctx, &dto.CreateImmediateMeetingReq{
			CreatorUserID: "host",
			CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
				Title:    "Bad Immediate PW",
				Password: bad,
			},
		}); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("CreateImmediateMeeting(%q) err=%v, want ArgsError", bad, err)
		}
	}

	// Valid 4-char password succeeds on BookMeeting and UpdateMeeting.
	created, err := svc.BookMeeting(ctx, &dto.BookMeetingReq{
		CreatorUserID: "host",
		CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
			Title:           "Good PW",
			Password:        "p123",
			ScheduledTime:   time.Now().Add(time.Hour).Unix(),
			MeetingDuration: 1800,
		},
	})
	if err != nil {
		t.Fatalf("BookMeeting valid 4-char password failed: %v", err)
	}
	if _, err := svc.UpdateMeeting(ctx, &dto.UpdateMeetingReq{
		MeetingID:      created.Detail.Info.SystemGenerated.MeetingID,
		UpdatingUserID: "host",
		Password:       dto.StringPtr("12"),
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("UpdateMeeting short password err=%v, want ArgsError", err)
	}
	if _, err := svc.UpdateMeeting(ctx, &dto.UpdateMeetingReq{
		MeetingID:      created.Detail.Info.SystemGenerated.MeetingID,
		UpdatingUserID: "host",
		Password:       dto.StringPtr(""),
	}); err != nil {
		t.Fatalf("UpdateMeeting clear password failed: %v", err)
	}
}

type joinTrackingRTC struct {
	*fakeMeetingRTC
}

func (j *joinTrackingRTC) markJoined(roomID, identity string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if st, ok := j.rooms[roomID]; ok && st != nil {
		if st.participants == nil {
			st.participants = make(map[string]*dto.ParticipantMetaData)
		}
		st.participants[identity] = &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{UserID: identity}}
		if st.participantStates == nil {
			st.participantStates = make(map[string]lklivekit.ParticipantInfo_State)
		}
		st.participantStates[identity] = lklivekit.ParticipantInfo_ACTIVE
	}
}

func (j *joinTrackingRTC) CreateRoomWithGrant(ctx context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, participantMeta *dto.ParticipantMetaData, grant livekit.MediaPublishGrant) (string, string, string, error) {
	sid, tok, url, err := j.fakeMeetingRTC.CreateRoomWithGrant(ctx, roomID, identity, roomMeta, participantMeta, grant)
	if err == nil {
		j.markJoined(roomID, identity)
	}
	return sid, tok, url, err
}

func (j *joinTrackingRTC) GetJoinTokenWithGrant(ctx context.Context, roomID, identity string, participantMeta *dto.ParticipantMetaData, grant livekit.MediaPublishGrant) (string, string, error) {
	tok, url, err := j.fakeMeetingRTC.GetJoinTokenWithGrant(ctx, roomID, identity, participantMeta, grant)
	if err == nil {
		j.markJoined(roomID, identity)
	}
	return tok, url, err
}

func TestConcurrentDirectCallAcceptVsJoinOtherRoom(t *testing.T) {
	ctx := context.Background()
	meetings := newFakeMeetingStore()
	users := newFakeUserStore(
		&model.User{UserID: "alice", Nickname: "Alice", Account: "alice"},
		&model.User{UserID: "bob", Nickname: "Bob", Account: "bob"},
		&model.User{UserID: "carol", Nickname: "Carol", Account: "carol"},
	)
	baseRTC := newFakeMeetingRTC()
	rtc := &joinTrackingRTC{fakeMeetingRTC: baseRTC}
	rdb := newMemMeetingRedis()
	hub := events.NewHub(rdb)

	meetingSvc := NewService(Options{
		Meetings: meetings,
		Users:    users,
		RTC:      rtc,
		Redis:    rdb,
		EventHub: hub,
	})
	callSvc := call.NewService(call.Options{
		Meetings:       meetings,
		Users:          users,
		MeetingCreator: meetingSvc,
		RTC:            rtc,
		Redis:          rdb,
		EventHub:       hub,
	})
	defer callSvc.Close()

	// Pre-create another active meeting room owned by Carol.
	const otherMeetingID = "000009100"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     otherMeetingID,
		CreatorUserID: "carol",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"canParticipantJoinMeetingEarly":true}`,
	}})
	rtc.seedRoom(otherMeetingID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: otherMeetingID, CreatorUserID: "carol", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "carol"},
			},
			Setting: &dto.MeetingSetting{CanParticipantJoinMeetingEarly: true},
		},
	}, "carol")

	aliceCtx := ctxWithUserAndSession("alice", "s_alice")
	bobCtx := ctxWithUserAndSession("bob", "s_bob")
	startResp, err := callSvc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "alice",
		CalleeUserID: "bob",
		Mode:         dto.CallModeDirect,
	})
	if err != nil {
		t.Fatalf("StartCall failed: %v", err)
	}

	// Race Bob accepting the direct call vs Bob joining Carol's room.
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var acceptErr, joinErr error
	var acceptMeetingID string

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-startCh
		resp, err := callSvc.AcceptCall(bobCtx, &dto.AcceptCallReq{
			CallID:       startResp.Session.CallID,
			CalleeUserID: "bob",
		})
		acceptErr = err
		if err == nil && resp != nil && resp.LiveKit != nil {
			acceptMeetingID = resp.LiveKit.MeetingID
		}
	}()
	go func() {
		defer wg.Done()
		<-startCh
		_, joinErr = meetingSvc.JoinMeeting(bobCtx, &dto.JoinMeetingReq{
			MeetingID: otherMeetingID,
			UserID:    "bob",
		})
	}()
	close(startCh)
	wg.Wait()

	if (acceptErr == nil) == (joinErr == nil) {
		t.Fatalf("expected strictly one of AcceptCall/JoinMeeting to win under user_join_lock; acceptErr=%v joinErr=%v", acceptErr, joinErr)
	}
	if acceptErr == nil && acceptMeetingID == "" {
		t.Fatal("expected AcceptCall to return direct meetingID")
	}
	if acceptErr != nil && !errs.IsCode(acceptErr, errs.CallBusyError) && !errs.IsCode(acceptErr, errs.MeetingUserLimitError) {
		t.Fatalf("unexpected AcceptCall loser error: %v", acceptErr)
	}
	if joinErr != nil && !errs.IsCode(joinErr, errs.MeetingUserLimitError) {
		t.Fatalf("unexpected JoinMeeting loser error: %v", joinErr)
	}
}

func TestPatrolMetadataAndPermCoupledRecoveryAndHostInfoPermDirtyOnly(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	hostCtx := ctxWithUserAndSession("host", "sh")

	// Case 1: UpdateMeeting uncertain metadata write couples BOTH metaDirty and permDirty,
	// and PatrolOnce clears metaDirty ONLY after permission sync succeeds too.
	const mID = "000009201"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		CreatorUserID: "host",
		Title:         "old",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"canParticipantsEnableCamera":true,"canParticipantsUnmuteMicrophone":true,"canParticipantsShareScreen":true}`,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "old", HostUserID: "host"},
			},
			Setting: &dto.MeetingSetting{
				CanParticipantsEnableCamera:     true,
				CanParticipantsUnmuteMicrophone: true,
				CanParticipantsShareScreen:      true,
			},
		},
	}, "host", "member")

	rtc.mu.Lock()
	rtc.updateMetaHook = func(_ *dto.MeetingMetadata) error {
		rtc.mu.Lock()
		rtc.getRoomDataErr = context.DeadlineExceeded
		rtc.mu.Unlock()
		return context.DeadlineExceeded
	}
	rtc.mu.Unlock()

	if _, err := svc.UpdateMeeting(hostCtx, &dto.UpdateMeetingReq{
		MeetingID:                       mID,
		UpdatingUserID:                  "host",
		CanParticipantsUnmuteMicrophone: dto.BoolPtr(false),
	}); err == nil {
		t.Fatal("expected uncertain UpdateMeeting error")
	}
	if !svc.isMeetingMetaDirty(ctx, mID) || !svc.isMeetingPermDirty(ctx, mID) {
		t.Fatalf("expected BOTH metaDirty and permDirty set, got meta=%v perm=%v",
			svc.isMeetingMetaDirty(ctx, mID), svc.isMeetingPermDirty(ctx, mID))
	}

	// Patrol #1: metadata update succeeds, permission sync fails -> BOTH dirty flags MUST remain set.
	rtc.mu.Lock()
	rtc.updateMetaHook = nil
	rtc.getRoomDataErr = nil
	rtc.updatePermFails["member"] = 2
	rtc.mu.Unlock()
	_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey()).Err()

	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce #1 failed: %v", err)
	}
	if !svc.isMeetingMetaDirty(ctx, mID) || !svc.isMeetingPermDirty(ctx, mID) {
		t.Fatalf("expected BOTH dirty flags retained until perm sync confirms, got meta=%v perm=%v",
			svc.isMeetingMetaDirty(ctx, mID), svc.isMeetingPermDirty(ctx, mID))
	}

	// Patrol #2: permission sync succeeds -> BOTH dirty flags cleared and member loses mic source.
	_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey()).Err()
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce #2 failed: %v", err)
	}
	if svc.isMeetingMetaDirty(ctx, mID) || svc.isMeetingPermDirty(ctx, mID) {
		t.Fatalf("expected BOTH dirty flags cleared after perm recovery, got meta=%v perm=%v",
			svc.isMeetingMetaDirty(ctx, mID), svc.isMeetingPermDirty(ctx, mID))
	}
	if p := rtc.rooms[mID].participantPerms["member"]; p == nil || slices.Contains(p.GetCanPublishSources(), lklivekit.TrackSource_MICROPHONE) {
		t.Fatalf("expected member mic revoked after patrol recovery, got %+v", p)
	}

	// Case 2: SetMeetingHostInfo failure marks ONLY permDirty (NEVER metaDirty).
	const mHostID = "000009202"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mHostID,
		CreatorUserID: "host",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"canParticipantsEnableCamera":false,"canParticipantsUnmuteMicrophone":false,"canParticipantsShareScreen":false}`,
	}})
	rtc.seedRoom(mHostID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mHostID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host"},
			},
		},
	}, "host", "member")
	rtc.mu.Lock()
	rtc.updateMetaErr = context.DeadlineExceeded
	rtc.mu.Unlock()

	if _, err := svc.SetMeetingHostInfo(hostCtx, &dto.SetMeetingHostInfoReq{
		MeetingID:     mHostID,
		UserID:        "host",
		CoHostUserIDs: []string{"member"},
	}); err == nil {
		t.Fatal("expected SetMeetingHostInfo error on UpdateMetadata timeout")
	}
	if !svc.isMeetingPermDirty(ctx, mHostID) {
		t.Fatal("expected permDirty set after SetMeetingHostInfo timeout")
	}
	if svc.isMeetingMetaDirty(ctx, mHostID) {
		t.Fatal("SetMeetingHostInfo failure must NOT mark metaDirty")
	}
}

func TestAuthoritativeMongoSettingAndConfirmedIdleSkipsCleanScan(t *testing.T) {
	svc, meetings, users, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	users.users["caller_scan"] = &model.User{UserID: "caller_scan", Nickname: "CallerScan", Account: "caller_scan"}
	users.users["callee_scan"] = &model.User{UserID: "callee_scan", Nickname: "CalleeScan", Account: "callee_scan"}

	// 1. JoinMeeting honors authoritative MongoDB info.Setting even when LiveKit metadata is stale.
	const mID = "000009301"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     mID,
		CreatorUserID: "host",
		Status:        model.MeetingStatusInProgress,
		Setting:       `{"lockMeeting":true}`,
	}})
	rtc.seedRoom(mID, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mID, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host"},
			},
			Setting: &dto.MeetingSetting{LockMeeting: false},
		},
	}, "host")
	if _, err := svc.JoinMeeting(ctxWithUserAndSession("outsider", "s_out"), &dto.JoinMeetingReq{
		MeetingID: mID, UserID: "outsider",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected authoritative DB lockMeeting=true to reject outsider, got %v", err)
	}

	// 2. CleanPreviousMeetings skips GetAllRooms when user hits ConfirmedIdle.
	if err := svc.eventHub.MarkUserMeetingIdle(ctx, "member"); err != nil {
		t.Fatal(err)
	}
	rtc.mu.Lock()
	before := rtc.getAllRoomsCalls
	rtc.mu.Unlock()
	if err := svc.CleanPreviousMeetings(ctx, &dto.CleanPreviousMeetingsReq{UserID: "member"}); err != nil {
		t.Fatalf("CleanPreviousMeetings failed: %v", err)
	}
	rtc.mu.Lock()
	after := rtc.getAllRoomsCalls
	rtc.mu.Unlock()
	if after != before {
		t.Fatalf("expected CleanPreviousMeetings to skip GetAllRooms on ConfirmedIdle (%d -> %d)", before, after)
	}

	// 3. CreateDirectCallMeeting merges caller + callee cold-cache scans into a single GetAllRooms call.
	rtc.mu.Lock()
	beforeDirect := rtc.getAllRoomsCalls
	rtc.mu.Unlock()
	_ = rdb.Del(ctx, "om:presence:meeting:caller_scan", "om:presence:meeting_idle:caller_scan", "om:presence:meeting:callee_scan", "om:presence:meeting_idle:callee_scan").Err()
	if _, err := svc.CreateDirectCallMeeting(ctx, &dto.CreateDirectCallMeetingReq{
		CallID:          "call_merged_scan",
		CallerUserID:    "caller_scan",
		CallerSessionID: "sh_m",
		CalleeUserID:    "callee_scan",
		CalleeSessionID: "sm_m",
		Title:           "Merged Scan",
	}); err != nil {
		t.Fatalf("CreateDirectCallMeeting failed: %v", err)
	}
	rtc.mu.Lock()
	afterDirect := rtc.getAllRoomsCalls
	rtc.mu.Unlock()
	if afterDirect-beforeDirect != 1 {
		t.Fatalf("expected CreateDirectCallMeeting cold-cache scan to call GetAllRooms once, got %d", afterDirect-beforeDirect)
	}
}

func TestPatrolOnceReconcilesStaleInMeetingPresence(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	now := time.Now()
	nowMs := now.UnixMilli()
	const (
		liveRoom    = "000000711"
		missingRoom = "000000712"
	)

	_ = meetings.Create(ctx, []*model.MeetingInfo{
		{MeetingID: liveRoom, CreatorUserID: "host", Status: model.MeetingStatusInProgress, StartTime: now.Unix() - 120},
	})
	rtc.seedRoom(liveRoom, &dto.MeetingMetadata{}, "host")

	// Seed users:
	// - u_gone_room: room no longer exists, grace elapsed -> cleared
	// - u_absent_room: room exists, user not in participants, grace elapsed -> cleared
	// - u_grace: room exists, user not yet joined, within grace -> kept
	// - host: room exists, still in participants -> renewed
	// - u_legacy: pre-upgrade key without index, discovered via GetPresenceBatch -> cleared on next patrol
	// - u_orphan: main key already expired, only index entry left -> index cleaned
	_ = rdb.Set(ctx, "om:presence:meeting:u_gone_room", missingRoom, 4*time.Hour)
	_ = rdb.HSet(ctx, "om:presence:in_meeting_index", "u_gone_room", fmt.Sprintf("%s|%d", missingRoom, nowMs-60000))

	_ = rdb.Set(ctx, "om:presence:meeting:u_absent_room", liveRoom, 4*time.Hour)
	_ = rdb.HSet(ctx, "om:presence:in_meeting_index", "u_absent_room", fmt.Sprintf("%s|%d", liveRoom, nowMs-60000))

	_ = rdb.Set(ctx, "om:presence:meeting:u_grace", liveRoom, 4*time.Hour)
	_ = rdb.HSet(ctx, "om:presence:in_meeting_index", "u_grace", fmt.Sprintf("%s|%d", liveRoom, nowMs-5000))

	_ = rdb.Set(ctx, "om:presence:meeting:host", liveRoom, 10*time.Minute)
	_ = rdb.HSet(ctx, "om:presence:in_meeting_index", "host", fmt.Sprintf("%s|%d", liveRoom, nowMs-120000))

	_ = rdb.Set(ctx, "om:presence:meeting:u_legacy", missingRoom, 4*time.Hour)
	if _, err := svc.eventHub.GetPresenceBatch(ctx, []string{"u_legacy"}); err != nil {
		t.Fatal(err)
	}

	_ = rdb.HSet(ctx, "om:presence:in_meeting_index", "u_orphan", fmt.Sprintf("%s|%d", missingRoom, nowMs-120000))

	// Transient LiveKit error must spare stale users.
	rtc.mu.Lock()
	rtc.getParticipantsErr = errors.New("sfu timeout")
	rtc.mu.Unlock()
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce with transient participant error failed: %v", err)
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:u_absent_room").Result(); val != liveRoom {
		t.Fatalf("expected u_absent_room spared on transient SFU error, got %q", val)
	}
	rtc.mu.Lock()
	rtc.getParticipantsErr = nil
	rtc.mu.Unlock()
	_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey())

	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce reconciliation failed: %v", err)
	}
	for _, uid := range []string{"u_gone_room", "u_absent_room", "u_legacy"} {
		if val, _ := rdb.Get(ctx, "om:presence:meeting:"+uid).Result(); val != "" {
			t.Fatalf("expected stale user %s cleared by PatrolOnce, got %q", uid, val)
		}
		if _, stillIndexed := rdb.hashes["om:presence:in_meeting_index"][uid]; stillIndexed {
			t.Fatalf("expected stale user %s removed from index", uid)
		}
	}
	if _, stillIndexed := rdb.hashes["om:presence:in_meeting_index"]["u_orphan"]; stillIndexed {
		t.Fatalf("expected orphan index entry u_orphan removed")
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:u_grace").Result(); val != liveRoom {
		t.Fatalf("expected in-grace user u_grace preserved, got %q", val)
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:host").Result(); val != liveRoom {
		t.Fatalf("expected active host preserved, got %q", val)
	}
	if rdb.ttls["om:presence:meeting:host"] != events.PresenceMeetingTTL {
		t.Fatalf("expected active host TTL renewed to %v, got %v", events.PresenceMeetingTTL, rdb.ttls["om:presence:meeting:host"])
	}
	if len(rdb.pubLog) == 0 {
		t.Fatalf("expected presence transition published when clearing stale users")
	}
}

func TestCleanupClosedMeetingAndEndMeetingClearAdHocParticipants(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := ctxWithUserAndSession("host", "sess_host")
	const (
		mEnd    = "000000721"
		mPatrol = "000000722"
	)

	// 1. EndMeeting clears an ad-hoc participant tracked in om:presence:in_meeting_index even if no longer in room.
	_ = meetings.Create(ctx, []*model.MeetingInfo{
		{MeetingID: mEnd, CreatorUserID: "host", Status: model.MeetingStatusInProgress, StartTime: time.Now().Unix() - 60},
	})
	rtc.seedRoom(mEnd, &dto.MeetingMetadata{}, "host")
	if err := svc.eventHub.SetUserInMeeting(ctx, "adhoc_end", mEnd); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.EndMeeting(ctx, &dto.EndMeetingReq{
		MeetingID: mEnd,
		UserID:    "host",
		EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
	}); err != nil {
		t.Fatalf("EndMeeting failed: %v", err)
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:adhoc_end").Result(); val != "" {
		t.Fatalf("expected adhoc_end cleared by EndMeeting, got %q", val)
	}

	// 2. Patrol closing a missing room clears an ad-hoc participant tracked in om:presence:in_meeting_index.
	_ = meetings.Create(ctx, []*model.MeetingInfo{
		{MeetingID: mPatrol, CreatorUserID: "host", Status: model.MeetingStatusInProgress, StartTime: time.Now().Unix() - 60},
	})
	if err := svc.eventHub.SetUserInMeeting(ctx, "adhoc_patrol", mPatrol); err != nil {
		t.Fatal(err)
	}
	_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey())
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce failed: %v", err)
	}
	if val, _ := rdb.Get(ctx, "om:presence:meeting:adhoc_patrol").Result(); val != "" {
		t.Fatalf("expected adhoc_patrol cleared by patrol cleanup, got %q", val)
	}
}

type testMeetingAgentRTCAdapter struct {
	rtc *fakeMeetingRTC
}

func (a *testMeetingAgentRTCAdapter) RoomExists(ctx context.Context, roomID string) (string, error) {
	return a.rtc.RoomExists(ctx, roomID)
}

func (a *testMeetingAgentRTCAdapter) GetRoom(ctx context.Context, roomID string) (*lklivekit.Room, error) {
	return a.rtc.GetRoom(ctx, roomID)
}

func (a *testMeetingAgentRTCAdapter) ListParticipants(ctx context.Context, roomID string) ([]*lklivekit.ParticipantInfo, error) {
	return a.rtc.ListParticipants(ctx, roomID)
}

func (a *testMeetingAgentRTCAdapter) ListOnlineAgents(ctx context.Context, roomID string) ([]agentsvc.OnlineAgentInfo, error) {
	src, err := a.rtc.ListOnlineAgents(ctx, roomID)
	if err != nil {
		return nil, err
	}
	out := make([]agentsvc.OnlineAgentInfo, 0, len(src))
	for _, item := range src {
		out = append(out, agentsvc.OnlineAgentInfo{
			Identity:       item.Identity,
			Name:           item.Name,
			OwnerUserID:    item.OwnerUserID,
			Role:           item.Role,
			State:          item.State,
			TargetLanguage: item.TargetLanguage,
		})
	}
	return out, nil
}

func (a *testMeetingAgentRTCAdapter) GetAgentJoinToken(ctx context.Context, opts agentsvc.AgentTokenOptions) (string, string, int64, error) {
	return a.rtc.GetAgentJoinToken(ctx, livekit.AgentTokenOptions{
		RoomID:         opts.RoomID,
		AgentIdentity:  opts.AgentIdentity,
		DisplayName:    opts.DisplayName,
		OwnerUserID:    opts.OwnerUserID,
		Role:           opts.Role,
		SourceLanguage: opts.SourceLanguage,
		TargetLanguage: opts.TargetLanguage,
		TTLSeconds:     opts.TTLSeconds,
	})
}

func (a *testMeetingAgentRTCAdapter) RemoveParticipant(ctx context.Context, roomID, userID string) error {
	return a.rtc.RemoveParticipant(ctx, roomID, userID)
}

func (a *testMeetingAgentRTCAdapter) KickParticipant(ctx context.Context, roomID, identity string) error {
	return a.rtc.KickParticipant(ctx, roomID, identity)
}

func (a *testMeetingAgentRTCAdapter) EvictParticipantSession(ctx context.Context, roomID, identity string) error {
	return a.rtc.EvictParticipantSession(ctx, roomID, identity)
}

func (a *testMeetingAgentRTCAdapter) ClearParticipantBlock(ctx context.Context, roomID, identity string) error {
	return a.rtc.ClearParticipantBlock(ctx, roomID, identity)
}

type fakeUserAgentRevoker struct {
	mu               sync.Mutex
	revokedUserCalls []string
	revokedRooms     []string
}

var _ UserAgentRevoker = (*fakeUserAgentRevoker)(nil)

func (f *fakeUserAgentRevoker) RevokeUserAgentsInRoom(_ context.Context, meetingID, ownerUserID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokedUserCalls = append(f.revokedUserCalls, meetingID+":"+ownerUserID)
	return nil
}

func (f *fakeUserAgentRevoker) RevokeRoomAgents(_ context.Context, meetingID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokedRooms = append(f.revokedRooms, meetingID)
	return nil
}

func TestGetMeetingsPresenceFastPathsAndUnknownDegradation(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	seedLive := func(roomID, creatorID, hostID string, participants ...string) {
		_ = meetings.Create(ctx, []*model.MeetingInfo{{
			MeetingID:     roomID,
			Title:         "Room " + roomID,
			CreatorUserID: creatorID,
			Status:        model.MeetingStatusInProgress,
		}})
		rtc.seedRoom(roomID, &dto.MeetingMetadata{
			Detail: &dto.MeetingInfoSetting{
				Info: &dto.MeetingInfo{
					SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: roomID, CreatorUserID: creatorID, Status: model.MeetingStatusInProgress},
					CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: hostID},
				},
			},
		}, participants...)
	}

	const (
		ownRoom         = "000012001"
		unrelatedPop1   = "000012002"
		unrelatedPop2   = "000012003"
		unrelatedEmpty  = "000012004"
		transferredRoom = "000012005"
		adhocActiveRoom = "000012006"
	)

	seedLive(ownRoom, "member", "member", "member")
	seedLive(unrelatedPop1, "host", "host", "host", "cohost")
	seedLive(unrelatedPop2, "cohost", "cohost", "cohost", "outsider")
	seedLive(unrelatedEmpty, "host", "host")
	seedLive(transferredRoom, "member", "host", "host")
	seedLive(adhocActiveRoom, "host", "host", "host", "member")

	// 1. ConfirmedIdle user must incur 0 LiveKit ListParticipants (GetParticipantUserIDs) calls
	// even with multiple populated unrelated rooms and a transferred ex-creator room.
	if err := svc.eventHub.MarkUserMeetingIdle(ctx, "member"); err != nil {
		t.Fatal(err)
	}
	rtc.mu.Lock()
	rtc.getParticipantsCalls = 0
	rtc.mu.Unlock()

	idleResp, err := svc.GetMeetings(ctxWithUserAndSession("member", "s_m"), &dto.GetMeetingsReq{
		UserID: "member",
		Status: []string{model.MeetingStatusInProgress},
	})
	if err != nil {
		t.Fatalf("GetMeetings(ConfirmedIdle) failed: %v", err)
	}
	rtc.mu.Lock()
	idleParticipantCalls := rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if idleParticipantCalls != 0 {
		t.Fatalf("expected ConfirmedIdle GetMeetings to issue 0 ListParticipants calls, got %d", idleParticipantCalls)
	}
	if len(idleResp.MeetingDetails) != 1 || idleResp.MeetingDetails[0].Info.SystemGenerated.MeetingID != ownRoom {
		t.Fatalf("unexpected ConfirmedIdle meetings: %+v", idleResp.MeetingDetails)
	}

	// 2. InMeeting user only probes their activeRoomID, skipping all unrelated populated rooms.
	if err := svc.eventHub.SetUserInMeeting(ctx, "member", adhocActiveRoom); err != nil {
		t.Fatal(err)
	}
	var probedRooms []string
	rtc.mu.Lock()
	rtc.getParticipantsCalls = 0
	rtc.onGetParticipants = func(roomID string) {
		probedRooms = append(probedRooms, roomID)
	}
	rtc.mu.Unlock()

	inMeetingResp, err := svc.GetMeetings(ctxWithUserAndSession("member", "s_m"), &dto.GetMeetingsReq{
		UserID: "member",
		Status: []string{model.MeetingStatusInProgress},
	})
	if err != nil {
		t.Fatalf("GetMeetings(InMeeting) failed: %v", err)
	}
	rtc.mu.Lock()
	rtc.onGetParticipants = nil
	inMeetingCalls := rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if inMeetingCalls != 1 || !slices.Equal(probedRooms, []string{adhocActiveRoom}) {
		t.Fatalf("expected InMeeting GetMeetings to probe only %s, got calls=%d rooms=%v", adhocActiveRoom, inMeetingCalls, probedRooms)
	}
	var gotIDs []string
	for _, d := range inMeetingResp.MeetingDetails {
		gotIDs = append(gotIDs, d.Info.SystemGenerated.MeetingID)
	}
	slices.Sort(gotIDs)
	if !slices.Equal(gotIDs, []string{ownRoom, adhocActiveRoom}) {
		t.Fatalf("unexpected InMeeting rooms = %v, want [%s %s]", gotIDs, ownRoom, adhocActiveRoom)
	}

	// 3. Unknown presence skips NumParticipants==0 rooms and degrades transient RPC errors
	// on unrelated populated rooms without breaking the user's lobby list.
	_ = rdb.Del(ctx, "om:presence:meeting:member", "om:presence:meeting_idle:member").Err()
	probedRooms = nil
	rtc.mu.Lock()
	rtc.getParticipantsCalls = 0
	rtc.getParticipantsErrByRoom = map[string]error{
		unrelatedPop1: errors.New("transient livekit timeout on unrelated room"),
	}
	rtc.onGetParticipants = func(roomID string) {
		probedRooms = append(probedRooms, roomID)
	}
	rtc.mu.Unlock()

	unknownResp, err := svc.GetMeetings(ctxWithUserAndSession("member", "s_m"), &dto.GetMeetingsReq{
		UserID: "member",
		Status: []string{model.MeetingStatusInProgress},
	})
	if err != nil {
		t.Fatalf("GetMeetings(Unknown) should degrade unrelated room RPC failure, got err=%v", err)
	}
	rtc.mu.Lock()
	rtc.onGetParticipants = nil
	rtc.getParticipantsErrByRoom = nil
	rtc.mu.Unlock()
	if slices.Contains(probedRooms, unrelatedEmpty) {
		t.Fatalf("expected Unknown GetMeetings to skip NumParticipants==0 room %s, probed=%v", unrelatedEmpty, probedRooms)
	}
	gotIDs = gotIDs[:0]
	for _, d := range unknownResp.MeetingDetails {
		gotIDs = append(gotIDs, d.Info.SystemGenerated.MeetingID)
	}
	slices.Sort(gotIDs)
	if !slices.Equal(gotIDs, []string{ownRoom, adhocActiveRoom}) {
		t.Fatalf("unexpected Unknown rooms = %v, want [%s %s]", gotIDs, ownRoom, adhocActiveRoom)
	}
}

func TestCleanPreviousMeetingsConfirmedIdleWithAgentRevokerSkipsRoomScan(t *testing.T) {
	svc, meetings, users, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	agentSvc := agentsvc.NewService(meetings, users, &testMeetingAgentRTCAdapter{rtc: rtc}, rdb, nil)
	svc.SetAgentRevoker(agentSvc)

	const (
		roomOther1 = "000026001"
		roomOther2 = "000026002"
		roomAgent  = "000026003"
	)
	for _, id := range []string{roomOther1, roomOther2, roomAgent} {
		_ = meetings.Create(ctx, []*model.MeetingInfo{{
			MeetingID:     id,
			CreatorUserID: "host",
			Status:        model.MeetingStatusInProgress,
		}})
		rtc.seedRoom(id, &dto.MeetingMetadata{
			Detail: &dto.MeetingInfoSetting{
				Info: &dto.MeetingInfo{
					SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: id, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
					CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host"},
				},
			},
		}, "host", "member")
	}

	// 1. ConfirmedIdle user with NO active agent rooms: unbounded CleanPreviousMeetings returns O(1)
	// with 0 GetAllRooms and 0 GetParticipantUserIDs calls even when s.agentRevoker != nil.
	if err := svc.eventHub.MarkUserMeetingIdle(ctx, "outsider"); err != nil {
		t.Fatal(err)
	}
	rtc.mu.Lock()
	beforeRooms := rtc.getAllRoomsCalls
	beforeParts := rtc.getParticipantsCalls
	rtc.mu.Unlock()

	if err := svc.CleanPreviousMeetings(ctx, &dto.CleanPreviousMeetingsReq{UserID: "outsider"}); err != nil {
		t.Fatalf("CleanPreviousMeetings(ConfirmedIdle, no agents) failed: %v", err)
	}
	rtc.mu.Lock()
	afterRooms := rtc.getAllRoomsCalls
	afterParts := rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if afterRooms != beforeRooms || afterParts != beforeParts {
		t.Fatalf("expected 0 room/participant scans for ConfirmedIdle user without agents, got rooms %d->%d parts %d->%d",
			beforeRooms, afterRooms, beforeParts, afterParts)
	}

	// 2. ConfirmedIdle user WITH an issued agent in roomAgent: unbounded CleanPreviousMeetings still
	// skips cluster-wide GetAllRooms and revokes ONLY roomAgent directly via the per-user agent index.
	tokResp, err := agentSvc.RequestAgentToken(ctxWithUserAndSession("member", "s_m"), &dto.RequestAgentTokenReq{
		MeetingID: roomAgent,
		UserID:    "member",
		Role:      "translator",
	})
	if err != nil || tokResp.AgentIdentity == "" {
		t.Fatalf("RequestAgentToken failed: resp=%+v err=%v", tokResp, err)
	}
	if err := svc.eventHub.MarkUserMeetingIdle(ctx, "member"); err != nil {
		t.Fatal(err)
	}
	rtc.mu.Lock()
	beforeRooms = rtc.getAllRoomsCalls
	beforeParts = rtc.getParticipantsCalls
	rtc.kickedUsers = nil
	rtc.mu.Unlock()

	if err := svc.CleanPreviousMeetings(ctx, &dto.CleanPreviousMeetingsReq{UserID: "member"}); err != nil {
		t.Fatalf("CleanPreviousMeetings(ConfirmedIdle, with agent) failed: %v", err)
	}
	rtc.mu.Lock()
	afterRooms = rtc.getAllRoomsCalls
	afterParts = rtc.getParticipantsCalls
	kicked := append([]string(nil), rtc.kickedUsers...)
	rtc.mu.Unlock()
	if afterRooms != beforeRooms || afterParts != beforeParts {
		t.Fatalf("expected targeted agent revocation without GetAllRooms scan, got rooms %d->%d parts %d->%d",
			beforeRooms, afterRooms, beforeParts, afterParts)
	}
	wantKick := roomAgent + ":" + tokResp.AgentIdentity
	if !slices.Contains(kicked, wantKick) {
		t.Fatalf("expected issued agent %s revoked directly, got kicked=%v", wantKick, kicked)
	}
	if has, err := agentSvc.HasIssuedAgentsForUser(ctx, "member"); err != nil || has {
		t.Fatalf("expected member user agent room index empty after cleanup, got has=%v err=%v", has, err)
	}
}

func TestEndMeetingAndPatrolCloseEvictAdmissionAndRevokeRoomAgents(t *testing.T) {
	svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	revoker := &fakeUserAgentRevoker{}
	svc.SetAgentRevoker(revoker)

	const (
		mEnd    = "000031001"
		mPatrol = "000031002"
	)

	// 1. EndMeeting evicts active signaling admission tickets for all room/invited/tracked users and revokes room agents.
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:      mEnd,
		CreatorUserID:  "host",
		InviteeUserIDs: []string{"member"},
		Status:         model.MeetingStatusInProgress,
		StartTime:      time.Now().Unix() - 60,
	}})
	rtc.seedRoom(mEnd, &dto.MeetingMetadata{}, "host", "cohost")
	if err := svc.eventHub.SetUserInMeeting(ctx, "outsider", mEnd); err != nil {
		t.Fatal(err)
	}

	if _, err := svc.EndMeeting(ctxWithUserAndSession("host", "s_host"), &dto.EndMeetingReq{
		MeetingID: mEnd,
		UserID:    "host",
		EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
	}); err != nil {
		t.Fatalf("EndMeeting failed: %v", err)
	}

	rtc.mu.Lock()
	evictedAfterEnd := append([]string(nil), rtc.evictedUsers...)
	kickedAfterEnd := append([]string(nil), rtc.kickedUsers...)
	rtc.mu.Unlock()
	for _, want := range []string{mEnd + ":host", mEnd + ":cohost", mEnd + ":member", mEnd + ":outsider"} {
		if !slices.Contains(evictedAfterEnd, want) {
			t.Fatalf("expected EndMeeting to EvictParticipantSession(%s), got evicted=%v", want, evictedAfterEnd)
		}
	}
	if len(kickedAfterEnd) != 0 {
		t.Fatalf("EndMeeting must use EvictParticipantSession rather than KickParticipant, got kicked=%v", kickedAfterEnd)
	}
	revoker.mu.Lock()
	if !slices.Contains(revoker.revokedRooms, mEnd) {
		revoker.mu.Unlock()
		t.Fatalf("expected EndMeeting to call RevokeRoomAgents(%s), got %v", mEnd, revoker.revokedRooms)
	}
	revoker.mu.Unlock()

	// 2. Patrol closing a disappeared In-Progress room also evicts participant admission sessions and revokes room agents.
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:      mPatrol,
		CreatorUserID:  "host",
		InviteeUserIDs: []string{"member"},
		Status:         model.MeetingStatusInProgress,
		StartTime:      time.Now().Unix() - 120,
	}})
	if err := svc.eventHub.SetUserInMeeting(ctx, "outsider", mPatrol); err != nil {
		t.Fatal(err)
	}
	_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey())
	if err := svc.PatrolOnce(ctx); err != nil {
		t.Fatalf("PatrolOnce failed: %v", err)
	}

	rtc.mu.Lock()
	evictedAfterPatrol := append([]string(nil), rtc.evictedUsers...)
	rtc.mu.Unlock()
	for _, want := range []string{mPatrol + ":host", mPatrol + ":member", mPatrol + ":outsider"} {
		if !slices.Contains(evictedAfterPatrol, want) {
			t.Fatalf("expected patrol cleanup to EvictParticipantSession(%s), got evicted=%v", want, evictedAfterPatrol)
		}
	}
	revoker.mu.Lock()
	defer revoker.mu.Unlock()
	if !slices.Contains(revoker.revokedRooms, mPatrol) {
		t.Fatalf("expected patrol cleanup to call RevokeRoomAgents(%s), got %v", mPatrol, revoker.revokedRooms)
	}
}

func TestRecurringAdvanceAndUpdateMeetingClearKickAndAdmissionBlocks(t *testing.T) {
	ctx := context.Background()

	t.Run("EndMeeting_advancing_recurring_meeting_clears_kicked_marker_and_admission_block", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		hostCtx := ctxWithUserAndSession("host", "s_host")
		memberCtx := ctxWithUserAndSession("member", "s_member")

		now := time.Now().Unix()
		const mid = "000032001"
		_ = meetings.Create(ctx, []*model.MeetingInfo{{
			MeetingID:       mid,
			CreatorUserID:   "host",
			Title:           "Daily Standup",
			Status:          model.MeetingStatusInProgress,
			ScheduledTime:   now - 300,
			MeetingDuration: 1800,
			StartTime:       now - 300,
			RepeatType:      "Daily",
			RepeatTimes:     3,
			TimeZone:        "UTC",
			InviteeUserIDs:  []string{"member"},
			Setting:         `{"canParticipantJoinMeetingEarly":true}`,
		}})
		rtc.seedRoom(mid, &dto.MeetingMetadata{
			Detail: &dto.MeetingInfoSetting{
				Info: &dto.MeetingInfo{
					SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mid, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
					CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{Title: "Daily Standup", HostUserID: "host"},
				},
			},
		}, "host", "member")

		// Kick member during occurrence #1.
		remResp, err := svc.RemoveMeetingParticipants(hostCtx, &dto.RemoveMeetingParticipantsReq{
			MeetingID:          mid,
			UserID:             "host",
			ParticipantUserIDs: []string{"member"},
		})
		if err != nil || !slices.Contains(remResp.SuccessUserIDList, "member") {
			t.Fatalf("RemoveMeetingParticipants failed: resp=%+v err=%v", remResp, err)
		}
		// Also populate in-memory memKicked to verify dual cleanup.
		svc.memSessMu.Lock()
		svc.memKicked[participantSessionMemKey(mid, "member")] = struct{}{}
		svc.memSessMu.Unlock()

		// End occurrence #1 normally -> advances to next Scheduled occurrence.
		if _, err := svc.EndMeeting(hostCtx, &dto.EndMeetingReq{
			MeetingID: mid,
			UserID:    "host",
			EndType:   dto.Int32Ptr(dto.MeetingEndNormal),
		}); err != nil {
			t.Fatalf("EndMeeting recurring advance failed: %v", err)
		}

		updated, err := meetings.TakeWithError(ctx, mid)
		if err != nil || updated.Status != model.MeetingStatusScheduled {
			t.Fatalf("expected meeting advanced to Scheduled, got %+v err=%v", updated, err)
		}
		if v, _ := rdb.Get(ctx, rediskeys.MeetingKickedParticipantKey(mid, "member")).Result(); v != "" {
			t.Fatalf("expected Redis kicked marker cleared on recurring advance, got %q", v)
		}
		svc.memSessMu.RLock()
		_, memStillKicked := svc.memKicked[participantSessionMemKey(mid, "member")]
		svc.memSessMu.RUnlock()
		if memStillKicked {
			t.Fatal("expected in-memory memKicked cleared on recurring advance")
		}
		rtc.mu.Lock()
		cleared := append([]string(nil), rtc.clearedBlocks...)
		rtc.mu.Unlock()
		if !slices.Contains(cleared, mid+":member") {
			t.Fatalf("expected ClearParticipantBlock(%s:member) on recurring advance, got %v", mid, cleared)
		}

		// Occurrence #2 starts: previously kicked invitee can rejoin cleanly.
		if _, err := svc.JoinMeeting(hostCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "host"}); err != nil {
			t.Fatalf("host JoinMeeting occurrence #2 failed: %v", err)
		}
		if _, err := svc.JoinMeeting(memberCtx, &dto.JoinMeetingReq{MeetingID: mid, UserID: "member"}); err != nil {
			t.Fatalf("expected previously kicked invitee allowed in next recurring occurrence, got %v", err)
		}
	})

	t.Run("PatrolOnce_advancing_recurring_meeting_clears_kicked_marker_and_admission_block", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		now := time.Now().Unix()
		const mid = "000032002"
		_ = meetings.Create(ctx, []*model.MeetingInfo{{
			MeetingID:       mid,
			CreatorUserID:   "host",
			Title:           "Patrol Recurring",
			Status:          model.MeetingStatusInProgress,
			ScheduledTime:   now - 600,
			MeetingDuration: 1800,
			StartTime:       now - 600,
			RepeatType:      "Daily",
			RepeatTimes:     3,
			TimeZone:        "UTC",
			InviteeUserIDs:  []string{"member"},
		}})
		if err := svc.markParticipantKicked(ctx, mid, "member"); err != nil {
			t.Fatal(err)
		}
		_ = rdb.Del(ctx, rediskeys.MeetingPatrolLockKey())
		if err := svc.PatrolOnce(ctx); err != nil {
			t.Fatalf("PatrolOnce failed: %v", err)
		}

		updated, err := meetings.TakeWithError(ctx, mid)
		if err != nil || updated.Status != model.MeetingStatusScheduled {
			t.Fatalf("expected patrol to advance recurring meeting to Scheduled, got %+v err=%v", updated, err)
		}
		if v, _ := rdb.Get(ctx, rediskeys.MeetingKickedParticipantKey(mid, "member")).Result(); v != "" {
			t.Fatalf("expected patrol recurring advance to clear Redis kicked marker, got %q", v)
		}
		rtc.mu.Lock()
		cleared := append([]string(nil), rtc.clearedBlocks...)
		rtc.mu.Unlock()
		if !slices.Contains(cleared, mid+":member") {
			t.Fatalf("expected patrol recurring advance to call ClearParticipantBlock(%s:member), got %v", mid, cleared)
		}
	})

	t.Run("UpdateMeeting_idempotently_clears_30d_admission_block_after_24h_kicked_key_expired", func(t *testing.T) {
		svc, meetings, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
		hostCtx := ctxWithUserAndSession("host", "s_host")

		created, err := svc.CreateImmediateMeeting(hostCtx, &dto.CreateImmediateMeetingReq{
			CreatorUserID: "host",
			CreatorDefinedMeetingInfo: &dto.CreatorDefinedMeetingInfo{
				Title: "Long Running Room",
			},
			E2EERequired: boolPtr(false),
		})
		if err != nil {
			t.Fatalf("CreateImmediateMeeting failed: %v", err)
		}
		mid := created.Detail.Info.SystemGenerated.MeetingID
		_ = meetings.Update(ctx, mid, map[string]any{"invitee_user_ids": []string{"member"}})
		rtc.rooms[mid].participants["member"] = &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{UserID: "member"}}

		if _, err := svc.RemoveMeetingParticipants(hostCtx, &dto.RemoveMeetingParticipantsReq{
			MeetingID:          mid,
			UserID:             "host",
			ParticipantUserIDs: []string{"member"},
		}); err != nil {
			t.Fatalf("RemoveMeetingParticipants failed: %v", err)
		}

		// Simulate 24h passing: om:meeting:kicked:<mid>:member expired in Redis while 30d LiveKit blocked:* remains.
		_ = rdb.Del(ctx, rediskeys.MeetingKickedParticipantKey(mid, "member")).Err()
		rtc.mu.Lock()
		rtc.clearedBlocks = nil
		rtc.mu.Unlock()

		if _, err := svc.UpdateMeeting(hostCtx, &dto.UpdateMeetingReq{
			MeetingID:      mid,
			UpdatingUserID: "host",
			InviteeUserIDs: []string{"member"},
		}); err != nil {
			t.Fatalf("UpdateMeeting failed: %v", err)
		}

		rtc.mu.Lock()
		cleared := append([]string(nil), rtc.clearedBlocks...)
		rtc.mu.Unlock()
		if !slices.Contains(cleared, mid+":member") {
			t.Fatalf("expected UpdateMeeting to idempotently call ClearParticipantBlock even after 24h kicked TTL expiry, got %v", cleared)
		}
	})
}

func TestPersonalMeetingSettingsRejectsOutsiderAndKickedSelfCalls(t *testing.T) {
	svc, meetings, users, rtc, _, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()
	_ = users.Create(ctx, []*model.User{
		{UserID: "invited_idle", Nickname: "InvitedIdle", Account: "inv_idle_acc"},
		{UserID: "kicked_inv", Nickname: "KickedInv", Account: "kicked_inv_acc"},
		{UserID: "bound_guest", Nickname: "BoundGuest", Account: "bound_guest_acc"},
	})

	const mid = "000033001"
	_ = meetings.Create(ctx, []*model.MeetingInfo{{
		MeetingID:      mid,
		CreatorUserID:  "host",
		InviteeUserIDs: []string{"invited_idle", "kicked_inv"},
		Status:         model.MeetingStatusInProgress,
		Setting:        `{"disableCameraOnJoin":true,"disableMicrophoneOnJoin":false}`,
	}})
	rtc.seedRoom(mid, &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: mid, CreatorUserID: "host", Status: model.MeetingStatusInProgress},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host", CoHostUserID: []string{"cohost"}},
			},
			Setting: &dto.MeetingSetting{
				CanParticipantsEnableCamera:     true,
				CanParticipantsUnmuteMicrophone: true,
				DisableCameraOnJoin:             true,
				DisableMicrophoneOnJoin:         false,
			},
		},
	}, "host", "member", "kicked_inv")

	// Bind session for bound_guest (joined via HTTP, pending LiveKit connect).
	svc.bindParticipantSession(ctx, mid, "bound_guest", "s_bound")

	// 1. Uninvited, non-participant external user calling self Get/SetPersonalMeetingSettings is rejected with 200003.
	outsiderCtx := ctxWithUserAndSession("outsider", "s_outsider")
	if _, err := svc.GetPersonalMeetingSettings(outsiderCtx, &dto.GetPersonalMeetingSettingsReq{
		MeetingID: mid,
		UserID:    "outsider",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected outsider self GetPersonalMeetingSettings rejected with 200003, got %v", err)
	}
	if _, err := svc.SetPersonalMeetingSettings(outsiderCtx, &dto.SetPersonalMeetingSettingsReq{
		MeetingID:     mid,
		UserID:        "outsider",
		CameraOnEntry: dto.BoolPtr(false),
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected outsider self SetPersonalMeetingSettings rejected with 200003, got %v", err)
	}
	metaCheck, _ := rtc.GetRoomData(ctx, mid)
	if findPersonalData(metaCheck, "outsider") != nil {
		t.Fatalf("outsider must not inject PersonalData into room metadata: %+v", metaCheck.PersonalData)
	}

	// 2. Kicked invitee (still listed in info.InviteeUserIDs) calling self Get/SetPersonalMeetingSettings is rejected with 200003.
	hostCtx := ctxWithUserAndSession("host", "s_host")
	if remResp, err := svc.RemoveMeetingParticipants(hostCtx, &dto.RemoveMeetingParticipantsReq{
		MeetingID:          mid,
		UserID:             "host",
		ParticipantUserIDs: []string{"kicked_inv"},
	}); err != nil || !slices.Contains(remResp.SuccessUserIDList, "kicked_inv") {
		t.Fatalf("kick kicked_inv failed: resp=%+v err=%v", remResp, err)
	}
	kickedCtx := ctxWithUserAndSession("kicked_inv", "s_kicked")
	if _, err := svc.GetPersonalMeetingSettings(kickedCtx, &dto.GetPersonalMeetingSettingsReq{
		MeetingID: mid,
		UserID:    "kicked_inv",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected kicked invitee self GetPersonalMeetingSettings rejected with 200003, got %v", err)
	}
	if _, err := svc.SetPersonalMeetingSettings(kickedCtx, &dto.SetPersonalMeetingSettingsReq{
		MeetingID:         mid,
		UserID:            "kicked_inv",
		MicrophoneOnEntry: dto.BoolPtr(false),
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected kicked invitee self SetPersonalMeetingSettings rejected with 200003, got %v", err)
	}

	// 3. Legitimate roles (non-kicked invitee, session-bound pending joiner, in-room attendee, metadata co-host) remain allowed.
	if _, err := svc.GetPersonalMeetingSettings(ctxWithUserAndSession("invited_idle", "s_inv"), &dto.GetPersonalMeetingSettingsReq{
		MeetingID: mid,
		UserID:    "invited_idle",
	}); err != nil {
		t.Fatalf("expected non-kicked invitee self GetPersonalMeetingSettings allowed, got %v", err)
	}
	if _, err := svc.SetPersonalMeetingSettings(ctxWithUserAndSession("bound_guest", "s_bound"), &dto.SetPersonalMeetingSettingsReq{
		MeetingID:     mid,
		UserID:        "bound_guest",
		CameraOnEntry: dto.BoolPtr(false),
	}); err != nil {
		t.Fatalf("expected session-bound participant self SetPersonalMeetingSettings allowed, got %v", err)
	}
	if _, err := svc.SetPersonalMeetingSettings(ctxWithUserAndSession("member", "s_mem"), &dto.SetPersonalMeetingSettingsReq{
		MeetingID:     mid,
		UserID:        "member",
		CameraOnEntry: dto.BoolPtr(false),
	}); err != nil {
		t.Fatalf("expected in-room participant self SetPersonalMeetingSettings allowed, got %v", err)
	}
	if _, err := svc.GetPersonalMeetingSettings(ctxWithUserAndSession("cohost", "s_co"), &dto.GetPersonalMeetingSettingsReq{
		MeetingID: mid,
		UserID:    "cohost",
	}); err != nil {
		t.Fatalf("expected metadata co-host self GetPersonalMeetingSettings allowed, got %v", err)
	}
}

func TestCheckUsersNotInOtherRoomAndDirectCallIgnoreGuildVoiceChannels(t *testing.T) {
	svc, _, _, rtc, rdb, _, _ := newTestMeetingEnv(t)
	ctx := context.Background()

	vcRoomA := model.FormatGuildVoiceRoomName("10000001", "ch_vc_1")
	vcRoomB := model.FormatGuildVoiceRoomName("10000001", "ch_vc_2")
	rtc.seedRoom(vcRoomA, &dto.MeetingMetadata{}, "host")
	rtc.seedRoom(vcRoomB, &dto.MeetingMetadata{}, "member")
	_ = rdb.Set(ctx, "om:presence:meeting:member", vcRoomB, time.Hour)

	// 1. checkUsersNotInOtherRoom skips guild voice channels and clears stale guild presence cache.
	if err := svc.checkUsersNotInOtherRoom(ctx, []string{"host", "member"}, ""); err != nil {
		t.Fatalf("expected guild voice channels to be ignored by checkUsersNotInOtherRoom, got %v", err)
	}
	rtc.mu.Lock()
	partCalls := rtc.getParticipantsCalls
	rtc.mu.Unlock()
	if partCalls != 0 {
		t.Fatalf("expected 0 GetParticipantUserIDs RPCs for guild voice rooms, got %d", partCalls)
	}
	if pres, _ := rdb.Get(ctx, "om:presence:meeting:member").Result(); pres != "" {
		t.Fatalf("expected stale guild presence cache cleared, got %q", pres)
	}

	// 2. CreateDirectCallMeeting succeeds while both caller and callee are still in guild voice channels.
	resp, err := svc.CreateDirectCallMeeting(ctx, &dto.CreateDirectCallMeetingReq{
		CallID:          "call_guild_vc_ok",
		CallerUserID:    "host",
		CallerSessionID: "sess_host_vc",
		CalleeUserID:    "member",
		CalleeSessionID: "sess_member_vc",
		Title:           "Guild VC Handoff 1v1",
	})
	if err != nil {
		t.Fatalf("CreateDirectCallMeeting while in guild voice channels failed: %v", err)
	}
	if resp == nil || resp.MeetingID == "" || resp.CallerLiveKit == nil || resp.CalleeLiveKit == nil {
		t.Fatalf("unexpected CreateDirectCallMeeting resp: %+v", resp)
	}

	// 3. Real non-guild meeting room still enforces ErrMeetingUserLimit.
	_ = rdb.Del(ctx, "om:presence:meeting:member", "om:presence:meeting_idle:member").Err()
	rtc.seedRoom("900000099", &dto.MeetingMetadata{}, "member")
	if err := svc.checkUsersNotInOtherRoom(ctx, []string{"member"}, ""); !errs.IsCode(err, errs.MeetingUserLimitError) {
		t.Fatalf("expected MeetingUserLimitError for real meeting 900000099, got %v", err)
	}
}
