// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

type fakeAgentMeetings struct {
	items map[string]*model.MeetingInfo
	err   error
}

func (f *fakeAgentMeetings) TakeWithError(_ context.Context, meetingID string) (*model.MeetingInfo, error) {
	if f.err != nil {
		return nil, f.err
	}
	m, ok := f.items[meetingID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	return m, nil
}

type fakeAgentUsers struct {
	users map[string]*model.User
}

func (f *fakeAgentUsers) FindByUserIDs(_ context.Context, userIDs []string) ([]*model.User, error) {
	out := make([]*model.User, 0, len(userIDs))
	for _, id := range userIDs {
		if u, ok := f.users[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

type fakeAgentRTC struct {
	roomSID      string
	roomExists   bool
	room         *lklivekit.Room
	participants []*lklivekit.ParticipantInfo
	onlineAgents []OnlineAgentInfo
	removedIDs   []string
	lastOpts     *AgentTokenOptions
	tokenErr     error
}

func (f *fakeAgentRTC) RoomExists(_ context.Context, _ string) (string, error) {
	if !f.roomExists {
		return "", errs.ErrRecordNotFound.WrapMsg("room not found")
	}
	if f.roomSID != "" {
		return f.roomSID, nil
	}
	return "RM_test", nil
}

func (f *fakeAgentRTC) GetRoom(_ context.Context, _ string) (*lklivekit.Room, error) {
	if !f.roomExists {
		return nil, errs.ErrRecordNotFound.WrapMsg("room not found")
	}
	return f.room, nil
}

func (f *fakeAgentRTC) ListParticipants(_ context.Context, _ string) ([]*lklivekit.ParticipantInfo, error) {
	return f.participants, nil
}

func (f *fakeAgentRTC) ListOnlineAgents(_ context.Context, _ string) ([]OnlineAgentInfo, error) {
	return append([]OnlineAgentInfo(nil), f.onlineAgents...), nil
}

func (f *fakeAgentRTC) GetAgentJoinToken(_ context.Context, opts AgentTokenOptions) (string, string, int64, error) {
	cp := opts
	f.lastOpts = &cp
	if f.tokenErr != nil {
		return "", "", 0, f.tokenErr
	}
	return "jwt_" + opts.AgentIdentity, "wss://lk.example.com", time.Now().Add(15 * time.Minute).Unix(), nil
}

func (f *fakeAgentRTC) RemoveParticipant(_ context.Context, _, userID string) error {
	f.removedIDs = append(f.removedIDs, userID)
	next := f.onlineAgents[:0]
	for _, a := range f.onlineAgents {
		if a.Identity != userID {
			next = append(next, a)
		}
	}
	f.onlineAgents = next
	return nil
}

type stubAgentRedis struct {
	goredis.UniversalClient
	kv       map[string]string
	setNXErr error
}

func (s *stubAgentRedis) SetNX(_ context.Context, key string, value any, _ time.Duration) *goredis.BoolCmd {
	if s.setNXErr != nil {
		return goredis.NewBoolResult(false, s.setNXErr)
	}
	if s.kv == nil {
		s.kv = make(map[string]string)
	}
	if _, exists := s.kv[key]; exists {
		return goredis.NewBoolResult(false, nil)
	}
	s.kv[key] = toString(value)
	return goredis.NewBoolResult(true, nil)
}

func (s *stubAgentRedis) Set(_ context.Context, key string, value any, _ time.Duration) *goredis.StatusCmd {
	if s.kv == nil {
		s.kv = make(map[string]string)
	}
	s.kv[key] = toString(value)
	return goredis.NewStatusResult("OK", nil)
}

func (s *stubAgentRedis) Get(_ context.Context, key string) *goredis.StringCmd {
	if v, ok := s.kv[key]; ok {
		return goredis.NewStringResult(v, nil)
	}
	return goredis.NewStringResult("", goredis.Nil)
}

func (s *stubAgentRedis) Del(_ context.Context, keys ...string) *goredis.IntCmd {
	var n int64
	for _, k := range keys {
		if _, ok := s.kv[k]; ok {
			delete(s.kv, k)
			n++
		}
	}
	return goredis.NewIntResult(n, nil)
}

func (s *stubAgentRedis) EvalSha(_ context.Context, _ string, keys []string, args ...any) *goredis.Cmd {
	if len(keys) == 1 && len(args) == 1 && s.kv[keys[0]] == toString(args[0]) {
		delete(s.kv, keys[0])
		return goredis.NewCmdResult(int64(1), nil)
	}
	return goredis.NewCmdResult(int64(0), nil)
}

func (s *stubAgentRedis) Eval(_ context.Context, _ string, keys []string, args ...any) *goredis.Cmd {
	return s.EvalSha(context.Background(), "", keys, args...)
}

func toString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return ""
	}
}

func TestRequestAgentToken_SuccessConflictTakeoverAndStatus(t *testing.T) {
	ctx := context.Background()
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated: &dto.SystemGeneratedMeetingInfo{
					MeetingID:     "100200300",
					CreatorUserID: "host_1",
				},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{
					HostUserID:   "host_1",
					CoHostUserID: []string{"co_1"},
				},
			},
		},
		PersonalData: []*dto.PersonalData{{UserID: "former_member"}},
	}
	metaRaw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}

	meetings := &fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			"100200300": {MeetingID: "100200300", CreatorUserID: "host_1", Status: model.MeetingStatusInProgress},
			"completed": {MeetingID: "completed", CreatorUserID: "host_1", Status: model.MeetingStatusCompleted},
		},
	}
	users := &fakeAgentUsers{
		users: map[string]*model.User{
			"guest_1": {UserID: "guest_1", Nickname: "Guest One"},
			"host_1":  {UserID: "host_1", Nickname: "Host"},
		},
	}
	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: "100200300", Sid: "RM_1", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "host_1", Name: "Host"},
			{Identity: "guest_1", Name: "Guest"},
		},
	}
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	svc := NewService(meetings, users, rtc, rdb, nil)

	// Completed meeting must fail with MeetingAlreadyCompletedError (200004).
	if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "completed", UserID: "host_1", Role: "translator",
	}); !errs.IsCode(err, errs.MeetingCompleteError) {
		t.Fatalf("completed meeting err = %v, want code %d", err, errs.MeetingCompleteError)
	}

	// Historical member not currently in room must be rejected.
	if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "100200300", UserID: "former_member", Role: "translator",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("historical member err = %v, want code %d", err, errs.MeetingAuthCheckError)
	}

	// IDOR mismatch via reqctx must be rejected.
	idorCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "guest_1"})
	if _, err := svc.RequestAgentToken(idorCtx, &dto.RequestAgentTokenReq{
		MeetingID: "100200300", UserID: "host_1", Role: "translator",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("IDOR err = %v, want code %d", err, errs.MeetingAuthCheckError)
	}

	// Invalid role rejected.
	if _, err := svc.RequestAgentToken(idorCtx, &dto.RequestAgentTokenReq{
		MeetingID: "100200300", Role: "moderator",
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("invalid role err = %v, want ArgsError", err)
	}

	// 1. Active member claims agent when no agent is online; displayName defaults from UserStore.
	resp, err := svc.RequestAgentToken(idorCtx, &dto.RequestAgentTokenReq{
		MeetingID:      "100200300",
		Role:           "translator",
		SourceLanguage: "en",
		TargetLanguage: "zh",
	})
	if err != nil {
		t.Fatalf("RequestAgentToken failed: %v", err)
	}
	if resp.Conflict || resp.LiveKit == nil || resp.LiveKit.Token == "" || resp.LiveKit.URL != "wss://lk.example.com" {
		t.Fatalf("unexpected token response: %+v", resp)
	}
	if rtc.lastOpts == nil || rtc.lastOpts.DisplayName != "AI Agent (Guest One)" || rtc.lastOpts.OwnerUserID != "guest_1" {
		t.Fatalf("unexpected AgentTokenOptions: %+v", rtc.lastOpts)
	}

	// 1b. Pending claim blocks a DIFFERENT user even before agent joins LiveKit.
	pendingConflict, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "100200300",
		UserID:    "host_1",
		Role:      "translator",
	})
	if err != nil {
		t.Fatalf("pending conflict returned err: %v", err)
	}
	if !pendingConflict.Conflict || pendingConflict.ExistingAgent == nil || pendingConflict.ExistingAgent.OwnerUserID != "guest_1" {
		t.Fatalf("expected pending claim conflict, got %+v", pendingConflict)
	}

	// Simulate agent now online in LiveKit.
	rtc.onlineAgents = []OnlineAgentInfo{
		{
			Identity:       resp.AgentIdentity,
			Name:           "AI Agent (Guest One)",
			OwnerUserID:    "guest_1",
			Role:           "translator",
			State:          "listening",
			TargetLanguage: "zh",
		},
	}

	// 2. Another participant without ForceTakeover gets conflict.
	conflictResp, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "100200300",
		UserID:    "host_1",
		Role:      "translator",
	})
	if err != nil {
		t.Fatalf("unexpected conflict err: %v", err)
	}
	if !conflictResp.Conflict || conflictResp.ExistingAgent == nil || conflictResp.ExistingAgent.Identity != resp.AgentIdentity {
		t.Fatalf("expected conflict with existing agent, got %+v", conflictResp)
	}

	// 3. Non-host ForceTakeover rejected.
	_, err = svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID:     "100200300",
		UserID:        "guest_1",
		Role:          "translator",
		ForceTakeover: true,
	})
	if !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("non-host ForceTakeover err = %v, want code %d", err, errs.MeetingAuthCheckError)
	}

	// 4. Co-host ForceTakeover succeeds, removes old agent, clears pending claim.
	takeoverResp, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID:     "100200300",
		UserID:        "co_1",
		Role:          "transcriber",
		ForceTakeover: true,
	})
	if err != nil {
		t.Fatalf("co-host takeover failed: %v", err)
	}
	if takeoverResp.Conflict || takeoverResp.ReplacedAgentIdentity != resp.AgentIdentity {
		t.Fatalf("expected replacement of %s, got %+v", resp.AgentIdentity, takeoverResp)
	}
	if len(rtc.removedIDs) != 1 || rtc.removedIDs[0] != resp.AgentIdentity {
		t.Fatalf("expected RemoveParticipant(%s), got %v", resp.AgentIdentity, rtc.removedIDs)
	}

	// 5. GetAgentStatus reports online agents for members and rejects outsiders.
	rtc.onlineAgents = []OnlineAgentInfo{
		{Identity: takeoverResp.AgentIdentity, Name: "AI Agent", OwnerUserID: "co_1", State: "listening"},
	}
	statusResp, err := svc.GetAgentStatus(ctx, &dto.GetAgentStatusReq{MeetingID: "100200300", UserID: "host_1"})
	if err != nil || !statusResp.HasOnlineAgent || len(statusResp.Agents) != 1 {
		t.Fatalf("unexpected GetAgentStatus: %+v, err=%v", statusResp, err)
	}
	if _, err := svc.GetAgentStatus(ctx, &dto.GetAgentStatusReq{MeetingID: "100200300", UserID: "outsider_1"}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("outsider GetAgentStatus err = %v, want code %d", err, errs.MeetingAuthCheckError)
	}
}

func TestRequestAgentToken_DistributedLockBusyAndFallback(t *testing.T) {
	ctx := context.Background()
	rtc := &fakeAgentRTC{
		roomExists:   true,
		participants: []*lklivekit.ParticipantInfo{{Identity: "u1"}},
	}
	rdb := &stubAgentRedis{kv: map[string]string{
		"meeting:agent:lock:m_busy": "held-by-other",
	}}
	svc := NewService(nil, nil, rtc, rdb, nil)

	_, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "m_busy",
		UserID:    "u1",
		Role:      "translator",
	})
	if !errs.IsCode(err, errs.MeetingAgentClaimBusyError) {
		t.Fatalf("expected MeetingAgentClaimBusyError (200006), got %v", err)
	}

	// Redis failure falls back gracefully to local mutex and succeeds.
	rdbErr := &stubAgentRedis{setNXErr: errors.New("redis down")}
	svcFallback := NewService(nil, nil, rtc, rdbErr, nil)
	resp, err := svcFallback.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "m_busy",
		UserID:    "u1",
		Role:      "transcriber",
	})
	if err != nil || resp.LiveKit == nil || resp.LiveKit.Token == "" {
		t.Fatalf("expected redis fallback success, got resp=%+v err=%v", resp, err)
	}
}
