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
	kickedIDs    []string
	kickErr      error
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

func (f *fakeAgentRTC) KickParticipant(_ context.Context, _, identity string) error {
	if f.kickErr != nil {
		return f.kickErr
	}
	f.kickedIDs = append(f.kickedIDs, identity)
	found := false
	next := f.onlineAgents[:0]
	for _, a := range f.onlineAgents {
		if a.Identity == identity {
			found = true
			continue
		}
		next = append(next, a)
	}
	f.onlineAgents = next
	if !found {
		return errs.ErrRecordNotFound.WrapMsg("participant not in room")
	}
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
			{Identity: "co_1", Name: "CoHost"},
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
	if len(rtc.kickedIDs) != 1 || rtc.kickedIDs[0] != resp.AgentIdentity {
		t.Fatalf("expected KickParticipant(%s), got %v", resp.AgentIdentity, rtc.kickedIDs)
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

	// Redis lock error must fail closed (never proceed unlocked or mint a token).
	rdbErr := &stubAgentRedis{setNXErr: errors.New("redis down")}
	rtc.lastOpts = nil
	svcFailClosed := NewService(nil, nil, rtc, rdbErr, nil)
	if _, err := svcFailClosed.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "m_busy",
		UserID:    "u1",
		Role:      "transcriber",
	}); err == nil {
		t.Fatal("expected RequestAgentToken to fail closed on redis lock error")
	}
	if rtc.lastOpts != nil {
		t.Fatalf("must not call GetAgentJoinToken when distributed lock acquisition fails, got opts=%+v", rtc.lastOpts)
	}
}

func TestRequestAgentToken_RevokesPendingOnDoubleClickAndForceTakeover(t *testing.T) {
	ctx := context.Background()
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated: &dto.SystemGeneratedMeetingInfo{
					MeetingID:     "m_revoke",
					CreatorUserID: "host_1",
				},
			},
		},
	}
	metaRaw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	meetings := &fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			"m_revoke": {MeetingID: "m_revoke", CreatorUserID: "host_1", Status: model.MeetingStatusInProgress},
		},
	}
	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: "m_revoke", Sid: "RM_rv", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "host_1", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "guest_1", State: lklivekit.ParticipantInfo_ACTIVE},
		},
	}
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	svc := NewService(meetings, &fakeAgentUsers{}, rtc, rdb, nil)

	// 1. First claim creates pending agent_1 (not yet joined in LiveKit).
	first, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "m_revoke",
		UserID:    "guest_1",
		Role:      "translator",
	})
	if err != nil {
		t.Fatalf("first claim failed: %v", err)
	}

	// 2. Same-userID double-click within 6s revokes pending agent_1 (tolerating ErrRecordNotFound) and issues agent_2.
	second, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "m_revoke",
		UserID:    "guest_1",
		Role:      "translator",
	})
	if err != nil {
		t.Fatalf("same-user double-click failed: %v", err)
	}
	if second.ReplacedAgentIdentity != first.AgentIdentity {
		t.Fatalf("ReplacedAgentIdentity = %q, want %q", second.ReplacedAgentIdentity, first.AgentIdentity)
	}
	if len(rtc.kickedIDs) != 1 || rtc.kickedIDs[0] != first.AgentIdentity {
		t.Fatalf("expected double-click to kick pending %s, got %v", first.AgentIdentity, rtc.kickedIDs)
	}

	// 3. Host ForceTakeover when BOTH an online agent AND a different pending claim exist revokes BOTH.
	rtc.kickedIDs = nil
	rtc.onlineAgents = []OnlineAgentInfo{
		{Identity: "lk-agent-online-old", OwnerUserID: "guest_1", Role: "translator", State: "listening"},
	}
	takeover, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID:     "m_revoke",
		UserID:        "host_1",
		Role:          "transcriber",
		ForceTakeover: true,
	})
	if err != nil {
		t.Fatalf("host ForceTakeover failed: %v", err)
	}
	if takeover.ReplacedAgentIdentity != "lk-agent-online-old" {
		t.Fatalf("ReplacedAgentIdentity = %q, want lk-agent-online-old", takeover.ReplacedAgentIdentity)
	}
	if len(rtc.kickedIDs) != 2 || rtc.kickedIDs[0] != "lk-agent-online-old" || rtc.kickedIDs[1] != second.AgentIdentity {
		t.Fatalf("expected ForceTakeover to kick both online and pending identities, got %v", rtc.kickedIDs)
	}

	// 4. Kick failure fails closed without clearing pending claim or minting a replacement token.
	rtc.kickErr = errors.New("redis admission down")
	rtc.lastOpts = nil
	if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID:     "m_revoke",
		UserID:        "host_1",
		Role:          "transcriber",
		ForceTakeover: true,
	}); err == nil {
		t.Fatal("expected ForceTakeover to fail closed when KickParticipant fails")
	}
	if rtc.lastOpts != nil {
		t.Fatalf("must not issue replacement token when KickParticipant fails, got opts=%+v", rtc.lastOpts)
	}
	if p := svc.getPendingAgentClaim(ctx, "m_revoke"); p == nil || p.Info.Identity != takeover.AgentIdentity {
		t.Fatalf("expected pending claim preserved on kick failure, got %+v", p)
	}
}

func TestDirectCallAgentAuthorizationAndDisconnectedParticipantFilter(t *testing.T) {
	ctx := context.Background()
	meetings := &fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			"dc_room_1": {
				MeetingID:          "dc_room_1",
				CreatorUserID:      "u_caller",
				MeetingType:        model.MeetingTypeDirectCall,
				DirectCallID:       "call_1",
				DirectCallerUserID: "u_caller",
				DirectCalleeUserID: "u_callee",
				Status:             model.MeetingStatusInProgress,
			},
		},
	}
	users := &fakeAgentUsers{
		users: map[string]*model.User{
			"u_caller":   {UserID: "u_caller", Nickname: "Caller"},
			"u_callee":   {UserID: "u_callee", Nickname: "Callee"},
			"u_outsider": {UserID: "u_outsider", Nickname: "Outsider"},
		},
	}
	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: "dc_room_1", Sid: "RM_dc_1"},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "u_caller", State: lklivekit.ParticipantInfo_DISCONNECTED},
			{Identity: "u_callee", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "u_outsider", State: lklivekit.ParticipantInfo_ACTIVE},
		},
	}
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	svc := NewService(meetings, users, rtc, rdb, nil)

	// 1. Outsider is rejected even if somehow listed in LiveKit participants.
	if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "dc_room_1", UserID: "u_outsider", Role: "translator",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("outsider RequestAgentToken err = %v, want MeetingAuthCheckError", err)
	}
	if _, err := svc.GetAgentStatus(ctx, &dto.GetAgentStatusReq{
		MeetingID: "dc_room_1", UserID: "u_outsider",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("outsider GetAgentStatus err = %v, want MeetingAuthCheckError", err)
	}

	// 2. Disconnected peer (even CreatorUserID) is rejected.
	if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "dc_room_1", UserID: "u_caller", Role: "translator",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("disconnected caller RequestAgentToken err = %v, want MeetingAuthCheckError", err)
	}
	if _, err := svc.GetAgentStatus(ctx, &dto.GetAgentStatusReq{
		MeetingID: "dc_room_1", UserID: "u_caller",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("disconnected caller GetAgentStatus err = %v, want MeetingAuthCheckError", err)
	}

	// 3. Connected direct-call callee succeeds.
	tokResp, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "dc_room_1", UserID: "u_callee", Role: "translator",
	})
	if err != nil || tokResp.LiveKit == nil || tokResp.LiveKit.Token == "" {
		t.Fatalf("active direct-call callee RequestAgentToken failed: resp=%+v err=%v", tokResp, err)
	}
	rtc.onlineAgents = []OnlineAgentInfo{
		{Identity: tokResp.AgentIdentity, OwnerUserID: "u_callee", Role: "translator", State: "listening"},
	}

	// 4. Once caller is ACTIVE, caller can query status and ForceTakeover in direct_call.
	rtc.participants[0].State = lklivekit.ParticipantInfo_ACTIVE
	statusResp, err := svc.GetAgentStatus(ctx, &dto.GetAgentStatusReq{MeetingID: "dc_room_1", UserID: "u_caller"})
	if err != nil || !statusResp.HasOnlineAgent {
		t.Fatalf("active direct-call caller GetAgentStatus failed: resp=%+v err=%v", statusResp, err)
	}
	takeoverResp, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "dc_room_1", UserID: "u_caller", Role: "transcriber", ForceTakeover: true,
	})
	if err != nil || takeoverResp.ReplacedAgentIdentity != tokResp.AgentIdentity {
		t.Fatalf("active direct-call caller ForceTakeover failed: resp=%+v err=%v", takeoverResp, err)
	}

	// 5. DB read failure fails closed (never bypasses direct_call check).
	meetings.err = errors.New("mongo timeout")
	if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "dc_room_1", UserID: "u_callee", Role: "translator",
	}); err == nil {
		t.Fatal("expected RequestAgentToken to fail closed on meeting DB error")
	}
	if _, err := svc.GetAgentStatus(ctx, &dto.GetAgentStatusReq{
		MeetingID: "dc_room_1", UserID: "u_callee",
	}); err == nil {
		t.Fatal("expected GetAgentStatus to fail closed on meeting DB error")
	}
}

func TestStage4AgentRequiresConnectedNonAgentMembershipEvenForHostOrCoHost(t *testing.T) {
	ctx := context.Background()
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated: &dto.SystemGeneratedMeetingInfo{
					MeetingID:     "m_s4_agent",
					CreatorUserID: "creator_ex_host",
				},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{
					HostUserID:   "new_host",
					CoHostUserID: []string{"co_offroom", "co_disconnected"},
				},
			},
		},
	}
	metaRaw, _ := json.Marshal(meta)
	meetings := &fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			"m_s4_agent": {MeetingID: "m_s4_agent", CreatorUserID: "creator_ex_host", Status: model.MeetingStatusInProgress},
		},
	}
	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: "m_s4_agent", Sid: "RM_s4", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "new_host", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "creator_ex_host", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "co_disconnected", State: lklivekit.ParticipantInfo_DISCONNECTED},
		},
		onlineAgents: []OnlineAgentInfo{
			{Identity: "lk-agent-translator-old", OwnerUserID: "new_host", Role: "translator", State: "listening"},
		},
	}
	svc := NewService(meetings, &fakeAgentUsers{}, rtc, &stubAgentRedis{kv: make(map[string]string)}, nil)

	// 1. Off-room co-host & disconnected co-host are rejected for both RequestAgentToken and GetAgentStatus.
	for _, uid := range []string{"co_offroom", "co_disconnected"} {
		if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
			MeetingID: "m_s4_agent", UserID: uid, Role: "translator", ForceTakeover: true,
		}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("off-room/disconnected %s RequestAgentToken err = %v, want MeetingAuthCheckError", uid, err)
		}
		if _, err := svc.GetAgentStatus(ctx, &dto.GetAgentStatusReq{
			MeetingID: "m_s4_agent", UserID: uid,
		}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
			t.Fatalf("off-room/disconnected %s GetAgentStatus err = %v, want MeetingAuthCheckError", uid, err)
		}
	}

	// 2. Connected ex-host creator (after host transfer) can query status but CANNOT ForceTakeover!
	if resp, err := svc.GetAgentStatus(ctx, &dto.GetAgentStatusReq{
		MeetingID: "m_s4_agent", UserID: "creator_ex_host",
	}); err != nil || !resp.HasOnlineAgent {
		t.Fatalf("connected ex-host creator GetAgentStatus failed: resp=%+v err=%v", resp, err)
	}
	if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "m_s4_agent", UserID: "creator_ex_host", Role: "transcriber", ForceTakeover: true,
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("ex-host creator ForceTakeover err = %v, want MeetingAuthCheckError", err)
	}
}

func TestRevokeUserAgentsInRoom_KicksOnlinePendingAndPreIssuedAgents(t *testing.T) {
	ctx := context.Background()
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: "m_rev", CreatorUserID: "host_1"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host_1"},
			},
		},
	}
	metaRaw, _ := json.Marshal(meta)
	meetings := &fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			"m_rev": {MeetingID: "m_rev", CreatorUserID: "host_1", Status: model.MeetingStatusInProgress},
		},
	}
	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: "m_rev", Sid: "RM_rev", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "host_1", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "att_1", State: lklivekit.ParticipantInfo_ACTIVE},
		},
	}
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	svc := NewService(meetings, &fakeAgentUsers{}, rtc, rdb, nil)

	// 1. att_1 obtains a pre-issued agent token (not yet connected to LiveKit).
	tokResp, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "m_rev", UserID: "att_1", Role: "translator",
	})
	if err != nil || tokResp.AgentIdentity == "" {
		t.Fatalf("RequestAgentToken(att_1) failed: resp=%+v err=%v", tokResp, err)
	}
	preIssuedID := tokResp.AgentIdentity

	// Also simulate an online agent owned by att_1 and another online agent owned by host_1.
	const onlineAttAgent = "lk-agent-transcriber-att_1-aaa111"
	const onlineHostAgent = "lk-agent-translator-host_1-bbb222"
	rtc.onlineAgents = []OnlineAgentInfo{
		{Identity: onlineAttAgent, OwnerUserID: "att_1", Role: "transcriber", State: "listening"},
		{Identity: onlineHostAgent, OwnerUserID: "host_1", Role: "translator", State: "listening"},
	}

	// Revoking att_1 must kick both att_1's online agent and pre-issued agent ticket without touching host_1's agent.
	if err := svc.RevokeUserAgentsInRoom(ctx, "m_rev", "att_1"); err != nil {
		t.Fatalf("RevokeUserAgentsInRoom(att_1) failed: %v", err)
	}
	sawPreIssued, sawOnlineAtt := false, false
	for _, id := range rtc.kickedIDs {
		if id == preIssuedID {
			sawPreIssued = true
		}
		if id == onlineAttAgent {
			sawOnlineAtt = true
		}
		if id == onlineHostAgent {
			t.Fatalf("RevokeUserAgentsInRoom(att_1) unexpectedly kicked host_1 agent %s", id)
		}
	}
	if !sawPreIssued || !sawOnlineAtt {
		t.Fatalf("expected both pre-issued (%s) and online (%s) agents kicked, got %v", preIssuedID, onlineAttAgent, rtc.kickedIDs)
	}
	if pending := svc.getPendingAgentClaim(ctx, "m_rev"); pending != nil {
		t.Fatalf("expected pending claim cleared for att_1, got %+v", pending)
	}
}
