// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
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
	mu                    sync.Mutex
	roomSID               string
	roomExists            bool
	room                  *lklivekit.Room
	participants          []*lklivekit.ParticipantInfo
	onlineAgents          []OnlineAgentInfo
	removedIDs            []string
	kickedIDs             []string
	kickErr               error
	lastOpts              *AgentTokenOptions
	tokenErr              error
	onGetAgentJoinToken   func(opts AgentTokenOptions)
	listOnlineAgentsCalls int
}

func (f *fakeAgentRTC) RoomExists(_ context.Context, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.roomExists {
		return "", errs.ErrRecordNotFound.WrapMsg("room not found")
	}
	if f.roomSID != "" {
		return f.roomSID, nil
	}
	return "RM_test", nil
}

func (f *fakeAgentRTC) GetRoom(_ context.Context, _ string) (*lklivekit.Room, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.roomExists {
		return nil, errs.ErrRecordNotFound.WrapMsg("room not found")
	}
	return f.room, nil
}

func (f *fakeAgentRTC) ListParticipants(_ context.Context, _ string) ([]*lklivekit.ParticipantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.participants, nil
}

func (f *fakeAgentRTC) ListOnlineAgents(_ context.Context, _ string) ([]OnlineAgentInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listOnlineAgentsCalls++
	return append([]OnlineAgentInfo(nil), f.onlineAgents...), nil
}

func (f *fakeAgentRTC) GetAgentJoinToken(_ context.Context, opts AgentTokenOptions) (string, string, int64, error) {
	f.mu.Lock()
	cp := opts
	f.lastOpts = &cp
	tokenErr := f.tokenErr
	hook := f.onGetAgentJoinToken
	f.mu.Unlock()
	if hook != nil {
		hook(cp)
	}
	if tokenErr != nil {
		return "", "", 0, tokenErr
	}
	return "jwt_" + opts.AgentIdentity, "wss://lk.example.com", time.Now().Add(15 * time.Minute).Unix(), nil
}

func (f *fakeAgentRTC) RemoveParticipant(_ context.Context, _, userID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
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
	f.mu.Lock()
	defer f.mu.Unlock()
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
	mu          sync.Mutex
	kv          map[string]string
	hashes      map[string]map[string]string
	sets        map[string]map[string]struct{}
	ttls        map[string]time.Duration
	setNXErr    error
	evalErr     error
	setNXCalls  int
	existsCalls int
}

var errStubWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

func (s *stubAgentRedis) SetNX(_ context.Context, key string, value any, ttl time.Duration) *goredis.BoolCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setNXCalls++
	if s.setNXErr != nil {
		return goredis.NewBoolResult(false, s.setNXErr)
	}
	if s.kv == nil {
		s.kv = make(map[string]string)
	}
	if s.ttls == nil {
		s.ttls = make(map[string]time.Duration)
	}
	if _, exists := s.kv[key]; exists {
		return goredis.NewBoolResult(false, nil)
	}
	s.kv[key] = toString(value)
	s.ttls[key] = ttl
	return goredis.NewBoolResult(true, nil)
}

func (s *stubAgentRedis) Set(_ context.Context, key string, value any, ttl time.Duration) *goredis.StatusCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kv == nil {
		s.kv = make(map[string]string)
	}
	if s.ttls == nil {
		s.ttls = make(map[string]time.Duration)
	}
	delete(s.hashes, key)
	delete(s.sets, key)
	s.kv[key] = toString(value)
	s.ttls[key] = ttl
	return goredis.NewStatusResult("OK", nil)
}

func (s *stubAgentRedis) Get(_ context.Context, key string) *goredis.StringCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, isHash := s.hashes[key]; isHash {
		return goredis.NewStringResult("", errStubWrongType)
	}
	if _, isSet := s.sets[key]; isSet {
		return goredis.NewStringResult("", errStubWrongType)
	}
	if v, ok := s.kv[key]; ok {
		return goredis.NewStringResult(v, nil)
	}
	return goredis.NewStringResult("", goredis.Nil)
}

func (s *stubAgentRedis) Del(_ context.Context, keys ...string) *goredis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, k := range keys {
		deleted := false
		if _, ok := s.kv[k]; ok {
			delete(s.kv, k)
			deleted = true
		}
		if _, ok := s.hashes[k]; ok {
			delete(s.hashes, k)
			deleted = true
		}
		if _, ok := s.sets[k]; ok {
			delete(s.sets, k)
			deleted = true
		}
		if deleted {
			delete(s.ttls, k)
			n++
		}
	}
	return goredis.NewIntResult(n, nil)
}

func (s *stubAgentRedis) Exists(_ context.Context, keys ...string) *goredis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.existsCalls++
	var n int64
	for _, k := range keys {
		if _, ok := s.kv[k]; ok {
			n++
			continue
		}
		if h := s.hashes[k]; len(h) > 0 {
			n++
			continue
		}
		if st := s.sets[k]; len(st) > 0 {
			n++
		}
	}
	return goredis.NewIntResult(n, nil)
}

func (s *stubAgentRedis) Expire(_ context.Context, key string, expiration time.Duration) *goredis.BoolCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	exists := false
	if _, ok := s.kv[key]; ok {
		exists = true
	} else if len(s.hashes[key]) > 0 {
		exists = true
	} else if len(s.sets[key]) > 0 {
		exists = true
	}
	if !exists {
		return goredis.NewBoolResult(false, nil)
	}
	if s.ttls == nil {
		s.ttls = make(map[string]time.Duration)
	}
	s.ttls[key] = expiration
	return goredis.NewBoolResult(true, nil)
}

func (s *stubAgentRedis) HSet(_ context.Context, key string, values ...any) *goredis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, isStr := s.kv[key]; isStr {
		return goredis.NewIntResult(0, errStubWrongType)
	}
	if _, isSet := s.sets[key]; isSet {
		return goredis.NewIntResult(0, errStubWrongType)
	}
	if s.hashes == nil {
		s.hashes = make(map[string]map[string]string)
	}
	if s.hashes[key] == nil {
		s.hashes[key] = make(map[string]string)
	}
	var added int64
	for i := 0; i+1 < len(values); i += 2 {
		f := toString(values[i])
		v := toString(values[i+1])
		if _, exists := s.hashes[key][f]; !exists {
			added++
		}
		s.hashes[key][f] = v
	}
	return goredis.NewIntResult(added, nil)
}

func (s *stubAgentRedis) HDel(_ context.Context, key string, fields ...string) *goredis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, isStr := s.kv[key]; isStr {
		return goredis.NewIntResult(0, errStubWrongType)
	}
	h := s.hashes[key]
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
		delete(s.hashes, key)
		delete(s.ttls, key)
	}
	return goredis.NewIntResult(n, nil)
}

func (s *stubAgentRedis) HGetAll(_ context.Context, key string) *goredis.MapStringStringCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, isStr := s.kv[key]; isStr {
		return goredis.NewMapStringStringResult(nil, errStubWrongType)
	}
	out := make(map[string]string, len(s.hashes[key]))
	for k, v := range s.hashes[key] {
		out[k] = v
	}
	return goredis.NewMapStringStringResult(out, nil)
}

func (s *stubAgentRedis) SAdd(_ context.Context, key string, members ...any) *goredis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, isStr := s.kv[key]; isStr {
		return goredis.NewIntResult(0, errStubWrongType)
	}
	if s.sets == nil {
		s.sets = make(map[string]map[string]struct{})
	}
	if s.sets[key] == nil {
		s.sets[key] = make(map[string]struct{})
	}
	var added int64
	for _, m := range members {
		val := toString(m)
		if _, exists := s.sets[key][val]; !exists {
			s.sets[key][val] = struct{}{}
			added++
		}
	}
	return goredis.NewIntResult(added, nil)
}

func (s *stubAgentRedis) SRem(_ context.Context, key string, members ...any) *goredis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.sets[key]
	if st == nil {
		return goredis.NewIntResult(0, nil)
	}
	var removed int64
	for _, m := range members {
		val := toString(m)
		if _, exists := st[val]; exists {
			delete(st, val)
			removed++
		}
	}
	if len(st) == 0 {
		delete(s.sets, key)
		delete(s.ttls, key)
	}
	return goredis.NewIntResult(removed, nil)
}

func (s *stubAgentRedis) SMembers(_ context.Context, key string) *goredis.StringSliceCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.sets[key]
	out := make([]string, 0, len(st))
	for m := range st {
		out = append(out, m)
	}
	return goredis.NewStringSliceResult(out, nil)
}

func (s *stubAgentRedis) EvalSha(_ context.Context, sha string, keys []string, args ...any) *goredis.Cmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.evalErr != nil && sha != luaReleaseAgentLock.Hash() {
		return goredis.NewCmdResult(nil, s.evalErr)
	}
	if len(keys) != 1 {
		return goredis.NewCmdResult(int64(0), nil)
	}
	key := keys[0]
	switch sha {
	case luaRecordIssuedAgent.Hash():
		if len(args) < 4 {
			return goredis.NewCmdResult(nil, errors.New("luaRecordIssuedAgent missing args"))
		}
		field := toString(args[0])
		val := toString(args[1])
		ttlSec := parseStubInt64(args[2])
		nowUnix := parseStubInt64(args[3])
		if s.hashes == nil {
			s.hashes = make(map[string]map[string]string)
		}
		if s.ttls == nil {
			s.ttls = make(map[string]time.Duration)
		}
		if raw, isStr := s.kv[key]; isStr {
			delete(s.kv, key)
			s.hashes[key] = make(map[string]string)
			var legacy map[string]issuedAgentRecord
			if json.Unmarshal([]byte(raw), &legacy) == nil {
				for id, item := range legacy {
					if item.ExpiresAtUnix > nowUnix {
						if b, err := json.Marshal(item); err == nil {
							s.hashes[key][id] = string(b)
						}
					}
				}
			}
		}
		if s.hashes[key] == nil {
			s.hashes[key] = make(map[string]string)
		}
		s.hashes[key][field] = val
		s.ttls[key] = time.Duration(ttlSec) * time.Second
		return goredis.NewCmdResult(int64(1), nil)
	case luaDeleteIssuedAgents.Hash():
		if len(args) < 2 {
			return goredis.NewCmdResult(int64(0), nil)
		}
		nowUnix := parseStubInt64(args[0])
		ttlSec := parseStubInt64(args[1])
		removeSet := make(map[string]struct{}, len(args)-2)
		for _, a := range args[2:] {
			removeSet[toString(a)] = struct{}{}
		}
		if raw, isStr := s.kv[key]; isStr {
			delete(s.kv, key)
			var legacy map[string]issuedAgentRecord
			if json.Unmarshal([]byte(raw), &legacy) == nil {
				kept := make(map[string]string)
				for id, item := range legacy {
					if _, drop := removeSet[id]; drop {
						continue
					}
					if item.ExpiresAtUnix > nowUnix {
						if b, err := json.Marshal(item); err == nil {
							kept[id] = string(b)
						}
					}
				}
				if len(kept) > 0 {
					if s.hashes == nil {
						s.hashes = make(map[string]map[string]string)
					}
					if s.ttls == nil {
						s.ttls = make(map[string]time.Duration)
					}
					s.hashes[key] = kept
					s.ttls[key] = time.Duration(ttlSec) * time.Second
				}
			}
			return goredis.NewCmdResult(int64(1), nil)
		}
		if h := s.hashes[key]; h != nil {
			for id := range removeSet {
				delete(h, id)
			}
			if len(h) == 0 {
				delete(s.hashes, key)
				delete(s.ttls, key)
			}
		}
		return goredis.NewCmdResult(int64(1), nil)
	default:
		if len(args) == 1 && s.kv[key] == toString(args[0]) {
			delete(s.kv, key)
			delete(s.ttls, key)
			return goredis.NewCmdResult(int64(1), nil)
		}
		return goredis.NewCmdResult(int64(0), nil)
	}
}

func (s *stubAgentRedis) Eval(ctx context.Context, script string, keys []string, args ...any) *goredis.Cmd {
	sha := goredis.NewScript(script).Hash()
	return s.EvalSha(ctx, sha, keys, args...)
}

func parseStubInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	default:
		var out int64
		_, _ = fmt.Sscan(toString(v), &out)
		return out
	}
}

func toString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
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

	// 2. Same-userID double-click within pending window (20s) revokes pending agent_1 (tolerating ErrRecordNotFound) and issues agent_2.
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
	if rooms, err := svc.ListUserAgentRooms(ctx, "att_1"); err != nil || len(rooms) != 0 {
		t.Fatalf("expected att_1 user agent room index cleared after revoke, got rooms=%v err=%v", rooms, err)
	}
}

func TestIssuedAgentsRedisHashConcurrencyAndLegacyWrongTypeFallback(t *testing.T) {
	ctx := context.Background()
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	// Simulate two separate pods sharing Redis without local cache overlap.
	podA := NewService(&fakeAgentMeetings{}, &fakeAgentUsers{}, &fakeAgentRTC{roomExists: true}, rdb, nil)
	podB := NewService(&fakeAgentMeetings{}, &fakeAgentUsers{}, &fakeAgentRTC{roomExists: true}, rdb, nil)

	const roomID = "m_hash_concurrent"
	exp := time.Now().Add(15 * time.Minute).Unix()

	const workers = 16
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("lk-agent-translator-u%d-%02d", i, i)
			owner := fmt.Sprintf("u%d", i)
			if i%2 == 0 {
				podA.recordIssuedAgent(ctx, roomID, id, owner, exp)
			} else {
				podB.recordIssuedAgent(ctx, roomID, id, owner, exp)
			}
		}()
	}
	wg.Wait()

	// Stored strictly as Redis HASH, never JSON STRING; all 16 concurrent writes must survive.
	key := issuedAgentsRedisKey(roomID)
	rdb.mu.Lock()
	if _, isStr := rdb.kv[key]; isStr {
		rdb.mu.Unlock()
		t.Fatalf("expected %s stored as Redis HASH, found STRING", key)
	}
	hashLen := len(rdb.hashes[key])
	rdb.mu.Unlock()
	if hashLen != workers {
		t.Fatalf("expected %d distinct HASH fields without overwrite, got %d", workers, hashLen)
	}

	// Concurrently delete even identities on podA while adding new identities on podB.
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				podA.deleteIssuedAgents(ctx, roomID, []string{fmt.Sprintf("lk-agent-translator-u%d-%02d", i, i)})
			} else {
				extraID := fmt.Sprintf("lk-agent-transcriber-u%d-extra", i)
				podB.recordIssuedAgent(ctx, roomID, extraID, fmt.Sprintf("u%d", i), exp)
			}
		}()
	}
	wg.Wait()

	// Odd users must still see both their original and extra identities; even users must be gone.
	reader := NewService(&fakeAgentMeetings{}, &fakeAgentUsers{}, &fakeAgentRTC{roomExists: true}, rdb, nil)
	for i := 0; i < workers; i++ {
		owner := fmt.Sprintf("u%d", i)
		got := reader.listIssuedAgentsByOwner(ctx, roomID, owner)
		if i%2 == 0 {
			if len(got) != 0 {
				t.Fatalf("expected even owner %s deleted, got %v", owner, got)
			}
		} else {
			if len(got) != 2 {
				t.Fatalf("expected odd owner %s to retain 2 concurrent records, got %v", owner, got)
			}
		}
	}

	// Legacy JSON STRING (WRONGTYPE) fallback: read, migrate on write, and delete.
	const legacyRoom = "m_legacy_string"
	legacyKey := issuedAgentsRedisKey(legacyRoom)
	legacyPayload, _ := json.Marshal(map[string]issuedAgentRecord{
		"lk-agent-old-1": {OwnerUserID: "u_old", ExpiresAtUnix: exp},
	})
	_ = rdb.Set(ctx, legacyKey, string(legacyPayload), agentIssuedRecordTTL).Err()

	if got := reader.listIssuedAgentsByOwner(ctx, legacyRoom, "u_old"); len(got) != 1 || got[0] != "lk-agent-old-1" {
		t.Fatalf("WRONGTYPE read fallback = %v, want [lk-agent-old-1]", got)
	}
	reader.recordIssuedAgent(ctx, legacyRoom, "lk-agent-new-2", "u_new", exp)
	rdb.mu.Lock()
	_, stillStr := rdb.kv[legacyKey]
	migratedCount := len(rdb.hashes[legacyKey])
	rdb.mu.Unlock()
	if stillStr || migratedCount != 2 {
		t.Fatalf("expected WRONGTYPE auto-migration to HASH with 2 entries, stillStr=%v count=%d", stillStr, migratedCount)
	}
	// Legacy STRING delete fallback as well.
	const legacyDelRoom = "m_legacy_del"
	legacyDelKey := issuedAgentsRedisKey(legacyDelRoom)
	legacyDelPayload, _ := json.Marshal(map[string]issuedAgentRecord{
		"lk-agent-del-1":  {OwnerUserID: "u_del", ExpiresAtUnix: exp},
		"lk-agent-keep-2": {OwnerUserID: "u_keep", ExpiresAtUnix: exp},
	})
	_ = rdb.Set(ctx, legacyDelKey, string(legacyDelPayload), agentIssuedRecordTTL).Err()
	reader.deleteIssuedAgents(ctx, legacyDelRoom, []string{"lk-agent-del-1"})
	if got := reader.listIssuedAgentsByOwner(ctx, legacyDelRoom, "u_del"); len(got) != 0 {
		t.Fatalf("expected lk-agent-del-1 removed on WRONGTYPE delete fallback, got %v", got)
	}
	if got := reader.listIssuedAgentsByOwner(ctx, legacyDelRoom, "u_keep"); len(got) != 1 || got[0] != "lk-agent-keep-2" {
		t.Fatalf("expected lk-agent-keep-2 preserved on WRONGTYPE delete fallback, got %v", got)
	}
}

func TestRevokeUserAgentsInRoom_SkipsLockAndRPCWhenNoTrackedAgents(t *testing.T) {
	ctx := context.Background()
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	rtc := &fakeAgentRTC{roomExists: true}
	svc := NewService(&fakeAgentMeetings{}, &fakeAgentUsers{}, rtc, rdb, nil)

	// Plain room with no tracked issued/pending agents must skip distributed lock and LiveKit RPC.
	if err := svc.RevokeUserAgentsInRoom(ctx, "m_plain_room", "u_plain"); err != nil {
		t.Fatalf("RevokeUserAgentsInRoom(m_plain_room) failed: %v", err)
	}
	rdb.mu.Lock()
	lockAttempts := rdb.setNXCalls
	existsChecks := rdb.existsCalls
	rdb.mu.Unlock()
	rtc.mu.Lock()
	rpcCalls := rtc.listOnlineAgentsCalls
	rtc.mu.Unlock()
	if lockAttempts != 0 {
		t.Fatalf("expected 0 distributed lock SetNX calls for room without agents, got %d", lockAttempts)
	}
	if rpcCalls != 0 {
		t.Fatalf("expected 0 ListOnlineAgents RPC calls for room without agents, got %d", rpcCalls)
	}
	if existsChecks == 0 {
		t.Fatal("expected fast Redis EXISTS pre-check to run")
	}

	// Verify HasIssuedAgentsForUser / ListUserAgentRooms lifecycle.
	if has, err := svc.HasIssuedAgentsForUser(ctx, "u_plain"); err != nil || has {
		t.Fatalf("expected HasIssuedAgentsForUser=false initially, got has=%v err=%v", has, err)
	}
	svc.recordIssuedAgent(ctx, "m_with_agent", "lk-agent-translator-u_plain-1", "u_plain", time.Now().Add(10*time.Minute).Unix())
	if has, err := svc.HasIssuedAgentsForUser(ctx, "u_plain"); err != nil || !has {
		t.Fatalf("expected HasIssuedAgentsForUser=true after recordIssuedAgent, got has=%v err=%v", has, err)
	}
	rooms, err := svc.ListUserAgentRooms(ctx, "u_plain")
	if err != nil || len(rooms) != 1 || rooms[0] != "m_with_agent" {
		t.Fatalf("ListUserAgentRooms = (%v, %v), want [m_with_agent]", rooms, err)
	}
	if err := svc.RevokeUserAgentsInRoom(ctx, "m_with_agent", "u_plain"); err != nil {
		t.Fatalf("RevokeUserAgentsInRoom(m_with_agent) failed: %v", err)
	}
	if has, err := svc.HasIssuedAgentsForUser(ctx, "u_plain"); err != nil || has {
		t.Fatalf("expected HasIssuedAgentsForUser=false after revoke, got has=%v err=%v", has, err)
	}
	// Verify strings import usage and clean HASH deletion when empty.
	rdb.mu.Lock()
	_, hashStillExists := rdb.hashes[issuedAgentsRedisKey("m_with_agent")]
	rdb.mu.Unlock()
	if hashStillExists || strings.TrimSpace(issuedAgentsRedisKey("m_with_agent")) == "" {
		t.Fatalf("expected empty HASH key removed after revoking last agent")
	}
}

func TestAgentTrackingFailOpenOnRedisWriteErrorAndStatusRefresh(t *testing.T) {
	ctx := context.Background()
	rdb := &stubAgentRedis{kv: make(map[string]string), evalErr: errors.New("redis transient write error")}
	rtc := &fakeAgentRTC{
		roomExists: true,
		onlineAgents: []OnlineAgentInfo{
			{Identity: "lk-agent-translator-u_err-1", OwnerUserID: "u_err", Role: "translator", State: "listening"},
		},
	}
	svc := NewService(&fakeAgentMeetings{}, &fakeAgentUsers{}, rtc, rdb, nil)

	// Redis write failure during recordIssuedAgent must trigger fail-open degraded tracking.
	svc.recordIssuedAgent(ctx, "m_degraded", "lk-agent-translator-u_err-1", "u_err", time.Now().Add(10*time.Minute).Unix())
	if !svc.isTrackingDegraded() {
		t.Fatal("expected tracking degraded mode after Redis write failure")
	}
	if _, err := svc.ListUserAgentRooms(ctx, "u_err"); err == nil {
		t.Fatal("expected ListUserAgentRooms to return error while tracking is degraded")
	}
	// Clear local map to simulate a different pod / empty Redis key while degraded: must still kick live agent!
	svc.lockMu.Lock()
	svc.issuedAgents = make(map[string]map[string]issuedAgentRecord)
	svc.lockMu.Unlock()
	if err := svc.RevokeUserAgentsInRoom(ctx, "m_degraded", "u_err"); err != nil {
		t.Fatalf("RevokeUserAgentsInRoom while degraded failed: %v", err)
	}
	if len(rtc.kickedIDs) != 1 || rtc.kickedIDs[0] != "lk-agent-translator-u_err-1" {
		t.Fatalf("expected fail-open kick of live agent while degraded, got %v", rtc.kickedIDs)
	}

	// Verify GetRoomAgentStatus refreshes/backfills tracking keys for live online agents.
	rdbOK := &stubAgentRedis{kv: make(map[string]string)}
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: "m_refresh", CreatorUserID: "u_host"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "u_host"},
			},
		},
	}
	metaRaw, _ := json.Marshal(meta)
	rtcOK := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: "m_refresh", Sid: "RM_ref", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "u_host", State: lklivekit.ParticipantInfo_ACTIVE},
		},
		onlineAgents: []OnlineAgentInfo{
			{Identity: "lk-agent-translator-u_host-99", OwnerUserID: "u_host", Role: "translator", State: "listening"},
		},
	}
	svcOK := NewService(&fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			"m_refresh": {MeetingID: "m_refresh", CreatorUserID: "u_host", Status: model.MeetingStatusInProgress},
		},
	}, &fakeAgentUsers{}, rtcOK, rdbOK, nil)
	if _, err := svcOK.GetAgentStatus(ctx, &dto.GetAgentStatusReq{MeetingID: "m_refresh", UserID: "u_host"}); err != nil {
		t.Fatalf("GetAgentStatus failed: %v", err)
	}
	if rooms, err := svcOK.ListUserAgentRooms(ctx, "u_host"); err != nil || len(rooms) != 1 || rooms[0] != "m_refresh" {
		t.Fatalf("expected GetRoomAgentStatus to backfill user_rooms index, got rooms=%v err=%v", rooms, err)
	}
}

func TestRequestAgentToken_TakeoverCleansDisplacedOwnerPreIssuedTickets(t *testing.T) {
	ctx := context.Background()
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: "m_takeover", CreatorUserID: "u_host"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "u_host"},
			},
		},
	}
	metaRaw, _ := json.Marshal(meta)
	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: "m_takeover", Sid: "RM_tk", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "u_host", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "u_guest", State: lklivekit.ParticipantInfo_ACTIVE},
		},
		onlineAgents: []OnlineAgentInfo{
			{Identity: "lk-agent-translator-u_guest-live", OwnerUserID: "u_guest", Role: "translator", State: "listening"},
		},
	}
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	svc := NewService(&fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			"m_takeover": {MeetingID: "m_takeover", CreatorUserID: "u_host", Status: model.MeetingStatusInProgress},
		},
	}, &fakeAgentUsers{}, rtc, rdb, nil)

	// Displaced owner also has a second pre-issued ticket not yet online.
	svc.recordIssuedAgent(ctx, "m_takeover", "lk-agent-translator-u_guest-pre", "u_guest", time.Now().Add(10*time.Minute).Unix())

	if _, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: "m_takeover", UserID: "u_host", Role: "translator", ForceTakeover: true,
	}); err != nil {
		t.Fatalf("RequestAgentToken takeover failed: %v", err)
	}
	if left := svc.listIssuedAgentsByOwner(ctx, "m_takeover", "u_guest"); len(left) != 0 {
		t.Fatalf("expected all pre-issued tickets for displaced owner cleared, got %v", left)
	}
	if rooms, err := svc.ListUserAgentRooms(ctx, "u_guest"); err != nil || len(rooms) != 0 {
		t.Fatalf("expected displaced owner removed from user_rooms, got rooms=%v err=%v", rooms, err)
	}
}

func TestRequestAgentToken_PendingWindow20sBlocksNonTakeoverClaim(t *testing.T) {
	if agentPendingClaimTTL != 20*time.Second {
		t.Fatalf("agentPendingClaimTTL = %v, want 20s", agentPendingClaimTTL)
	}

	ctx := context.Background()
	const roomID = "m_pending_20s"
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: roomID, CreatorUserID: "host_1"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host_1"},
			},
		},
	}
	metaRaw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}

	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: roomID, Sid: "RM_p20", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "host_1", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "member_a", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "member_b", State: lklivekit.ParticipantInfo_ACTIVE},
		},
	}
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	svc := NewService(&fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			roomID: {MeetingID: roomID, CreatorUserID: "host_1", Status: model.MeetingStatusInProgress},
		},
	}, &fakeAgentUsers{}, rtc, rdb, nil)

	var clockMu sync.Mutex
	now := time.Now()
	svc.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	// User A claims agent token; local ASR/LLM cold start has not joined LiveKit yet.
	claimA, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: roomID,
		UserID:    "member_a",
		Role:      "translator",
	})
	if err != nil || claimA.Conflict || claimA.AgentIdentity == "" {
		t.Fatalf("RequestAgentToken(member_a) failed: resp=%+v err=%v", claimA, err)
	}
	rdb.mu.Lock()
	pendingTTL := rdb.ttls[pendingAgentRedisKey(roomID)]
	rdb.mu.Unlock()
	if pendingTTL != 20*time.Second {
		t.Fatalf("pending claim Redis TTL = %v, want 20s", pendingTTL)
	}

	// Within the 20s pending window (both +10s past legacy 6s TTL and +19s near boundary),
	// regular member B (ForceTakeover: false) must be rejected with Conflict (projected as HTTP errCode 200005).
	for _, step := range []time.Duration{10 * time.Second, 9 * time.Second} {
		advanceClock(step)
		respB, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
			MeetingID:     roomID,
			UserID:        "member_b",
			Role:          "translator",
			ForceTakeover: false,
		})
		if err != nil {
			t.Fatalf("RequestAgentToken(member_b) within 20s pending window returned err: %v", err)
		}
		if !respB.Conflict || respB.LiveKit != nil || respB.AgentIdentity != "" {
			t.Fatalf("expected 200005 conflict projection within 20s pending window, got %+v", respB)
		}
		if respB.ExistingAgent == nil || respB.ExistingAgent.Identity != claimA.AgentIdentity || respB.ExistingAgent.OwnerUserID != "member_a" {
			t.Fatalf("unexpected ExistingAgent on conflict: %+v", respB.ExistingAgent)
		}
		if len(rtc.kickedIDs) != 0 {
			t.Fatalf("pending claim conflict must not kick cold-starting agent %s, kicked=%v", claimA.AgentIdentity, rtc.kickedIDs)
		}
	}
	if errs.MeetingAgentAlreadyOnlineError != 200005 {
		t.Fatalf("MeetingAgentAlreadyOnlineError = %d, want 200005", errs.MeetingAgentAlreadyOnlineError)
	}
}

func TestRequestAgentToken_AfterPendingWindowRevokesStaleIssuedBeforeMintingNewToken(t *testing.T) {
	ctx := context.Background()
	const roomID = "m_stale_issued"
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: roomID, CreatorUserID: "host_1"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host_1"},
			},
		},
	}
	metaRaw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}

	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: roomID, Sid: "RM_stale", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "host_1", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "member_a", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "member_b", State: lklivekit.ParticipantInfo_ACTIVE},
		},
	}
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	svc := NewService(&fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			roomID: {MeetingID: roomID, CreatorUserID: "host_1", Status: model.MeetingStatusInProgress},
		},
	}, &fakeAgentUsers{}, rtc, rdb, nil)

	var clockMu sync.Mutex
	now := time.Now()
	svc.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	// 1. User A claims id1, then exceeds the 20s pending window without connecting to LiveKit.
	claim1, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: roomID,
		UserID:    "member_a",
		Role:      "translator",
	})
	if err != nil || claim1.Conflict || claim1.AgentIdentity == "" {
		t.Fatalf("RequestAgentToken(member_a) failed: resp=%+v err=%v", claim1, err)
	}
	id1 := claim1.AgentIdentity

	advanceClock(21 * time.Second)

	// Verify id1 is kicked via KickParticipant and purged from issued index STRICTLY BEFORE id2 is minted.
	mintHookFired := false
	rtc.onGetAgentJoinToken = func(opts AgentTokenOptions) {
		mintHookFired = true
		if opts.OwnerUserID != "member_b" {
			t.Fatalf("unexpected token owner during id2 mint: %s", opts.OwnerUserID)
		}
		rtc.mu.Lock()
		kickedSnapshot := append([]string(nil), rtc.kickedIDs...)
		rtc.mu.Unlock()
		if !slices.Contains(kickedSnapshot, id1) {
			t.Fatalf("expected KickParticipant(%s) BEFORE minting id2, got kicked=%v", id1, kickedSnapshot)
		}
		if remaining := svc.listIssuedAgentsByOwner(ctx, roomID, "member_a"); len(remaining) != 0 {
			t.Fatalf("expected id1 removed from issued index BEFORE minting id2, got %v", remaining)
		}
	}

	claim2, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID:     roomID,
		UserID:        "member_b",
		Role:          "translator",
		ForceTakeover: false,
	})
	rtc.onGetAgentJoinToken = nil
	if err != nil {
		t.Fatalf("RequestAgentToken(member_b) after pending window failed: %v", err)
	}
	if !mintHookFired || claim2.Conflict || claim2.AgentIdentity == "" || claim2.AgentIdentity == id1 {
		t.Fatalf("expected member_b to claim id2 after pending window, hook=%v resp=%+v", mintHookFired, claim2)
	}
	id2 := claim2.AgentIdentity
	if claim2.ReplacedAgentIdentity != id1 {
		t.Fatalf("ReplacedAgentIdentity = %q, want %q", claim2.ReplacedAgentIdentity, id1)
	}
	if roomsA, err := svc.ListUserAgentRooms(ctx, "member_a"); err != nil || len(roomsA) != 0 {
		t.Fatalf("expected member_a removed from user_rooms after id1 revocation, got rooms=%v err=%v", roomsA, err)
	}

	// 2. Same user (member_b) retries after id2 also exceeds pending window: id2 must be kicked before id3 is minted.
	advanceClock(21 * time.Second)
	rtc.mu.Lock()
	rtc.kickedIDs = nil
	rtc.mu.Unlock()

	retryHookFired := false
	rtc.onGetAgentJoinToken = func(_ AgentTokenOptions) {
		retryHookFired = true
		rtc.mu.Lock()
		kickedSnapshot := append([]string(nil), rtc.kickedIDs...)
		rtc.mu.Unlock()
		if !slices.Contains(kickedSnapshot, id2) {
			t.Fatalf("expected same-user stale issued %s kicked BEFORE minting id3, got %v", id2, kickedSnapshot)
		}
		if remaining := svc.listIssuedAgentsByOwner(ctx, roomID, "member_b"); len(remaining) != 0 {
			t.Fatalf("expected same-user stale issued %s removed BEFORE minting id3, got %v", id2, remaining)
		}
	}
	claim3, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: roomID,
		UserID:    "member_b",
		Role:      "transcriber",
	})
	rtc.onGetAgentJoinToken = nil
	if err != nil || !retryHookFired || claim3.Conflict || claim3.AgentIdentity == "" {
		t.Fatalf("same-user retry after pending window failed: hook=%v resp=%+v err=%v", retryHookFired, claim3, err)
	}
	id3 := claim3.AgentIdentity

	// 3. During ForceTakeover while pending != nil, ALL historical residual issued tickets (including caller's own old ticket) are revoked.
	expFuture := svc.now().Add(10 * time.Minute).Unix()
	svc.recordIssuedAgent(ctx, roomID, "lk-agent-translator-member_a-residual", "member_a", expFuture)
	svc.recordIssuedAgent(ctx, roomID, "lk-agent-translator-host_1-oldself", "host_1", expFuture)
	rtc.mu.Lock()
	rtc.kickedIDs = nil
	rtc.mu.Unlock()

	takeoverResp, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID:     roomID,
		UserID:        "host_1",
		Role:          "translator",
		ForceTakeover: true,
	})
	if err != nil || takeoverResp.Conflict || takeoverResp.AgentIdentity == "" {
		t.Fatalf("host ForceTakeover failed: resp=%+v err=%v", takeoverResp, err)
	}
	for _, wantKicked := range []string{id3, "lk-agent-translator-member_a-residual", "lk-agent-translator-host_1-oldself"} {
		if !slices.Contains(rtc.kickedIDs, wantKicked) {
			t.Fatalf("expected ForceTakeover to kick %s, kicked=%v", wantKicked, rtc.kickedIDs)
		}
	}
	issuedMap := svc.listRoomIssuedAgents(ctx, roomID)
	if len(issuedMap) != 1 {
		t.Fatalf("expected only newly issued host token in room issued map, got %+v", issuedMap)
	}
	if _, ok := issuedMap[takeoverResp.AgentIdentity]; !ok {
		t.Fatalf("expected newly issued %s in room issued map, got %+v", takeoverResp.AgentIdentity, issuedMap)
	}
}

func TestRevokeRoomAgents_RevokesAllOwnersIssuedPendingAndOnlineAgents(t *testing.T) {
	ctx := context.Background()
	var nilSvc *Service
	if err := nilSvc.RevokeRoomAgents(ctx, "m_any"); err != nil {
		t.Fatalf("nil Service.RevokeRoomAgents err = %v, want nil", err)
	}

	const (
		roomID      = "m_revoke_room_all"
		otherRoomID = "m_other_active_room"
	)
	meta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: roomID, CreatorUserID: "u_host"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "u_host"},
			},
		},
	}
	metaRaw, _ := json.Marshal(meta)

	const idOnline = "lk-agent-translator-u_online-live1"
	rtc := &fakeAgentRTC{
		roomExists: true,
		room:       &lklivekit.Room{Name: roomID, Sid: "RM_rev_all", Metadata: string(metaRaw)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "u_host", State: lklivekit.ParticipantInfo_ACTIVE},
			{Identity: "u_pending", State: lklivekit.ParticipantInfo_ACTIVE},
		},
		onlineAgents: []OnlineAgentInfo{
			{Identity: idOnline, OwnerUserID: "u_online", Role: "translator", State: "listening"},
		},
	}
	rdb := &stubAgentRedis{kv: make(map[string]string)}
	svc := NewService(&fakeAgentMeetings{
		items: map[string]*model.MeetingInfo{
			roomID: {MeetingID: roomID, CreatorUserID: "u_host", Status: model.MeetingStatusInProgress},
		},
	}, &fakeAgentUsers{}, rtc, rdb, nil)

	if err := svc.RevokeRoomAgents(ctx, "   "); err != nil {
		t.Fatalf("blank meetingID RevokeRoomAgents err = %v, want nil", err)
	}

	// 1. Pending + issued ticket for u_pending via RequestAgentToken (before rtc.onlineAgents blocks, temporarily clear onlineAgents).
	rtc.onlineAgents = nil
	pendingResp, err := svc.RequestAgentToken(ctx, &dto.RequestAgentTokenReq{
		MeetingID: roomID,
		UserID:    "u_pending",
		Role:      "translator",
	})
	if err != nil || pendingResp.AgentIdentity == "" {
		t.Fatalf("RequestAgentToken(u_pending) failed: resp=%+v err=%v", pendingResp, err)
	}
	idPending := pendingResp.AgentIdentity
	rtc.onlineAgents = []OnlineAgentInfo{
		{Identity: idOnline, OwnerUserID: "u_online", Role: "translator", State: "listening"},
	}

	// 2. Active issued ticket for u_active in roomID AND in otherRoomID.
	const (
		idActive    = "lk-agent-translator-u_active-act1"
		idOtherRoom = "lk-agent-translator-u_active-other1"
	)
	futureExp := time.Now().Add(15 * time.Minute).Unix()
	svc.recordIssuedAgent(ctx, roomID, idActive, "u_active", futureExp)
	svc.recordIssuedAgent(ctx, otherRoomID, idOtherRoom, "u_active", futureExp)

	// 3. Expired issued ticket for u_expired stored in Redis HASH + user_rooms index.
	const idExpired = "lk-agent-transcriber-u_expired-exp1"
	expiredRaw, _ := json.Marshal(issuedAgentRecord{
		OwnerUserID:   "u_expired",
		ExpiresAtUnix: time.Now().Add(-5 * time.Minute).Unix(),
	})
	_ = rdb.HSet(ctx, issuedAgentsRedisKey(roomID), idExpired, string(expiredRaw)).Err()
	_ = rdb.SAdd(ctx, userAgentRoomsRedisKey("u_expired"), roomID).Err()

	// 4. In-memory fallback only issued ticket for u_mem + user_rooms index.
	const idMemFallback = "lk-agent-transcriber-u_mem-mem1"
	svc.lockMu.Lock()
	if svc.issuedAgents[roomID] == nil {
		svc.issuedAgents[roomID] = make(map[string]issuedAgentRecord)
	}
	svc.issuedAgents[roomID][idMemFallback] = issuedAgentRecord{
		OwnerUserID:   "u_mem",
		ExpiresAtUnix: futureExp,
	}
	svc.lockMu.Unlock()
	_ = rdb.SAdd(ctx, userAgentRoomsRedisKey("u_mem"), roomID).Err()
	_ = rdb.SAdd(ctx, userAgentRoomsRedisKey("u_online"), roomID).Err()

	rtc.kickedIDs = nil
	if err := svc.RevokeRoomAgents(ctx, roomID); err != nil {
		t.Fatalf("RevokeRoomAgents(%s) failed: %v", roomID, err)
	}

	for _, wantID := range []string{idPending, idOnline, idActive, idExpired, idMemFallback} {
		if !slices.Contains(rtc.kickedIDs, wantID) {
			t.Fatalf("expected RevokeRoomAgents to kick %s, got kicked=%v", wantID, rtc.kickedIDs)
		}
	}
	if slices.Contains(rtc.kickedIDs, idOtherRoom) {
		t.Fatalf("RevokeRoomAgents(%s) must not kick other room agent %s", roomID, idOtherRoom)
	}
	if len(rtc.onlineAgents) != 0 {
		t.Fatalf("expected onlineAgents cleared after RevokeRoomAgents, got %+v", rtc.onlineAgents)
	}
	if p := svc.getPendingAgentClaim(ctx, roomID); p != nil {
		t.Fatalf("expected pending claim cleared, got %+v", p)
	}

	svc.lockMu.Lock()
	_, localPendingExists := svc.pendingClaims[roomID]
	_, localIssuedExists := svc.issuedAgents[roomID]
	svc.lockMu.Unlock()
	if localPendingExists || localIssuedExists {
		t.Fatalf("expected local pending/issued maps cleared for %s, pending=%v issued=%v", roomID, localPendingExists, localIssuedExists)
	}

	rdb.mu.Lock()
	_, redisPendingExists := rdb.kv[pendingAgentRedisKey(roomID)]
	_, redisIssuedHashExists := rdb.hashes[issuedAgentsRedisKey(roomID)]
	_, redisIssuedKVExists := rdb.kv[issuedAgentsRedisKey(roomID)]
	rdb.mu.Unlock()
	if redisPendingExists || redisIssuedHashExists || redisIssuedKVExists {
		t.Fatalf("expected Redis pending and issued HASH keys deleted, pending=%v hash=%v kv=%v",
			redisPendingExists, redisIssuedHashExists, redisIssuedKVExists)
	}

	for _, clearedUser := range []string{"u_pending", "u_expired", "u_mem", "u_online"} {
		rooms, err := svc.ListUserAgentRooms(ctx, clearedUser)
		if err != nil || len(rooms) != 0 {
			t.Fatalf("expected %s user_rooms cleared, got rooms=%v err=%v", clearedUser, rooms, err)
		}
	}
	activeUserRooms, err := svc.ListUserAgentRooms(ctx, "u_active")
	if err != nil || !slices.Equal(activeUserRooms, []string{otherRoomID}) {
		t.Fatalf("expected u_active to retain only [%s], got rooms=%v err=%v", otherRoomID, activeUserRooms, err)
	}
}
