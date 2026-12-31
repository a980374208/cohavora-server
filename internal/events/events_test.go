// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type stubEventsRedis struct {
	goredis.UniversalClient
	evalCalls      []stubEvalCall
	evalReturn     any
	evalErr        error
	published      []stubPublishCall
	getData        map[string]string
	getErr         error
	getErrByKey    map[string]error
	delCalled      []string
	delErr         error
	hgetAllData    map[string]map[string]string
	hgetAllErr     error
	hdelDeleted    int64
	zrangeScores   []goredis.Z
	zrangeMembers  []string
	zrangeErr      error
	pipelineErr        error
	setCalled          map[string]string
	expireCalled       map[string]time.Duration
	hsetCalled         map[string]map[string]string
	hsetErr            error
	onAfterClearMain   func()
	onBeforeClearIndex func()
}

type stubEvalCall struct {
	keys []string
	args []any
}

type stubPublishCall struct {
	channel string
	raw     string
}

func (s *stubEventsRedis) EvalSha(_ context.Context, script string, keys []string, args ...any) *goredis.Cmd {
	s.evalCalls = append(s.evalCalls, stubEvalCall{
		keys: append([]string(nil), keys...),
		args: append([]any(nil), args...),
	})
	if s.evalErr != nil {
		return goredis.NewCmdResult(nil, s.evalErr)
	}
	if (script == luaListEventsSince.Hash() || strings.Contains(script, `ZRANGEBYSCORE`)) && len(keys) == 2 && len(args) >= 1 {
		if s.getErrByKey != nil {
			if err := s.getErrByKey[keys[0]]; err != nil {
				return goredis.NewCmdResult(nil, err)
			}
		}
		if s.getErr != nil {
			return goredis.NewCmdResult(nil, s.getErr)
		}
		var latestSeq int64
		if v, ok := s.getData[keys[0]]; ok && v != "" {
			latestSeq, _ = strconv.ParseInt(v, 10, 64)
		}
		sinceSeq, _ := strconv.ParseInt(fmt.Sprint(args[0]), 10, 64)
		if sinceSeq <= 0 || latestSeq == 0 || sinceSeq > latestSeq {
			return goredis.NewCmdResult([]any{latestSeq, int64(1), []any{}}, nil)
		}
		if sinceSeq == latestSeq {
			return goredis.NewCmdResult([]any{latestSeq, int64(0), []any{}}, nil)
		}
		if s.zrangeErr != nil {
			return goredis.NewCmdResult(nil, s.zrangeErr)
		}
		if len(s.zrangeScores) == 0 || int64(s.zrangeScores[0].Score) > sinceSeq+1 {
			return goredis.NewCmdResult([]any{latestSeq, int64(1), []any{}}, nil)
		}
		members := make([]any, 0, len(s.zrangeMembers))
		for _, m := range s.zrangeMembers {
			members = append(members, m)
		}
		return goredis.NewCmdResult([]any{latestSeq, int64(0), members}, nil)
	}
	if (script == renewMeetingScript.Hash() || strings.Contains(script, `redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))`)) && len(keys) == 1 && len(args) >= 2 {
		cur, ok := s.getData[keys[0]]
		if !ok {
			return goredis.NewCmdResult(int64(0), nil)
		}
		target := fmt.Sprint(args[0])
		if target == "" || cur == target {
			sec, _ := strconv.ParseInt(fmt.Sprint(args[1]), 10, 64)
			if s.expireCalled == nil {
				s.expireCalled = make(map[string]time.Duration)
			}
			s.expireCalled[keys[0]] = time.Duration(sec) * time.Second
			return goredis.NewCmdResult(int64(1), nil)
		}
		return goredis.NewCmdResult(int64(0), nil)
	}
	if (script == clearInMeetingIndexScript.Hash() || strings.Contains(script, `redis.call("HDEL", KEYS[1], ARGV[1])`)) && len(keys) == 1 && len(args) >= 2 {
		if s.onBeforeClearIndex != nil {
			hook := s.onBeforeClearIndex
			s.onBeforeClearIndex = nil
			hook()
		}
		m := s.hgetAllData[keys[0]]
		field := fmt.Sprint(args[0])
		raw, ok := m[field]
		if !ok {
			return goredis.NewCmdResult(int64(0), nil)
		}
		expectedMeeting := fmt.Sprint(args[1])
		mid, _, parsed := parseTrackedMeetingEntry(raw)
		if expectedMeeting != "" && parsed && mid != expectedMeeting {
			return goredis.NewCmdResult(int64(0), nil)
		}
		expectedRaw := ""
		if len(args) >= 3 {
			expectedRaw = fmt.Sprint(args[2])
		}
		if expectedRaw != "" && raw != expectedRaw {
			return goredis.NewCmdResult(int64(0), nil)
		}
		delete(m, field)
		return goredis.NewCmdResult(int64(1), nil)
	}
	if s.evalReturn != nil {
		clearedMain := false
		if len(keys) == 1 && (script == clearMeetingScript.Hash() || strings.Contains(script, `redis.call("DEL", KEYS[1])`)) {
			if n, ok := s.evalReturn.(int64); ok && n == 1 && s.getData != nil {
				delete(s.getData, keys[0])
				clearedMain = true
			}
		}
		if len(keys) == 2 {
			if n, ok := s.evalReturn.(int64); ok && n == 1 && s.getData != nil {
				delete(s.getData, keys[0])
				s.getData[keys[1]] = "1"
				clearedMain = true
			}
		}
		if clearedMain && s.onAfterClearMain != nil {
			hook := s.onAfterClearMain
			s.onAfterClearMain = nil
			hook()
		}
		return goredis.NewCmdResult(s.evalReturn, nil)
	}
	return goredis.NewCmdResult(int64(7), nil)
}

func (s *stubEventsRedis) Eval(_ context.Context, script string, keys []string, args ...any) *goredis.Cmd {
	return s.EvalSha(context.Background(), script, keys, args...)
}

func (s *stubEventsRedis) Publish(_ context.Context, channel string, message any) *goredis.IntCmd {
	var raw string
	switch v := message.(type) {
	case []byte:
		raw = string(v)
	case string:
		raw = v
	}
	s.published = append(s.published, stubPublishCall{channel: channel, raw: raw})
	return goredis.NewIntResult(1, nil)
}

func (s *stubEventsRedis) lastPublished() (string, string) {
	if len(s.published) == 0 {
		return "", ""
	}
	last := s.published[len(s.published)-1]
	return last.channel, last.raw
}

func (s *stubEventsRedis) Get(_ context.Context, key string) *goredis.StringCmd {
	if s.getErrByKey != nil {
		if err := s.getErrByKey[key]; err != nil {
			return goredis.NewStringResult("", err)
		}
	}
	if s.getErr != nil {
		return goredis.NewStringResult("", s.getErr)
	}
	if v, ok := s.getData[key]; ok {
		return goredis.NewStringResult(v, nil)
	}
	return goredis.NewStringResult("", goredis.Nil)
}

func (s *stubEventsRedis) Set(_ context.Context, key string, value any, _ time.Duration) *goredis.StatusCmd {
	if s.setCalled == nil {
		s.setCalled = make(map[string]string)
	}
	if s.getData == nil {
		s.getData = make(map[string]string)
	}
	val := fmt.Sprint(value)
	s.setCalled[key] = val
	s.getData[key] = val
	return goredis.NewStatusResult("OK", nil)
}

func (s *stubEventsRedis) Del(_ context.Context, keys ...string) *goredis.IntCmd {
	if s.delErr != nil {
		return goredis.NewIntResult(0, s.delErr)
	}
	var deleted int64
	for _, key := range keys {
		s.delCalled = append(s.delCalled, key)
		if _, ok := s.getData[key]; ok {
			delete(s.getData, key)
			deleted++
		}
	}
	return goredis.NewIntResult(deleted, nil)
}

func (s *stubEventsRedis) HSet(_ context.Context, key string, values ...any) *goredis.IntCmd {
	if s.hsetErr != nil {
		return goredis.NewIntResult(0, s.hsetErr)
	}
	if s.hsetCalled == nil {
		s.hsetCalled = make(map[string]map[string]string)
	}
	if s.hsetCalled[key] == nil {
		s.hsetCalled[key] = make(map[string]string)
	}
	if s.hgetAllData == nil {
		s.hgetAllData = make(map[string]map[string]string)
	}
	if s.hgetAllData[key] == nil {
		s.hgetAllData[key] = make(map[string]string)
	}
	var added int64
	for i := 0; i+1 < len(values); i += 2 {
		f := fmt.Sprint(values[i])
		v := fmt.Sprint(values[i+1])
		if _, exists := s.hgetAllData[key][f]; !exists {
			added++
		}
		s.hsetCalled[key][f] = v
		s.hgetAllData[key][f] = v
	}
	return goredis.NewIntResult(added, nil)
}

func (s *stubEventsRedis) HSetNX(_ context.Context, key, field string, value any) *goredis.BoolCmd {
	if s.hgetAllData == nil {
		s.hgetAllData = make(map[string]map[string]string)
	}
	if s.hgetAllData[key] == nil {
		s.hgetAllData[key] = make(map[string]string)
	}
	if _, exists := s.hgetAllData[key][field]; exists {
		return goredis.NewBoolResult(false, nil)
	}
	v := fmt.Sprint(value)
	s.hgetAllData[key][field] = v
	if s.hsetCalled == nil {
		s.hsetCalled = make(map[string]map[string]string)
	}
	if s.hsetCalled[key] == nil {
		s.hsetCalled[key] = make(map[string]string)
	}
	s.hsetCalled[key][field] = v
	return goredis.NewBoolResult(true, nil)
}

func (s *stubEventsRedis) HGet(_ context.Context, key, field string) *goredis.StringCmd {
	if m, ok := s.hgetAllData[key]; ok {
		if v, exists := m[field]; exists {
			return goredis.NewStringResult(v, nil)
		}
	}
	return goredis.NewStringResult("", goredis.Nil)
}

func (s *stubEventsRedis) HGetAll(_ context.Context, key string) *goredis.MapStringStringCmd {
	if s.hgetAllErr != nil {
		return goredis.NewMapStringStringResult(nil, s.hgetAllErr)
	}
	if m, ok := s.hgetAllData[key]; ok {
		return goredis.NewMapStringStringResult(m, nil)
	}
	return goredis.NewMapStringStringResult(map[string]string{}, nil)
}

func (s *stubEventsRedis) HDel(_ context.Context, key string, fields ...string) *goredis.IntCmd {
	if m, ok := s.hgetAllData[key]; ok {
		var count int64
		for _, f := range fields {
			if _, exists := m[f]; exists {
				delete(m, f)
				count++
			}
		}
		return goredis.NewIntResult(count, nil)
	}
	return goredis.NewIntResult(s.hdelDeleted, nil)
}

func (s *stubEventsRedis) ZRangeWithScores(_ context.Context, _ string, _, _ int64) *goredis.ZSliceCmd {
	if s.zrangeErr != nil {
		return goredis.NewZSliceCmdResult(nil, s.zrangeErr)
	}
	return goredis.NewZSliceCmdResult(s.zrangeScores, nil)
}

func (s *stubEventsRedis) ZRangeByScore(_ context.Context, _ string, _ *goredis.ZRangeBy) *goredis.StringSliceCmd {
	if s.zrangeErr != nil {
		return goredis.NewStringSliceResult(nil, s.zrangeErr)
	}
	return goredis.NewStringSliceResult(s.zrangeMembers, nil)
}

func (s *stubEventsRedis) Pipeline() goredis.Pipeliner {
	return &stubEventsPipeline{parent: s}
}

type stubEventsPipeline struct {
	goredis.Pipeliner
	parent *stubEventsRedis
	cmds   []func()
}

func (p *stubEventsPipeline) HSet(_ context.Context, key string, values ...any) *goredis.IntCmd {
	cmd := goredis.NewIntResult(1, nil)
	p.cmds = append(p.cmds, func() {
		if p.parent.hsetCalled == nil {
			p.parent.hsetCalled = make(map[string]map[string]string)
		}
		if p.parent.hsetCalled[key] == nil {
			p.parent.hsetCalled[key] = make(map[string]string)
		}
		if p.parent.hgetAllData == nil {
			p.parent.hgetAllData = make(map[string]map[string]string)
		}
		if p.parent.hgetAllData[key] == nil {
			p.parent.hgetAllData[key] = make(map[string]string)
		}
		if len(values) == 2 {
			f := fmt.Sprint(values[0])
			v := fmt.Sprint(values[1])
			p.parent.hsetCalled[key][f] = v
			p.parent.hgetAllData[key][f] = v
		}
	})
	return cmd
}

func (p *stubEventsPipeline) Expire(_ context.Context, key string, expiration time.Duration) *goredis.BoolCmd {
	cmd := goredis.NewBoolResult(true, nil)
	p.cmds = append(p.cmds, func() {
		if p.parent.expireCalled == nil {
			p.parent.expireCalled = make(map[string]time.Duration)
		}
		p.parent.expireCalled[key] = expiration
	})
	return cmd
}

func (p *stubEventsPipeline) HGetAll(_ context.Context, key string) *goredis.MapStringStringCmd {
	if p.parent.hgetAllErr != nil {
		return goredis.NewMapStringStringResult(nil, p.parent.hgetAllErr)
	}
	m := map[string]string{}
	if existing, ok := p.parent.hgetAllData[key]; ok {
		for k, v := range existing {
			m[k] = v
		}
	}
	return goredis.NewMapStringStringResult(m, nil)
}

func (p *stubEventsPipeline) Get(_ context.Context, key string) *goredis.StringCmd {
	return p.parent.Get(context.Background(), key)
}

func (p *stubEventsPipeline) Set(_ context.Context, key string, value any, expiration time.Duration) *goredis.StatusCmd {
	cmd := goredis.NewStatusResult("OK", nil)
	p.cmds = append(p.cmds, func() {
		p.parent.Set(context.Background(), key, value, expiration)
	})
	return cmd
}

func (p *stubEventsPipeline) Del(_ context.Context, keys ...string) *goredis.IntCmd {
	cmd := goredis.NewIntResult(int64(len(keys)), nil)
	copied := append([]string(nil), keys...)
	p.cmds = append(p.cmds, func() {
		p.parent.Del(context.Background(), copied...)
	})
	return cmd
}

func (p *stubEventsPipeline) Exec(_ context.Context) ([]goredis.Cmder, error) {
	if p.parent.pipelineErr != nil {
		return nil, p.parent.pipelineErr
	}
	for _, fn := range p.cmds {
		fn()
	}
	return nil, nil
}

func TestFNVShardDistributionAndChannelWrapping(t *testing.T) {
	channels := UserShardPubSubChannels()
	if len(channels) != UserPubSubShards {
		t.Fatalf("expected %d shard channels, got %d", UserPubSubShards, len(channels))
	}
	for i, ch := range channels {
		want := UserShardChannelPrefix + strconv.Itoa(i)
		if ch != want {
			t.Fatalf("channel[%d] = %q, want %q", i, ch, want)
		}
	}

	// Verify exact FNV-1a 32-bit shard mapping and full 16-shard coverage across users.
	hit := make(map[int]bool, UserPubSubShards)
	for i := 0; i < 200; i++ {
		uid := fmt.Sprintf("user-%05d", i)
		h := fnv.New32a()
		_, _ = h.Write([]byte(uid))
		want := int(h.Sum32() % UserPubSubShards)
		got := UserShardIndex(uid)
		if got != want {
			t.Fatalf("UserShardIndex(%q) = %d, want %d (FNV-1a_32)", uid, got, want)
		}
		if UserShardIndex(uid) != got {
			t.Fatalf("non-deterministic shard index for %q", uid)
		}
		hit[got] = true
	}
	if len(hit) != UserPubSubShards {
		t.Fatalf("expected all %d shards covered across 200 users, got %d", UserPubSubShards, len(hit))
	}

	// Verify negative and overflow shard index wrapping.
	wrapCases := []struct {
		in   int
		want string
	}{
		{0, "om:pubsub:user:shard:0"},
		{15, "om:pubsub:user:shard:15"},
		{16, "om:pubsub:user:shard:0"},
		{35, "om:pubsub:user:shard:3"},
		{-1, "om:pubsub:user:shard:15"},
		{-16, "om:pubsub:user:shard:0"},
		{-17, "om:pubsub:user:shard:15"},
	}
	for _, tc := range wrapCases {
		if got := UserShardPubSubChannel(tc.in); got != tc.want {
			t.Fatalf("UserShardPubSubChannel(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}

	if PresencePubSubChannel() != "om:pubsub:presence" {
		t.Fatalf("unexpected presence channel: %q", PresencePubSubChannel())
	}
	if OrgBroadcastPubSubChannel() != "om:pubsub:org" {
		t.Fatalf("unexpected org channel: %q", OrgBroadcastPubSubChannel())
	}
}

func TestEnvelopeAndShardedUserEventSerialization(t *testing.T) {
	// Seq should be omitted when zero and emitted when positive.
	ephemeralRaw, err := json.Marshal(Envelope{
		Type:        TypeCallIncoming,
		TimestampMs: 1700000000123,
		Payload:     json.RawMessage(`{"callID":"c1"}`),
	})
	if err != nil {
		t.Fatalf("marshal ephemeral envelope: %v", err)
	}
	if strings.Contains(string(ephemeralRaw), `"seq"`) {
		t.Fatalf("expected seq omitted when 0, got %s", ephemeralRaw)
	}

	durableRaw, err := json.Marshal(Envelope{
		Type:        TypeMeetingInvited,
		Seq:         42,
		TimestampMs: 1700000000456,
		Payload:     json.RawMessage(`{"meetingID":"m1"}`),
	})
	if err != nil {
		t.Fatalf("marshal durable envelope: %v", err)
	}
	if !strings.Contains(string(durableRaw), `"seq":42`) {
		t.Fatalf("expected seq=42 in envelope JSON, got %s", durableRaw)
	}

	wire, err := MarshalShardedUserEvent("10001", durableRaw)
	if err != nil {
		t.Fatalf("MarshalShardedUserEvent failed: %v", err)
	}
	uid, gotEnv, ok := ParseShardedUserEvent(wire)
	if !ok || uid != "10001" || string(gotEnv) != string(durableRaw) {
		t.Fatalf("ParseShardedUserEvent mismatch: ok=%v uid=%q env=%s", ok, uid, string(gotEnv))
	}

	// Whitespace around userID is trimmed; invalid cases are rejected cleanly.
	uid, _, ok = ParseShardedUserEvent([]byte(`{"userID":" 10002 ","envelope":{"type":"pong","timestampMs":1}}`))
	if !ok || uid != "10002" {
		t.Fatalf("expected trimmed userID 10002, got ok=%v uid=%q", ok, uid)
	}
	for _, bad := range []string{
		`not-json`,
		`{"userID":"","envelope":{"type":"pong"}}`,
		`{"userID":"   ","envelope":{"type":"pong"}}`,
		`{"userID":"10001"}`,
		`{"userID":"10001","envelope":}`,
	} {
		if _, _, ok := ParseShardedUserEvent([]byte(bad)); ok {
			t.Fatalf("expected ParseShardedUserEvent(%s) to return ok=false", bad)
		}
	}
}

func TestHubPublishDurableEphemeralClusterKeysAndListSince(t *testing.T) {
	if NewHub(nil) != nil {
		t.Fatal("expected NewHub(nil) to return nil")
	}

	rdb := &stubEventsRedis{}
	hub := NewHub(rdb)

	// Durable event with payload verifies Lua keys, 7d TTL, 500-item trim bound, and shard target.
	seq, err := hub.PublishDurableEvent(context.Background(), "u_alice", TypeMeetingInvited, map[string]string{"meetingID": "m_9"})
	if err != nil {
		t.Fatalf("PublishDurableEvent failed: %v", err)
	}
	if seq != 7 {
		t.Fatalf("expected seq=7 from atomic script, got %d", seq)
	}
	if len(rdb.evalCalls) != 1 {
		t.Fatalf("expected 1 eval call, got %d", len(rdb.evalCalls))
	}
	call := rdb.evalCalls[0]
	if len(call.keys) != 2 || call.keys[0] != "om:evt:seq:u_alice" || call.keys[1] != "om:evt:inbox:u_alice" {
		t.Fatalf("unexpected lua script keys: %v", call.keys)
	}
	if len(call.args) != 7 ||
		call.args[0] != int64(InboxTTL.Seconds()) ||
		call.args[1] != `"meeting.invited"` ||
		call.args[4] != -MaxInboxEvents-1 ||
		call.args[5] != `"u_alice"` ||
		call.args[6] != UserShardPubSubChannel(UserShardIndex("u_alice")) {
		t.Fatalf("unexpected lua script args: %#v", call.args)
	}

	// Durable event with nil payload passes empty string ARGV[4].
	if _, err := hub.PublishDurableEvent(context.Background(), "u_alice", TypeContactRelationUpdated, nil); err != nil {
		t.Fatalf("PublishDurableEvent nil payload failed: %v", err)
	}
	if rdb.evalCalls[1].args[3] != "" {
		t.Fatalf("expected empty ARGV[4] for nil payload, got %#v", rdb.evalCalls[1].args[3])
	}

	// ClusterClient keys use hex-encoded hash tag.
	clusterClient := goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: []string{"127.0.0.1:0"}})
	defer clusterClient.Close()
	clusterHub := NewHub(clusterClient)
	wantTag := "{" + hex.EncodeToString([]byte("u_alice")) + "}"
	if got := clusterHub.userEventKey("seq", "u_alice"); got != "om:evt:"+wantTag+":seq" {
		t.Fatalf("cluster seq key = %q, want om:evt:%s:seq", got, wantTag)
	}
	if got := clusterHub.userEventKey("inbox", "u_alice"); got != "om:evt:"+wantTag+":inbox" {
		t.Fatalf("cluster inbox key = %q, want om:evt:%s:inbox", got, wantTag)
	}

	// Ephemeral event & org broadcast.
	if err := hub.PublishEphemeralEvent(context.Background(), "u_alice", TypeCallIncoming, map[string]string{"callID": "c1"}); err != nil {
		t.Fatalf("PublishEphemeralEvent failed: %v", err)
	}
	pubCh, pubRaw := rdb.lastPublished()
	wantCh := UserShardPubSubChannel(UserShardIndex("u_alice"))
	if pubCh != wantCh {
		t.Fatalf("published to %q, want %q", pubCh, wantCh)
	}
	uid, envRaw, ok := ParseShardedUserEvent([]byte(pubRaw))
	if !ok || uid != "u_alice" {
		t.Fatalf("unexpected sharded ephemeral message: ok=%v uid=%q raw=%s", ok, uid, pubRaw)
	}
	var env Envelope
	if err := json.Unmarshal(envRaw, &env); err != nil || env.Type != TypeCallIncoming {
		t.Fatalf("unexpected envelope inside sharded ephemeral message: %v %+v", err, env)
	}

	if err := hub.PublishOrgTreeUpdated(context.Background(), 19); err != nil {
		t.Fatalf("PublishOrgTreeUpdated failed: %v", err)
	}
	orgCh, orgRaw := rdb.lastPublished()
	if orgCh != OrgBroadcastPubSubChannel() {
		t.Fatalf("org broadcast channel = %q, want %q", orgCh, OrgBroadcastPubSubChannel())
	}
	if err := json.Unmarshal([]byte(orgRaw), &env); err != nil || env.Type != TypeOrgTreeUpdated {
		t.Fatalf("unexpected org broadcast envelope: %v %+v", err, env)
	}

	// ListSince edge cases: sinceSeq <= 0, caught up, behind 500-event window, and valid slice.
	rdb.getData = map[string]string{"om:evt:seq:u_alice": "10"}
	_, latest, reset, err := hub.ListSince(context.Background(), "u_alice", 0)
	if err != nil || latest != 10 || !reset {
		t.Fatalf("ListSince(0) = latest=%d reset=%v err=%v", latest, reset, err)
	}

	evts, latest, reset, err := hub.ListSince(context.Background(), "u_alice", 10)
	if err != nil || latest != 10 || reset || len(evts) != 0 {
		t.Fatalf("ListSince(10) = len=%d latest=%d reset=%v err=%v", len(evts), latest, reset, err)
	}

	rdb.zrangeScores = []goredis.Z{{Score: 6, Member: `{}`}}
	_, latest, reset, err = hub.ListSince(context.Background(), "u_alice", 3)
	if err != nil || latest != 10 || !reset {
		t.Fatalf("expected syncResetRequired when oldest=6 > sinceSeq+1=4: latest=%d reset=%v err=%v", latest, reset, err)
	}

	rdb.zrangeScores = []goredis.Z{{Score: 4, Member: `{}`}}
	rdb.zrangeMembers = []string{
		`{"type":"meeting.invited","seq":4,"timestampMs":1000}`,
		`{"type":"contact.request_received","seq":5,"timestampMs":1001}`,
	}
	evts, latest, reset, err = hub.ListSince(context.Background(), "u_alice", 3)
	if err != nil || latest != 10 || reset || len(evts) != 2 || evts[0].Seq != 4 || evts[1].Seq != 5 {
		t.Fatalf("unexpected ListSince(3) result: evts=%+v latest=%d reset=%v err=%v", evts, latest, reset, err)
	}

	// Expired sequence key (latestSeq == 0) must request sync reset for a client holding an old cursor.
	rdb.getData = map[string]string{}
	evts, latest, reset, err = hub.ListSince(context.Background(), "u_alice", 50)
	if err != nil || latest != 0 || !reset || len(evts) != 0 {
		t.Fatalf("expected syncResetRequired when server seq expired: evts=%+v latest=%d reset=%v err=%v", evts, latest, reset, err)
	}

	// Rebuilt sequence key with lower value (sinceSeq > latestSeq) must also request sync reset.
	rdb.getData = map[string]string{"om:evt:seq:u_alice": "3"}
	evts, latest, reset, err = hub.ListSince(context.Background(), "u_alice", 50)
	if err != nil || latest != 3 || !reset || len(evts) != 0 {
		t.Fatalf("expected syncResetRequired when server seq rewound: evts=%+v latest=%d reset=%v err=%v", evts, latest, reset, err)
	}
}

func TestPresencePriorityMergeAndHubLifecycle(t *testing.T) {
	now := int64(1700000000000)

	// Priority: in_meeting > online > away/busy > offline.
	rec := SynthesizePresence("u1", false, PresenceAway, "room_1", now)
	if rec.Status != PresenceInMeeting || rec.MeetingID != "room_1" {
		t.Fatalf("expected in_meeting overriding offline+away, got %+v", rec)
	}
	rec = SynthesizePresence("u1", true, PresenceOnline, "room_2", now)
	if rec.Status != PresenceInMeeting || rec.MeetingID != "room_2" {
		t.Fatalf("expected in_meeting overriding online, got %+v", rec)
	}
	rec = SynthesizePresence("u1", false, PresenceOnline, "", now)
	if rec.Status != PresenceOffline || rec.MeetingID != "" {
		t.Fatalf("expected offline when disconnected, got %+v", rec)
	}
	rec = SynthesizePresence("u1", true, " AWAY ", "", now)
	if rec.Status != PresenceAway {
		t.Fatalf("expected away, got %+v", rec)
	}
	rec = SynthesizePresence("u1", true, PresenceOnline, "", now)
	if rec.Status != PresenceOnline {
		t.Fatalf("expected online, got %+v", rec)
	}
	rec = SynthesizePresence("u1", true, "busy", "", now)
	if rec.Status != PresenceOnline {
		t.Fatalf("expected non-away live conn to map to online, got %+v", rec)
	}

	// Multi-device merge rules & stale cutoff (>55s).
	staleBoundary := now - int64((PresenceConnTTL+10*time.Second)/time.Millisecond)
	rec = SynthesizePresenceFromConns("u1", map[string]string{
		"c1": fmt.Sprintf(`{"manualState":"away","updatedMs":%d}`, staleBoundary),
		"c2": fmt.Sprintf(`{"manualState":"online","updatedMs":%d}`, now-5000),
	}, "", now)
	if rec.Status != PresenceOnline {
		t.Fatalf("expected online when any non-stale conn is online, got %+v", rec)
	}

	rec = SynthesizePresenceFromConns("u1", map[string]string{
		"c1": fmt.Sprintf(`{"manualState":"away","updatedMs":%d}`, staleBoundary),
	}, "", now)
	if rec.Status != PresenceAway {
		t.Fatalf("expected away at exact stale boundary, got %+v", rec)
	}

	rec = SynthesizePresenceFromConns("u1", map[string]string{
		"c_dead": fmt.Sprintf(`{"manualState":"online","updatedMs":%d}`, staleBoundary-1),
		"c_bad":  `{invalid`,
	}, "", now)
	if rec.Status != PresenceOffline {
		t.Fatalf("expected offline once conn exceeds 55s staleness, got %+v", rec)
	}

	// OnlineSessionIDsFromConns filtering.
	online := OnlineSessionIDsFromConns(map[string]string{
		"c_alive":  fmt.Sprintf(`{"sessionId":"sess_win","manualState":"online","updatedMs":%d}`, now-10000),
		"c_away":   fmt.Sprintf(`{"sessionId":"sess_ohos","manualState":"away","updatedMs":%d}`, now-15000),
		"c_dead":   fmt.Sprintf(`{"sessionId":"sess_stale","manualState":"online","updatedMs":%d}`, staleBoundary-1),
		"c_legacy": fmt.Sprintf(`{"manualState":"online","updatedMs":%d}`, now-5000),
		"c_bad":    `not-json`,
	}, now)
	if len(online) != 2 {
		t.Fatalf("expected 2 live sessions, got %d (%+v)", len(online), online)
	}
	if _, ok := online["sess_win"]; !ok {
		t.Fatal("expected sess_win in online set")
	}
	if _, ok := online["sess_ohos"]; !ok {
		t.Fatal("expected sess_ohos in online set")
	}

	// Hub presence Redis lifecycle: SetConnectionOnlineWithSession, RefreshConnectionWithSession,
	// SetUserInMeeting, ClearUserInMeeting CAS, GetOnlineSessionIDs, ClearConnection.
	rdb := &stubEventsRedis{
		getData:     make(map[string]string),
		hgetAllData: make(map[string]map[string]string),
	}
	hub := NewHub(rdb)
	ctx := context.Background()

	rec, err := hub.SetConnectionOnlineWithSession(ctx, "u1", "conn1", "gw1", " sess_1 ", PresenceOnline)
	if err != nil || rec.Status != PresenceOnline {
		t.Fatalf("SetConnectionOnlineWithSession failed: rec=%+v err=%v", rec, err)
	}
	if rdb.expireCalled[presenceConnsKey("u1")] != PresenceConnTTL {
		t.Fatalf("expected PresenceConnTTL %v, got %v", PresenceConnTTL, rdb.expireCalled[presenceConnsKey("u1")])
	}

	sids, err := hub.GetOnlineSessionIDs(ctx, "u1")
	if err != nil || len(sids) != 1 {
		t.Fatalf("GetOnlineSessionIDs failed: sids=%+v err=%v", sids, err)
	}

	// Refresh without changing manualState should preserve sessionId, NOT blindly renew meeting TTL, and not re-publish.
	pubCountBefore := len(rdb.published)
	rec, changed, err := hub.RefreshConnectionWithSession(ctx, "u1", "conn1", "", PresenceOnline)
	if err != nil || changed || rec.Status != PresenceOnline {
		t.Fatalf("RefreshConnectionWithSession unchanged check failed: rec=%+v changed=%v err=%v", rec, changed, err)
	}
	if len(rdb.published) != pubCountBefore {
		t.Fatalf("expected no presence publish when manualState unchanged")
	}
	if _, renewed := rdb.expireCalled[presenceMeetingKey("u1")]; renewed {
		t.Fatalf("expected WS heartbeat NOT to renew meeting TTL unconditionally")
	}

	// Legacy in_meeting key (without index entry) is backfilled on RefreshConnectionWithSession and GetPresenceBatch.
	rdb.getData[presenceMeetingKey("u_legacy")] = "m_legacy"
	if _, _, err := hub.RefreshConnectionWithSession(ctx, "u_legacy", "c_leg", "s_leg", PresenceOnline); err != nil {
		t.Fatalf("RefreshConnectionWithSession legacy backfill failed: %v", err)
	}
	if got := rdb.hgetAllData[presenceInMeetingIndexKey]["u_legacy"]; got != "m_legacy|0" {
		t.Fatalf("expected legacy backfill entry m_legacy|0 on heartbeat, got %q", got)
	}
	rdb.getData[presenceMeetingKey("u_legacy_off")] = "m_legacy_off"
	if _, err := hub.GetPresenceBatch(ctx, []string{"u_legacy_off"}); err != nil {
		t.Fatalf("GetPresenceBatch legacy backfill failed: %v", err)
	}
	if got := rdb.hgetAllData[presenceInMeetingIndexKey]["u_legacy_off"]; got != "m_legacy_off|0" {
		t.Fatalf("expected legacy backfill entry m_legacy_off|0 on watch batch, got %q", got)
	}

	// Refresh switching to away publishes transition.
	pubCountBefore = len(rdb.published)
	rec, changed, err = hub.RefreshConnectionWithSession(ctx, "u1", "conn1", "", PresenceAway)
	if err != nil || !changed || rec.Status != PresenceAway {
		t.Fatalf("RefreshConnectionWithSession away transition failed: rec=%+v changed=%v err=%v", rec, changed, err)
	}
	if len(rdb.published) != pubCountBefore+1 {
		t.Fatalf("expected presence publish on state change")
	}

	// SetUserInMeeting / RenewUserInMeeting / GetUserInMeeting / ClearUserInMeeting CAS + index lifecycle.
	if err := hub.SetUserInMeeting(ctx, "u1", "m_100"); err != nil {
		t.Fatalf("SetUserInMeeting failed: %v", err)
	}
	rdb.getData[presenceMeetingKey("u1")] = "m_100"
	idxMid, idxTs, ok := parseTrackedMeetingEntry(rdb.hgetAllData[presenceInMeetingIndexKey]["u1"])
	if !ok || idxMid != "m_100" || idxTs <= 0 {
		t.Fatalf("expected indexed entry for u1/m_100 with timestamp, got %q", rdb.hgetAllData[presenceInMeetingIndexKey]["u1"])
	}
	if renewed, err := hub.RenewUserInMeeting(ctx, "u1", "m_other"); err != nil || renewed {
		t.Fatalf("expected RenewUserInMeeting mismatch to return false, got renewed=%v err=%v", renewed, err)
	}
	if renewed, err := hub.RenewUserInMeeting(ctx, "u1", "m_100"); err != nil || !renewed {
		t.Fatalf("expected RenewUserInMeeting match to return true, got renewed=%v err=%v", renewed, err)
	}
	if rdb.expireCalled[presenceMeetingKey("u1")] != PresenceMeetingTTL {
		t.Fatalf("expected RenewUserInMeeting TTL %v, got %v", PresenceMeetingTTL, rdb.expireCalled[presenceMeetingKey("u1")])
	}
	gotMeeting, err := hub.GetUserInMeeting(ctx, "u1")
	if err != nil || gotMeeting != "m_100" {
		t.Fatalf("GetUserInMeeting = %q, err=%v", gotMeeting, err)
	}
	rec, err = hub.GetPresence(ctx, "u1")
	if err != nil || rec.Status != PresenceInMeeting || rec.MeetingID != "m_100" {
		t.Fatalf("GetPresence while in meeting = %+v, err=%v", rec, err)
	}

	rdb.evalReturn = int64(1)
	if err := hub.ClearUserInMeeting(ctx, "u1", "m_100"); err != nil {
		t.Fatalf("ClearUserInMeeting failed: %v", err)
	}
	if _, exists := rdb.hgetAllData[presenceInMeetingIndexKey]["u1"]; exists {
		t.Fatalf("expected u1 removed from in_meeting index after clear")
	}
	foundClearMain := false
	for _, call := range rdb.evalCalls {
		if len(call.keys) == 1 && call.keys[0] == presenceMeetingKey("u1") && len(call.args) == 1 && call.args[0] == "m_100" {
			foundClearMain = true
			break
		}
	}
	if !foundClearMain {
		t.Fatalf("expected CAS clear call on %s with m_100, got %+v", presenceMeetingKey("u1"), rdb.evalCalls)
	}

	if err := hub.ClearConnection(ctx, "u1", "conn1"); err != nil {
		t.Fatalf("ClearConnection failed: %v", err)
	}

	// Tri-state meeting presence lifecycle: Unknown -> ConfirmedIdle -> InMeeting -> ClearUserInMeetingAndMarkIdle.
	rdbIdle := &stubEventsRedis{
		getData:     make(map[string]string),
		hgetAllData: make(map[string]map[string]string),
	}
	hubIdle := NewHub(rdbIdle)

	state, mID, err := hubIdle.GetUserMeetingState(ctx, "u2")
	if err != nil || state != MeetingPresenceUnknown || mID != "" {
		t.Fatalf("cold cache state = (%v, %q, %v), want Unknown", state, mID, err)
	}
	if err := hubIdle.MarkUserMeetingIdle(ctx, "u2"); err != nil {
		t.Fatalf("MarkUserMeetingIdle failed: %v", err)
	}
	state, mID, err = hubIdle.GetUserMeetingState(ctx, "u2")
	if err != nil || state != MeetingPresenceConfirmedIdle || mID != "" {
		t.Fatalf("after MarkUserMeetingIdle state = (%v, %q, %v), want ConfirmedIdle", state, mID, err)
	}
	// SetUserInMeeting clears idle marker and takes precedence even if idle key still exists.
	if err := hubIdle.SetUserInMeeting(ctx, "u2", "m_200"); err != nil {
		t.Fatalf("SetUserInMeeting failed: %v", err)
	}
	if _, exists := rdbIdle.getData[presenceMeetingIdleKey("u2")]; exists {
		t.Fatalf("expected SetUserInMeeting to clear idle key")
	}
	rdbIdle.getData[presenceMeetingIdleKey("u2")] = "1"
	state, mID, err = hubIdle.GetUserMeetingState(ctx, "u2")
	if err != nil || state != MeetingPresenceInMeeting || mID != "m_200" {
		t.Fatalf("in-meeting must beat idle marker, got (%v, %q, %v)", state, mID, err)
	}
	// ClearUserInMeetingAndMarkIdle only sets idle when CAS actually deletes the active key.
	delete(rdbIdle.getData, presenceMeetingIdleKey("u2"))
	rdbIdle.evalReturn = int64(0)
	if err := hubIdle.ClearUserInMeetingAndMarkIdle(ctx, "u2", "wrong_room"); err != nil {
		t.Fatalf("ClearUserInMeetingAndMarkIdle(wrong_room) failed: %v", err)
	}
	if _, exists := rdbIdle.getData[presenceMeetingIdleKey("u2")]; exists {
		t.Fatalf("expected idle key NOT written when CAS deleted=0")
	}
	rdbIdle.evalReturn = int64(1)
	delete(rdbIdle.getData, presenceMeetingKey("u2"))
	if err := hubIdle.ClearUserInMeetingAndMarkIdle(ctx, "u2", "m_200"); err != nil {
		t.Fatalf("ClearUserInMeetingAndMarkIdle(m_200) failed: %v", err)
	}
	if rdbIdle.getData[presenceMeetingIdleKey("u2")] != "1" {
		t.Fatalf("expected idle key written when CAS deleted=1")
	}
	if _, exists := rdbIdle.hgetAllData[presenceInMeetingIndexKey]["u2"]; exists {
		t.Fatalf("expected u2 removed from in_meeting index after ClearUserInMeetingAndMarkIdle")
	}
	// SetUserInMeeting failure engages idleBypassUntil so stale idle markers return Unknown.
	rdbIdle.pipelineErr = fmt.Errorf("redis write failed")
	if err := hubIdle.SetUserInMeeting(ctx, "u2", "m_201"); err == nil {
		t.Fatalf("expected SetUserInMeeting error on pipeline failure")
	}
	rdbIdle.pipelineErr = nil
	state, mID, err = hubIdle.GetUserMeetingState(ctx, "u2")
	if err != nil || state != MeetingPresenceUnknown || mID != "" {
		t.Fatalf("expected idle bypass to force Unknown after SetUserInMeeting error, got (%v, %q, %v)", state, mID, err)
	}

	// GetPresenceBatch handles deduplication and nil hub fallback.
	batch, err := hub.GetPresenceBatch(ctx, []string{"u1", "u1", ""})
	if err != nil || len(batch) != 1 || batch["u1"].UserID != "u1" {
		t.Fatalf("unexpected GetPresenceBatch result: %+v err=%v", batch, err)
	}
	nilBatch, err := (*Hub)(nil).GetPresenceBatch(ctx, []string{"u_nil"})
	if err != nil || nilBatch["u_nil"].Status != PresenceOffline {
		t.Fatalf("unexpected nil hub GetPresenceBatch result: %+v err=%v", nilBatch, err)
	}
}

func TestSessionContractVersionAndCapabilities(t *testing.T) {
	ctx := context.Background()
	rdb := &stubEventsRedis{}
	hub := NewHub(rdb)

	readLast := func() []byte {
		t.Helper()
		_, rawPublished := rdb.lastPublished()
		uid, raw, ok := ParseShardedUserEvent([]byte(rawPublished))
		if !ok || uid != "u" {
			t.Fatalf("invalid routing: ok=%v uid=%q", ok, uid)
		}
		var f sessionFrame
		if err := json.Unmarshal(raw, &f); err != nil || f.Major != 1 || f.Minor != 0 || f.Required == nil || f.Capabilities == nil {
			t.Fatalf("missing session contract: err=%v frame=%+v", err, f)
		}
		return raw
	}

	for _, tc := range []struct {
		exclude string
		ids     []string
		scope   string
	}{
		{"", nil, all},
		{"keep", nil, keep},
		{"keep", []string{"s"}, target},
		{"", []string{"s"}, target},
	} {
		if err := hub.PublishSessionKickedTargets(ctx, "u", "logout", tc.exclude, tc.ids); err != nil {
			t.Fatalf("PublishSessionKickedTargets(%q, %v) failed: %v", tc.exclude, tc.ids, err)
		}
		raw := readLast()
		k, err := DecodeSessionEvent(raw)
		if err != nil || kickScope(k) != tc.scope || k.KeepSessionID != tc.exclude {
			t.Fatalf("scope mismatch: err=%v got=%+v wantScope=%s", err, k, tc.scope)
		}
		var old Envelope
		if json.Unmarshal(raw, &old) != nil || old.Type != TypeSessionKicked {
			t.Fatal("legacy envelope reader incompatible")
		}
		var previous SessionKickedPayload
		if json.Unmarshal(old.Payload, &previous) != nil || kickScope(previous) != tc.scope {
			t.Fatal("legacy payload scope mismatch")
		}
	}

	if err := hub.PublishSessionKickedTargets(ctx, "u", "logout", "", []string{}); err == nil {
		t.Fatal("expected empty non-nil targetSessionIDs rejected")
	}
	if err := hub.PublishSessionKickedTargets(ctx, "u", "token_revoked", "s_self", []string{"s_self"}); err == nil {
		t.Fatal("expected overlapping keepSessionID and targetSessionID rejected")
	}

	if err := hub.PublishSessionDevicesChanged(ctx, "u", map[string]any{"activeSessions": []string{}, "trigger": "login"}); err != nil {
		t.Fatalf("PublishSessionDevicesChanged failed: %v", err)
	}
	if _, err := DecodeSessionEvent(readLast()); err != nil {
		t.Fatalf("DecodeSessionEvent(devices_changed) failed: %v", err)
	}
	if _, err := DecodeSessionEvent(KickNotice("logout", 1)); err == nil {
		t.Fatal("socket-scoped KickNotice must not be accepted as a broadcast event")
	}

	// Valid D3 forward-compatible & legacy frames.
	for _, raw := range []string{
		`{"type":"session.devices_changed","payload":{"activeSessions":[],"trigger":"login"}}`,
		`{"type":"session.kicked","payload":{"reason":"logout"}}`,
		`{"type":"session.devices_changed","major":1,"minor":2,"capabilities":["future"],"requiredCapabilities":[],"payload":{"activeSessions":[],"extra":true}}`,
		`{"type":"session.kicked","major":1,"minor":1,"capabilities":["allSessions","futureCap"],"requiredCapabilities":["allSessions"],"payload":{"reason":"admin_kick"}}`,
	} {
		if _, err := DecodeSessionEvent([]byte(raw)); err != nil {
			t.Fatalf("expected valid contract %s to pass, got %v", raw, err)
		}
	}

	// Invalid D3 frames: bad major, null/missing minor, capability negotiation violations, duplicate keys, unknown types.
	for _, raw := range []string{
		`{"type":"session.kicked","major":2,"minor":0,"capabilities":["allSessions"],"requiredCapabilities":["allSessions"],"payload":{"reason":"logout"}}`,
		`{"type":"session.kicked","major":1,"minor":0,"capabilities":["targetSessionIDs"],"requiredCapabilities":["targetSessionIDs"],"payload":{"reason":"logout"}}`,
		`{"type":"session.kicked","major":1,"minor":null,"capabilities":["allSessions"],"requiredCapabilities":["allSessions"],"payload":{"reason":"logout"}}`,
		`{"type":"session.kicked","major":1,"capabilities":["allSessions"],"requiredCapabilities":["allSessions"],"payload":{"reason":"logout"}}`,
		`{"type":"session.kicked","major":1,"minor":0,"capabilities":[],"requiredCapabilities":["allSessions"],"payload":{"reason":"logout"}}`,
		`{"type":"session.kicked","major":1,"minor":0,"capabilities":["allSessions","allSessions"],"requiredCapabilities":["allSessions"],"payload":{"reason":"logout"}}`,
		`{"type":"session.kicked","major":1,"minor":0,"capabilities":[""],"requiredCapabilities":[],"payload":{"reason":"logout"}}`,
		`{"type":"session.kicked","major":1,"major":2,"payload":{"reason":"logout"}}`,
		`{"type":"session.kicked","payload":{"reason":"logout","reason":"kicked"}}`,
		`{"type":"session.kicked","payload":{"reason":"logout","unknownField":1}}`,
		`{"type":"session.devices_changed","major":1,"minor":0,"capabilities":[],"requiredCapabilities":null,"payload":{"activeSessions":[]}}`,
		`{"type":"session.devices_changed","payload":{"activeSessions":[],"future":true}}`,
		`{"type":"session.devices_changed","payload":{"activeSessions":[null]}}`,
		`{"type":"session.devices_changed","payload":{"activeSessions":[],"trigger":123}}`,
		`{"type":"call.incoming","payload":{"callID":"c1"}}`,
		`{"type":"session.kicked","payload":{"reason":"logout"}} trailing`,
	} {
		if _, err := DecodeSessionEvent([]byte(raw)); err == nil {
			t.Fatalf("expected invalid contract %s to be rejected", raw)
		}
	}
}

func TestTargetedShardedUserEventRoutingAndFailClosed(t *testing.T) {
	ctx := context.Background()
	rdb := &stubEventsRedis{}
	hub := NewHub(rdb)

	// Fail-closed when targetSessionIDs is empty or whitespace-only.
	if err := hub.PublishEphemeralEventToSessions(ctx, "u_alice", []string{"", "   "}, TypeCallAccepted, map[string]any{"callID": "c1"}); err == nil {
		t.Fatal("expected PublishEphemeralEventToSessions to fail closed on empty session list")
	}
	if len(rdb.published) != 0 {
		t.Fatalf("expected no pubsub publish on fail-closed call, got %d", len(rdb.published))
	}

	// Targeted publish preserves deduplicated TargetSessionIDs.
	if err := hub.PublishEphemeralEventToSessions(ctx, "u_alice", []string{" sess_1 ", "sess_1"}, TypeCallAccepted, map[string]any{"callID": "c1"}); err != nil {
		t.Fatalf("PublishEphemeralEventToSessions failed: %v", err)
	}
	_, rawTarget := rdb.lastPublished()
	parsedTarget, ok := ParseShardedUserEventFull([]byte(rawTarget))
	if !ok || parsedTarget.UserID != "u_alice" || len(parsedTarget.TargetSessionIDs) != 1 || parsedTarget.TargetSessionIDs[0] != "sess_1" || len(parsedTarget.ExcludeSessionIDs) != 0 {
		t.Fatalf("unexpected parsed targeted event: ok=%v parsed=%+v", ok, parsedTarget)
	}

	// Excluding publish preserves deduplicated ExcludeSessionIDs.
	if err := hub.PublishEphemeralEventExcludingSessions(ctx, "u_bob", []string{"sess_b1", " sess_b1 "}, TypeCallHandledElsewhere, map[string]any{"callID": "c1"}); err != nil {
		t.Fatalf("PublishEphemeralEventExcludingSessions failed: %v", err)
	}
	_, rawExcl := rdb.lastPublished()
	parsedExcl, ok := ParseShardedUserEventFull([]byte(rawExcl))
	if !ok || parsedExcl.UserID != "u_bob" || len(parsedExcl.TargetSessionIDs) != 0 || len(parsedExcl.ExcludeSessionIDs) != 1 || parsedExcl.ExcludeSessionIDs[0] != "sess_b1" {
		t.Fatalf("unexpected parsed excluded event: ok=%v parsed=%+v", ok, parsedExcl)
	}
}

func TestClusterPresenceKeysShareHashTagSlot(t *testing.T) {
	clusterRDB := goredis.NewClusterClient(&goredis.ClusterOptions{
		Addrs: []string{"127.0.0.1:16399"},
	})
	defer func() { _ = clusterRDB.Close() }()

	hub := NewHub(clusterRDB)
	const uid = "user:10001"
	wantTag := "{" + hex.EncodeToString([]byte(uid)) + "}"

	keys := []string{
		hub.userEventKey("seq", uid),
		hub.userEventKey("inbox", uid),
		hub.userPresenceConnsKey(uid),
		hub.userPresenceMeetingKey(uid),
		hub.userPresenceMeetingIdleKey(uid),
	}
	for _, k := range keys {
		if !strings.Contains(k, wantTag) {
			t.Fatalf("cluster key %q missing expected hash tag %q", k, wantTag)
		}
	}
}

func TestSameRoomRapidReentryPreservesInMeetingIndexAndSurfacesHSetError(t *testing.T) {
	ctx := context.Background()

	t.Run("ClearUserInMeeting preserves index on same-room reentry after DEL", func(t *testing.T) {
		rdb := &stubEventsRedis{
			getData:     make(map[string]string),
			hgetAllData: make(map[string]map[string]string),
		}
		hub := NewHub(rdb)
		if err := hub.SetUserInMeeting(ctx, "u1", "m_same"); err != nil {
			t.Fatalf("initial SetUserInMeeting failed: %v", err)
		}
		oldRaw := rdb.hgetAllData[presenceInMeetingIndexKey]["u1"]
		if oldRaw == "" {
			t.Fatal("expected initial index entry")
		}

		var reentryRaw string
		rdb.evalReturn = int64(1)
		rdb.onAfterClearMain = func() {
			if err := hub.SetUserInMeeting(ctx, "u1", "m_same"); err != nil {
				t.Errorf("concurrent same-room SetUserInMeeting failed: %v", err)
			}
			reentryRaw = rdb.hgetAllData[presenceInMeetingIndexKey]["u1"]
		}

		if err := hub.ClearUserInMeeting(ctx, "u1", "m_same"); err != nil {
			t.Fatalf("ClearUserInMeeting failed: %v", err)
		}
		if got := rdb.getData[presenceMeetingKey("u1")]; got != "m_same" {
			t.Fatalf("expected active meeting key preserved after reentry, got %q", got)
		}
		gotRaw := rdb.hgetAllData[presenceInMeetingIndexKey]["u1"]
		if gotRaw == "" || gotRaw != reentryRaw || gotRaw == oldRaw {
			t.Fatalf("expected fresh reentry index preserved (old=%q reentry=%q got=%q)", oldRaw, reentryRaw, gotRaw)
		}
	})

	t.Run("ClearUserInMeeting epoch CAS preserves index even when reentry races right before HDEL", func(t *testing.T) {
		rdb := &stubEventsRedis{
			getData:     make(map[string]string),
			hgetAllData: make(map[string]map[string]string),
		}
		hub := NewHub(rdb)
		if err := hub.SetUserInMeeting(ctx, "u1", "m_same"); err != nil {
			t.Fatalf("initial SetUserInMeeting failed: %v", err)
		}
		oldRaw := rdb.hgetAllData[presenceInMeetingIndexKey]["u1"]

		// Inject reentry right before clearInMeetingIndexScript executes (after GetUserInMeeting already saw empty).
		var reentryRaw string
		rdb.evalReturn = int64(1)
		rdb.onBeforeClearIndex = func() {
			if err := hub.SetUserInMeeting(ctx, "u1", "m_same"); err != nil {
				t.Errorf("late same-room SetUserInMeeting failed: %v", err)
			}
			reentryRaw = rdb.hgetAllData[presenceInMeetingIndexKey]["u1"]
		}

		if err := hub.ClearUserInMeeting(ctx, "u1", "m_same"); err != nil {
			t.Fatalf("ClearUserInMeeting failed: %v", err)
		}
		gotRaw := rdb.hgetAllData[presenceInMeetingIndexKey]["u1"]
		if gotRaw == "" || gotRaw != reentryRaw || gotRaw == oldRaw {
			t.Fatalf("epoch CAS must not delete fresh same-room index (old=%q reentry=%q got=%q)", oldRaw, reentryRaw, gotRaw)
		}
		mid, ts, ok := parseTrackedMeetingEntry(gotRaw)
		if !ok || mid != "m_same" || ts <= 0 {
			t.Fatalf("parseTrackedMeetingEntry(%q) = (%q, %d, %v)", gotRaw, mid, ts, ok)
		}
	})

	t.Run("ClearUserInMeetingAndMarkIdle preserves index on same-room reentry", func(t *testing.T) {
		rdb := &stubEventsRedis{
			getData:     make(map[string]string),
			hgetAllData: make(map[string]map[string]string),
		}
		hub := NewHub(rdb)
		if err := hub.SetUserInMeeting(ctx, "u2", "m_same"); err != nil {
			t.Fatalf("initial SetUserInMeeting failed: %v", err)
		}
		oldRaw := rdb.hgetAllData[presenceInMeetingIndexKey]["u2"]

		var reentryRaw string
		rdb.evalReturn = int64(1)
		rdb.onBeforeClearIndex = func() {
			if err := hub.SetUserInMeeting(ctx, "u2", "m_same"); err != nil {
				t.Errorf("concurrent same-room SetUserInMeeting failed: %v", err)
			}
			reentryRaw = rdb.hgetAllData[presenceInMeetingIndexKey]["u2"]
		}

		if err := hub.ClearUserInMeetingAndMarkIdle(ctx, "u2", "m_same"); err != nil {
			t.Fatalf("ClearUserInMeetingAndMarkIdle failed: %v", err)
		}
		if gotRaw := rdb.hgetAllData[presenceInMeetingIndexKey]["u2"]; gotRaw != reentryRaw || gotRaw == oldRaw {
			t.Fatalf("expected fresh index preserved on ClearUserInMeetingAndMarkIdle (old=%q reentry=%q got=%q)", oldRaw, reentryRaw, gotRaw)
		}
		state, activeRoom, err := hub.GetUserMeetingState(ctx, "u2")
		if err != nil || state != MeetingPresenceInMeeting || activeRoom != "m_same" {
			t.Fatalf("state after reentry = (%v, %q, %v), want InMeeting(m_same)", state, activeRoom, err)
		}
	})

	t.Run("SetUserInMeeting surfaces HSet error without silently discarding", func(t *testing.T) {
		rdb := &stubEventsRedis{
			getData:     make(map[string]string),
			hgetAllData: make(map[string]map[string]string),
			hsetErr:     fmt.Errorf("index hash write failed"),
		}
		hub := NewHub(rdb)
		err := hub.SetUserInMeeting(ctx, "u3", "m_err")
		if err == nil || !strings.Contains(err.Error(), "index hash write failed") {
			t.Fatalf("expected SetUserInMeeting to surface HSet error, got %v", err)
		}
		if got := rdb.getData[presenceMeetingKey("u3")]; got != "m_err" {
			t.Fatalf("primary meeting key should still be written, got %q", got)
		}
		if len(rdb.published) == 0 {
			t.Fatal("expected presence change still published even when index HSet fails")
		}
	})

	t.Run("parseTrackedMeetingEntry accepts legacy and epoched formats", func(t *testing.T) {
		for _, tc := range []struct {
			raw    string
			wantID string
			wantTS int64
			wantOK bool
		}{
			{raw: "m_legacy|0", wantID: "m_legacy", wantTS: 0, wantOK: true},
			{raw: "000000711|1700000000000", wantID: "000000711", wantTS: 1700000000000, wantOK: true},
			{raw: "m_epoch|1700000000123|e1a2b3c4d5e6f708", wantID: "m_epoch", wantTS: 1700000000123, wantOK: true},
			{raw: "corrupted", wantOK: false},
			{raw: "|123|e1a2b", wantOK: false},
			{raw: "m_bad|notanumber|e1a2b", wantOK: false},
		} {
			gotID, gotTS, gotOK := parseTrackedMeetingEntry(tc.raw)
			if gotOK != tc.wantOK || gotID != tc.wantID || gotTS != tc.wantTS {
				t.Fatalf("parseTrackedMeetingEntry(%q) = (%q, %d, %v), want (%q, %d, %v)",
					tc.raw, gotID, gotTS, gotOK, tc.wantID, tc.wantTS, tc.wantOK)
			}
		}
	})
}

func TestGuildShardedPubSubEvents(t *testing.T) {
	channels := GuildShardPubSubChannels()
	if len(channels) != GuildPubSubShards {
		t.Fatalf("GuildShardPubSubChannels len = %d, want %d", len(channels), GuildPubSubShards)
	}
	if GuildShardPubSubChannel(-1) != "om:pubsub:guild:shard:15" || GuildShardPubSubChannel(16) != "om:pubsub:guild:shard:0" {
		t.Fatalf("unexpected wrapped guild shard channels")
	}

	rdb := &stubEventsRedis{}
	hub := NewHub(rdb)
	err := hub.PublishGuildEvent(context.Background(), "32677365", TypeGuildVoiceStateUpdated, map[string]any{
		"guildId":   "32677365",
		"channelId": "ch_vc_1",
		"userId":    "10001",
		"left":      false,
	})
	if err != nil {
		t.Fatalf("PublishGuildEvent failed: %v", err)
	}
	if len(rdb.evalCalls) != 0 {
		t.Fatalf("PublishGuildEvent must not touch durable ZSet inbox, got %d eval calls", len(rdb.evalCalls))
	}
	pubCh, pubRaw := rdb.lastPublished()
	wantCh := GuildShardPubSubChannel(GuildShardIndex("32677365"))
	if pubCh != wantCh {
		t.Fatalf("published channel = %q, want %q", pubCh, wantCh)
	}
	gid, envRaw, ok := ParseShardedGuildEvent([]byte(pubRaw))
	if !ok || gid != "32677365" {
		t.Fatalf("ParseShardedGuildEvent mismatch: ok=%v gid=%q raw=%s", ok, gid, pubRaw)
	}
	var env Envelope
	if err := json.Unmarshal(envRaw, &env); err != nil || env.Type != TypeGuildVoiceStateUpdated || env.Seq != 0 {
		t.Fatalf("unexpected guild broadcast envelope: err=%v env=%+v", err, env)
	}
	fullUnfiltered, ok := ParseShardedGuildEventFull([]byte(pubRaw))
	if !ok || fullUnfiltered.HasAllowedUserFilter || len(fullUnfiltered.AllowedUserIDs) != 0 {
		t.Fatalf("unfiltered guild event mismatch: ok=%v evt=%+v", ok, fullUnfiltered)
	}

	// Filtered guild event preserves HasAllowedUserFilter and deduplicated AllowedUserIDs.
	if err := hub.PublishGuildEventFiltered(context.Background(), "32677365", TypeChannelMessageCreated, map[string]any{
		"guildId":   "32677365",
		"channelId": "ch_priv",
		"messageId": "m_secret",
	}, []string{" 10001 ", "10002", "10001", ""}); err != nil {
		t.Fatalf("PublishGuildEventFiltered failed: %v", err)
	}
	fCh, fRaw := rdb.lastPublished()
	if fCh != wantCh {
		t.Fatalf("filtered published channel = %q, want %q", fCh, wantCh)
	}
	fullFiltered, ok := ParseShardedGuildEventFull([]byte(fRaw))
	if !ok || fullFiltered.GuildID != "32677365" || !fullFiltered.HasAllowedUserFilter ||
		len(fullFiltered.AllowedUserIDs) != 2 || fullFiltered.AllowedUserIDs[0] != "10001" || fullFiltered.AllowedUserIDs[1] != "10002" {
		t.Fatalf("ParseShardedGuildEventFull filtered mismatch: ok=%v evt=%+v raw=%s", ok, fullFiltered, fRaw)
	}
	var fEnv Envelope
	if err := json.Unmarshal(fullFiltered.Envelope, &fEnv); err != nil || fEnv.Type != TypeChannelMessageCreated {
		t.Fatalf("unexpected filtered guild envelope: err=%v env=%+v", err, fEnv)
	}

	// Empty allowedUserIDs still sets HasAllowedUserFilter=true (fail-closed).
	if err := hub.PublishGuildEventFiltered(context.Background(), "32677365", TypeChannelMessageDeleted, map[string]any{
		"guildId":   "32677365",
		"channelId": "ch_priv",
		"messageId": "m_secret",
	}, nil); err != nil {
		t.Fatalf("PublishGuildEventFiltered(empty) failed: %v", err)
	}
	_, emptyRaw := rdb.lastPublished()
	fullEmpty, ok := ParseShardedGuildEventFull([]byte(emptyRaw))
	if !ok || !fullEmpty.HasAllowedUserFilter || len(fullEmpty.AllowedUserIDs) != 0 {
		t.Fatalf("expected fail-closed empty filter flag preserved, got ok=%v evt=%+v raw=%s", ok, fullEmpty, emptyRaw)
	}
}
