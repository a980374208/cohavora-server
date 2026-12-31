// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

type testHashRedis struct {
	mu     sync.Mutex
	kv     map[string]string
	hashes map[string]map[string]string
	sets   map[string]map[string]struct{}
}

func startTestHashRedis(t *testing.T) *goredis.Client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen test redis: %v", err)
	}
	srv := &testHashRedis{
		kv:     make(map[string]string),
		hashes: make(map[string]map[string]string),
		sets:   make(map[string]map[string]struct{}),
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.serve(conn)
		}
	}()
	rdb := goredis.NewClient(&goredis.Options{Addr: ln.Addr().String(), Protocol: 2})
	t.Cleanup(func() {
		_ = rdb.Close()
		_ = ln.Close()
	})
	return rdb
}

func readRESPArgs(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, err := strconv.Atoi(strings.TrimPrefix(strings.TrimRight(hdr, "\r\n"), "$"))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func (s *testHashRedis) evalLuaLocked(w *bufio.Writer, script string, keys, argv []string) {
	switch {
	case strings.Contains(script, `redis.call("HDEL", KEYS[1], ARGV[1])`) && strings.Contains(script, "return raw"):
		// luaLeaveVoice
		hm := s.hashes[keys[0]]
		raw, ok := "", false
		if hm != nil {
			raw, ok = hm[argv[0]]
		}
		if !ok {
			_, _ = w.WriteString("$-1\r\n")
			return
		}
		var st model.VoiceMemberState
		if json.Unmarshal([]byte(raw), &st) == nil && argv[1] != "" && st.ChannelID != argv[1] {
			_, _ = w.WriteString("$-1\r\n")
			return
		}
		delete(hm, argv[0])
		_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(raw), raw))

	case strings.Contains(script, `local prefix = ARGV[1] .. ":"`):
		// luaClearActiveVoiceCAS
		cur, ok := s.kv[keys[0]]
		if !ok {
			_, _ = w.WriteString(":0\r\n")
			return
		}
		if argv[1] != "" {
			if cur == argv[0]+":"+argv[1] {
				delete(s.kv, keys[0])
				_, _ = w.WriteString(":1\r\n")
				return
			}
			_, _ = w.WriteString(":0\r\n")
			return
		}
		if strings.HasPrefix(cur, argv[0]+":") {
			delete(s.kv, keys[0])
			_, _ = w.WriteString(":1\r\n")
			return
		}
		_, _ = w.WriteString(":0\r\n")

	case strings.Contains(script, "if curRaw ~= ARGV[2] then"):
		// luaCompareAndSetVoiceState
		hm := s.hashes[keys[0]]
		curRaw, ok := "", false
		if hm != nil {
			curRaw, ok = hm[argv[0]]
		}
		if !ok {
			_, _ = w.WriteString(":0\r\n")
			return
		}
		if curRaw != argv[1] {
			var cur model.VoiceMemberState
			if json.Unmarshal([]byte(curRaw), &cur) != nil {
				_, _ = w.WriteString(":-1\r\n")
				return
			}
			if argv[2] != "" && cur.ChannelID != argv[2] {
				_, _ = w.WriteString(":0\r\n")
				return
			}
			_, _ = w.WriteString(":-1\r\n")
			return
		}
		hm[argv[0]] = argv[3]
		_, _ = w.WriteString(":1\r\n")

	case strings.Contains(script, "if cur == ARGV[1] then"):
		// luaRefreshActiveVoiceCAS
		if s.kv[keys[0]] == argv[0] {
			_, _ = w.WriteString(":1\r\n")
		} else {
			_, _ = w.WriteString(":0\r\n")
		}

	case strings.Contains(script, "table.insert(evicted, raw)"):
		// luaLeaveRoomAll
		hm := s.hashes[keys[0]]
		var evicted []string
		for uid, raw := range hm {
			var st model.VoiceMemberState
			if json.Unmarshal([]byte(raw), &st) == nil && st.ChannelID == argv[0] {
				delete(hm, uid)
				evicted = append(evicted, raw)
			}
		}
		_, _ = w.WriteString(fmt.Sprintf("*%d\r\n", len(evicted)))
		for _, raw := range evicted {
			_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(raw), raw))
		}

	default:
		_, _ = w.WriteString(":1\r\n")
	}
}

func (s *testHashRedis) serve(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		args, err := readRESPArgs(r)
		if err != nil || len(args) == 0 {
			return
		}
		op := strings.ToUpper(args[0])
		s.mu.Lock()
		switch op {
		case "HELLO":
			_, _ = w.WriteString("*2\r\n$5\r\nproto\r\n:2\r\n")
		case "PING":
			_, _ = w.WriteString("+PONG\r\n")
		case "SET":
			if len(args) >= 3 {
				s.kv[args[1]] = args[2]
			}
			_, _ = w.WriteString("+OK\r\n")
		case "GET":
			if v, ok := s.kv[args[1]]; ok {
				_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(v), v))
			} else {
				_, _ = w.WriteString("$-1\r\n")
			}
		case "DEL":
			cnt := 0
			for _, k := range args[1:] {
				if _, ok := s.kv[k]; ok {
					delete(s.kv, k)
					cnt++
				}
				if _, ok := s.hashes[k]; ok {
					delete(s.hashes, k)
					cnt++
				}
				if _, ok := s.sets[k]; ok {
					delete(s.sets, k)
					cnt++
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", cnt))
		case "HSET":
			added := 0
			if len(args) >= 4 {
				hm := s.hashes[args[1]]
				if hm == nil {
					hm = make(map[string]string)
					s.hashes[args[1]] = hm
				}
				for i := 2; i+1 < len(args); i += 2 {
					if _, exists := hm[args[i]]; !exists {
						added++
					}
					hm[args[i]] = args[i+1]
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", added))
		case "HGET":
			var val string
			var ok bool
			if hm := s.hashes[args[1]]; hm != nil && len(args) >= 3 {
				val, ok = hm[args[2]]
			}
			if ok {
				_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val))
			} else {
				_, _ = w.WriteString("$-1\r\n")
			}
		case "HDEL":
			cnt := 0
			if hm := s.hashes[args[1]]; hm != nil {
				for _, field := range args[2:] {
					if _, ok := hm[field]; ok {
						delete(hm, field)
						cnt++
					}
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", cnt))
		case "HGETALL":
			hm := s.hashes[args[1]]
			_, _ = w.WriteString(fmt.Sprintf("*%d\r\n", len(hm)*2))
			for f, v := range hm {
				_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n$%d\r\n%s\r\n", len(f), f, len(v), v))
			}
		case "HLEN":
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", len(s.hashes[args[1]])))
		case "SADD":
			added := 0
			if len(args) >= 3 {
				sm := s.sets[args[1]]
				if sm == nil {
					sm = make(map[string]struct{})
					s.sets[args[1]] = sm
				}
				for _, member := range args[2:] {
					if _, exists := sm[member]; !exists {
						sm[member] = struct{}{}
						added++
					}
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", added))
		case "SREM":
			removed := 0
			if sm := s.sets[args[1]]; sm != nil {
				for _, member := range args[2:] {
					if _, exists := sm[member]; exists {
						delete(sm, member)
						removed++
					}
				}
				if len(sm) == 0 {
					delete(s.sets, args[1])
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", removed))
		case "SMEMBERS":
			sm := s.sets[args[1]]
			_, _ = w.WriteString(fmt.Sprintf("*%d\r\n", len(sm)))
			for member := range sm {
				_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(member), member))
			}
		case "EVALSHA":
			_, _ = w.WriteString("-NOSCRIPT No matching script. Please use EVAL.\r\n")
		case "EVAL":
			if len(args) >= 3 {
				numKeys, _ := strconv.Atoi(args[2])
				keys := args[3 : 3+numKeys]
				argv := args[3+numKeys:]
				s.evalLuaLocked(w, args[1], keys, argv)
			} else {
				_, _ = w.WriteString(":0\r\n")
			}
		case "EXPIRE", "PEXPIRE":
			_, _ = w.WriteString(":1\r\n")
		default:
			_, _ = w.WriteString("+OK\r\n")
		}
		s.mu.Unlock()
		_ = w.Flush()
	}
}

func runGuildVoiceStoreSuite(t *testing.T, store *GuildVoiceStore) {
	t.Helper()
	ctx := context.Background()

	// 0. Initially no active voice guilds.
	if activeGuilds, err := store.ListActiveVoiceGuildIDs(ctx); err != nil || len(activeGuilds) != 0 {
		t.Fatalf("expected empty active guilds initially, got %+v err=%v", activeGuilds, err)
	}

	// 1. Join voice in guild1/vc1 with selfDeafened=true normalizes selfMuted=true.
	prev, chStates, err := store.JoinVoice(ctx, model.VoiceMemberState{
		GuildID:      "10000001",
		ChannelID:    "vc_1",
		UserID:       "u_1",
		Nickname:     "Alice",
		SelfDeafened: true,
		JoinedAtMs:   100,
	})
	if err != nil || prev != nil || len(chStates) != 1 || !chStates[0].SelfMuted {
		t.Fatalf("initial JoinVoice failed: prev=%+v states=%+v err=%v", prev, chStates, err)
	}
	if activeGuilds, err := store.ListActiveVoiceGuildIDs(ctx); err != nil || !slices.Equal(activeGuilds, []string{"10000001"}) {
		t.Fatalf("ListActiveVoiceGuildIDs after initial join = %+v err=%v", activeGuilds, err)
	}
	active, err := store.GetUserActiveVoice(ctx, "u_1")
	if err != nil || active == nil || active.GuildID != "10000001" || active.ChannelID != "vc_1" {
		t.Fatalf("GetUserActiveVoice = %+v err=%v", active, err)
	}
	// A fresh join in the same channel must not inherit a stale patrol age or RTC identity.
	rejoin := chStates[0]
	rejoin.JoinID, rejoin.JoinedAtMs = "second", 125
	if old, states, err := store.JoinVoice(ctx, rejoin); err != nil || old != nil || len(states) != 1 ||
		states[0].JoinedAtMs != 125 || states[0].JoinID != "second" {
		t.Fatalf("same channel rejoin: %+v %+v %v", old, states, err)
	}

	// 2. Same-guild channel switch (`vc_1` -> `vc_B`) + stale Lua CAS protection:
	// stale LeaveVoice/UpdateVoiceState/LeaveRoomAll targeting old `vc_1` MUST NOT touch `u_1` in `vc_B`!
	prevSameGuild, _, err := store.JoinVoice(ctx, model.VoiceMemberState{
		GuildID:    "10000001",
		ChannelID:  "vc_B",
		UserID:     "u_1",
		Nickname:   "Alice",
		JoinedAtMs: 150,
	})
	if err != nil || prevSameGuild == nil || prevSameGuild.ChannelID != "vc_1" {
		t.Fatalf("same-guild switch failed: prev=%+v err=%v", prevSameGuild, err)
	}
	if _, removed, lErr := store.LeaveVoice(ctx, "10000001", "vc_1", "u_1"); lErr != nil || removed {
		t.Fatalf("stale LeaveVoice(vc_1) must not delete u_1 in vc_B: removed=%v err=%v", removed, lErr)
	}
	if _, uErr := store.UpdateVoiceState(ctx, "10000001", "vc_1", "u_1", func(cur *model.VoiceMemberState) error {
		cur.ScreenSharing = true
		return nil
	}); !errs.IsCode(uErr, errs.RecordNotFoundError) {
		t.Fatalf("stale UpdateVoiceState(vc_1) must fail with RecordNotFoundError, got %v", uErr)
	}
	if evictedOld, rErr := store.LeaveRoomAll(ctx, "10000001", "vc_1"); rErr != nil || len(evictedOld) != 0 {
		t.Fatalf("stale LeaveRoomAll(vc_1) must not evict u_1 from vc_B: evicted=%+v err=%v", evictedOld, rErr)
	}
	curInB, _ := store.GetVoiceState(ctx, "10000001", "u_1")
	activeInB, _ := store.GetUserActiveVoice(ctx, "u_1")
	if curInB == nil || curInB.ChannelID != "vc_B" || curInB.ScreenSharing || activeInB == nil || activeInB.ChannelID != "vc_B" {
		t.Fatalf("expected u_1 intact in vc_B after stale vc_1 operations: cur=%+v active=%+v", curInB, activeInB)
	}

	// 3. Switching to guild2/vc2 atomically evicts guild1/vc_B!
	prev, chStates2, err := store.JoinVoice(ctx, model.VoiceMemberState{
		GuildID:    "20000002",
		ChannelID:  "vc_2",
		UserID:     "u_1",
		Nickname:   "Alice",
		JoinedAtMs: 200,
	})
	if err != nil || prev == nil || prev.GuildID != "10000001" || prev.ChannelID != "vc_B" || len(chStates2) != 1 {
		t.Fatalf("cross-guild JoinVoice mutex failed: prev=%+v states=%+v err=%v", prev, chStates2, err)
	}
	oldList, err := store.ListGuildVoiceStates(ctx, "10000001")
	if err != nil || len(oldList) != 0 {
		t.Fatalf("expected guild1 empty after cross-guild switch, got %+v err=%v", oldList, err)
	}
	if activeGuilds, err := store.ListActiveVoiceGuildIDs(ctx); err != nil || !slices.Equal(activeGuilds, []string{"20000002"}) {
		t.Fatalf("ListActiveVoiceGuildIDs after cross-guild switch = %+v err=%v", activeGuilds, err)
	}

	// 3b. Multiple active guilds and LeaveVoice pruning only when a guild becomes empty.
	if _, _, err := store.JoinVoice(ctx, model.VoiceMemberState{
		GuildID:    "30000003",
		ChannelID:  "vc_3",
		UserID:     "u_2",
		Nickname:   "Bob",
		JoinedAtMs: 210,
	}); err != nil {
		t.Fatalf("JoinVoice u_2 failed: %v", err)
	}
	if _, _, err := store.JoinVoice(ctx, model.VoiceMemberState{
		GuildID:    "30000003",
		ChannelID:  "vc_3",
		UserID:     "u_3",
		Nickname:   "Carol",
		JoinedAtMs: 220,
	}); err != nil {
		t.Fatalf("JoinVoice u_3 failed: %v", err)
	}
	if activeGuilds, err := store.ListActiveVoiceGuildIDs(ctx); err != nil || !slices.Equal(activeGuilds, []string{"20000002", "30000003"}) {
		t.Fatalf("ListActiveVoiceGuildIDs with 2 guilds = %+v err=%v", activeGuilds, err)
	}
	if _, removed, err := store.LeaveVoice(ctx, "30000003", "vc_3", "u_2"); err != nil || !removed {
		t.Fatalf("LeaveVoice u_2 failed: removed=%v err=%v", removed, err)
	}
	if activeGuilds, err := store.ListActiveVoiceGuildIDs(ctx); err != nil || !slices.Equal(activeGuilds, []string{"20000002", "30000003"}) {
		t.Fatalf("ListActiveVoiceGuildIDs while u_3 still active = %+v err=%v", activeGuilds, err)
	}
	if _, removed, err := store.LeaveVoice(ctx, "30000003", "vc_3", "u_3"); err != nil || !removed {
		t.Fatalf("LeaveVoice u_3 failed: removed=%v err=%v", removed, err)
	}
	if activeGuilds, err := store.ListActiveVoiceGuildIDs(ctx); err != nil || !slices.Equal(activeGuilds, []string{"20000002"}) {
		t.Fatalf("ListActiveVoiceGuildIDs after guild3 emptied = %+v err=%v", activeGuilds, err)
	}

	// 4. UpdateVoiceState & LeaveRoomAll cleanup.
	updated, err := store.UpdateVoiceState(ctx, "20000002", "vc_2", "u_1", func(cur *model.VoiceMemberState) error {
		cur.ScreenSharing = true
		cur.ShareTitle = "Code Review"
		return nil
	})
	if err != nil || !updated.ScreenSharing || updated.ShareTitle != "Code Review" {
		t.Fatalf("UpdateVoiceState failed: %+v err=%v", updated, err)
	}

	evicted, err := store.LeaveRoomAll(ctx, "20000002", "vc_2")
	if err != nil || len(evicted) != 1 || evicted[0].UserID != "u_1" {
		t.Fatalf("LeaveRoomAll failed: %+v err=%v", evicted, err)
	}
	if activeAfter, _ := store.GetUserActiveVoice(ctx, "u_1"); activeAfter != nil {
		t.Fatalf("expected active_vc cleared after LeaveRoomAll, got %+v", activeAfter)
	}
	if activeGuilds, err := store.ListActiveVoiceGuildIDs(ctx); err != nil || len(activeGuilds) != 0 {
		t.Fatalf("expected active guilds empty after LeaveRoomAll, got %+v err=%v", activeGuilds, err)
	}
}

func TestGuildVoiceStoreReadErrorsAreNotEmptyStates(t *testing.T) {
	rdb := startTestHashRedis(t)
	store := NewGuildVoiceStore(rdb)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.GetVoiceState(ctx, "g", "u"); err == nil {
		t.Error("cancelled voice state read treated as missing")
	}
	if _, err := store.GetUserActiveVoice(ctx, "u"); err == nil {
		t.Error("cancelled active voice read treated as missing")
	}
	if _, err := store.UpdateVoiceState(ctx, "g", "c", "u", func(*model.VoiceMemberState) error { return nil }); err == nil || errs.IsCode(err, errs.RecordNotFoundError) {
		t.Error("cancelled voice update treated as missing")
	}
	if _, _, err := store.LeaveVoice(ctx, "g", "c", "u"); err == nil {
		t.Error("cancelled voice removal treated as successful")
	}
}

func TestGuildVoiceStoreMemoryAndRedisBackends(t *testing.T) {
	t.Run("in_memory_fallback", func(t *testing.T) {
		runGuildVoiceStoreSuite(t, NewGuildVoiceStore(nil))
	})
	t.Run("redis_backend", func(t *testing.T) {
		rdb := startTestHashRedis(t)
		runGuildVoiceStoreSuite(t, NewGuildVoiceStore(rdb))
		if GuildVoiceStateKey("12345678") != "om:guild:vc_state:12345678" {
			t.Fatalf("unexpected GuildVoiceStateKey: %s", GuildVoiceStateKey("12345678"))
		}
		if UserActiveVoiceKey("10001") != "om:user:active_vc:10001" {
			t.Fatalf("unexpected UserActiveVoiceKey: %s", UserActiveVoiceKey("10001"))
		}
		if GuildVoiceActiveGuildsKey() != "om:guild:vc_active_guilds" {
			t.Fatalf("unexpected GuildVoiceActiveGuildsKey: %s", GuildVoiceActiveGuildsKey())
		}
		if GuildVoicePatrolLockKey() != "om:lock:guild:vc_patrol" {
			t.Fatalf("unexpected GuildVoicePatrolLockKey: %s", GuildVoicePatrolLockKey())
		}
	})
}
