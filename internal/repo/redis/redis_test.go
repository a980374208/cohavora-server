// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

type memEntry struct {
	val string
	exp time.Time
}

type memRedisHook struct {
	mu   sync.Mutex
	data map[string]memEntry
	ttls map[string]time.Duration
}

func newMemRedisClient() (*goredis.Client, *memRedisHook) {
	hook := &memRedisHook{
		data: make(map[string]memEntry),
		ttls: make(map[string]time.Duration),
	}
	rdb := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:0"})
	rdb.AddHook(hook)
	return rdb, hook
}

func (h *memRedisHook) DialHook(next goredis.DialHook) goredis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return nil, errors.New("offline test hook")
	}
}

func (h *memRedisHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.execCmdLocked(cmd)
		return cmd.Err()
	}
}

func (h *memRedisHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, cmd := range cmds {
			h.execCmdLocked(cmd)
		}
		for _, cmd := range cmds {
			if err := cmd.Err(); err != nil {
				return err
			}
		}
		return nil
	}
}

func (h *memRedisHook) getLocked(key string) (string, bool) {
	ent, ok := h.data[key]
	if !ok {
		return "", false
	}
	if !ent.exp.IsZero() && time.Now().After(ent.exp) {
		delete(h.data, key)
		return "", false
	}
	return ent.val, true
}

func (h *memRedisHook) execCmdLocked(cmd goredis.Cmder) {
	args := cmd.Args()
	if len(args) == 0 {
		return
	}
	op := strings.ToLower(fmt.Sprint(args[0]))
	switch c := cmd.(type) {
	case *goredis.StringCmd:
		if op == "get" && len(args) >= 2 {
			v, ok := h.getLocked(fmt.Sprint(args[1]))
			if !ok {
				c.SetErr(goredis.Nil)
				return
			}
			c.SetVal(v)
		}
	case *goredis.StatusCmd:
		if op == "set" && len(args) >= 3 {
			key := fmt.Sprint(args[1])
			val := stringVal(args[2])
			var exp time.Time
			if len(args) >= 5 {
				unit := strings.ToLower(fmt.Sprint(args[3]))
				n, _ := strconv.ParseInt(fmt.Sprint(args[4]), 10, 64)
				var dur time.Duration
				switch unit {
				case "px":
					dur = time.Duration(n) * time.Millisecond
				case "ex":
					dur = time.Duration(n) * time.Second
				}
				if dur > 0 {
					h.ttls[key] = dur
					exp = time.Now().Add(dur)
				}
			}
			h.data[key] = memEntry{val: val, exp: exp}
			c.SetVal("OK")
		}
	case *goredis.BoolCmd:
		if op == "setnx" && len(args) >= 3 {
			key := fmt.Sprint(args[1])
			val := stringVal(args[2])
			if _, exists := h.getLocked(key); exists {
				c.SetVal(false)
				return
			}
			h.data[key] = memEntry{val: val}
			c.SetVal(true)
			return
		}
		if op == "set" && len(args) >= 4 {
			key := fmt.Sprint(args[1])
			val := stringVal(args[2])
			if _, exists := h.getLocked(key); exists {
				c.SetVal(false)
				return
			}
			var exp time.Time
			for i := 3; i < len(args); i++ {
				tok := strings.ToLower(fmt.Sprint(args[i]))
				if (tok == "px" || tok == "ex") && i+1 < len(args) {
					n, _ := strconv.ParseInt(fmt.Sprint(args[i+1]), 10, 64)
					dur := time.Duration(n) * time.Second
					if tok == "px" {
						dur = time.Duration(n) * time.Millisecond
					}
					if dur > 0 {
						h.ttls[key] = dur
						exp = time.Now().Add(dur)
					}
				}
			}
			h.data[key] = memEntry{val: val, exp: exp}
			c.SetVal(true)
		}
	case *goredis.SliceCmd:
		if op == "mget" {
			vals := make([]any, 0, len(args)-1)
			for _, k := range args[1:] {
				if v, ok := h.getLocked(fmt.Sprint(k)); ok {
					vals = append(vals, v)
				} else {
					vals = append(vals, nil)
				}
			}
			c.SetVal(vals)
		}
	case *goredis.IntCmd:
		switch op {
		case "del":
			var deleted int64
			for _, k := range args[1:] {
				ks := fmt.Sprint(k)
				if _, ok := h.data[ks]; ok {
					delete(h.data, ks)
					deleted++
				}
			}
			c.SetVal(deleted)
		case "incr":
			if len(args) >= 2 {
				key := fmt.Sprint(args[1])
				var cur int64
				if v, ok := h.getLocked(key); ok {
					cur, _ = strconv.ParseInt(v, 10, 64)
				}
				cur++
				h.data[key] = memEntry{val: strconv.FormatInt(cur, 10)}
				c.SetVal(cur)
			}
		}
	case *goredis.Cmd:
		if (op == "evalsha" || op == "eval") && len(args) >= 5 {
			// Supports luaReleaseRefreshLock: KEYS[1]=args[3], ARGV[1]=args[4]
			key := fmt.Sprint(args[3])
			token := stringVal(args[4])
			if cur, ok := h.getLocked(key); ok && cur == token {
				delete(h.data, key)
				c.SetVal(int64(1))
				return
			}
			c.SetVal(int64(0))
		}
	}
}

func stringVal(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

func TestRedisKeyBuildersAndClusterCallKey(t *testing.T) {
	if got := UserInfoKey("00000001"); got != "cohavora:cache:user:00000001" {
		t.Fatalf("UserInfoKey = %q", got)
	}
	if got := UserAccountInfoKey("alice"); got != "cohavora:cache:user_account:alice" {
		t.Fatalf("UserAccountInfoKey = %q", got)
	}
	if got := GenerateUserIDKey(); got != "GENERATE_USER_ID_KEY" {
		t.Fatalf("GenerateUserIDKey = %q", got)
	}
	if got := MeetingInfoKey("000000001"); got != "cohavora:cache:meeting:000000001" {
		t.Fatalf("MeetingInfoKey = %q", got)
	}
	if got := GenerateMeetingIDKey(); got != "GENERATE_MEETING_ID_KEY" {
		t.Fatalf("GenerateMeetingIDKey = %q", got)
	}
	if got := MeetingPatrolLockKey(); got != "om:meeting:patrol_lock" {
		t.Fatalf("MeetingPatrolLockKey = %q", got)
	}
	if got := MeetingSoloSinceKey("000000001"); got != "om:meeting:solo_since:000000001" {
		t.Fatalf("MeetingSoloSinceKey = %q", got)
	}
	if got := MeetingParticipantSessionKey("m1", "u1"); got != "om:meeting:participant_session:m1:u1" {
		t.Fatalf("MeetingParticipantSessionKey = %q", got)
	}
	if got := MeetingAgentLockKey("m1"); got != "meeting:agent:lock:m1" {
		t.Fatalf("MeetingAgentLockKey = %q", got)
	}
	if got := MeetingAgentPendingKey("m1"); got != "meeting:agent:pending:m1" {
		t.Fatalf("MeetingAgentPendingKey = %q", got)
	}
	if got := CallKey(false, "session", "c1"); got != "om:call:session:c1" {
		t.Fatalf("standalone CallKey = %q", got)
	}
	if got := CallKey(true, "session", "c1"); got != "om:{call}:session:c1" {
		t.Fatalf("cluster CallKey = %q", got)
	}

	single, err := NewClient(context.Background(), config.RedisConfig{Address: []string{"127.0.0.1:16379"}})
	if err != nil {
		t.Fatalf("NewClient single failed: %v", err)
	}
	defer single.Close()
	if got := CallKeyForClient(single.Raw(), "active", "u1"); got != "om:call:active:u1" {
		t.Fatalf("CallKeyForClient standalone = %q", got)
	}

	cluster, err := NewClient(context.Background(), config.RedisConfig{Address: []string{"127.0.0.1:7000"}, ClusterMode: true})
	if err != nil {
		t.Fatalf("NewClient cluster failed: %v", err)
	}
	defer cluster.Close()
	if got := CallKeyForClient(cluster.Raw(), "active", "u1"); got != "om:{call}:active:u1" {
		t.Fatalf("CallKeyForClient cluster = %q", got)
	}

	if got := GetSessionKey("sess_1"); got != "om:auth:sess:sess_1" {
		t.Fatalf("GetSessionKey = %q", got)
	}
	if got := GetUserEpochKey("u1"); got != "om:auth:user_epoch:u1" {
		t.Fatalf("GetUserEpochKey = %q", got)
	}
	if got := GetRefreshGraceKey("h1"); got != "om:auth:refresh_grace:h1" {
		t.Fatalf("GetRefreshGraceKey = %q", got)
	}
	if got := GetRefreshLockKey("sess_1"); got != "om:auth:refresh_lock:sess_1" {
		t.Fatalf("GetRefreshLockKey = %q", got)
	}
	if got := GetRefreshLoginLockKey("u1", "desktop"); got != "om:auth:refresh_lock:login:u1:desktop" {
		t.Fatalf("GetRefreshLoginLockKey = %q", got)
	}
	if got := AdminTokenKey("u1"); got != "om:admin:token:u1" {
		t.Fatalf("AdminTokenKey = %q", got)
	}
	if got := RefreshRateLimitFineKey("dev1"); got != "om:rl:refresh:k:dev1" {
		t.Fatalf("RefreshRateLimitFineKey = %q", got)
	}
	if got := RefreshRateLimitIPKey("1.2.3.4"); got != "om:rl:refresh:ip:1.2.3.4" {
		t.Fatalf("RefreshRateLimitIPKey = %q", got)
	}
	if got := LiveKitAdmissionKey("abc"); got != "om:lk:admission:abc" {
		t.Fatalf("LiveKitAdmissionKey = %q", got)
	}
	if got := LiveKitAdmissionLockKey("abc"); got != "om:lk:admission:abc:lock" {
		t.Fatalf("LiveKitAdmissionLockKey = %q", got)
	}
	if got := LiveKitWebhookEventKey("evt1"); got != "om:lk:webhook:evt:evt1" {
		t.Fatalf("LiveKitWebhookEventKey = %q", got)
	}
	if got := LiveKitWebhookTimestampKey("room1", "u1"); got != "om:lk:webhook:ts:room1:u1" {
		t.Fatalf("LiveKitWebhookTimestampKey = %q", got)
	}
}

func TestRandomizedCacheTTLBounds(t *testing.T) {
	seen := make(map[time.Duration]struct{}, 64)
	for i := 0; i < 1000; i++ {
		d := RandomizedCacheTTL(DefaultEntityCacheTTL)
		if d < MinEntityCacheTTL || d > MaxEntityCacheTTL {
			t.Fatalf("RandomizedCacheTTL = %v outside [%v, %v]", d, MinEntityCacheTTL, MaxEntityCacheTTL)
		}
		seen[d] = struct{}{}
	}
	if len(seen) < 50 {
		t.Fatalf("RandomizedCacheTTL produced insufficient entropy: %d unique values", len(seen))
	}
}

func TestSessionCacheGraceEncryptionRotationAndHotPath(t *testing.T) {
	ctx := context.Background()
	rdb, hook := newMemRedisClient()
	defer rdb.Close()

	oldSecret := "old-signing-secret-32-bytes-minimum!!"
	newSecret := "new-signing-secret-32-bytes-minimum!!"

	oldCache := NewSessionCache(rdb, oldSecret, nil)
	rotatedCache := NewSessionCache(rdb, newSecret, []string{oldSecret})
	newOnlyCache := NewSessionCache(rdb, newSecret, nil)

	payload1 := &repo.RefreshGracePayload{
		AccessToken:             "jwt-v2",
		RefreshToken:            "rt_new",
		SessionID:               "sess_1",
		TokenVersion:            2,
		AccessTokenExpiresAtMs:  1700007200000,
		RefreshTokenExpiresAtMs: 1702592000000,
		ServerTimeMs:            1700000000000,
	}
	if err := oldCache.SaveRefreshGrace(ctx, "hash_prev_1", payload1, 60*time.Second); err != nil {
		t.Fatalf("SaveRefreshGrace failed: %v", err)
	}
	// Stored value must not contain plaintext token strings.
	rawStored := hook.data[GetRefreshGraceKey("hash_prev_1")].val
	if strings.Contains(rawStored, "rt_new") || strings.Contains(rawStored, "jwt-v2") {
		t.Fatal("refresh grace payload was not encrypted in Redis")
	}

	// Rotated cache with PreviousSecrets must decrypt payload encrypted under oldSecret.
	loaded, err := rotatedCache.LoadRefreshGrace(ctx, "hash_prev_1")
	if err != nil {
		t.Fatalf("rotatedCache.LoadRefreshGrace failed: %v", err)
	}
	if *loaded != *payload1 {
		t.Fatalf("loaded grace mismatch: got %+v, want %+v", loaded, payload1)
	}

	// Save under rotatedCache (must seal using active newSecret).
	payload2 := *payload1
	payload2.TokenVersion = 3
	if err := rotatedCache.SaveRefreshGrace(ctx, "hash_prev_2", &payload2, 60*time.Second); err != nil {
		t.Fatalf("rotatedCache.SaveRefreshGrace failed: %v", err)
	}
	if _, err := oldCache.LoadRefreshGrace(ctx, "hash_prev_2"); err == nil {
		t.Fatal("oldCache without newSecret must not decrypt payload sealed under newSecret")
	}
	if got2, err := newOnlyCache.LoadRefreshGrace(ctx, "hash_prev_2"); err != nil || got2.TokenVersion != 3 {
		t.Fatalf("newOnlyCache.LoadRefreshGrace = (%+v, %v), want ver 3", got2, err)
	}

	if err := rotatedCache.DeleteRefreshGrace(ctx, "hash_prev_1"); err != nil {
		t.Fatalf("DeleteRefreshGrace failed: %v", err)
	}
	if _, err := rotatedCache.LoadRefreshGrace(ctx, "hash_prev_1"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound after delete, got %v", err)
	}

	// Empty secret must fail safely without panic.
	emptySecretCache := NewSessionCache(rdb, "", nil)
	if err := emptySecretCache.SaveRefreshGrace(ctx, "hash_x", payload1, time.Second); err == nil {
		t.Fatal("expected error when active secret is empty")
	}

	// Hot-path SessionCacheEntry + UserEpochEntry read/write.
	if err := rotatedCache.SetSessionCache(ctx, "sess_1", &repo.SessionCacheEntry{
		UserID:        "00000001",
		DeviceID:      "dev1",
		Platform:      model.PlatformWindows,
		PlatformGroup: model.PlatformGroupDesktop,
		TokenVersion:  3,
		AuthEpoch:     7,
		Status:        model.SessionStatusActive,
	}, 2*time.Hour); err != nil {
		t.Fatalf("SetSessionCache failed: %v", err)
	}
	if err := rotatedCache.SetUserEpochCache(ctx, "00000001", &repo.UserEpochEntry{
		AuthEpoch: 7,
		Status:    model.UserStatusActive,
	}, 24*time.Hour); err != nil {
		t.Fatalf("SetUserEpochCache failed: %v", err)
	}

	sessEntry, epochEntry, err := GetSessionAndUserEpochDirect(ctx, rdb, "sess_1", "00000001")
	if err != nil {
		t.Fatalf("GetSessionAndUserEpochDirect failed: %v", err)
	}
	if sessEntry == nil || sessEntry.TokenVersion != 3 || epochEntry == nil || epochEntry.AuthEpoch != 7 {
		t.Fatalf("unexpected hot-path entries: sess=%+v epoch=%+v", sessEntry, epochEntry)
	}
	if _, _, err := GetSessionAndUserEpochClient(ctx, nil, "sess_1", "00000001"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound for nil Client, got %v", err)
	}

	// Lua CAS refresh lock acquire / wrong-token release / owner release.
	ok, err := rotatedCache.AcquireRefreshLock(ctx, "sess_1", "tok-A", 5*time.Second)
	if err != nil || !ok {
		t.Fatalf("AcquireRefreshLock tok-A = (%v, %v), want (true, nil)", ok, err)
	}
	ok2, err := rotatedCache.AcquireRefreshLock(ctx, "sess_1", "tok-B", 5*time.Second)
	if err != nil || ok2 {
		t.Fatalf("contended AcquireRefreshLock tok-B = (%v, %v), want (false, nil)", ok2, err)
	}
	if err := rotatedCache.ReleaseRefreshLock(ctx, "sess_1", "tok-B"); err != nil {
		t.Fatalf("ReleaseRefreshLock wrong token failed: %v", err)
	}
	// Still locked by tok-A.
	if ok3, _ := rotatedCache.AcquireRefreshLock(ctx, "sess_1", "tok-B", 5*time.Second); ok3 {
		t.Fatal("wrong lock token must not release lock")
	}
	if err := rotatedCache.ReleaseRefreshLock(ctx, "sess_1", "tok-A"); err != nil {
		t.Fatalf("ReleaseRefreshLock owner token failed: %v", err)
	}
	if ok4, err := rotatedCache.AcquireRefreshLock(ctx, "sess_1", "tok-B", 5*time.Second); err != nil || !ok4 {
		t.Fatalf("re-acquire after release = (%v, %v), want (true, nil)", ok4, err)
	}
}

func TestUserAndMeetingCacheOffline(t *testing.T) {
	ctx := context.Background()
	rdb, hook := newMemRedisClient()
	defer rdb.Close()

	uc := NewUserCache(rdb)
	u1 := &model.User{UserID: "00000001", Account: "alice", Nickname: "Alice", Status: model.UserStatusActive}
	u2 := &model.User{UserID: "00000002", Account: "bob", Nickname: "Bob", Status: model.UserStatusActive}

	if err := uc.SetUser(ctx, u1); err != nil {
		t.Fatalf("SetUser failed: %v", err)
	}
	if ttl := hook.ttls[UserInfoKey("00000001")]; ttl < MinEntityCacheTTL || ttl > MaxEntityCacheTTL {
		t.Fatalf("user cache TTL = %v outside [%v, %v]", ttl, MinEntityCacheTTL, MaxEntityCacheTTL)
	}
	gotU1, err := uc.GetUser(ctx, "00000001")
	if err != nil || gotU1.Account != "alice" {
		t.Fatalf("GetUser = (%+v, %v)", gotU1, err)
	}
	gotByAcct, err := uc.GetUserByAccount(ctx, "alice")
	if err != nil || gotByAcct.UserID != "00000001" {
		t.Fatalf("GetUserByAccount = (%+v, %v)", gotByAcct, err)
	}

	// Corrupt JSON entry in batch read must be treated as miss rather than error.
	hook.data[UserInfoKey("00000003")] = memEntry{val: "{bad-json"}
	hits, misses, err := uc.GetUsersBatch(ctx, []string{"00000001", "00000002", "00000003"})
	if err != nil {
		t.Fatalf("GetUsersBatch failed: %v", err)
	}
	if len(hits) != 1 || hits["00000001"] == nil {
		t.Fatalf("unexpected hits: %+v", hits)
	}
	if !slices.Equal(misses, []string{"00000002", "00000003"}) {
		t.Fatalf("misses = %v, want [00000002 00000003]", misses)
	}

	if err := uc.SetUsers(ctx, []*model.User{u2}); err != nil {
		t.Fatalf("SetUsers failed: %v", err)
	}
	if err := uc.DeleteUser(ctx, "00000001", "alice"); err != nil {
		t.Fatalf("DeleteUser failed: %v", err)
	}
	if _, err := uc.GetUser(ctx, "00000001"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound after DeleteUser, got %v", err)
	}
	if _, err := uc.GetUserByAccount(ctx, "alice"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound for account after DeleteUser, got %v", err)
	}

	uid1, err := uc.NextUserID(ctx)
	if err != nil || uid1 != "00000001" {
		t.Fatalf("NextUserID #1 = (%q, %v)", uid1, err)
	}
	uid2, err := uc.NextUserID(ctx)
	if err != nil || uid2 != "00000002" {
		t.Fatalf("NextUserID #2 = (%q, %v)", uid2, err)
	}

	mc := NewMeetingCache(rdb)
	m1 := &model.MeetingInfo{MeetingID: "000000001", Title: "Sync", CreatorUserID: "00000001", Status: model.MeetingStatusScheduled}
	if err := mc.SetMeeting(ctx, m1); err != nil {
		t.Fatalf("SetMeeting failed: %v", err)
	}
	if ttl := hook.ttls[MeetingInfoKey("000000001")]; ttl < MinEntityCacheTTL || ttl > MaxEntityCacheTTL {
		t.Fatalf("meeting cache TTL = %v outside [%v, %v]", ttl, MinEntityCacheTTL, MaxEntityCacheTTL)
	}
	mHits, mMisses, err := mc.GetMeetingsBatch(ctx, []string{"000000001", "000000002"})
	if err != nil || len(mHits) != 1 || !slices.Equal(mMisses, []string{"000000002"}) {
		t.Fatalf("GetMeetingsBatch = (%+v, %v, %v)", mHits, mMisses, err)
	}
	if err := mc.DeleteMeeting(ctx, "000000001"); err != nil {
		t.Fatalf("DeleteMeeting failed: %v", err)
	}
	if _, err := mc.GetMeeting(ctx, "000000001"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound after DeleteMeeting, got %v", err)
	}

	mid1, err := mc.NextMeetingID(ctx)
	if err != nil || mid1 != "000000001" {
		t.Fatalf("NextMeetingID #1 = (%q, %v)", mid1, err)
	}
	mid2, err := mc.NextMeetingID(ctx)
	if err != nil || mid2 != "000000002" {
		t.Fatalf("NextMeetingID #2 = (%q, %v)", mid2, err)
	}
}

func TestRedisIntegration(t *testing.T) {
	addr := strings.TrimSpace(os.Getenv("COHAVORA_TEST_REDIS_ADDR"))
	if addr == "" {
		t.Skip("COHAVORA_TEST_REDIS_ADDR is not set; skipping Redis integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := NewClient(ctx, config.RedisConfig{
		Address:  []string{addr},
		Password: os.Getenv("COHAVORA_TEST_REDIS_PASSWORD"),
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	suffix := fmt.Sprintf("test_%d", time.Now().UnixNano())
	sessID := "sess_" + suffix
	uid := "uid_" + suffix
	acct := "acct_" + suffix
	mid := "meet_" + suffix
	prevHash := "hash_" + suffix

	defer func() {
		_ = client.Raw().Del(context.Background(),
			GetSessionKey(sessID),
			GetUserEpochKey(uid),
			GetRefreshGraceKey(prevHash),
			GetRefreshLockKey(sessID),
			UserInfoKey(uid),
			UserAccountInfoKey(acct),
			MeetingInfoKey(mid),
		).Err()
	}()

	sc := NewSessionCache(client.Raw(), "integration-secret-32-bytes-minimum!", nil)
	if err := sc.SetSessionCache(ctx, sessID, &repo.SessionCacheEntry{
		UserID: uid, TokenVersion: 1, Status: model.SessionStatusActive,
	}, 2*time.Minute); err != nil {
		t.Fatalf("SetSessionCache failed: %v", err)
	}
	if err := sc.SetUserEpochCache(ctx, uid, &repo.UserEpochEntry{AuthEpoch: 2}, 2*time.Minute); err != nil {
		t.Fatalf("SetUserEpochCache failed: %v", err)
	}
	sessOut, epochOut, err := GetSessionAndUserEpochClient(ctx, client, sessID, uid)
	if err != nil || sessOut == nil || epochOut == nil || epochOut.AuthEpoch != 2 {
		t.Fatalf("GetSessionAndUserEpochClient = (%+v, %+v, %v)", sessOut, epochOut, err)
	}

	uc := NewUserCache(client.Raw())
	if err := uc.SetUser(ctx, &model.User{UserID: uid, Account: acct, Nickname: "Test"}); err != nil {
		t.Fatalf("UserCache.SetUser failed: %v", err)
	}
	if got, err := uc.GetUser(ctx, uid); err != nil || got.Account != acct {
		t.Fatalf("UserCache.GetUser = (%+v, %v)", got, err)
	}

	mc := NewMeetingCache(client.Raw())
	if err := mc.SetMeeting(ctx, &model.MeetingInfo{MeetingID: mid, Title: "Int"}); err != nil {
		t.Fatalf("MeetingCache.SetMeeting failed: %v", err)
	}
	if got, err := mc.GetMeeting(ctx, mid); err != nil || got.Title != "Int" {
		t.Fatalf("MeetingCache.GetMeeting = (%+v, %v)", got, err)
	}
}
