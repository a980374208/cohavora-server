// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
)

// --- In-memory fake Redis client (via go-redis Hook) ---

type memRedisHook struct {
	mu   sync.Mutex
	data map[string]string
}

func newFakeRedisClient() (*goredis.Client, *memRedisHook) {
	h := &memRedisHook{data: make(map[string]string)}
	rdb := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:0"})
	rdb.AddHook(h)
	return rdb, h
}

func (h *memRedisHook) DialHook(next goredis.DialHook) goredis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return nil, errors.New("offline fake redis")
	}
}

func (h *memRedisHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.execLocked(cmd)
		return cmd.Err()
	}
}

func (h *memRedisHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, cmd := range cmds {
			h.execLocked(cmd)
		}
		for _, cmd := range cmds {
			if err := cmd.Err(); err != nil {
				return err
			}
		}
		return nil
	}
}

func (h *memRedisHook) execLocked(cmd goredis.Cmder) {
	args := cmd.Args()
	if len(args) == 0 {
		return
	}
	op := strings.ToLower(fmt.Sprint(args[0]))
	switch c := cmd.(type) {
	case *goredis.StringCmd:
		if op == "get" && len(args) >= 2 {
			v, ok := h.data[fmt.Sprint(args[1])]
			if !ok {
				c.SetErr(goredis.Nil)
				return
			}
			c.SetVal(v)
		}
	case *goredis.StatusCmd:
		if op == "set" && len(args) >= 3 {
			h.data[fmt.Sprint(args[1])] = rawStr(args[2])
			c.SetVal("OK")
		}
	case *goredis.SliceCmd:
		if op == "mget" {
			vals := make([]any, 0, len(args)-1)
			for _, k := range args[1:] {
				if v, ok := h.data[fmt.Sprint(k)]; ok {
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
			var n int64
			for _, k := range args[1:] {
				ks := fmt.Sprint(k)
				if _, ok := h.data[ks]; ok {
					delete(h.data, ks)
					n++
				}
			}
			c.SetVal(n)
		case "incr":
			if len(args) >= 2 {
				key := fmt.Sprint(args[1])
				cur, _ := strconv.ParseInt(h.data[key], 10, 64)
				cur++
				h.data[key] = strconv.FormatInt(cur, 10)
				c.SetVal(cur)
			}
		}
	}
}

func rawStr(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

// --- In-memory fake UserDB ---

type fakeUserDB struct {
	mu      sync.Mutex
	users   map[string]*model.User
	seq     int64
	seqErr  error
	dbCalls int
}

func newFakeUserDB() *fakeUserDB {
	return &fakeUserDB{users: make(map[string]*model.User)}
}

func (f *fakeUserDB) Create(ctx context.Context, users []*model.User) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, u := range users {
		if _, dup := f.users[u.UserID]; dup {
			return errs.ErrDuplicateKey
		}
		cp := *u
		f.users[u.UserID] = &cp
	}
	return nil
}

func (f *fakeUserDB) TakeByUserID(ctx context.Context, userID string) (*model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dbCalls++
	u, ok := f.users[userID]
	if !ok {
		return nil, errs.ErrRecordNotFound
	}
	cp := *u
	return &cp, nil
}

func (f *fakeUserDB) TakeByAccount(ctx context.Context, account string) (*model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dbCalls++
	for _, u := range f.users {
		if u.Account == account {
			cp := *u
			return &cp, nil
		}
	}
	return nil, errs.ErrRecordNotFound
}

func (f *fakeUserDB) TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, u := range f.users {
		if u.UserID == identifier || u.Account == identifier || u.EmployeeNo == identifier || u.Email == identifier {
			cp := *u
			return &cp, nil
		}
	}
	return nil, errs.ErrRecordNotFound
}

func (f *fakeUserDB) Find(ctx context.Context, userIDs []string) ([]*model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dbCalls++
	var out []*model.User
	for _, id := range userIDs {
		if u, ok := f.users[id]; ok {
			cp := *u
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (f *fakeUserDB) FindByAccounts(ctx context.Context, accounts []string) ([]*model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dbCalls++
	want := make(map[string]struct{}, len(accounts))
	for _, a := range accounts {
		want[a] = struct{}{}
	}
	var out []*model.User
	for _, u := range f.users {
		if _, ok := want[u.Account]; ok {
			cp := *u
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (f *fakeUserDB) UpdateByMap(ctx context.Context, userID string, args map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, ok := f.users[userID]
	if !ok {
		return errs.ErrRecordNotFound
	}
	if nick, ok := args["nickname"].(string); ok {
		u.Nickname = nick
	}
	if pw, ok := args["password"].(string); ok {
		u.Password = pw
	}
	return nil
}

func (f *fakeUserDB) IncrementAuthEpoch(ctx context.Context, userID string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, ok := f.users[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound
	}
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (f *fakeUserDB) UpdateStatusAndBumpEpoch(ctx context.Context, userID string, status int32) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, ok := f.users[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound
	}
	u.Status = status
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (f *fakeUserDB) SearchByPrefix(ctx context.Context, keyword string, deptID string, restrictUserIDs []string, offset, limit int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (f *fakeUserDB) ListAll(ctx context.Context, keyword string, offset, limit int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (f *fakeUserDB) ListAfterUserID(_ context.Context, afterUserID string, limit int64) ([]*model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if limit <= 0 {
		limit = 2000
	}
	out := make([]*model.User, 0, len(f.users))
	for _, u := range f.users {
		if u != nil && (afterUserID == "" || u.UserID > afterUserID) {
			cp := *u
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(a, b *model.User) int {
		return strings.Compare(a.UserID, b.UserID)
	})
	if int64(len(out)) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (f *fakeUserDB) Count(ctx context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return int64(len(f.users)), nil
}

func (f *fakeUserDB) NextUserID(ctx context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.seqErr != nil {
		return "", f.seqErr
	}
	f.seq++
	return fmt.Sprintf("%08d", f.seq), nil
}

// --- In-memory fake MeetingDB ---

type fakeMeetingDB struct {
	mu             sync.Mutex
	meetings       map[string]*model.MeetingInfo
	seq            int64
	seqErr         error
	dbCalls        int
	takeCatalogErr error
}

func newFakeMeetingDB() *fakeMeetingDB {
	return &fakeMeetingDB{meetings: make(map[string]*model.MeetingInfo)}
}

func (f *fakeMeetingDB) Create(ctx context.Context, meetings []*model.MeetingInfo) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range meetings {
		if _, dup := f.meetings[m.MeetingID]; dup {
			return errs.ErrDuplicateKey
		}
		cp := *m
		f.meetings[m.MeetingID] = &cp
	}
	return nil
}

func (f *fakeMeetingDB) Delete(ctx context.Context, meetingID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.meetings, meetingID)
	return nil
}

func (f *fakeMeetingDB) Take(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dbCalls++
	m, ok := f.meetings[meetingID]
	if !ok {
		return nil, errs.ErrRecordNotFound
	}
	cp := *m
	return &cp, nil
}

func (f *fakeMeetingDB) TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dbCalls++
	if f.takeCatalogErr != nil {
		return nil, f.takeCatalogErr
	}
	m, ok := f.meetings[meetingID]
	if !ok || m.MeetingType == model.MeetingTypeDirectCall {
		return nil, errs.ErrRecordNotFound
	}
	cp := *m
	return &cp, nil
}

func (f *fakeMeetingDB) FindByMeetingIDs(ctx context.Context, meetingIDs []string) ([]*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dbCalls++
	var out []*model.MeetingInfo
	for _, id := range meetingIDs {
		if m, ok := f.meetings[id]; ok {
			cp := *m
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (f *fakeMeetingDB) FindByCreatorAndStatus(ctx context.Context, creatorUserID string, statuses []string) ([]*model.MeetingInfo, error) {
	return nil, nil
}

func (f *fakeMeetingDB) FindVisibleMeetings(ctx context.Context, userID string, statuses []string) ([]*model.MeetingInfo, error) {
	return nil, nil
}

func (f *fakeMeetingDB) FindByStatus(ctx context.Context, statuses []string) ([]*model.MeetingInfo, error) {
	return nil, nil
}

func (f *fakeMeetingDB) Update(ctx context.Context, meetingID string, fields map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.meetings[meetingID]
	if !ok {
		return errs.ErrRecordNotFound
	}
	if title, ok := fields["title"].(string); ok {
		m.Title = title
	}
	return nil
}

func (f *fakeMeetingDB) UpdateIfStatus(_ context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.meetings[meetingID]
	if !ok || m.Status != expectedStatus {
		return false, nil
	}
	if title, ok := fields["title"].(string); ok {
		m.Title = title
	}
	if status, ok := fields["status"].(string); ok {
		m.Status = status
	}
	return true, nil
}

func (f *fakeMeetingDB) NextMeetingID(ctx context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.seqErr != nil {
		return "", f.seqErr
	}
	f.seq++
	return fmt.Sprintf("%09d", f.seq), nil
}

// --- In-memory fake SessionDB & SessionCache ---

type fakeSessionDB struct {
	mu       sync.Mutex
	sessions map[string]*model.UserSession
}

func newFakeSessionDB() *fakeSessionDB {
	return &fakeSessionDB{sessions: make(map[string]*model.UserSession)}
}

func (f *fakeSessionDB) Create(ctx context.Context, session *model.UserSession) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *session
	f.sessions[session.SessionID] = &cp
	return nil
}

func (f *fakeSessionDB) TakeBySessionID(ctx context.Context, sessionID string) (*model.UserSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok {
		return nil, errs.ErrRecordNotFound
	}
	cp := *s
	return &cp, nil
}

func (f *fakeSessionDB) TakeByRefreshHash(ctx context.Context, rtHash string) (*model.UserSession, error) {
	return nil, errs.ErrRecordNotFound
}

func (f *fakeSessionDB) TakeByPrevRefreshHash(ctx context.Context, prevRtHash string) (*model.UserSession, error) {
	return nil, errs.ErrRecordNotFound
}

func (f *fakeSessionDB) ListActiveByUserID(ctx context.Context, userID string) ([]*model.UserSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*model.UserSession
	for _, s := range f.sessions {
		if s.UserID == userID && s.Status == model.SessionStatusActive {
			cp := *s
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (f *fakeSessionDB) ListActiveByUserAndGroup(ctx context.Context, userID, platformGroup string) ([]*model.UserSession, error) {
	return nil, nil
}

func (f *fakeSessionDB) CASRotateRefresh(
	ctx context.Context, sessionID string, expectedVersion int64, expectedCurHash string,
	newHash string, rotatedAtMs int64, graceUntilMs int64, newExpiresAtMs int64, newExpireAt time.Time,
	newAccessJTI string, unackedRotations int32, userAuthEpoch int64, clientIP string,
) (*model.UserSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[sessionID]
	if !ok || s.TokenVersion != expectedVersion || s.RefreshTokenHash != expectedCurHash {
		return nil, errs.ErrRecordNotFound
	}
	s.PrevRefreshTokenHash = expectedCurHash
	s.RefreshTokenHash = newHash
	s.TokenVersion++
	s.CurrentVerAcked = false
	s.UserAuthEpoch = userAuthEpoch
	cp := *s
	return &cp, nil
}

func (f *fakeSessionDB) MarkCurrentVerAcked(ctx context.Context, sessionID string, tokenVersion int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.sessions[sessionID]; ok && s.TokenVersion == tokenVersion {
		s.CurrentVerAcked = true
	}
	return nil
}

func (f *fakeSessionDB) RevokeBySessionIDs(ctx context.Context, sessionIDs []string, reason string, revokedAtMs int64, expireAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, sid := range sessionIDs {
		if s, ok := f.sessions[sid]; ok {
			s.Status = model.SessionStatusRevoked
			s.RevokedReason = reason
		}
	}
	return nil
}

func (f *fakeSessionDB) RevokeAllByUserID(ctx context.Context, userID string, reason string, revokedAtMs int64, expireAt time.Time) ([]*model.UserSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var revoked []*model.UserSession
	for _, s := range f.sessions {
		if s.UserID == userID && s.Status == model.SessionStatusActive {
			s.Status = model.SessionStatusRevoked
			s.RevokedReason = reason
			cp := *s
			revoked = append(revoked, &cp)
		}
	}
	return revoked, nil
}

type fakeSessionCache struct {
	mu       sync.Mutex
	sessions map[string]*repo.SessionCacheEntry
	epochs   map[string]*repo.UserEpochEntry
}

func newFakeSessionCache() *fakeSessionCache {
	return &fakeSessionCache{
		sessions: make(map[string]*repo.SessionCacheEntry),
		epochs:   make(map[string]*repo.UserEpochEntry),
	}
}

func (f *fakeSessionCache) SetSessionCache(ctx context.Context, sessionID string, entry *repo.SessionCacheEntry, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *entry
	f.sessions[sessionID] = &cp
	return nil
}

func (f *fakeSessionCache) SetUserEpochCache(ctx context.Context, userID string, entry *repo.UserEpochEntry, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *entry
	f.epochs[userID] = &cp
	return nil
}

func (f *fakeSessionCache) SaveRefreshGrace(ctx context.Context, prevRtHash string, payload *repo.RefreshGracePayload, ttl time.Duration) error {
	return nil
}

func (f *fakeSessionCache) LoadRefreshGrace(ctx context.Context, prevRtHash string) (*repo.RefreshGracePayload, error) {
	return nil, errs.ErrRecordNotFound
}

func (f *fakeSessionCache) DeleteRefreshGrace(ctx context.Context, prevRtHash string) error {
	return nil
}

func (f *fakeSessionCache) AcquireRefreshLock(ctx context.Context, sessionID, lockToken string, ttl time.Duration) (bool, error) {
	return true, nil
}

func (f *fakeSessionCache) ReleaseRefreshLock(ctx context.Context, sessionID, lockToken string) error {
	return nil
}

type passthroughTx struct{}

func (passthroughTx) Transaction(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

func TestUserStoreCacheInvalidationAndEpochSync(t *testing.T) {
	ctx := context.Background()
	rdb, hook := newFakeRedisClient()
	defer rdb.Close()

	db := newFakeUserDB()
	uc := redisrepo.NewUserCache(rdb)
	us := NewUserStore(db, uc, db.NextUserID, passthroughTx{})

	if err := us.Create(ctx, []*model.User{
		{UserID: "00000001", Account: "alice", Nickname: "Alice", AuthEpoch: 1, Status: model.UserStatusActive},
		{UserID: "00000002", Account: "bob", Nickname: "Bob", AuthEpoch: 1, Status: model.UserStatusActive},
	}); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	// First GetByAccount hits DB and populates both USER_INFO and USER_ACCOUNT_INFO caches.
	u1, err := us.GetByAccount(ctx, "alice")
	if err != nil || u1.UserID != "00000001" {
		t.Fatalf("GetByAccount = (%+v, %v)", u1, err)
	}
	if _, ok := hook.data[redisrepo.UserAccountInfoKey("alice")]; !ok {
		t.Fatal("expected USER_ACCOUNT_INFO cache entry to be populated")
	}

	// Second GetByAccount should hit Redis without incrementing dbCalls.
	callsBefore := db.dbCalls
	if _, err := us.GetByAccount(ctx, "alice"); err != nil {
		t.Fatalf("cached GetByAccount failed: %v", err)
	}
	if db.dbCalls != callsBefore {
		t.Fatalf("expected cache hit, dbCalls changed from %d to %d", callsBefore, db.dbCalls)
	}

	// UpdateProfile invalidates both USER_INFO and USER_ACCOUNT_INFO.
	if err := us.UpdateProfile(ctx, "00000001", "alice", map[string]any{"nickname": "Alice2"}); err != nil {
		t.Fatalf("UpdateProfile failed: %v", err)
	}
	if _, exists := hook.data[redisrepo.UserInfoKey("00000001")]; exists {
		t.Fatal("USER_INFO should be invalidated after UpdateProfile")
	}
	if _, exists := hook.data[redisrepo.UserAccountInfoKey("alice")]; exists {
		t.Fatal("USER_ACCOUNT_INFO should be invalidated after UpdateProfile")
	}

	// Reload via FindByUserIDs; FindWithError fails on missing user.
	users, err := us.FindByUserIDs(ctx, []string{"00000001", "00000002"})
	if err != nil || len(users) != 2 || users[0].Nickname != "Alice2" {
		t.Fatalf("FindByUserIDs = (%+v, %v)", users, err)
	}
	if _, err := us.FindWithError(ctx, []string{"00000001", "00009999"}); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("FindWithError missing user = %v, want ErrRecordNotFound", err)
	}

	// UpdatePassword bumps epoch and syncs om:auth:user_epoch:<userID>.
	ep, err := us.UpdatePassword(ctx, "00000001", "alice", "$2a$10$hash")
	if err != nil || ep != 2 {
		t.Fatalf("UpdatePassword = (%d, %v), want (2, nil)", ep, err)
	}
	var epochEntry repo.UserEpochEntry
	if err := json.Unmarshal([]byte(hook.data[redisrepo.GetUserEpochKey("00000001")]), &epochEntry); err != nil {
		t.Fatalf("missing or invalid user_epoch entry after UpdatePassword: %v", err)
	}
	if epochEntry.AuthEpoch != 2 || epochEntry.Status != model.UserStatusActive {
		t.Fatalf("user_epoch entry = %+v, want {ep:2 status:0}", epochEntry)
	}

	// UpdateStatusAndBumpEpoch disables user, bumps epoch, invalidates user cache, and syncs user_epoch.
	ep2, err := us.UpdateStatusAndBumpEpoch(ctx, "00000001", "alice", model.UserStatusDisabled)
	if err != nil || ep2 != 3 {
		t.Fatalf("UpdateStatusAndBumpEpoch = (%d, %v), want (3, nil)", ep2, err)
	}
	if err := json.Unmarshal([]byte(hook.data[redisrepo.GetUserEpochKey("00000001")]), &epochEntry); err != nil {
		t.Fatalf("missing user_epoch entry after UpdateStatusAndBumpEpoch: %v", err)
	}
	if epochEntry.AuthEpoch != 3 || epochEntry.Status != model.UserStatusDisabled {
		t.Fatalf("user_epoch entry = %+v, want {ep:3 status:1}", epochEntry)
	}

	// NextUserID falls back to Redis INCR when DB seqGen errors.
	db.seqErr = errors.New("mongo seq unavailable")
	fbID, err := us.NextUserID(ctx)
	if err != nil || fbID != "00000001" {
		t.Fatalf("fallback NextUserID = (%q, %v), want (00000001, nil)", fbID, err)
	}
}

func TestMeetingStoreTakeWithErrorAndCacheInvalidation(t *testing.T) {
	ctx := context.Background()
	rdb, hook := newFakeRedisClient()
	defer rdb.Close()

	db := newFakeMeetingDB()
	mc := redisrepo.NewMeetingCache(rdb)
	ms := NewMeetingStore(db, mc, nil, passthroughTx{})

	if _, err := ms.TakeWithError(ctx, "00000999"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("TakeWithError missing = %v, want ErrRecordNotFound", err)
	}

	if err := ms.Create(ctx, []*model.MeetingInfo{
		{MeetingID: "000000001", Title: "Planning", Status: model.MeetingStatusScheduled},
		{MeetingID: "000000002", MeetingType: model.MeetingTypeDirectCall, Title: "1v1", Status: model.MeetingStatusInProgress},
	}); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	// TakeWithError populates cache; second read avoids DB.
	m1, err := ms.TakeWithError(ctx, "000000001")
	if err != nil || m1.Title != "Planning" {
		t.Fatalf("TakeWithError = (%+v, %v)", m1, err)
	}
	calls := db.dbCalls
	if m1Cached, err := ms.TakeWithError(ctx, "000000001"); err != nil || m1Cached.Title != "Planning" || db.dbCalls != calls {
		t.Fatalf("expected cache hit on TakeWithError, calls=%d->%d", calls, db.dbCalls)
	}

	// TakeCatalog must still hide direct_call even after TakeWithError caches it.
	if _, err := ms.TakeWithError(ctx, "000000002"); err != nil {
		t.Fatalf("TakeWithError direct_call failed: %v", err)
	}
	if _, err := ms.TakeCatalog(ctx, "000000002"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("TakeCatalog on cached direct_call = %v, want ErrRecordNotFound", err)
	}

	// Update invalidates MEETING_INFO cache.
	if err := ms.Update(ctx, "000000001", map[string]any{"title": "Planning v2"}); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	if _, exists := hook.data[redisrepo.MeetingInfoKey("000000001")]; exists {
		t.Fatal("MEETING_INFO key must be deleted after Update")
	}

	// FindByMeetingIDs preserves order and backfills cache.
	batch, err := ms.FindByMeetingIDs(ctx, []string{"000000002", "000000001"})
	if err != nil || len(batch) != 2 || batch[1].Title != "Planning v2" {
		t.Fatalf("FindByMeetingIDs = (%+v, %v)", batch, err)
	}

	// Delete removes from DB and invalidates cache.
	if err := ms.Delete(ctx, "000000001"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, exists := hook.data[redisrepo.MeetingInfoKey("000000001")]; exists {
		t.Fatal("MEETING_INFO key must be deleted after Delete")
	}
	if _, err := ms.TakeWithError(ctx, "000000001"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("TakeWithError after Delete = %v, want ErrRecordNotFound", err)
	}

	mid, err := ms.NextMeetingID(ctx)
	if err != nil || mid != "000000001" {
		t.Fatalf("NextMeetingID (db primary) = (%q, %v), want (000000001, nil)", mid, err)
	}
	if _, exists := hook.data["om:seq:meeting_id"]; exists {
		t.Fatal("expected NextMeetingID to use persistent DB sequence before Redis fallback")
	}
	db.seqErr = errors.New("mongo meta sequence unavailable")
	fbMid, err := ms.NextMeetingID(ctx)
	if err != nil || fbMid != "000000001" {
		t.Fatalf("NextMeetingID (redis fallback) = (%q, %v), want (000000001, nil)", fbMid, err)
	}
}

func TestMeetingStoreTakeCatalogBypassesCacheAndNormalizesErrors(t *testing.T) {
	ctx := context.Background()
	rdb, hook := newFakeRedisClient()
	defer rdb.Close()

	db := newFakeMeetingDB()
	mc := redisrepo.NewMeetingCache(rdb)
	ms := NewMeetingStore(db, mc, nil, passthroughTx{})

	if err := ms.Create(ctx, []*model.MeetingInfo{{
		MeetingID: "000000111",
		Title:     "Live Authoritative",
		Status:    model.MeetingStatusInProgress,
	}}); err != nil {
		t.Fatal(err)
	}
	// Poison Redis cache with a stale Scheduled record and verify TakeCatalog ignores it completely.
	_ = mc.SetMeeting(ctx, &model.MeetingInfo{
		MeetingID: "000000111",
		Title:     "Stale Cache",
		Status:    model.MeetingStatusScheduled,
	})
	got, err := ms.TakeCatalog(ctx, "000000111")
	if err != nil || got.Status != model.MeetingStatusInProgress || db.dbCalls != 1 {
		t.Fatalf("TakeCatalog = (%+v, %v) dbCalls=%d, expected DB read bypassing cache", got, err, db.dbCalls)
	}
	// Ensure cache retains only pre-poisoned entry (TakeCatalog did not write cache either).
	if raw := hook.data[redisrepo.MeetingInfoKey("000000111")]; !strings.Contains(raw, "Stale Cache") {
		t.Fatalf("TakeCatalog unexpectedly rewrote cache: %q", raw)
	}

	// Only missing-document errors normalize to ErrRecordNotFound; outage errors stay unmasked.
	for _, missing := range []error{mongo.ErrNoDocuments, errs.WrapMsg(mongo.ErrNoDocuments, "mongo find one"), errs.ErrRecordNotFound} {
		db.takeCatalogErr = missing
		rec, err := ms.TakeCatalog(ctx, "000000111")
		if rec != nil || !errs.ErrRecordNotFound.Is(err) {
			t.Fatalf("missing err %v did not normalize to ErrRecordNotFound: rec=%v err=%v", missing, rec, err)
		}
	}
	outage := errors.New("database unavailable")
	db.takeCatalogErr = outage
	if _, err := ms.TakeCatalog(ctx, "000000111"); !errors.Is(err, outage) || errs.ErrRecordNotFound.Is(err) {
		t.Fatalf("outage error was masked: %v", err)
	}
}

func TestSessionStoreAndMapRevokeReasonErr(t *testing.T) {
	ctx := context.Background()
	db := newFakeSessionDB()
	cache := newFakeSessionCache()
	ss := NewSessionStore(db, cache)

	sess := &model.UserSession{
		SessionID:        "sess_1",
		UserID:           "00000001",
		DeviceID:         "dev1",
		Platform:         model.PlatformWindows,
		PlatformGroup:    model.PlatformGroupDesktop,
		RefreshTokenHash: "h1",
		TokenVersion:     1,
		UserAuthEpoch:    1,
		Status:           model.SessionStatusActive,
	}
	if err := ss.Create(ctx, sess, time.Hour); err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if cache.sessions["sess_1"] == nil || cache.sessions["sess_1"].TokenVersion != 1 {
		t.Fatalf("session cache not populated on Create: %+v", cache.sessions["sess_1"])
	}

	if err := ss.SyncUserEpochCache(ctx, "00000001", 4, model.UserStatusActive, 24*time.Hour); err != nil {
		t.Fatalf("SyncUserEpochCache failed: %v", err)
	}
	if cache.epochs["00000001"] == nil || cache.epochs["00000001"].AuthEpoch != 4 {
		t.Fatalf("unexpected epoch cache: %+v", cache.epochs["00000001"])
	}

	rotated, err := ss.CASRotateRefresh(ctx, "sess_1", 1, "h1", "h2", 1000, 61000, 90000, time.Now().Add(time.Hour), "jti-2", 1, 4, "127.0.0.1", time.Hour, 30000)
	if err != nil || rotated.TokenVersion != 2 {
		t.Fatalf("CASRotateRefresh = (%+v, %v)", rotated, err)
	}
	if cache.sessions["sess_1"].PrevVerGraceUntilMs != 31000 || cache.sessions["sess_1"].AuthEpoch != 4 {
		t.Fatalf("unexpected rotated cache entry: %+v", cache.sessions["sess_1"])
	}

	if err := ss.MarkCurrentVerAcked(ctx, "sess_1", 2, cache.sessions["sess_1"], time.Hour); err != nil {
		t.Fatalf("MarkCurrentVerAcked failed: %v", err)
	}
	if !cache.sessions["sess_1"].CurrentVerAcked {
		t.Fatal("expected CurrentVerAcked=true in cache")
	}

	revoked, err := ss.RevokeAllByUserID(ctx, "00000001", model.RevokeReasonPasswordChanged, 2000, time.Now().Add(time.Hour), 10*time.Minute)
	if err != nil || len(revoked) != 1 {
		t.Fatalf("RevokeAllByUserID = (%+v, %v)", revoked, err)
	}
	if cache.sessions["sess_1"].Status != model.SessionStatusRevoked || cache.sessions["sess_1"].RevokedReason != model.RevokeReasonPasswordChanged {
		t.Fatalf("unexpected tombstone cache entry: %+v", cache.sessions["sess_1"])
	}

	cases := []struct {
		reason string
		want   error
	}{
		{model.RevokeReasonDuplicatedLogin, errs.ErrKickOffMeeting},
		{model.RevokeReasonAccountDisabled, errs.ErrAccountDisabled},
		{model.RevokeReasonPasswordChanged, errs.ErrPasswordChanged},
		{model.RevokeReasonReuseDetected, errs.ErrRefreshTokenReuse},
		{model.RevokeReasonLogout, errs.ErrSessionRevoked},
		{model.RevokeReasonTokenRevoked, errs.ErrSessionRevoked},
		{model.RevokeReasonAdminKick, errs.ErrSessionRevoked},
		{"unknown_reason", errs.ErrTokenInvalid},
	}
	for _, tc := range cases {
		if got := MapRevokeReasonErr(tc.reason); !errors.Is(got, tc.want) {
			t.Fatalf("MapRevokeReasonErr(%q) = %v, want %v", tc.reason, got, tc.want)
		}
	}
	_ = slices.Equal([]string{}, []string{})
}

func TestUserStoreTransactionCacheIsolation(t *testing.T) {
	rdb, hook := newFakeRedisClient()
	defer rdb.Close()
	cache := redisrepo.NewUserCache(rdb)
	db := &fakeUserDB{users: make(map[string]*model.User)}
	db.users["u1"] = &model.User{UserID: "u1", Account: "alice", Nickname: "DB Alice", AuthEpoch: 1, Status: model.UserStatusActive}
	us := NewUserStore(db, cache, nil, nil)

	// Warm Redis with stale cached user record.
	_ = cache.SetUser(context.Background(), &model.User{UserID: "u1", Account: "alice", Nickname: "Cached Stale", AuthEpoch: 1, Status: model.UserStatusActive})

	txCtx := repo.MarkInTransaction(context.Background())

	// Reads inside tx bypass stale Redis cache and return authoritative DB state.
	got, err := us.GetByAccount(txCtx, "alice")
	if err != nil || got.Nickname != "DB Alice" {
		t.Fatalf("GetByAccount in tx = (%+v, %v), want DB Alice", got, err)
	}
	list, err := us.FindByUserIDs(txCtx, []string{"u1"})
	if err != nil || len(list) != 1 || list[0].Nickname != "DB Alice" {
		t.Fatalf("FindByUserIDs in tx = (%+v, %v), want DB Alice", list, err)
	}

	// Writes inside tx do NOT delete/mutate Redis cache prematurely.
	if err := us.UpdateProfile(txCtx, "u1", "alice", map[string]any{"nickname": "DB Updated"}); err != nil {
		t.Fatalf("UpdateProfile in tx failed: %v", err)
	}
	hook.mu.Lock()
	cachedAfterTxWrite := len(hook.data)
	hook.mu.Unlock()
	if cachedAfterTxWrite == 0 {
		t.Fatal("expected Redis cache untouched while transaction is uncommitted")
	}

	// Deferred post-commit invalidation clears cached entries cleanly.
	us.(repo.UserCacheInvalidator).InvalidateUsers(context.Background(), []string{"u1"}, []string{"alice"})
	if cached, err := cache.GetUserByAccount(context.Background(), "alice"); err == nil && cached != nil {
		t.Fatalf("expected cache cleared after InvalidateUsers, got %+v", cached)
	}
}
