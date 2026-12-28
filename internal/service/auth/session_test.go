// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package auth

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/password"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

type memSessionUserStore struct {
	mu    sync.Mutex
	byID  map[string]*model.User
	byAcc map[string]*model.User
}

func newMemSessionUserStore() *memSessionUserStore {
	return &memSessionUserStore{
		byID:  make(map[string]*model.User),
		byAcc: make(map[string]*model.User),
	}
}

func (m *memSessionUserStore) Create(_ context.Context, users []*model.User) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, u := range users {
		cp := *u
		m.byID[u.UserID] = &cp
		m.byAcc[u.Account] = &cp
	}
	return nil
}

func (m *memSessionUserStore) FindByUserIDs(ctx context.Context, userIDs []string) ([]*model.User, error) {
	return m.FindWithError(ctx, userIDs)
}

func (m *memSessionUserStore) FindWithError(_ context.Context, userIDs []string) ([]*model.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*model.User
	for _, id := range userIDs {
		u, ok := m.byID[id]
		if !ok {
			return nil, errs.ErrRecordNotFound.WrapMsg("not found")
		}
		cp := *u
		out = append(out, &cp)
	}
	return out, nil
}

func (m *memSessionUserStore) GetByAccount(_ context.Context, account string) (*model.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.byAcc[account]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("not found")
	}
	cp := *u
	return &cp, nil
}

func (m *memSessionUserStore) FindByAccounts(_ context.Context, accounts []string) ([]*model.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*model.User
	for _, acc := range accounts {
		if u, ok := m.byAcc[acc]; ok {
			cp := *u
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *memSessionUserStore) TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error) {
	return m.GetByAccount(ctx, identifier)
}

func (m *memSessionUserStore) SearchByPrefix(_ context.Context, _, _ string, _ []string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (m *memSessionUserStore) ListAll(_ context.Context, _ string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (m *memSessionUserStore) UpdateProfile(_ context.Context, userID, _ string, update map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.byID[userID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("not found")
	}
	if p, ok := update["password"].(string); ok {
		u.Password = p
	}
	if s, ok := update["salt_value"].(string); ok {
		u.SaltValue = s
	}
	return nil
}

func (m *memSessionUserStore) UpdatePassword(_ context.Context, userID, _, passwordHash string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.byID[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("not found")
	}
	u.Password = passwordHash
	u.SaltValue = ""
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (m *memSessionUserStore) IncrementAuthEpoch(_ context.Context, userID, _ string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.byID[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("not found")
	}
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (m *memSessionUserStore) UpdateStatusAndBumpEpoch(_ context.Context, userID, _ string, status int32) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.byID[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("not found")
	}
	u.Status = status
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (m *memSessionUserStore) NextUserID(_ context.Context) (string, error) {
	return "00010000", nil
}

type memSessionStore struct {
	mu       sync.Mutex
	sessions map[string]*model.UserSession
	grace    map[string]*repo.RefreshGracePayload
	locks    map[string]string
}

func newMemSessionStore() *memSessionStore {
	return &memSessionStore{
		sessions: make(map[string]*model.UserSession),
		grace:    make(map[string]*repo.RefreshGracePayload),
		locks:    make(map[string]string),
	}
}

func (m *memSessionStore) Create(_ context.Context, s *model.UserSession, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := *s
	m.sessions[cp.SessionID] = &cp
	return nil
}

func (m *memSessionStore) TakeBySessionID(_ context.Context, sessionID string) (*model.UserSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("not found")
	}
	cp := *s
	return &cp, nil
}

func (m *memSessionStore) TakeByRefreshHash(_ context.Context, rtHash string) (*model.UserSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.sessions {
		if s.RefreshTokenHash == rtHash {
			cp := *s
			return &cp, nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("not found")
}

func (m *memSessionStore) TakeByPrevRefreshHash(_ context.Context, prevRtHash string) (*model.UserSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.sessions {
		if s.PrevRefreshTokenHash == prevRtHash {
			cp := *s
			return &cp, nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("not found")
}

func (m *memSessionStore) ListActiveByUserID(_ context.Context, userID string) ([]*model.UserSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*model.UserSession
	for _, s := range m.sessions {
		if s.UserID == userID && s.Status == model.SessionStatusActive {
			cp := *s
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *memSessionStore) ListActiveByUserAndGroup(_ context.Context, userID, platformGroup string) ([]*model.UserSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*model.UserSession
	for _, s := range m.sessions {
		if s.UserID == userID && s.PlatformGroup == platformGroup && s.Status == model.SessionStatusActive {
			cp := *s
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *memSessionStore) CASRotateRefresh(
	_ context.Context,
	sessionID string,
	expectedVersion int64,
	expectedCurHash string,
	newHash string,
	rotatedAtMs int64,
	graceUntilMs int64,
	newExpiresAtMs int64,
	newExpireAt time.Time,
	newAccessJTI string,
	unackedRotations int32,
	userAuthEpoch int64,
	clientIP string,
	_ time.Duration,
	_ int64,
) (*model.UserSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("not found")
	}
	if s.TokenVersion != expectedVersion || s.RefreshTokenHash != expectedCurHash {
		return nil, errs.ErrRecordNotFound.WrapMsg("cas conflict")
	}
	s.PrevRefreshTokenHash = s.RefreshTokenHash
	s.RefreshTokenHash = newHash
	s.PrevRotatedAtMs = rotatedAtMs
	s.GraceUntilMs = graceUntilMs
	s.TokenVersion++
	s.CurrentVerAcked = false
	s.UnackedRotations = unackedRotations
	s.UserAuthEpoch = userAuthEpoch
	s.AccessJTI = newAccessJTI
	s.LastActiveAtMs = rotatedAtMs
	s.LastIP = clientIP
	s.ExpiresAtMs = newExpiresAtMs
	s.ExpireAt = newExpireAt
	cp := *s
	return &cp, nil
}

func (m *memSessionStore) MarkCurrentVerAcked(_ context.Context, sessionID string, tokenVersion int64, _ *repo.SessionCacheEntry, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.sessions[sessionID]; ok && s.TokenVersion == tokenVersion {
		s.CurrentVerAcked = true
		s.UnackedRotations = 0
	}
	return nil
}

func (m *memSessionStore) RevokeBySessionIDs(_ context.Context, _ string, sessionIDs []string, reason string, revokedAtMs int64, expireAt time.Time, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	set := make(map[string]bool, len(sessionIDs))
	for _, id := range sessionIDs {
		set[id] = true
	}
	for _, s := range m.sessions {
		if set[s.SessionID] && s.Status == model.SessionStatusActive {
			s.Status = model.SessionStatusRevoked
			s.RevokedReason = reason
			s.RevokedAtMs = revokedAtMs
			s.ExpireAt = expireAt
		}
	}
	return nil
}

func (m *memSessionStore) RevokeAllByUserID(_ context.Context, userID, reason string, revokedAtMs int64, expireAt time.Time, _ time.Duration) ([]*model.UserSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var revoked []*model.UserSession
	for _, s := range m.sessions {
		if s.UserID == userID && s.Status == model.SessionStatusActive {
			s.Status = model.SessionStatusRevoked
			s.RevokedReason = reason
			s.RevokedAtMs = revokedAtMs
			s.ExpireAt = expireAt
			cp := *s
			revoked = append(revoked, &cp)
		}
	}
	return revoked, nil
}

func (m *memSessionStore) SyncSessionCache(_ context.Context, _ *model.UserSession, _ time.Duration, _ int64) error {
	return nil
}

func (m *memSessionStore) SyncUserEpochCache(_ context.Context, _ string, _ int64, _ int32, _ time.Duration) error {
	return nil
}

func (m *memSessionStore) SaveRefreshGrace(_ context.Context, prevRtHash string, payload *repo.RefreshGracePayload, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := *payload
	m.grace[prevRtHash] = &cp
	return nil
}

func (m *memSessionStore) LoadRefreshGrace(_ context.Context, prevRtHash string) (*repo.RefreshGracePayload, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.grace[prevRtHash]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("not found")
	}
	cp := *p
	return &cp, nil
}

func (m *memSessionStore) DeleteRefreshGrace(_ context.Context, prevRtHash string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.grace, prevRtHash)
	return nil
}

func (m *memSessionStore) AcquireRefreshLock(_ context.Context, sessionID, lockToken string, _ time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, busy := m.locks[sessionID]; busy && cur != "" {
		return false, nil
	}
	m.locks[sessionID] = lockToken
	return true, nil
}

func (m *memSessionStore) ReleaseRefreshLock(_ context.Context, sessionID, lockToken string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.locks[sessionID] == lockToken {
		delete(m.locks, sessionID)
	}
	return nil
}

type cleanMeetingCall struct {
	req       dto.CleanPreviousMeetingsReq
	reqCtx    reqctx.RequestContext
	targetSID []string
	targetDID []string
	ctxErr    error
}

type fakeMeetingCleaner struct {
	mu    sync.Mutex
	calls []cleanMeetingCall
}

func (f *fakeMeetingCleaner) CleanPreviousMeetings(ctx context.Context, req *dto.CleanPreviousMeetingsReq) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, cleanMeetingCall{
		req:       *req,
		reqCtx:    reqctx.FromContext(ctx),
		targetSID: TargetSessionIDsFromContext(ctx),
		targetDID: TargetDeviceIDsFromContext(ctx),
		ctxErr:    ctx.Err(),
	})
	return nil
}

func (f *fakeMeetingCleaner) snapshotCalls() []cleanMeetingCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]cleanMeetingCall, len(f.calls))
	copy(out, f.calls)
	return out
}

type publishedSessionEvent struct {
	channel string
	raw     string
}

type stubSessionEventRedis struct {
	goredis.UniversalClient
	mu        sync.Mutex
	published []publishedSessionEvent
}

func (s *stubSessionEventRedis) HGetAll(_ context.Context, _ string) *goredis.MapStringStringCmd {
	return goredis.NewMapStringStringResult(map[string]string{}, nil)
}

func (s *stubSessionEventRedis) Publish(_ context.Context, channel string, message any) *goredis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	var raw string
	switch v := message.(type) {
	case []byte:
		raw = string(v)
	case string:
		raw = v
	}
	s.published = append(s.published, publishedSessionEvent{channel: channel, raw: raw})
	return goredis.NewIntResult(1, nil)
}

func (s *stubSessionEventRedis) drainKickedEvents(t *testing.T, wantUserID string) []events.SessionKickedPayload {
	t.Helper()
	s.mu.Lock()
	var remaining []publishedSessionEvent
	eventsCopy := append([]publishedSessionEvent(nil), s.published...)
	for _, ev := range eventsCopy {
		uid, rawEnv, ok := events.ParseShardedUserEvent([]byte(ev.raw))
		if !ok || uid != wantUserID {
			remaining = append(remaining, ev)
			continue
		}
		var env events.Envelope
		if err := json.Unmarshal(rawEnv, &env); err == nil && env.Type == events.TypeSessionKicked {
			continue
		}
		remaining = append(remaining, ev)
	}
	s.published = remaining
	s.mu.Unlock()

	var out []events.SessionKickedPayload
	for _, ev := range eventsCopy {
		uid, rawEnv, ok := events.ParseShardedUserEvent([]byte(ev.raw))
		if !ok || uid != wantUserID {
			continue
		}
		var env events.Envelope
		if err := json.Unmarshal(rawEnv, &env); err != nil {
			t.Fatalf("unmarshal envelope failed: %v", err)
		}
		if env.Type != events.TypeSessionKicked {
			continue
		}
		kicked, err := events.DecodeSessionEvent(rawEnv)
		if err != nil {
			t.Fatalf("DecodeSessionEvent rejected emitted kick event (%s): %v", string(rawEnv), err)
		}
		out = append(out, kicked)
	}
	return out
}

func (s *stubSessionEventRedis) drainDevicesChangedEvents(t *testing.T, wantUserID string) []string {
	t.Helper()
	s.mu.Lock()
	var remaining []publishedSessionEvent
	eventsCopy := append([]publishedSessionEvent(nil), s.published...)
	for _, ev := range eventsCopy {
		uid, rawEnv, ok := events.ParseShardedUserEvent([]byte(ev.raw))
		if !ok || uid != wantUserID {
			remaining = append(remaining, ev)
			continue
		}
		var env events.Envelope
		if err := json.Unmarshal(rawEnv, &env); err == nil && env.Type == events.TypeSessionDevicesChanged {
			continue
		}
		remaining = append(remaining, ev)
	}
	s.published = remaining
	s.mu.Unlock()

	var triggers []string
	for _, ev := range eventsCopy {
		uid, rawEnv, ok := events.ParseShardedUserEvent([]byte(ev.raw))
		if !ok || uid != wantUserID {
			continue
		}
		var env events.Envelope
		if err := json.Unmarshal(rawEnv, &env); err != nil {
			t.Fatalf("unmarshal envelope failed: %v", err)
		}
		if env.Type != events.TypeSessionDevicesChanged {
			continue
		}
		if _, err := events.DecodeSessionEvent(rawEnv); err != nil {
			t.Fatalf("DecodeSessionEvent rejected devices_changed (%s): %v", string(rawEnv), err)
		}
		var payload struct {
			Trigger string `json:"trigger"`
		}
		if err := json.Unmarshal(env.Payload, &payload); err == nil {
			triggers = append(triggers, payload.Trigger)
		}
	}
	return triggers
}

func newTestAuthService(t *testing.T) (*service, *memSessionUserStore, *memSessionStore, *stubSessionEventRedis, *fakeMeetingCleaner) {
	t.Helper()
	userStore := newMemSessionUserStore()
	hash, err := password.Hash("123456")
	if err != nil {
		t.Fatalf("hash test password: %v", err)
	}
	if err := userStore.Create(context.Background(), []*model.User{
		{
			UserID:    "10000",
			Account:   "10000",
			Nickname:  "Alice",
			Password:  hash,
			SaltValue: "",
			Status:    model.UserStatusActive,
		},
	}); err != nil {
		t.Fatalf("seed test user: %v", err)
	}

	sessStore := newMemSessionStore()
	rdb := &stubSessionEventRedis{}
	cleaner := &fakeMeetingCleaner{}
	tokCfg := (config.TokenConfig{
		Secret:                    "0123456789abcdef0123456789abcdef",
		AccessExpireSeconds:       7200,
		RefreshExpireDays:         30,
		MaxSessionLifetimeDays:    180,
		RefreshGraceSeconds:       60,
		AccessVersionGraceSeconds: 30,
	}).Normalized(1)

	jwtMgr := jwt.NewManager(jwt.Options{
		Secret:  tokCfg.Secret,
		Expires: time.Duration(tokCfg.AccessExpireSeconds) * time.Second,
	})
	svcRaw, err := New(Dependencies{
		Users:          userStore,
		Sessions:       sessStore,
		JWT:            jwtMgr,
		EventHub:       events.NewHub(rdb),
		MeetingCleaner: cleaner,
		TokenConfig:    tokCfg,
	})
	if err != nil {
		t.Fatalf("New auth service: %v", err)
	}
	return svcRaw.(*service), userStore, sessStore, rdb, cleaner
}

func assertErrCode(t *testing.T, err error, want int) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error code %d, got nil", want)
	}
	if !errs.IsCode(err, want) {
		t.Fatalf("expected error code %d, got %v (code=%d)", want, err, errs.ExtractCode(err))
	}
}

func userCtxWithOp(userID string) context.Context {
	return reqctx.WithContext(context.Background(), reqctx.RequestContext{
		OperationID: "op-test-1",
		UserID:      userID,
	})
}

func TestSessionLifecycleCoexistenceQuotaGraceAndReuseDefense(t *testing.T) {
	ctx := context.Background()
	srv, _, sessStore, _, _ := newTestAuthService(t)

	// 1. Windows + Android coexist across platform groups.
	win1, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account:    "10000",
		Password:   "123456",
		DeviceID:   "dev_win_1",
		DeviceName: "WinPC",
		Platform:   "windows",
	})
	if err != nil {
		t.Fatalf("win1 login failed: %v", err)
	}
	if !strings.HasPrefix(win1.RefreshToken, "rt_") || win1.SessionID == "" || len(win1.ActiveSessions) != 1 {
		t.Fatalf("unexpected win1 login resp: %+v", win1)
	}

	and1, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account:    "10000",
		Password:   "123456",
		DeviceID:   "dev_and_1",
		DeviceName: "Pixel",
		Platform:   "android",
	})
	if err != nil {
		t.Fatalf("and1 login failed: %v", err)
	}
	if len(and1.ActiveSessions) != 2 {
		t.Fatalf("expected Windows+Android coexistence (2 active sessions), got %d", len(and1.ActiveSessions))
	}

	// 2. Web quota = 2: web1 + web2 coexist; web3 evicts oldest web1 while leaving web2, win1, and1 intact.
	web1, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_web_1", Platform: "web",
	})
	if err != nil {
		t.Fatalf("web1 login failed: %v", err)
	}
	// Ensure deterministic timestamp ordering for quota eviction.
	sessStore.mu.Lock()
	sessStore.sessions[web1.SessionID].LastActiveAtMs = 1000
	sessStore.mu.Unlock()

	web2, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_web_2", Platform: "web",
	})
	if err != nil {
		t.Fatalf("web2 login failed: %v", err)
	}
	sessStore.mu.Lock()
	sessStore.sessions[web2.SessionID].LastActiveAtMs = 2000
	sessStore.mu.Unlock()

	web3, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_web_3", Platform: "web",
	})
	if err != nil {
		t.Fatalf("web3 login failed: %v", err)
	}
	if len(web3.ActiveSessions) != 4 {
		t.Fatalf("expected 4 active sessions (win1+and1+web2+web3), got %d", len(web3.ActiveSessions))
	}
	_, err = srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: web1.AccessToken})
	assertErrCode(t, err, errs.KickOffMeetingError)
	if _, err := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: web2.AccessToken}); err != nil {
		t.Fatalf("expected web2 session undisturbed, got %v", err)
	}

	// 3. Second Windows device kicks win1, leaves Android & Web intact.
	win2, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account:    "10000",
		Password:   "123456",
		DeviceID:   "dev_win_2",
		DeviceName: "WinLaptop",
		Platform:   "windows",
	})
	if err != nil {
		t.Fatalf("win2 login failed: %v", err)
	}
	if len(win2.ActiveSessions) != 4 {
		t.Fatalf("expected win2 + and1 + web2 + web3 active (4), got %d", len(win2.ActiveSessions))
	}
	_, err = srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: win1.AccessToken})
	assertErrCode(t, err, errs.KickOffMeetingError)
	if _, err := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: and1.AccessToken}); err != nil {
		t.Fatalf("expected Android session undisturbed after Desktop kick, got %v", err)
	}

	// 4. Rotate Android RT1 -> RT2; repeating RT1 inside 60s grace returns identical RT2/AT2.
	rot1, err := srv.RefreshToken(ctx, &dto.RefreshTokenReq{
		RefreshToken: and1.RefreshToken,
		DeviceID:     "dev_and_1",
		Platform:     "android",
	})
	if err != nil || rot1.TokenVersion != 2 || rot1.RefreshToken == and1.RefreshToken {
		t.Fatalf("first rotation failed: err=%v resp=%+v", err, rot1)
	}
	graceRetry, err := srv.RefreshToken(ctx, &dto.RefreshTokenReq{
		RefreshToken: and1.RefreshToken,
		DeviceID:     "dev_and_1",
		Platform:     "android",
	})
	if err != nil || graceRetry.RefreshToken != rot1.RefreshToken || graceRetry.AccessToken != rot1.AccessToken {
		t.Fatalf("expected identical tokens inside 60s grace window, got err=%v resp=%+v", err, graceRetry)
	}

	// 5. Expire grace while CurrentVerAcked == false (lost response recovery): allows safe recovery rotation to ver=3.
	sessStore.mu.Lock()
	sessStore.sessions[and1.SessionID].GraceUntilMs = time.Now().Add(-time.Minute).UnixMilli()
	delete(sessStore.grace, jwt.HashRefreshToken(and1.RefreshToken))
	sessStore.mu.Unlock()

	recovered, err := srv.RefreshToken(ctx, &dto.RefreshTokenReq{
		RefreshToken: and1.RefreshToken,
		DeviceID:     "dev_and_1",
		Platform:     "android",
	})
	if err != nil || recovered.TokenVersion != 3 {
		t.Fatalf("expected unacked recovery rotation to v3, got err=%v resp=%+v", err, recovered)
	}

	// 6. Using AT3 marks CurrentVerAcked=true; afterward reusing old RT2 outside grace triggers reuse defense.
	if _, err := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: recovered.AccessToken}); err != nil {
		t.Fatalf("ValidateAccessToken AT3 failed: %v", err)
	}
	sessStore.mu.Lock()
	sessStore.sessions[and1.SessionID].GraceUntilMs = time.Now().Add(-time.Minute).UnixMilli()
	delete(sessStore.grace, jwt.HashRefreshToken(rot1.RefreshToken))
	sessStore.mu.Unlock()

	_, reuseErr := srv.RefreshToken(ctx, &dto.RefreshTokenReq{
		RefreshToken: rot1.RefreshToken,
		DeviceID:     "dev_and_1",
		Platform:     "android",
	})
	assertErrCode(t, reuseErr, errs.RefreshTokenReuseError)
	_, errAfterReuse := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: recovered.AccessToken})
	assertErrCode(t, errAfterReuse, errs.RefreshTokenReuseError)
	srv.notifyWG.Wait()
}

func TestChangePasswordRevokesAllSessionsAndDisabledAccountRejection(t *testing.T) {
	ctx := context.Background()
	srv, _, sessStore, _, _ := newTestAuthService(t)

	win, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_w", Platform: "windows",
	})
	if err != nil {
		t.Fatalf("win login failed: %v", err)
	}
	and, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_a", Platform: "android",
	})
	if err != nil {
		t.Fatalf("android login failed: %v", err)
	}

	// ChangePassword revokes ALL sessions (including initiator) and bumps auth_epoch.
	if _, err := srv.ChangePassword(userCtxWithOp("10000"), &dto.ChangePasswordReq{
		UserID:          "10000",
		CurrentPassword: "123456",
		Password:        "newpass1",
	}); err != nil {
		t.Fatalf("ChangePassword failed: %v", err)
	}
	if active, _ := sessStore.ListActiveByUserID(ctx, "10000"); len(active) != 0 {
		t.Fatalf("expected 0 active sessions after password change, got %d", len(active))
	}
	_, err = srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: win.AccessToken})
	assertErrCode(t, err, errs.PasswordChangedError)
	_, err = srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: and.AccessToken})
	assertErrCode(t, err, errs.PasswordChangedError)
	_, err = srv.RefreshToken(ctx, &dto.RefreshTokenReq{RefreshToken: win.RefreshToken, DeviceID: "dev_w", Platform: "windows"})
	assertErrCode(t, err, errs.PasswordChangedError)

	// Re-login with new password succeeds, then SetUserAccountStatus(Disabled) revokes all immediately.
	relogin, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "newpass1", DeviceID: "dev_w", Platform: "windows",
	})
	if err != nil {
		t.Fatalf("relogin failed: %v", err)
	}
	statusResp, err := srv.SetUserAccountStatus(ctx, &dto.SetUserAccountStatusReq{
		UserID: "10000",
		Status: model.UserStatusDisabled,
	})
	if err != nil || !statusResp.Updated || statusResp.KickedSessions != 1 {
		t.Fatalf("SetUserAccountStatus failed: resp=%+v err=%v", statusResp, err)
	}
	_, err = srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: relogin.AccessToken})
	assertErrCode(t, err, errs.AccountDisabledError)
	_, err = srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "newpass1", DeviceID: "dev_w", Platform: "windows",
	})
	assertErrCode(t, err, errs.AccountDisabledError)
	srv.notifyWG.Wait()
}

func TestBcryptOnlyRejectsMD5AndLogoutIDOR(t *testing.T) {
	srv, userStore, _, _, _ := newTestAuthService(t)
	legacyPass := "oldpass123"
	legacySalt := "LegacySalt000001"
	sum := md5.Sum([]byte(legacyPass + legacySalt))
	legacyHash := hex.EncodeToString(sum[:])

	bcryptHash, err := password.Hash("active123")
	if err != nil {
		t.Fatalf("hash bcrypt: %v", err)
	}
	if err := userStore.Create(context.Background(), []*model.User{
		{
			UserID:    "u_legacy",
			Account:   "acc_legacy",
			Nickname:  "Legacy",
			Password:  legacyHash,
			SaltValue: legacySalt,
			Status:    model.UserStatusActive,
		},
		{
			UserID:   "u_other",
			Account:  "acc_other",
			Nickname: "Other",
			Password: bcryptHash,
			Status:   model.UserStatusActive,
		},
	}); err != nil {
		t.Fatalf("seed legacy user: %v", err)
	}

	// MD5 digest must NEVER be accepted or silently upgraded.
	_, err = srv.LoginWithSession(context.Background(), &dto.LoginWithSessionReq{
		Account: "acc_legacy", Password: legacyPass, DeviceID: "dev_1", Platform: "windows",
	})
	assertErrCode(t, err, errs.PasswordErr)
	u, _ := userStore.GetByAccount(context.Background(), "acc_legacy")
	if u.Password != legacyHash {
		t.Fatal("legacy MD5 hash was unexpectedly mutated")
	}

	// Update to valid bcrypt password, then verify IDOR / validation guards.
	userStore.mu.Lock()
	userStore.byID["u_legacy"].Password = bcryptHash
	userStore.byID["u_legacy"].SaltValue = ""
	userStore.byAcc["acc_legacy"].Password = bcryptHash
	userStore.byAcc["acc_legacy"].SaltValue = ""
	userStore.mu.Unlock()

	ctx := userCtxWithOp("u_legacy")
	if _, err := srv.LogoutSession(ctx, &dto.LogoutSessionReq{UserID: "u_other", SessionID: "sess_any"}); !errs.IsCode(err, errs.NoPermissionError) {
		t.Fatalf("expected NoPermissionError for foreign logout, got %v", err)
	}
	if _, err := srv.LogoutSession(ctx, &dto.LogoutSessionReq{}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError for missing sessionID, got %v", err)
	}
	for _, req := range []dto.ChangePasswordReq{
		{UserID: "u_other", Password: "updated999", CurrentPassword: "active123"},
		{Password: "short", CurrentPassword: "active123"},
		{Password: "      ", CurrentPassword: "active123"},
		{Password: "updated999"},
		{Password: "active123", CurrentPassword: "active123"},
		{UserID: "u_legacy", Password: "updated999", CurrentPassword: "wrong-password"},
	} {
		if _, err := srv.ChangePassword(ctx, &req); err == nil {
			t.Fatalf("invalid password change accepted: %+v", req)
		}
	}
	if _, err := srv.ChangePassword(ctx, &dto.ChangePasswordReq{
		UserID: "u_legacy", Password: "updated999", CurrentPassword: "active123",
	}); err != nil {
		t.Fatalf("valid ChangePassword failed: %v", err)
	}
	uAfter, _ := userStore.GetByAccount(context.Background(), "acc_legacy")
	if !password.Verify(uAfter.Password, "updated999") {
		t.Fatal("updated password failed bcrypt verification")
	}
	srv.notifyWG.Wait()
}

func TestAsyncKickNotificationsPreserveReqCtxAndSurviveCallerCancel(t *testing.T) {
	srv, _, _, rdb, cleaner := newTestAuthService(t)

	// Login win1 normally.
	win1, err := srv.LoginWithSession(context.Background(), &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_win_1", DeviceName: "Win1", Platform: "windows",
	})
	if err != nil {
		t.Fatalf("win1 login failed: %v", err)
	}
	srv.notifyWG.Wait()
	_ = rdb.drainKickedEvents(t, "10000")
	_ = rdb.drainDevicesChangedEvents(t, "10000")

	// Login win2 with an operation-scoped context that is canceled immediately upon return.
	reqCtx, cancel := context.WithCancel(reqctx.WithContext(context.Background(), reqctx.RequestContext{
		OperationID: "op-kick-async-1",
		UserID:      "10000",
		ClientIP:    "10.0.0.88",
	}))
	win2, err := srv.LoginWithSession(reqCtx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_win_2", DeviceName: "Win2", Platform: "windows",
	})
	cancel()
	if err != nil {
		t.Fatalf("win2 login failed: %v", err)
	}
	srv.notifyWG.Wait()

	kicked := rdb.drainKickedEvents(t, "10000")
	if len(kicked) != 1 || kicked[0].KeepSessionID != win2.SessionID ||
		len(kicked[0].TargetSessionIDs) != 1 || kicked[0].TargetSessionIDs[0] != win1.SessionID {
		t.Fatalf("unexpected kick event: %+v", kicked)
	}
	triggers := rdb.drainDevicesChangedEvents(t, "10000")
	if len(triggers) != 1 || triggers[0] != "login" {
		t.Fatalf("unexpected devices_changed triggers: %v", triggers)
	}

	calls := cleaner.snapshotCalls()
	if len(calls) != 1 {
		t.Fatalf("expected 1 CleanPreviousMeetings call, got %d", len(calls))
	}
	if calls[0].ctxErr != nil {
		t.Fatalf("expected async CleanPreviousMeetings ctx to survive caller cancel, got %v", calls[0].ctxErr)
	}
	if calls[0].reqCtx.OperationID != "op-kick-async-1" || calls[0].req.ReasonCode != dto.KickOffDuplicatedLogin {
		t.Fatalf("unexpected cleaner call metadata: %+v", calls[0])
	}
	if len(calls[0].targetSID) != 1 || calls[0].targetSID[0] != win1.SessionID ||
		len(calls[0].targetDID) != 1 || calls[0].targetDID[0] != "dev_win_1" {
		t.Fatalf("expected target session/device IDs preserved in ctx, got %+v", calls[0])
	}

	// LogoutSession reads SessionID from reqctx when req.SessionID is empty.
	logoutCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{
		OperationID: "op-logout-ctx",
		UserID:      "10000",
		SessionID:   win2.SessionID,
	})
	resp, err := srv.LogoutSession(logoutCtx, &dto.LogoutSessionReq{})
	if err != nil || !resp.Revoked {
		t.Fatalf("LogoutSession via reqctx failed: resp=%+v err=%v", resp, err)
	}
	srv.notifyWG.Wait()
	_, err = srv.ValidateAccessToken(context.Background(), &dto.ValidateAccessTokenReq{Token: win2.AccessToken})
	assertErrCode(t, err, errs.SessionRevokedError)
}

func TestConcurrentGroupLoginAndRefreshSharesGraceAndHonorsCancel(t *testing.T) {
	srv, users, store, _, _ := newTestAuthService(t)
	ctx := context.Background()
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, device := range []string{"dev1", "dev2"} {
		go func(d string) {
			<-start
			_, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
				Account: "10000", Password: "123456", DeviceID: d, Platform: "windows",
			})
			results <- err
		}(device)
	}
	close(start)
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	srv.notifyWG.Wait()
	active, err := store.ListActiveByUserID(ctx, "10000")
	if err != nil || len(active) != 1 {
		t.Fatalf("expected 1 active desktop session, got %d (err=%v)", len(active), err)
	}

	login, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev", Platform: "android",
	})
	if err != nil {
		t.Fatal(err)
	}
	req := &dto.RefreshTokenReq{RefreshToken: login.RefreshToken, DeviceID: "dev", Platform: "android"}

	// Concurrent refresh shares rotation result.
	startRefresh := make(chan struct{})
	type refreshResult struct {
		p   *dto.RefreshTokenResp
		err error
	}
	done := make(chan refreshResult, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-startRefresh
			p, err := srv.RefreshToken(ctx, req)
			done <- refreshResult{p, err}
		}()
	}
	close(startRefresh)
	a, b := <-done, <-done
	if a.err != nil || b.err != nil || a.p.RefreshToken != b.p.RefreshToken || a.p.TokenVersion != 2 {
		t.Fatalf("concurrent refresh did not return same rotation: a=%+v(%v) b=%+v(%v)", a.p, a.err, b.p, b.err)
	}

	// AckSessionVersion marks CurrentVerAcked=true.
	ackResp, err := srv.AckSessionVersion(ctx, &dto.AckSessionVersionReq{
		SessionID: login.SessionID, TokenVersion: 2,
	})
	if err != nil || !ackResp.Ok {
		t.Fatalf("AckSessionVersion failed: resp=%+v err=%v", ackResp, err)
	}

	// Verify AuthEpoch change rejects refresh even inside grace.
	users.mu.Lock()
	users.byID["10000"].AuthEpoch++
	users.mu.Unlock()
	if _, err := srv.RefreshToken(ctx, &dto.RefreshTokenReq{
		RefreshToken: a.p.RefreshToken, DeviceID: "dev", Platform: "android",
	}); !errs.IsCode(err, errs.PasswordChangedError) {
		t.Fatalf("expected PasswordChangedError across changed epoch, got %v", err)
	}

	// Canceled context waiting on held lock honors context cancellation.
	ok, err := store.AcquireRefreshLock(ctx, login.SessionID, "held", time.Second)
	if !ok || err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := srv.RefreshToken(cancelled, &dto.RefreshTokenReq{
		RefreshToken: a.p.RefreshToken, DeviceID: "dev", Platform: "android",
	}); err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	srv.notifyWG.Wait()
}

func TestRevokeSessionListSessionsAndLegacyGuards(t *testing.T) {
	ctx := context.Background()
	srv, _, store, rdb, _ := newTestAuthService(t)

	winLogin, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_win", DeviceName: "Win", Platform: "windows",
	})
	if err != nil {
		t.Fatal(err)
	}
	andLogin, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_and", DeviceName: "Android", Platform: "android",
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.notifyWG.Wait()
	_ = rdb.drainKickedEvents(t, "10000")

	// ListUserSessions reads CurrentSessionID from reqctx when empty.
	listCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "10000", SessionID: winLogin.SessionID})
	listed, err := srv.ListUserSessions(listCtx, &dto.ListUserSessionsReq{})
	if err != nil || len(listed.Sessions) != 2 || !listed.Sessions[0].IsCurrent || listed.Sessions[0].SessionID != winLogin.SessionID {
		t.Fatalf("unexpected ListUserSessions resp: %+v err=%v", listed, err)
	}

	// Self-revoke emits valid session.kicked event.
	revSelf, err := srv.RevokeSession(userCtxWithOp("10000"), &dto.RevokeSessionReq{
		UserID: "10000", TargetSessionID: winLogin.SessionID,
	})
	if err != nil || !revSelf.Revoked {
		t.Fatalf("self RevokeSession failed: resp=%+v err=%v", revSelf, err)
	}
	srv.notifyWG.Wait()
	kickedSelf := rdb.drainKickedEvents(t, "10000")
	if len(kickedSelf) != 1 || kickedSelf[0].KeepSessionID != "" ||
		len(kickedSelf[0].TargetSessionIDs) != 1 || kickedSelf[0].TargetSessionIDs[0] != winLogin.SessionID {
		t.Fatalf("unexpected self-revoke kick event: %+v", kickedSelf)
	}
	_, err = srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: winLogin.AccessToken})
	assertErrCode(t, err, errs.SessionRevokedError)
	if _, err := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: andLogin.AccessToken}); err != nil {
		t.Fatalf("android session should remain valid: %v", err)
	}

	// Retired legacy sessions & missing session store guards.
	nowMs := time.Now().UnixMilli()
	futureExpMs := nowMs + int64(time.Hour/time.Millisecond)
	legacySess := &model.UserSession{
		SessionID:         "sess_legacy",
		UserID:            "10000",
		DeviceID:          "legacy_win_01",
		Platform:          "windows",
		PlatformGroup:     "desktop",
		LegacySingleToken: true,
		RefreshTokenHash:  jwt.HashRefreshToken("rt_legacy"),
		TokenVersion:      1,
		CurrentVerAcked:   true,
		UserAuthEpoch:     0,
		Status:            model.SessionStatusActive,
		ExpiresAtMs:       futureExpMs,
		ExpireAt:          time.UnixMilli(futureExpMs),
	}
	if err := store.Create(ctx, legacySess, time.Hour); err != nil {
		t.Fatal(err)
	}
	legAT, _, _, err := srv.jwt.CreateAccessToken(jwt.AccessClaims{
		UserID: "10000", SessionID: legacySess.SessionID, DeviceID: legacySess.DeviceID,
		Platform: legacySess.Platform, PlatformGroup: legacySess.PlatformGroup, TokenVersion: 1,
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	_, err = srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: legAT})
	assertErrCode(t, err, errs.SessionRevokedError)

	// RevokeAllUserSessions revokes remaining sessions.
	revAll, err := srv.RevokeAllUserSessions(ctx, &dto.RevokeAllUserSessionsReq{UserID: "10000", BumpEpoch: true})
	if err != nil || revAll.KickedSessions < 1 {
		t.Fatalf("RevokeAllUserSessions failed: resp=%+v err=%v", revAll, err)
	}
	srv.notifyWG.Wait()

	// Nil session store must refuse LoginWithSession.
	noSessSvc, err := New(Dependencies{
		Users: srv.users,
		JWT:   srv.jwt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := noSessSvc.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_x",
	}); !errs.IsCode(err, errs.ServerInternalError) {
		t.Fatalf("expected ServerInternalError when SessionStore is nil, got %v", err)
	}
}

func TestValidateSessionLivenessAcrossMultipleTokenRotations(t *testing.T) {
	ctx := context.Background()
	srv, _, _, _, _ := newTestAuthService(t)

	login, err := srv.LoginWithSession(ctx, &dto.LoginWithSessionReq{
		Account: "10000", Password: "123456", DeviceID: "dev_ws", DeviceName: "WinWS", Platform: "windows",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Rotate refresh token twice so initial login.AccessToken (v1) is superseded by v3.
	rot1, err := srv.RefreshToken(ctx, &dto.RefreshTokenReq{
		RefreshToken: login.RefreshToken, DeviceID: "dev_ws", Platform: "windows",
	})
	if err != nil {
		t.Fatal(err)
	}
	rot2, err := srv.RefreshToken(ctx, &dto.RefreshTokenReq{
		RefreshToken: rot1.RefreshToken, DeviceID: "dev_ws", Platform: "windows",
	})
	if err != nil {
		t.Fatal(err)
	}
	if rot2.TokenVersion != 3 {
		t.Fatalf("TokenVersion = %d, want 3", rot2.TokenVersion)
	}

	// Initial handshake JWT v1 is now rejected by ValidateAccessToken, but ValidateSessionLiveness succeeds.
	if _, err := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: login.AccessToken}); !errs.IsCode(err, errs.SessionRevokedError) {
		t.Fatalf("expected superseded v1 token rejected by ValidateAccessToken, got %v", err)
	}
	if err := srv.ValidateSessionLiveness(ctx, "10000", login.SessionID); err != nil {
		t.Fatalf("expected active session liveness to succeed across rotations, got %v", err)
	}

	// After logout, ValidateSessionLiveness rejects with SessionRevokedError.
	if _, err := srv.LogoutSession(ctx, &dto.LogoutSessionReq{UserID: "10000", SessionID: login.SessionID}); err != nil {
		t.Fatal(err)
	}
	srv.notifyWG.Wait()
	if err := srv.ValidateSessionLiveness(ctx, "10000", login.SessionID); !errs.IsCode(err, errs.SessionRevokedError) {
		t.Fatalf("expected revoked session liveness to return SessionRevokedError, got %v", err)
	}
}

func TestGuestLoginRefreshValidateAndLogoutWithoutUserRecord(t *testing.T) {
	ctx := context.Background()
	srv, _, _, _, _ := newTestAuthService(t)

	guest, err := srv.GuestLoginWithSession(ctx, &dto.GuestLoginReq{
		Nickname:   "  访客_测试\x00  ",
		DeviceID:   "dev_guest_mobile_1",
		DeviceName: "Pixel 9",
		Platform:   "android",
		AppVersion: "1.0.1",
	})
	if err != nil {
		t.Fatalf("GuestLoginWithSession failed: %v", err)
	}
	if !guest.IsGuest || !model.IsGuestUserID(guest.UserID) {
		t.Fatalf("expected guest session identity, got userID=%q isGuest=%v", guest.UserID, guest.IsGuest)
	}
	if guest.Nickname != "访客_测试" {
		t.Fatalf("Nickname = %q, want 访客_测试", guest.Nickname)
	}

	val, err := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: guest.AccessToken})
	if err != nil {
		t.Fatalf("ValidateAccessToken for guest failed: %v", err)
	}
	if !val.IsGuest || val.UserID != guest.UserID || val.Nickname != "访客_测试" {
		t.Fatalf("unexpected guest ValidateAccessTokenResp: %+v", val)
	}
	if err := srv.ValidateSessionLiveness(ctx, guest.UserID, guest.SessionID); err != nil {
		t.Fatalf("ValidateSessionLiveness for guest failed: %v", err)
	}

	rot, err := srv.RefreshToken(ctx, &dto.RefreshTokenReq{
		RefreshToken: guest.RefreshToken,
		DeviceID:     "dev_guest_mobile_1",
		Platform:     "android",
	})
	if err != nil {
		t.Fatalf("RefreshToken for guest failed: %v", err)
	}
	if rot.TokenVersion != 2 || rot.AccessToken == "" {
		t.Fatalf("unexpected guest refresh resp: %+v", rot)
	}
	val2, err := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: rot.AccessToken})
	if err != nil || !val2.IsGuest || val2.TokenVersion != 2 {
		t.Fatalf("ValidateAccessToken after guest refresh failed: resp=%+v err=%v", val2, err)
	}

	if _, err := srv.LogoutSession(ctx, &dto.LogoutSessionReq{
		UserID:    guest.UserID,
		SessionID: guest.SessionID,
	}); err != nil {
		t.Fatalf("LogoutSession for guest failed: %v", err)
	}
	srv.notifyWG.Wait()
	if _, err := srv.ValidateAccessToken(ctx, &dto.ValidateAccessTokenReq{Token: rot.AccessToken}); !errs.IsCode(err, errs.SessionRevokedError) {
		t.Fatalf("expected SessionRevokedError after guest logout, got %v", err)
	}
}
