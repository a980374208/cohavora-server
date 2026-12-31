// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/bson"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/repo/store"
	orgsvc "github.com/a980374208/cohavora-server/internal/service/org"
	"github.com/a980374208/cohavora-server/internal/transport/adminhttp"
	"github.com/a980374208/cohavora-server/internal/transport/publichttp"
	"github.com/a980374208/cohavora-server/internal/wire/meetingnotify"
)

func reserveFreePorts(t *testing.T, count int) []int {
	t.Helper()
	ports := make([]int, 0, count)
	seen := make(map[int]bool, count)
	for len(ports) < count {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve free port: %v", err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()
		if !seen[port] {
			seen[port] = true
			ports = append(ports, port)
		}
	}
	return ports
}

type testEnvelope struct {
	ErrCode int             `json:"errCode"`
	ErrMsg  string          `json:"errMsg"`
	Data    json.RawMessage `json:"data"`
}

func httpDoJSON(t *testing.T, client *http.Client, method, url string, body any, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, url, err)
	}
	return resp, raw
}

func wiringRuntimeConfig(t *testing.T) *config.Config {
	t.Helper()
	ports := reserveFreePorts(t, 4)
	return &config.Config{
		Server: config.ServerConfig{
			Public: config.ListenerConfig{ListenIP: "127.0.0.1", Port: ports[0]},
			Admin:  config.AdminListenerConfig{ListenIP: "127.0.0.1", Port: ports[1], OrgFounders: []string{"alice"}},
			Metrics: config.MetricsConfig{
				ListenIP: "127.0.0.1",
				Port:     ports[2],
			},
		},
		Auth: config.AuthConfig{
			PublicToken: config.TokenConfig{Secret: "wiring-test-public-jwt-secret-key-32-bytes!"},
			AdminToken:  config.TokenConfig{Secret: "wiring-test-admin-jwt-secret-key-32-bytes!!"},
		},
		Mongo: config.MongoConfig{Address: []string{"127.0.0.1:27017"}, Database: "openmeeting_v1"},
		Redis: config.RedisConfig{Address: []string{"127.0.0.1:16379"}},
		LiveKit: config.LiveKitConfig{
			URL:          []string{fmt.Sprintf("ws://127.0.0.1:%d", ports[3])},
			InnerURL:     "http://127.0.0.1:17883",
			SignalListen: fmt.Sprintf("127.0.0.1:%d", ports[3]),
			APIKey:       "APIWiringKey",
			APISecret:    "WiringLiveKitSecret0123456789abcdef",
		},
	}
}

type startupDeliveryDB struct {
	repo.DirectMessageDB
	scanned chan struct{}
}

func (d *startupDeliveryDB) ListPendingDmMessages(ctx context.Context, after string, limit int64) ([]*model.DmMessage, error) {
	rows, err := d.DirectMessageDB.ListPendingDmMessages(ctx, after, limit)
	if err == nil && after == "" && limit > 0 {
		select {
		case d.scanned <- struct{}{}:
		default:
		}
	}
	return rows, err
}

func TestBuildRuntimeEndToEndWiringAndFlows(t *testing.T) {
	dms := &startupDeliveryDB{DirectMessageDB: store.NewMemoryDirectMessageDB(), scanned: make(chan struct{}, 1)}
	rdb := startWiringMiniRedis(t)
	users := newMemUserStore()
	meetings := newMemMeetingStore()
	contacts := newMemContactDB()
	sessions := newMemSessionStore()
	pushTokens := &memPushTokenDB{}
	rtc := newMemMeetingRTC()
	orgJournal := &memOrgJournalStore{
		pending: &orgsvc.OrgWritePlan{
			RequestKey: "startup-recovery-1",
			Version:    42,
			Replace:    true,
			Departments: []*model.OrgDepartment{
				{DeptID: "dept_root", DeptCode: "D001", Name: "Engineering", SortOrder: 1},
			},
		},
	}

	cfg := wiringRuntimeConfig(t)
	reg := metrics.NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rt, err := BuildRuntimeWithDeps(ctx, cfg, "all", zap.NewNop(), reg, RuntimeDeps{
		Users:            users,
		Meetings:         meetings,
		Contacts:         contacts,
		DirectMessages:   dms,
		PushTokens:       pushTokens,
		Sessions:         sessions,
		OrgPages:         &memOrgPageStore{},
		OrgJournal:       orgJournal,
		RedisRaw:         rdb,
		RTC:              rtc,
		Admission:        rtc,
		ReadinessCheck:   func(context.Context) error { return nil },
		PatrolInterval:   50 * time.Millisecond,
		SkipMongoConnect: true,
		SkipRedisConnect: true,
	})
	if err != nil {
		t.Fatalf("BuildRuntimeWithDeps failed: %v", err)
	}

	// Verify startup WAL recovery executed before serving traffic.
	if orgJournal.pending != nil {
		t.Fatal("expected pending org WAL plan to be recovered and cleared during startup")
	}
	depts, treeVer, err := contacts.ListDepartments(ctx)
	if err != nil || len(depts) != 1 || depts[0].Name != "Engineering" || treeVer != 42 {
		t.Fatalf("unexpected recovered org state: depts=%+v treeVer=%d err=%v", depts, treeVer, err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- rt.Start(ctx)
	}()
	<-rt.Ready()
	defer func() {
		cancel()
		if sErr := <-errCh; sErr != nil {
			t.Fatalf("Runtime.Start exited with error: %v", sErr)
		}
	}()

	select {
	case <-dms.scanned:
	case <-time.After(5 * time.Second):
		t.Fatal("startup did not scan for pending direct message deliveries")
	}

	pubBase := "http://" + rt.PublicAddr()
	admBase := "http://" + rt.AdminAddr()
	metBase := "http://" + rt.MetricsAddr()
	sigBase := "http://" + rt.SignalAddr()
	client := &http.Client{Timeout: 5 * time.Second}

	// 1. Probes + signal CORS/401 + metrics baseline.
	for _, probe := range []string{"/healthz", "/readyz"} {
		resp, raw := httpDoJSON(t, client, http.MethodGet, pubBase+probe, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d body=%s", probe, resp.StatusCode, raw)
		}
	}
	optResp, _ := httpDoJSON(t, client, http.MethodOptions, sigBase+"/rtc/v1/validate", nil, nil)
	if optResp.StatusCode != http.StatusNoContent {
		t.Fatalf("OPTIONS /rtc/v1/validate = %d, want 204", optResp.StatusCode)
	}
	sigUnauth, _ := httpDoJSON(t, client, http.MethodGet, sigBase+"/rtc/v1", nil, nil)
	if sigUnauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /rtc/v1 unauthenticated = %d, want 401", sigUnauth.StatusCode)
	}

	// 2. Unauthenticated WS, Meeting & Admin guardrails.
	wsResp, _ := httpDoJSON(t, client, http.MethodGet, pubBase+"/ws/events", nil, nil)
	if wsResp.StatusCode != http.StatusUnauthorized || wsResp.Header.Get("X-Api-Status-Code") == "" {
		t.Fatalf("GET /ws/events unauthenticated = %d X-Api-Status-Code=%q", wsResp.StatusCode, wsResp.Header.Get("X-Api-Status-Code"))
	}
	unauthMeetResp, unauthMeetRaw := httpDoJSON(t, client, http.MethodPost, pubBase+"/meeting/get_meetings", map[string]any{}, map[string]string{
		"operationID": "op-unauth-meet",
	})
	var unauthMeetEnv testEnvelope
	_ = json.Unmarshal(unauthMeetRaw, &unauthMeetEnv)
	if unauthMeetResp.StatusCode >= http.StatusInternalServerError || unauthMeetEnv.ErrCode == 0 {
		t.Fatalf("POST /meeting/get_meetings unauthenticated failed: status=%d body=%s", unauthMeetResp.StatusCode, unauthMeetRaw)
	}
	admUnauth, raw := httpDoJSON(t, client, http.MethodGet, admBase+"/admin/me", nil, nil)
	if admUnauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /admin/me unauthenticated = %d body=%s", admUnauth.StatusCode, raw)
	}

	// 3. Self-service user registration via admin route + founder login + org overview.
	resp, raw := httpDoJSON(t, client, http.MethodPost, admBase+"/admin/user/register", map[string]any{
		"nickname": "Alice",
		"account":  "alice",
		"password": "secret-password-1",
	}, nil)
	var env testEnvelope
	_ = json.Unmarshal(raw, &env)
	if resp.StatusCode != http.StatusOK || env.ErrCode != 0 {
		t.Fatalf("POST /admin/user/register failed: status=%d body=%s", resp.StatusCode, raw)
	}

	resp, raw = httpDoJSON(t, client, http.MethodPost, admBase+"/admin/login", map[string]any{
		"account":  "alice",
		"password": "secret-password-1",
	}, nil)
	_ = json.Unmarshal(raw, &env)
	var admLogin dto.AdminLoginResp
	_ = json.Unmarshal(env.Data, &admLogin)
	if env.ErrCode != 0 || admLogin.AdminToken == "" {
		t.Fatalf("POST /admin/login failed: status=%d body=%s", resp.StatusCode, raw)
	}

	resp, raw = httpDoJSON(t, client, http.MethodGet, admBase+"/admin/me", nil, map[string]string{
		"token": admLogin.AdminToken,
	})
	_ = json.Unmarshal(raw, &env)
	var me dto.AdminMeResp
	_ = json.Unmarshal(env.Data, &me)
	if resp.StatusCode != http.StatusOK || env.ErrCode != 0 || me.Account != "alice" || me.FoundersCount != 1 {
		t.Fatalf("GET /admin/me failed: status=%d body=%s", resp.StatusCode, raw)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("GET /admin/me Cache-Control = %q, want no-store", cc)
	}

	// 4. Public login negative check (missing deviceID -> 1001) + real login.
	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/user/login", map[string]any{
		"account":  "alice",
		"password": "secret-password-1",
	}, map[string]string{"operationID": "op-missing-did"})
	_ = json.Unmarshal(raw, &env)
	if env.ErrCode != errs.ArgsError {
		t.Fatalf("login missing deviceID errCode = %d, want %d body=%s", env.ErrCode, errs.ArgsError, raw)
	}

	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/user/login", map[string]any{
		"account":  "alice",
		"password": "secret-password-1",
		"deviceID": "win-dev-1",
		"platform": "windows",
	}, map[string]string{"operationID": "op-login-1"})
	_ = json.Unmarshal(raw, &env)
	var loginResp dto.LoginWithSessionResp
	_ = json.Unmarshal(env.Data, &loginResp)
	if env.ErrCode != 0 || loginResp.AccessToken == "" || loginResp.RefreshToken == "" || loginResp.SessionID == "" {
		t.Fatalf("POST /user/login failed: %s", raw)
	}

	// 5. Authenticated /user/sessions.
	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/user/sessions", map[string]any{}, map[string]string{
		"operationID": "op-sess-1",
		"token":       loginResp.AccessToken,
	})
	_ = json.Unmarshal(raw, &env)
	var sessResp dto.ListUserSessionsResp
	_ = json.Unmarshal(env.Data, &sessResp)
	if env.ErrCode != 0 || len(sessResp.Sessions) != 1 || !sessResp.Sessions[0].IsCurrent {
		t.Fatalf("POST /user/sessions failed: %s", raw)
	}

	// 6. Book meeting with X-Meeting-E2EE-Required + GetMeetings + CreateImmediateMeeting + EndMeeting validation.
	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/meeting/book_meeting", map[string]any{
		"creatorUserID": loginResp.UserID,
		"creatorDefinedMeetingInfo": map[string]any{
			"title":           "Monolith Kickoff",
			"scheduledTime":   time.Now().Add(time.Hour).UnixMilli(),
			"meetingDuration": 3600,
			"hostUserID":      loginResp.UserID,
		},
	}, map[string]string{
		"operationID":              "op-book-1",
		"token":                    loginResp.AccessToken,
		"X-Meeting-E2EE-Required":  "true",
	})
	_ = json.Unmarshal(raw, &env)
	var bookResp dto.BookMeetingResp
	_ = json.Unmarshal(env.Data, &bookResp)
	if env.ErrCode != 0 || bookResp.E2EERequired == nil || !*bookResp.E2EERequired || bookResp.Detail == nil {
		t.Fatalf("POST /meeting/book_meeting failed: %s", raw)
	}

	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/meeting/get_meetings", map[string]any{
		"userID": loginResp.UserID,
		"status": []string{"Scheduled"},
	}, map[string]string{
		"operationID": "op-get-meetings-1",
		"token":       loginResp.AccessToken,
	})
	_ = json.Unmarshal(raw, &env)
	var listResp dto.GetMeetingsResp
	_ = json.Unmarshal(env.Data, &listResp)
	if env.ErrCode != 0 || len(listResp.MeetingDetails) != 1 {
		t.Fatalf("POST /meeting/get_meetings failed: %s", raw)
	}

	// EndMeeting without endType MUST fail with ArgsError 1001.
	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/meeting/end_meeting", map[string]any{
		"meetingID": bookResp.Detail.Info.SystemGenerated.MeetingID,
		"userID":    loginResp.UserID,
	}, map[string]string{
		"operationID": "op-end-missing",
		"token":       loginResp.AccessToken,
	})
	_ = json.Unmarshal(raw, &env)
	if env.ErrCode != errs.ArgsError {
		t.Fatalf("EndMeeting without endType errCode = %d, want %d (%s)", env.ErrCode, errs.ArgsError, raw)
	}

	// Create immediate meeting -> stream partial op -> end meeting cleanly.
	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/meeting/create_immediate_meeting", map[string]any{
		"creatorUserID": loginResp.UserID,
		"creatorDefinedMeetingInfo": map[string]any{
			"title":      "Live Meeting",
			"hostUserID": loginResp.UserID,
		},
	}, map[string]string{
		"operationID": "op-imm-1",
		"token":       loginResp.AccessToken,
	})
	_ = json.Unmarshal(raw, &env)
	var immResp dto.CreateImmediateMeetingResp
	_ = json.Unmarshal(env.Data, &immResp)
	if env.ErrCode != 0 || immResp.LiveKit == nil || immResp.Detail == nil {
		t.Fatalf("POST /meeting/create_immediate_meeting failed: %s", raw)
	}
	immID := immResp.Detail.Info.SystemGenerated.MeetingID

	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/meeting/set_personal_setting", map[string]any{
		"meetingID":         immID,
		"userID":            loginResp.UserID,
		"microphoneOnEntry": false,
	}, map[string]string{
		"operationID": "op-mute-mic",
		"token":       loginResp.AccessToken,
	})
	_ = json.Unmarshal(raw, &env)
	if env.ErrCode != 0 {
		t.Fatalf("POST /meeting/set_personal_setting failed: %s", raw)
	}
	if rtc.toggleCount("audio") != 1 || rtc.toggleCount("video") != 0 {
		t.Fatalf("expected only audio toggled, got audio=%d video=%d", rtc.toggleCount("audio"), rtc.toggleCount("video"))
	}

	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/meeting/end_meeting", map[string]any{
		"meetingID": immID,
		"userID":    loginResp.UserID,
		"endType":   1,
	}, map[string]string{
		"operationID": "op-end-1",
		"token":       loginResp.AccessToken,
	})
	_ = json.Unmarshal(raw, &env)
	if env.ErrCode != 0 {
		t.Fatalf("POST /meeting/end_meeting failed: %s", raw)
	}

	// 7. Refresh token rotation.
	_, raw = httpDoJSON(t, client, http.MethodPost, pubBase+"/user/refresh_token", map[string]any{
		"refreshToken": loginResp.RefreshToken,
		"deviceID":     "win-dev-1",
		"platform":     "windows",
	}, map[string]string{"operationID": "op-refresh-1"})
	_ = json.Unmarshal(raw, &env)
	var refResp dto.RefreshTokenResp
	_ = json.Unmarshal(env.Data, &refResp)
	if env.ErrCode != 0 || refResp.TokenVersion != 2 || refResp.AccessToken == "" {
		t.Fatalf("POST /user/refresh_token failed: %s", raw)
	}

	// 8. Prometheus /metrics verifies HTTP + business counters.
	mResp, mBody := httpDoJSON(t, client, http.MethodGet, metBase+"/metrics", nil, nil)
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d", mResp.StatusCode)
	}
	metricsText := string(mBody)
	for _, want := range []string{
		"cohavora_http_requests_total",
		"meeting_created_counter 2",
		"user_register_total 1",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("GET /metrics missing %q", want)
		}
	}

	// 9. Drive Phase 0 frozen black-box HTTP contract suite against the live monolith runtime.
	contractCmd := exec.Command("go", "test", "-v", "-count=1", "-run", "^TestLiveHTTPBlackBoxContract$", "../../tests/contract")
	contractCmd.Env = append(os.Environ(),
		"COHAVORA_CONTRACT_PUBLIC_URL="+pubBase,
		"COHAVORA_CONTRACT_ADMIN_URL="+admBase,
		"COHAVORA_CONTRACT_METRICS_URL="+metBase,
	)
	if out, cErr := contractCmd.CombinedOutput(); cErr != nil {
		t.Fatalf("live TestLiveHTTPBlackBoxContract failed: %v\n%s", cErr, string(out))
	} else if !strings.Contains(string(out), "PASS") || strings.Contains(string(out), "--- SKIP:") {
		t.Fatalf("unexpected live contract output:\n%s", string(out))
	}
}

func TestMountedRouteSurfaceCounts(t *testing.T) {
	gin.SetMode(gin.TestMode)
	pubEngine := gin.New()
	publichttp.RegisterRoutes(pubEngine, publichttp.RouterDeps{})
	if got := len(pubEngine.Routes()); got != 83 {
		t.Fatalf("public business route count = %d, want 83", got)
	}

	admEngine := gin.New()
	adminhttp.RegisterRoutes(admEngine, adminhttp.RouterDeps{})
	if got := len(admEngine.Routes()); got != 19 {
		t.Fatalf("admin route count = %d, want 19", got)
	}
}

func TestRunFullConfigBootAndGracefulShutdown(t *testing.T) {
	mongoAddr := startWiringMiniMongo(t)
	rdb := startWiringMiniRedis(t)
	redisAddr := rdb.(*goredis.Client).Options().Addr

	ports := reserveFreePorts(t, 4)
	cfgPath := filepath.Join(t.TempDir(), "server.yml")
	cfgYAML := fmt.Sprintf(`
server:
  public:
    listenIP: "127.0.0.1"
    port: %d
  admin:
    listenIP: "127.0.0.1"
    port: %d
  metrics:
    enable: true
    listenIP: "127.0.0.1"
    port: %d
auth:
  publicToken:
    secret: "boot-test-public-jwt-secret-key-32-bytes!!"
  adminToken:
    secret: "boot-test-admin-jwt-secret-key-32-bytes!!!"
mongo:
  address: [%q]
  database: "openmeeting_v1"
redis:
  address: [%q]
livekit:
  innerURL: "http://127.0.0.1:17883"
  signalListen: "127.0.0.1:%d"
  apiKey: "APIBootKey"
  apiSecret: "BootLiveKitSecret0123456789abcdef"
log:
  storageLocation: ""
  isStdout: false
`, ports[0], ports[1], ports[2], mongoAddr, redisAddr, ports[3])
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, []string{"-config", cfgPath, "-mode", "all"}, &stdout, &stderr)
	}()

	readyURL := fmt.Sprintf("http://127.0.0.1:%d/readyz", ports[0])
	deadline := time.Now().Add(4 * time.Second)
	readyOK := false
	client := &http.Client{Timeout: 300 * time.Millisecond}
	for time.Now().Before(deadline) {
		resp, err := client.Get(readyURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				readyOK = true
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	cancel()

	code := <-done
	if !readyOK {
		t.Fatalf("server never reached /readyz 200 before shutdown (exit=%d, stderr=%s)", code, stderr.String())
	}
	if code != 0 {
		t.Fatalf("run exited with code %d, stderr=%s", code, stderr.String())
	}
}

// --- Lightweight in-memory infrastructure doubles for full-stack wiring verification ---

type memUserStore struct {
	mu    sync.RWMutex
	seq   int64
	users map[string]*model.User
	byAcc map[string]string
}

func newMemUserStore() *memUserStore {
	return &memUserStore{
		seq:   9999,
		users: make(map[string]*model.User),
		byAcc: make(map[string]string),
	}
}

func cloneUser(u *model.User) *model.User {
	if u == nil {
		return nil
	}
	cp := *u
	cp.PrimaryDeptIDs = append([]string(nil), u.PrimaryDeptIDs...)
	cp.SearchTokens = append([]string(nil), u.SearchTokens...)
	return &cp
}

func (m *memUserStore) Create(_ context.Context, users []*model.User) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, u := range users {
		if _, exists := m.byAcc[u.Account]; exists {
			return errs.ErrRegisteredAlready.WrapMsg("duplicate account")
		}
		m.users[u.UserID] = cloneUser(u)
		m.byAcc[u.Account] = u.UserID
	}
	return nil
}

func (m *memUserStore) FindByUserIDs(_ context.Context, userIDs []string) ([]*model.User, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.User, 0, len(userIDs))
	for _, id := range userIDs {
		if u, ok := m.users[id]; ok {
			out = append(out, cloneUser(u))
		}
	}
	return out, nil
}

func (m *memUserStore) FindWithError(ctx context.Context, userIDs []string) ([]*model.User, error) {
	found, err := m.FindByUserIDs(ctx, userIDs)
	if err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	return found, nil
}

func (m *memUserStore) GetByAccount(_ context.Context, account string) (*model.User, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.byAcc[account]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	return cloneUser(m.users[id]), nil
}

func (m *memUserStore) FindByAccounts(_ context.Context, accounts []string) ([]*model.User, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.User, 0, len(accounts))
	for _, acc := range accounts {
		if id, ok := m.byAcc[acc]; ok {
			out = append(out, cloneUser(m.users[id]))
		}
	}
	return out, nil
}

func (m *memUserStore) TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error) {
	return m.GetByAccount(ctx, identifier)
}

func (m *memUserStore) SearchByPrefix(_ context.Context, _ string, _ string, _ []string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (m *memUserStore) ListAll(_ context.Context, _ string, _, _ int64) ([]*model.User, int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.User, 0, len(m.users))
	for _, u := range m.users {
		out = append(out, cloneUser(u))
	}
	return out, int64(len(out)), nil
}

func (m *memUserStore) UpdateProfile(_ context.Context, userID, _ string, fields map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	if v, ok := fields["nickname"].(string); ok {
		u.Nickname = v
	}
	if v, ok := fields["avatar_url"].(string); ok {
		u.AvatarURL = v
	}
	return nil
}

func (m *memUserStore) UpdatePassword(_ context.Context, userID, _, passwordHash string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	u.Password = passwordHash
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (m *memUserStore) IncrementAuthEpoch(_ context.Context, userID, _ string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (m *memUserStore) UpdateStatusAndBumpEpoch(_ context.Context, userID, _ string, status int32) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	u.Status = status
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (m *memUserStore) NextUserID(_ context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seq++
	return fmt.Sprintf("%08d", m.seq), nil
}

type memMeetingStore struct {
	mu       sync.RWMutex
	seq      int64
	meetings map[string]*model.MeetingInfo
}

func newMemMeetingStore() *memMeetingStore {
	return &memMeetingStore{meetings: make(map[string]*model.MeetingInfo)}
}

func cloneMeeting(m *model.MeetingInfo) *model.MeetingInfo {
	if m == nil {
		return nil
	}
	cp := *m
	if m.E2EERequired != nil {
		v := *m.E2EERequired
		cp.E2EERequired = &v
	}
	cp.RepeatDayOfWeek = append([]int32(nil), m.RepeatDayOfWeek...)
	cp.InviteeUserIDs = append([]string(nil), m.InviteeUserIDs...)
	return &cp
}

func (s *memMeetingStore) Create(_ context.Context, meetings []*model.MeetingInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range meetings {
		s.meetings[m.MeetingID] = cloneMeeting(m)
	}
	return nil
}

func (s *memMeetingStore) Delete(_ context.Context, meetingID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.meetings, meetingID)
	return nil
}

func (s *memMeetingStore) TakeWithError(_ context.Context, meetingID string) (*model.MeetingInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.meetings[meetingID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	return cloneMeeting(m), nil
}

func (s *memMeetingStore) TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	return s.TakeWithError(ctx, meetingID)
}

func (s *memMeetingStore) FindByMeetingIDs(_ context.Context, meetingIDs []string) ([]*model.MeetingInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*model.MeetingInfo, 0, len(meetingIDs))
	for _, id := range meetingIDs {
		if m, ok := s.meetings[id]; ok {
			out = append(out, cloneMeeting(m))
		}
	}
	return out, nil
}

func (s *memMeetingStore) FindByCreatorAndStatus(_ context.Context, creatorUserID string, statuses []string) ([]*model.MeetingInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*model.MeetingInfo
	for _, m := range s.meetings {
		if m.CreatorUserID == creatorUserID && (len(statuses) == 0 || containsStr(statuses, m.Status)) {
			out = append(out, cloneMeeting(m))
		}
	}
	return out, nil
}

func (s *memMeetingStore) FindVisibleMeetings(_ context.Context, userID string, statuses []string) ([]*model.MeetingInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*model.MeetingInfo
	for _, m := range s.meetings {
		if len(statuses) > 0 && !containsStr(statuses, m.Status) {
			continue
		}
		if m.CreatorUserID == userID || containsStr(m.InviteeUserIDs, userID) {
			out = append(out, cloneMeeting(m))
		}
	}
	return out, nil
}

func (s *memMeetingStore) FindByStatus(_ context.Context, statuses []string) ([]*model.MeetingInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*model.MeetingInfo
	for _, m := range s.meetings {
		if len(statuses) == 0 || containsStr(statuses, m.Status) {
			out = append(out, cloneMeeting(m))
		}
	}
	return out, nil
}

func (s *memMeetingStore) Update(_ context.Context, meetingID string, fields map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.meetings[meetingID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	if v, ok := fields["status"].(string); ok {
		m.Status = v
	}
	if v, ok := fields["setting"].(string); ok {
		m.Setting = v
	}
	return nil
}

func (s *memMeetingStore) UpdateIfStatus(_ context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.meetings[meetingID]
	if !ok || m.Status != expectedStatus {
		return false, nil
	}
	if v, ok := fields["status"].(string); ok {
		m.Status = v
	}
	if v, ok := fields["setting"].(string); ok {
		m.Setting = v
	}
	return true, nil
}

func (s *memMeetingStore) NextMeetingID(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	return fmt.Sprintf("%09d", 100000000+s.seq), nil
}

func containsStr(slice []string, target string) bool {
	for _, item := range slice {
		if item == target {
			return true
		}
	}
	return false
}

type memSessionStore struct {
	mu       sync.Mutex
	sessions map[string]*model.UserSession
}

func newMemSessionStore() *memSessionStore {
	return &memSessionStore{sessions: make(map[string]*model.UserSession)}
}

func cloneSess(s *model.UserSession) *model.UserSession {
	if s == nil {
		return nil
	}
	cp := *s
	return &cp
}

func (s *memSessionStore) Create(_ context.Context, session *model.UserSession, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions[session.SessionID] = cloneSess(session)
	return nil
}

func (s *memSessionStore) TakeBySessionID(_ context.Context, sessionID string) (*model.UserSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("session not found")
	}
	return cloneSess(sess), nil
}

func (s *memSessionStore) TakeByRefreshHash(_ context.Context, rtHash string) (*model.UserSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sess := range s.sessions {
		if sess.RefreshTokenHash == rtHash {
			return cloneSess(sess), nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("session not found")
}

func (s *memSessionStore) TakeByPrevRefreshHash(_ context.Context, prevRtHash string) (*model.UserSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sess := range s.sessions {
		if sess.PrevRefreshTokenHash == prevRtHash {
			return cloneSess(sess), nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("session not found")
}

func (s *memSessionStore) ListActiveByUserID(_ context.Context, userID string) ([]*model.UserSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.UserSession
	for _, sess := range s.sessions {
		if sess.UserID == userID && sess.Status == model.SessionStatusActive {
			out = append(out, cloneSess(sess))
		}
	}
	return out, nil
}

func (s *memSessionStore) ListActiveByUserAndGroup(_ context.Context, userID, platformGroup string) ([]*model.UserSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.UserSession
	for _, sess := range s.sessions {
		if sess.UserID == userID && sess.PlatformGroup == platformGroup && sess.Status == model.SessionStatusActive {
			out = append(out, cloneSess(sess))
		}
	}
	return out, nil
}

func (s *memSessionStore) CASRotateRefresh(
	_ context.Context,
	sessionID string,
	expectedVersion int64,
	expectedCurHash, newHash string,
	rotatedAtMs, graceUntilMs, newExpiresAtMs int64,
	newExpireAt time.Time,
	newAccessJTI string,
	unackedRotations int32,
	userAuthEpoch int64,
	clientIP string,
	_ time.Duration,
	_ int64,
) (*model.UserSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok || sess.TokenVersion != expectedVersion || sess.RefreshTokenHash != expectedCurHash {
		return nil, errs.ErrRefreshTokenInvalid.WrapMsg("refresh version conflict")
	}
	sess.PrevRefreshTokenHash = expectedCurHash
	sess.GraceUntilMs = graceUntilMs
	sess.RefreshTokenHash = newHash
	sess.TokenVersion++
	sess.CurrentVerAcked = false
	sess.UnackedRotations = unackedRotations
	sess.UserAuthEpoch = userAuthEpoch
	sess.AccessJTI = newAccessJTI
	sess.PrevRotatedAtMs = rotatedAtMs
	sess.LastActiveAtMs = rotatedAtMs
	sess.ExpiresAtMs = newExpiresAtMs
	sess.ExpireAt = newExpireAt
	if clientIP != "" {
		sess.LastIP = clientIP
	}
	return cloneSess(sess), nil
}

func (s *memSessionStore) MarkCurrentVerAcked(_ context.Context, sessionID string, tokenVersion int64, _ *repo.SessionCacheEntry, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess, ok := s.sessions[sessionID]; ok && sess.TokenVersion == tokenVersion {
		sess.CurrentVerAcked = true
		sess.UnackedRotations = 0
	}
	return nil
}

func (s *memSessionStore) RevokeBySessionIDs(_ context.Context, _ string, sessionIDs []string, reason string, revokedAtMs int64, expireAt time.Time, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range sessionIDs {
		if sess, ok := s.sessions[id]; ok {
			sess.Status = model.SessionStatusRevoked
			sess.RevokedReason = reason
			sess.RevokedAtMs = revokedAtMs
			sess.ExpireAt = expireAt
		}
	}
	return nil
}

func (s *memSessionStore) RevokeAllByUserID(_ context.Context, userID, reason string, revokedAtMs int64, expireAt time.Time, _ time.Duration) ([]*model.UserSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var revoked []*model.UserSession
	for _, sess := range s.sessions {
		if sess.UserID == userID && sess.Status == model.SessionStatusActive {
			sess.Status = model.SessionStatusRevoked
			sess.RevokedReason = reason
			sess.RevokedAtMs = revokedAtMs
			sess.ExpireAt = expireAt
			revoked = append(revoked, cloneSess(sess))
		}
	}
	return revoked, nil
}

func (s *memSessionStore) SyncSessionCache(context.Context, *model.UserSession, time.Duration, int64) error {
	return nil
}
func (s *memSessionStore) SyncUserEpochCache(context.Context, string, int64, int32, time.Duration) error {
	return nil
}
func (s *memSessionStore) SaveRefreshGrace(context.Context, string, *repo.RefreshGracePayload, time.Duration) error {
	return nil
}
func (s *memSessionStore) LoadRefreshGrace(context.Context, string) (*repo.RefreshGracePayload, error) {
	return nil, errs.ErrRecordNotFound.WrapMsg("grace miss")
}
func (s *memSessionStore) DeleteRefreshGrace(context.Context, string) error { return nil }
func (s *memSessionStore) AcquireRefreshLock(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}
func (s *memSessionStore) ReleaseRefreshLock(context.Context, string, string) error { return nil }

type memContactDB struct {
	mu          sync.Mutex
	depts       []*model.OrgDepartment
	members     []*model.UserDepartmentMember
	treeVersion int64
	orgCode     string
}

func newMemContactDB() *memContactDB {
	return &memContactDB{orgCode: "ORG001"}
}

func (c *memContactDB) ListDepartments(context.Context) ([]*model.OrgDepartment, int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*model.OrgDepartment, len(c.depts))
	copy(out, c.depts)
	return out, c.treeVersion, nil
}
func (c *memContactDB) GetDepartment(_ context.Context, deptID string) (*model.OrgDepartment, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, d := range c.depts {
		if d.DeptID == deptID {
			return d, nil
		}
	}
	return nil, errs.ErrDepartmentNotFound.WrapMsg("dept not found")
}
func (c *memContactDB) UpsertDepartment(_ context.Context, dept *model.OrgDepartment) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.depts = append(c.depts, dept)
	return nil
}
func (c *memContactDB) EnsureDepartmentPath(context.Context, string) ([]*model.OrgDepartment, error) {
	return nil, nil
}
func (c *memContactDB) SetUserDepartments(context.Context, string, []string, bool) error { return nil }
func (c *memContactDB) ListDepartmentMembers(context.Context, string, int64, int64) ([]*model.UserDepartmentMember, int64, error) {
	return nil, 0, nil
}
func (c *memContactDB) ListAllDepartmentMembers(context.Context) ([]*model.UserDepartmentMember, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*model.UserDepartmentMember, len(c.members))
	copy(out, c.members)
	return out, nil
}
func (c *memContactDB) ListUserDepartments(context.Context, string) ([]*model.UserDepartmentMember, error) {
	return nil, nil
}
func (c *memContactDB) ListUsersDepartments(context.Context, []string) (map[string][]*model.UserDepartmentMember, error) {
	return map[string][]*model.UserDepartmentMember{}, nil
}
func (c *memContactDB) ReplaceOrgSnapshot(_ context.Context, depts []*model.OrgDepartment, members []*model.UserDepartmentMember, ver int64) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.depts = append([]*model.OrgDepartment(nil), depts...)
	c.members = append([]*model.UserDepartmentMember(nil), members...)
	c.treeVersion = ver
	return ver, nil
}
func (c *memContactDB) BumpOrgTreeVersion(_ context.Context, minVer int64) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if minVer > c.treeVersion {
		c.treeVersion = minVer
	} else {
		c.treeVersion++
	}
	return c.treeVersion, nil
}
func (c *memContactDB) GetOrgTreeMemberCounts(context.Context) (bool, error) { return true, nil }
func (c *memContactDB) SetOrgTreeMemberCounts(context.Context, bool) error { return nil }
func (c *memContactDB) GetCrossDepartmentProfileDetails(context.Context) (bool, error) {
	return true, nil
}
func (c *memContactDB) SetCrossDepartmentProfileDetails(context.Context, bool) error { return nil }
func (c *memContactDB) GetOrgMemberVisibility(context.Context) (string, error) {
	return model.OrgMemberVisibilityAll, nil
}
func (c *memContactDB) SetOrgMemberVisibility(context.Context, string) error { return nil }
func (c *memContactDB) GetOrgCode(context.Context) (string, error) {
	return c.orgCode, nil
}
func (c *memContactDB) EnsureOrgCode(context.Context) (string, error) {
	return c.orgCode, nil
}
func (c *memContactDB) AllocateDeptCode(context.Context) (string, error)     { return "D002", nil }
func (c *memContactDB) AllocateEmployeeNo(context.Context) (string, error)   { return "E0001", nil }
func (c *memContactDB) CreateEmployeeRecord(context.Context, *model.OrgEmployeeRecord) error {
	return nil
}
func (c *memContactDB) UpdateActiveEmployeeRecord(context.Context, string, string, string, []string) error {
	return nil
}
func (c *memContactDB) MarkEmployeeRecordRemoved(context.Context, string, int64, string, string, string, []string) (int64, error) {
	return 0, nil
}
func (c *memContactDB) ListUserEmployeeRecords(context.Context, string) ([]*model.OrgEmployeeRecord, error) {
	return nil, nil
}
func (c *memContactDB) ListAllEmployeeRecords(context.Context) ([]*model.OrgEmployeeRecord, error) {
	return nil, nil
}
func (c *memContactDB) ListRelations(context.Context, string, int64) ([]*model.ContactRelation, error) {
	return nil, nil
}
func (c *memContactDB) GetRelation(context.Context, string, string) (*model.ContactRelation, error) {
	return nil, errs.ErrContactNotFound.Wrap()
}
func (c *memContactDB) EnsurePersonalContact(context.Context, string, string) (*model.ContactRelation, error) {
	return nil, nil
}
func (c *memContactDB) UpsertRelation(context.Context, *model.ContactRelation) error { return nil }
func (c *memContactDB) RemoveRelation(context.Context, string, string) error         { return nil }
func (c *memContactDB) IsBlocked(context.Context, string, string) (bool, error)      { return false, nil }
func (c *memContactDB) FindUsersBlockingViewer(context.Context, []string, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (c *memContactDB) ListGroups(context.Context, string) ([]*model.ContactGroup, error) {
	return nil, nil
}
func (c *memContactDB) UpsertGroup(context.Context, *model.ContactGroup) error { return nil }
func (c *memContactDB) DeleteGroup(context.Context, string, string) error      { return nil }
func (c *memContactDB) CreateRequest(context.Context, *model.ContactRequest) error {
	return nil
}
func (c *memContactDB) GetRequest(context.Context, string) (*model.ContactRequest, error) {
	return nil, errs.ErrContactRequestNotFound.Wrap()
}
func (c *memContactDB) FindPendingRequest(context.Context, string, string) (*model.ContactRequest, error) {
	return nil, errs.ErrContactRequestNotFound.Wrap()
}
func (c *memContactDB) UpdateRequestStatus(context.Context, string, int32, int32, int64) (bool, error) {
	return true, nil
}
func (c *memContactDB) ListRequests(context.Context, string, int64) ([]*model.ContactRequest, error) {
	return nil, nil
}

type memPushTokenDB struct{}

func (m *memPushTokenDB) Upsert(context.Context, *model.PushDeviceToken) error  { return nil }
func (m *memPushTokenDB) Delete(context.Context, string, string, string) error  { return nil }
func (m *memPushTokenDB) DeleteByUserID(context.Context, string) error          { return nil }
func (m *memPushTokenDB) DeleteByProviderToken(context.Context, string, string) error {
	return nil
}
func (m *memPushTokenDB) FindByUserID(context.Context, string) ([]*model.PushDeviceToken, error) {
	return nil, nil
}

type memOrgJournalStore struct {
	mu      sync.Mutex
	pending *orgsvc.OrgWritePlan
}

func (m *memOrgJournalStore) Pending(context.Context) (*orgsvc.OrgWritePlan, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pending, nil
}
func (m *memOrgJournalStore) Save(_ context.Context, plan *orgsvc.OrgWritePlan) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pending = plan
	return nil
}
func (m *memOrgJournalStore) Finish(context.Context, string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pending = nil
	return nil
}

type memOrgPageStore struct{}

func (m *memOrgPageStore) GetOverviewCounts(context.Context, []string) (*orgsvc.OrgOverviewCounts, error) {
	return &orgsvc.OrgOverviewCounts{}, nil
}
func (m *memOrgPageStore) QueryUsers(context.Context, *orgsvc.OrgUserPageQuery) (*orgsvc.OrgUsersQueryResp, error) {
	return &orgsvc.OrgUsersQueryResp{PageSize: 100}, nil
}
func (m *memOrgPageStore) QueryEmployeeRecords(context.Context, *orgsvc.OrgEmployeeRecordsQuery) (*orgsvc.OrgEmployeeRecordsResp, error) {
	return &orgsvc.OrgEmployeeRecordsResp{PageSize: 100}, nil
}

type memMeetingRTC struct {
	mu      sync.Mutex
	rooms   map[string]string
	members map[string][]string
	toggles map[string]int
}

func newMemMeetingRTC() *memMeetingRTC {
	return &memMeetingRTC{
		rooms:   make(map[string]string),
		members: make(map[string][]string),
		toggles: make(map[string]int),
	}
}

func (r *memMeetingRTC) toggleCount(mediaType string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.toggles[mediaType]
}

func (r *memMeetingRTC) GetJoinToken(_ context.Context, _, _ string, _ *dto.ParticipantMetaData, _ bool) (string, string, error) {
	return "lk-join-token", "ws://127.0.0.1:17880", nil
}
func (r *memMeetingRTC) GetJoinTokenWithGrant(_ context.Context, _, _ string, _ *dto.ParticipantMetaData, _ livekit.MediaPublishGrant) (string, string, error) {
	return "lk-join-token", "ws://127.0.0.1:17880", nil
}
func (r *memMeetingRTC) GetAgentJoinToken(context.Context, livekit.AgentTokenOptions) (string, string, int64, error) {
	return "lk-agent-token", "ws://127.0.0.1:17880", time.Now().Add(time.Minute).Unix(), nil
}
func (r *memMeetingRTC) ListOnlineAgents(context.Context, string) ([]livekit.OnlineAgentInfo, error) {
	return nil, nil
}
func (r *memMeetingRTC) CreateRoom(_ context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, _ *dto.ParticipantMetaData) (string, string, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	raw, _ := json.Marshal(roomMeta)
	r.rooms[roomID] = string(raw)
	r.members[roomID] = []string{identity}
	return "RM_" + roomID, "lk-host-token", "ws://127.0.0.1:17880", nil
}
func (r *memMeetingRTC) CreateRoomWithGrant(ctx context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, userMeta *dto.ParticipantMetaData, _ livekit.MediaPublishGrant) (string, string, string, error) {
	return r.CreateRoom(ctx, roomID, identity, roomMeta, userMeta)
}
func (r *memMeetingRTC) GetRoomData(_ context.Context, roomID string) (*dto.MeetingMetadata, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	raw, ok := r.rooms[roomID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("room not found")
	}
	var meta dto.MeetingMetadata
	_ = json.Unmarshal([]byte(raw), &meta)
	return &meta, nil
}
func (r *memMeetingRTC) GetAllRooms(context.Context) ([]*lklivekit.Room, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*lklivekit.Room, 0, len(r.rooms))
	for id, raw := range r.rooms {
		out = append(out, &lklivekit.Room{Name: id, Metadata: raw})
	}
	return out, nil
}
func (r *memMeetingRTC) GetRoom(_ context.Context, roomID string) (*lklivekit.Room, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	raw, ok := r.rooms[roomID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("room not found")
	}
	return &lklivekit.Room{Name: roomID, Metadata: raw}, nil
}
func (r *memMeetingRTC) RoomExists(_ context.Context, roomID string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.rooms[roomID]; !ok {
		return "", errs.ErrRecordNotFound.WrapMsg("room not found")
	}
	return "RM_" + roomID, nil
}
func (r *memMeetingRTC) UpdateMetadata(_ context.Context, info *dto.MeetingMetadata) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if info != nil && info.Detail != nil && info.Detail.Info != nil && info.Detail.Info.SystemGenerated != nil {
		raw, _ := json.Marshal(info)
		r.rooms[info.Detail.Info.SystemGenerated.MeetingID] = string(raw)
	}
	return nil
}
func (r *memMeetingRTC) CloseRoom(_ context.Context, roomID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.rooms, roomID)
	delete(r.members, roomID)
	return nil
}
func (r *memMeetingRTC) RemoveParticipant(context.Context, string, string) error { return nil }
func (r *memMeetingRTC) ToggleMediaStream(_ context.Context, _, _, mediaType string, _ bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.toggles[mediaType]++
	return nil
}
func (r *memMeetingRTC) UpdateParticipantPermission(context.Context, string, string, livekit.MediaPublishGrant) error {
	return nil
}
func (r *memMeetingRTC) MuteDisallowedParticipantTracks(context.Context, string, string, []lklivekit.TrackSource) error {
	return nil
}
func (r *memMeetingRTC) SendRoomData(context.Context, string, *[]string, *meetingnotify.NotifyMeetingData) error {
	return nil
}
func (r *memMeetingRTC) ListParticipants(_ context.Context, roomID string) ([]*lklivekit.ParticipantInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*lklivekit.ParticipantInfo
	for _, id := range r.members[roomID] {
		out = append(out, &lklivekit.ParticipantInfo{Identity: id})
	}
	return out, nil
}
func (r *memMeetingRTC) GetParticipantUserIDs(_ context.Context, roomID string) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.members[roomID]...), nil
}
func (r *memMeetingRTC) UpdateParticipantData(context.Context, *dto.ParticipantMetaData, string, string) error {
	return nil
}
func (r *memMeetingRTC) GetParticipantMetaData(context.Context, string, string) (*dto.ParticipantMetaData, error) {
	return &dto.ParticipantMetaData{UserInfo: &dto.UserInfo{}}, nil
}
func (r *memMeetingRTC) KickParticipant(context.Context, string, string) error { return nil }
func (r *memMeetingRTC) EvictParticipantSession(context.Context, string, string) error {
	return nil
}
func (r *memMeetingRTC) ClearParticipantBlock(context.Context, string, string) error { return nil }
func (r *memMeetingRTC) InvitationAdmissionVersion(context.Context, string, string) (string, error) {
	return "adm-v1", nil
}
func (r *memMeetingRTC) GetInvitedJoinToken(context.Context, string, string, *dto.ParticipantMetaData, string) (string, string, error) {
	return "lk-invited-token", "ws://127.0.0.1:17880", nil
}
func (r *memMeetingRTC) GetInvitedJoinTokenWithGrant(context.Context, string, string, *dto.ParticipantMetaData, string, livekit.MediaPublishGrant) (string, string, error) {
	return "lk-invited-token", "ws://127.0.0.1:17880", nil
}

// --- Minimal RESP2 Redis server for wiring tests ---

type wiringRedis struct {
	mu   sync.Mutex
	kv   map[string]string
	sets map[string]map[string]struct{}
	seq  int64
	ln   net.Listener
}

func startWiringMiniMongo(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen miniMongo: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	addr := ln.Addr().String()
	replyDoc, err := bson.Marshal(bson.D{
		{Key: "ismaster", Value: true},
		{Key: "helloOk", Value: true},
		{Key: "isWritablePrimary", Value: true},
		{Key: "setName", Value: "rs0"},
		{Key: "me", Value: addr},
		{Key: "hosts", Value: bson.A{addr}},
		{Key: "maxBsonObjectSize", Value: int32(16777216)},
		{Key: "maxMessageSizeBytes", Value: int32(48000000)},
		{Key: "maxWriteBatchSize", Value: int32(100000)},
		{Key: "minWireVersion", Value: int32(0)},
		{Key: "maxWireVersion", Value: int32(17)},
		{Key: "cursor", Value: bson.D{
			{Key: "id", Value: int64(0)},
			{Key: "ns", Value: "openmeeting_v1.cmd"},
			{Key: "firstBatch", Value: bson.A{}},
		}},
		{Key: "ok", Value: float64(1)},
	})
	if err != nil {
		t.Fatalf("marshal miniMongo reply: %v", err)
	}

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				hdr := make([]byte, 16)
				for {
					if _, err := io.ReadFull(c, hdr); err != nil {
						return
					}
					msgLen := int(binary.LittleEndian.Uint32(hdr[0:4]))
					reqID := binary.LittleEndian.Uint32(hdr[4:8])
					opCode := binary.LittleEndian.Uint32(hdr[12:16])
					if msgLen < 16 || msgLen > 4<<20 {
						return
					}
					if _, err := io.CopyN(io.Discard, c, int64(msgLen-16)); err != nil {
						return
					}
					if opCode == 2004 {
						total := 36 + len(replyDoc)
						out := make([]byte, total)
						binary.LittleEndian.PutUint32(out[0:4], uint32(total))
						binary.LittleEndian.PutUint32(out[4:8], 1)
						binary.LittleEndian.PutUint32(out[8:12], reqID)
						binary.LittleEndian.PutUint32(out[12:16], 1)
						binary.LittleEndian.PutUint32(out[32:36], 1)
						copy(out[36:], replyDoc)
						if _, err := c.Write(out); err != nil {
							return
						}
					} else {
						total := 21 + len(replyDoc)
						out := make([]byte, total)
						binary.LittleEndian.PutUint32(out[0:4], uint32(total))
						binary.LittleEndian.PutUint32(out[4:8], 1)
						binary.LittleEndian.PutUint32(out[8:12], reqID)
						binary.LittleEndian.PutUint32(out[12:16], 2013)
						copy(out[21:], replyDoc)
						if _, err := c.Write(out); err != nil {
							return
						}
					}
				}
			}(conn)
		}
	}()
	return ln.Addr().String()
}

func startWiringMiniRedis(t *testing.T) goredis.UniversalClient {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen miniRedis: %v", err)
	}
	srv := &wiringRedis{
		kv:   make(map[string]string),
		sets: make(map[string]map[string]struct{}),
		ln:   ln,
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.serveConn(conn)
		}
	}()
	rdb := goredis.NewClient(&goredis.Options{Addr: ln.Addr().String(), Protocol: 2})
	t.Cleanup(func() {
		_ = rdb.Close()
		_ = ln.Close()
	})
	return rdb
}

func (s *wiringRedis) serveConn(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		args, err := readWiringRESP(r)
		if err != nil || len(args) == 0 {
			return
		}
		cmd := strings.ToUpper(args[0])
		s.mu.Lock()
		switch cmd {
		case "HELLO":
			_, _ = w.WriteString("*2\r\n$5\r\nproto\r\n:2\r\n")
		case "PING":
			_, _ = w.WriteString("+PONG\r\n")
		case "CLIENT":
			_, _ = w.WriteString("+OK\r\n")
		case "SET":
			if len(args) >= 3 {
				s.kv[args[1]] = args[2]
			}
			_, _ = w.WriteString("+OK\r\n")
		case "SETNX":
			ok := 0
			if len(args) >= 3 {
				if _, exists := s.kv[args[1]]; !exists {
					s.kv[args[1]] = args[2]
					ok = 1
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", ok))
		case "GET":
			val, ok := s.kv[args[1]]
			if !ok {
				_, _ = w.WriteString("$-1\r\n")
			} else {
				_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val))
			}
		case "MGET":
			_, _ = w.WriteString(fmt.Sprintf("*%d\r\n", len(args)-1))
			for _, k := range args[1:] {
				if val, ok := s.kv[k]; ok {
					_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val))
				} else {
					_, _ = w.WriteString("$-1\r\n")
				}
			}
		case "DEL":
			cnt := 0
			for _, k := range args[1:] {
				if _, ok := s.kv[k]; ok {
					delete(s.kv, k)
					cnt++
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", cnt))
		case "EXISTS":
			cnt := 0
			for _, k := range args[1:] {
				if _, ok := s.kv[k]; ok {
					cnt++
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", cnt))
		case "INCR":
			var n int64
			if len(args) >= 2 {
				n, _ = strconv.ParseInt(s.kv[args[1]], 10, 64)
				n++
				s.kv[args[1]] = strconv.FormatInt(n, 10)
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", n))
		case "HSET", "HDEL":
			_, _ = w.WriteString(":1\r\n")
		case "HSETNX":
			_, _ = w.WriteString(":1\r\n")
		case "HGETALL":
			_, _ = w.WriteString("*0\r\n")
		case "HLEN":
			_, _ = w.WriteString(":0\r\n")
		case "SADD":
			added := 0
			if len(args) >= 3 {
				sm := s.sets[args[1]]
				if sm == nil {
					sm = make(map[string]struct{})
					s.sets[args[1]] = sm
				}
				for _, m := range args[2:] {
					if _, exists := sm[m]; !exists {
						sm[m] = struct{}{}
						added++
					}
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", added))
		case "SREM":
			removed := 0
			if sm := s.sets[args[1]]; sm != nil {
				for _, m := range args[2:] {
					if _, exists := sm[m]; exists {
						delete(sm, m)
						removed++
					}
				}
			}
			_, _ = w.WriteString(fmt.Sprintf(":%d\r\n", removed))
		case "SMEMBERS":
			sm := s.sets[args[1]]
			_, _ = w.WriteString(fmt.Sprintf("*%d\r\n", len(sm)))
			for m := range sm {
				_, _ = w.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(m), m))
			}
		case "PUBLISH":
			_, _ = w.WriteString(":0\r\n")
		case "ZADD", "ZREMRANGEBYRANK", "EXPIRE", "PEXPIRE":
			_, _ = w.WriteString(":1\r\n")
		case "EVALSHA", "EVAL":
			s.seq++
			_, _ = w.WriteString(":1\r\n")
		default:
			var _ = rand.Reader
			_, _ = w.WriteString("+OK\r\n")
		}
		s.mu.Unlock()
		_ = w.Flush()
	}
}

func readWiringRESP(r *bufio.Reader) ([]string, error) {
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

func TestBuildRuntimeFailsFastOnUnreachableInfraAndSignalMisconfig(t *testing.T) {
	closedPorts := reserveFreePorts(t, 6)
	baseCfg := func() *config.Config {
		return &config.Config{
			Server: config.ServerConfig{
				Public:  config.ListenerConfig{ListenIP: "127.0.0.1", Port: closedPorts[0]},
				Admin:   config.AdminListenerConfig{ListenIP: "127.0.0.1", Port: closedPorts[1], OrgFounders: []string{"alice"}},
				Metrics: config.MetricsConfig{ListenIP: "127.0.0.1", Port: closedPorts[2]},
			},
			Auth: config.AuthConfig{
				PublicToken: config.TokenConfig{Secret: "wiring-test-public-jwt-secret-key-32-bytes!"},
				AdminToken:  config.TokenConfig{Secret: "wiring-test-admin-jwt-secret-key-32-bytes!!"},
			},
			Mongo: config.MongoConfig{Address: []string{fmt.Sprintf("127.0.0.1:%d", closedPorts[4])}, Database: "openmeeting_v1"},
			Redis: config.RedisConfig{Address: []string{fmt.Sprintf("127.0.0.1:%d", closedPorts[5])}},
			LiveKit: config.LiveKitConfig{
				URL:          []string{fmt.Sprintf("ws://127.0.0.1:%d", closedPorts[3])},
				InnerURL:     "http://127.0.0.1:17883",
				SignalListen: fmt.Sprintf("127.0.0.1:%d", closedPorts[3]),
				APIKey:       "APIWiringKey",
				APISecret:    "WiringLiveKitSecret0123456789abcdef",
			},
		}
	}

	t.Run("unreachable_mongo", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
		defer cancel()
		_, err := BuildRuntimeWithDeps(ctx, baseCfg(), "all", zap.NewNop(), metrics.NewRegistry(), RuntimeDeps{
			SkipRedisConnect: true,
			SkipLiveKitInit:  true,
		})
		if err == nil || !strings.Contains(err.Error(), "mongo") {
			t.Fatalf("expected fail-fast mongo connectivity error, got %v", err)
		}
	})

	t.Run("unreachable_redis", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
		defer cancel()
		_, err := BuildRuntimeWithDeps(ctx, baseCfg(), "all", zap.NewNop(), metrics.NewRegistry(), RuntimeDeps{
			SkipMongoConnect: true,
			SkipLiveKitInit:  true,
		})
		if err == nil || !strings.Contains(err.Error(), "redis") {
			t.Fatalf("expected fail-fast redis connectivity error, got %v", err)
		}
	})

	t.Run("signal_proxy_without_redis", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
		defer cancel()
		_, err := BuildRuntimeWithDeps(ctx, baseCfg(), "all", zap.NewNop(), metrics.NewRegistry(), RuntimeDeps{
			SkipMongoConnect: true,
			SkipRedisConnect: true,
		})
		if err == nil || !strings.Contains(err.Error(), "signal proxy") {
			t.Fatalf("expected fail-fast livekit signal proxy error when redis is missing, got %v", err)
		}
	})
}
