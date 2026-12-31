// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package contract_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	jwtv5 "github.com/golang-jwt/jwt/v5"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	adminsvc "github.com/a980374208/cohavora-server/internal/service/admin"
	"github.com/a980374208/cohavora-server/internal/transport/adminhttp"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
	"github.com/a980374208/cohavora-server/internal/transport/publichttp"
)

type routeSpec struct {
	Method string
	Path   string
}

var publicBusinessRoutes = []routeSpec{
	// /user (12)
	{http.MethodPost, "/user/login"},
	{http.MethodPost, "/user/guest_login"},
	{http.MethodPost, "/user/refresh_token"},
	{http.MethodPost, "/user/sessions"},
	{http.MethodPost, "/user/revoke_session"},
	{http.MethodPost, "/user/get_users_info"},
	{http.MethodPost, "/user/update_user_password"},
	{http.MethodPost, "/user/logout"},
	{http.MethodPost, "/user/get_profile"},
	{http.MethodPost, "/user/update_profile"},
	{http.MethodPost, "/user/register_push_token"},
	{http.MethodPost, "/user/unregister_push_token"},

	// /directory (3)
	{http.MethodPost, "/directory/search"},
	{http.MethodPost, "/directory/get_org_tree"},
	{http.MethodPost, "/directory/get_dept_members"},

	// /contact (7)
	{http.MethodPost, "/contact/sync_snapshot"},
	{http.MethodPost, "/contact/upsert_relation"},
	{http.MethodPost, "/contact/remove_relation"},
	{http.MethodPost, "/contact/manage_group"},
	{http.MethodPost, "/contact/send_request"},
	{http.MethodPost, "/contact/handle_request"},
	{http.MethodPost, "/contact/list_requests"},

	// /call (5)
	{http.MethodPost, "/call/start"},
	{http.MethodPost, "/call/accept"},
	{http.MethodPost, "/call/reject"},
	{http.MethodPost, "/call/cancel"},
	{http.MethodPost, "/call/active"},

	// WS & Webhook (2)
	{http.MethodGet, "/ws/events"},
	{http.MethodPost, "/webhook/livekit"},

	// Desktop translation bundles (2)
	{http.MethodGet, "/downloads/i18n/manifest.json"},
	{http.MethodGet, "/downloads/i18n/:filename"},

	// /meeting (17)
	{http.MethodPost, "/meeting/book_meeting"},
	{http.MethodPost, "/meeting/create_immediate_meeting"},
	{http.MethodPost, "/meeting/join_meeting"},
	{http.MethodPost, "/meeting/get_meeting_token"},
	{http.MethodPost, "/meeting/request_agent_token"},
	{http.MethodPost, "/meeting/get_agent_status"},
	{http.MethodPost, "/meeting/update_meeting"},
	{http.MethodPost, "/meeting/get_meeting"},
	{http.MethodPost, "/meeting/get_meetings"},
	{http.MethodPost, "/meeting/leave_meeting"},
	{http.MethodPost, "/meeting/end_meeting"},
	{http.MethodPost, "/meeting/set_personal_setting"},
	{http.MethodPost, "/meeting/get_personal_setting"},
	{http.MethodPost, "/meeting/operate_meeting_all_stream"},
	{http.MethodPost, "/meeting/modify_meeting_participant_name"},
	{http.MethodPost, "/meeting/remove_participants"},
	{http.MethodPost, "/meeting/set_meeting_host_info"},

	// /guild (23)
	{http.MethodPost, "/guild/list_joined"},
	{http.MethodPost, "/guild/create"},
	{http.MethodPost, "/guild/update"},
	{http.MethodPost, "/guild/delete"},
	{http.MethodPost, "/guild/join_by_invite"},
	{http.MethodPost, "/guild/leave"},
	{http.MethodPost, "/guild/kick_member"},
	{http.MethodPost, "/guild/create_invite"},
	{http.MethodPost, "/guild/list_members"},
	{http.MethodPost, "/guild/update_member_roles"},
	{http.MethodPost, "/guild/upsert_role"},
	{http.MethodPost, "/guild/delete_role"},
	{http.MethodPost, "/guild/list_bans"},
	{http.MethodPost, "/guild/ban_member"},
	{http.MethodPost, "/guild/unban_member"},
	{http.MethodPost, "/guild/kick_voice_member"},
	{http.MethodPost, "/guild/create_channel"},
	{http.MethodPost, "/guild/update_channel"},
	{http.MethodPost, "/guild/delete_channel"},
	{http.MethodPost, "/guild/set_pref"},
	{http.MethodPost, "/guild/join_voice"},
	{http.MethodPost, "/guild/update_voice_state"},
	{http.MethodPost, "/guild/leave_voice"},

	// /channel_msg (6)
	{http.MethodPost, "/channel_msg/history"},
	{http.MethodPost, "/channel_msg/send"},
	{http.MethodPost, "/channel_msg/react"},
	{http.MethodPost, "/channel_msg/pin"},
	{http.MethodPost, "/channel_msg/delete"},
	{http.MethodPost, "/channel_msg/search"},

	// /dm (4)
	{http.MethodPost, "/dm/list_threads"},
	{http.MethodPost, "/dm/open_thread"},
	{http.MethodPost, "/dm/history"},
	{http.MethodPost, "/dm/send"},

	// /media (2)
	{http.MethodPost, "/media/upload"},
	{http.MethodGet, "/media/:mediaId"},
}

var publicProbeRoutes = []routeSpec{
	{http.MethodGet, "/healthz"},
	{http.MethodGet, "/readyz"},
}

var adminBusinessRoutes = []routeSpec{
	// Embedded admin UI (3)
	{http.MethodGet, "/"},
	{http.MethodGet, "/admin/ui"},
	{http.MethodGet, "/admin/ui/*filepath"},

	// Admin auth & organization API (16)
	{http.MethodPost, "/admin/login"},
	{http.MethodPost, "/admin/user/register"},
	{http.MethodPost, "/admin/logout"},
	{http.MethodGet, "/admin/me"},
	{http.MethodGet, "/admin/org/snapshot"},
	{http.MethodPost, "/admin/org/apply"},
	{http.MethodGet, "/admin/org/overview"},
	{http.MethodGet, "/admin/org/memberships"},
	{http.MethodPost, "/admin/org/users/query"},
	{http.MethodGet, "/admin/org/employee_records"},
	{http.MethodPost, "/admin/org/commit"},
	{http.MethodPost, "/admin/org/upsert_department"},
	{http.MethodPost, "/admin/user/import/json"},
	{http.MethodPost, "/admin/user/import/xlsx"},
	{http.MethodPost, "/admin/user/set_status"},
	{http.MethodPost, "/admin/user/force_logout"},
}

func assertUniqueRoutes(t *testing.T, label string, routes []routeSpec) {
	t.Helper()
	seen := make(map[routeSpec]struct{}, len(routes))
	for _, rt := range routes {
		if !strings.HasPrefix(rt.Path, "/") {
			t.Fatalf("%s route %+v must begin with '/'", label, rt)
		}
		if rt.Method == "" {
			t.Fatalf("%s route %+v missing HTTP method", label, rt)
		}
		if _, dup := seen[rt]; dup {
			t.Fatalf("%s contains duplicate route %s %s", label, rt.Method, rt.Path)
		}
		seen[rt] = struct{}{}
	}
}

func TestRouteManifestFrozen(t *testing.T) {
	if len(publicBusinessRoutes) != 83 {
		t.Fatalf("public business route count = %d, want 83", len(publicBusinessRoutes))
	}
	if len(publicProbeRoutes) != 2 {
		t.Fatalf("public probe route count = %d, want 2", len(publicProbeRoutes))
	}
	if len(adminBusinessRoutes) != 19 {
		t.Fatalf("admin business route count = %d, want 19", len(adminBusinessRoutes))
	}
	if total := len(publicBusinessRoutes) + len(adminBusinessRoutes); total != 102 {
		t.Fatalf("total business route count = %d, want 102", total)
	}

	allPublic := append(append([]routeSpec(nil), publicBusinessRoutes...), publicProbeRoutes...)
	assertUniqueRoutes(t, "public(:11102)", allPublic)
	assertUniqueRoutes(t, "admin(:11022)", adminBusinessRoutes)

	// Security invariant: public /user/register stays retired; account creation lives on admin port.
	for _, rt := range publicBusinessRoutes {
		if rt.Path == "/user/register" {
			t.Fatal("public router must not expose /user/register")
		}
	}
}

type apiEnvelope struct {
	ErrCode int             `json:"errCode"`
	ErrMsg  string          `json:"errMsg"`
	ErrDlt  string          `json:"errDlt"`
	Data    json.RawMessage `json:"data"`
}

func doRequest(t *testing.T, client *http.Client, method, url string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("build request %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("execute %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body %s %s: %v", method, url, err)
	}
	return resp, raw
}

func verifyPublicContract(t *testing.T, client *http.Client, baseURL string) {
	t.Helper()
	baseURL = strings.TrimRight(baseURL, "/")

	for _, probe := range []string{"/healthz", "/readyz"} {
		resp, raw := doRequest(t, client, http.MethodGet, baseURL+probe, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200; body=%s", probe, resp.StatusCode, raw)
		}
	}

	// Missing deviceID on POST /user/login must return structured ArgsError envelope.
	loginResp, loginBody := doRequest(t, client, http.MethodPost, baseURL+"/user/login",
		[]byte(`{"account":"10000","password":"123456"}`), nil)
	if loginResp.StatusCode >= http.StatusInternalServerError {
		t.Fatalf("POST /user/login missing deviceID returned 5xx: %d body=%s", loginResp.StatusCode, loginBody)
	}
	var loginEnv apiEnvelope
	if err := json.Unmarshal(loginBody, &loginEnv); err != nil {
		t.Fatalf("POST /user/login invalid JSON envelope: %v body=%s", err, loginBody)
	}
	if loginEnv.ErrCode != errs.ArgsError {
		t.Fatalf("POST /user/login missing deviceID errCode = %d, want %d (%s)", loginEnv.ErrCode, errs.ArgsError, loginBody)
	}

	// Missing deviceID on POST /user/guest_login must return structured ArgsError envelope.
	guestLoginResp, guestLoginBody := doRequest(t, client, http.MethodPost, baseURL+"/user/guest_login",
		[]byte(`{"nickname":"ContractGuest"}`), nil)
	if guestLoginResp.StatusCode >= http.StatusInternalServerError {
		t.Fatalf("POST /user/guest_login missing deviceID returned 5xx: %d body=%s", guestLoginResp.StatusCode, guestLoginBody)
	}
	var guestLoginEnv apiEnvelope
	if err := json.Unmarshal(guestLoginBody, &guestLoginEnv); err != nil {
		t.Fatalf("POST /user/guest_login invalid JSON envelope: %v body=%s", err, guestLoginBody)
	}
	if guestLoginEnv.ErrCode != errs.ArgsError {
		t.Fatalf("POST /user/guest_login missing deviceID errCode = %d, want %d (%s)", guestLoginEnv.ErrCode, errs.ArgsError, guestLoginBody)
	}

	// Unauthenticated POST /meeting/get_meetings must return non-zero errCode.
	meetResp, meetBody := doRequest(t, client, http.MethodPost, baseURL+"/meeting/get_meetings", []byte(`{}`), nil)
	if meetResp.StatusCode >= http.StatusInternalServerError {
		t.Fatalf("POST /meeting/get_meetings unauthenticated returned 5xx: %d body=%s", meetResp.StatusCode, meetBody)
	}
	var meetEnv apiEnvelope
	if err := json.Unmarshal(meetBody, &meetEnv); err != nil {
		t.Fatalf("POST /meeting/get_meetings invalid JSON envelope: %v body=%s", err, meetBody)
	}
	if meetEnv.ErrCode == 0 {
		t.Fatalf("POST /meeting/get_meetings unauthenticated returned errCode=0, want non-zero: %s", meetBody)
	}

	// Unauthenticated GET /ws/events must return HTTP 401 with X-Api-Status-Code and X-Api-Message.
	wsResp, wsBody := doRequest(t, client, http.MethodGet, baseURL+"/ws/events", nil, nil)
	if wsResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /ws/events unauthenticated status = %d, want 401; body=%s", wsResp.StatusCode, wsBody)
	}
	if strings.TrimSpace(wsResp.Header.Get("X-Api-Status-Code")) == "" {
		t.Fatalf("GET /ws/events missing X-Api-Status-Code header")
	}
	if strings.TrimSpace(wsResp.Header.Get("X-Api-Message")) == "" {
		t.Fatalf("GET /ws/events missing X-Api-Message header")
	}
}

func verifyAdminContract(t *testing.T, client *http.Client, baseURL string) {
	t.Helper()
	baseURL = strings.TrimRight(baseURL, "/")

	resp, raw := doRequest(t, client, http.MethodGet, baseURL+"/admin/me", nil, nil)
	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		t.Fatalf("GET /admin/me unauthenticated status = %d, want 401 or 403; body=%s", resp.StatusCode, raw)
	}
	var env apiEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("GET /admin/me invalid JSON envelope: %v body=%s", err, raw)
	}
	if env.ErrCode == 0 {
		t.Fatalf("GET /admin/me unauthenticated returned errCode=0, want non-zero: %s", raw)
	}
}

func verifyMetricsContract(t *testing.T, client *http.Client, baseURL string) {
	t.Helper()
	baseURL = strings.TrimRight(baseURL, "/")

	resp, raw := doRequest(t, client, http.MethodGet, baseURL+"/metrics", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200; body=%s", resp.StatusCode, raw)
	}
	text := string(raw)
	if !strings.Contains(text, "# HELP") && !strings.Contains(text, "# TYPE") {
		t.Fatalf("GET /metrics missing Prometheus exposition headers: %s", text)
	}
}

type contractStubAuthService struct{}

func (contractStubAuthService) LoginWithSession(_ context.Context, _ *dto.LoginWithSessionReq) (*dto.LoginWithSessionResp, error) {
	return &dto.LoginWithSessionResp{AccessToken: "tok", RefreshToken: "rt"}, nil
}

func (contractStubAuthService) GuestLoginWithSession(_ context.Context, _ *dto.GuestLoginReq) (*dto.LoginWithSessionResp, error) {
	return &dto.LoginWithSessionResp{
		UserID:       "guest_0123456789abcdef",
		SessionID:    "sess_guest_contract",
		AccessToken:  "guest_tok",
		RefreshToken: "guest_rt",
		IsGuest:      true,
	}, nil
}

func (contractStubAuthService) RefreshToken(_ context.Context, _ *dto.RefreshTokenReq) (*dto.RefreshTokenResp, error) {
	return &dto.RefreshTokenResp{AccessToken: "tok2", RefreshToken: "rt2"}, nil
}

func (contractStubAuthService) ListUserSessions(_ context.Context, _ *dto.ListUserSessionsReq) (*dto.ListUserSessionsResp, error) {
	return &dto.ListUserSessionsResp{Sessions: []dto.SessionDTO{}}, nil
}

func (contractStubAuthService) RevokeSession(_ context.Context, _ *dto.RevokeSessionReq) (*dto.RevokeSessionResp, error) {
	return &dto.RevokeSessionResp{Revoked: true}, nil
}

func (contractStubAuthService) LogoutSession(_ context.Context, _ *dto.LogoutSessionReq) (*dto.LogoutSessionResp, error) {
	return &dto.LogoutSessionResp{Revoked: true}, nil
}

func (contractStubAuthService) ChangePassword(_ context.Context, _ *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error) {
	return &dto.ChangePasswordResp{}, nil
}

func (contractStubAuthService) ValidateAccessToken(_ context.Context, req *dto.ValidateAccessTokenReq) (*dto.ValidateAccessTokenResp, error) {
	if req != nil && req.Token != "" {
		return &dto.ValidateAccessTokenResp{
			UserID:        "10000",
			SessionID:     "sess_contract_1",
			DeviceID:      "dev_contract_1",
			Platform:      "windows",
			PlatformGroup: "desktop",
			TokenVersion:  1,
			AuthEpoch:     1,
		}, nil
	}
	return nil, errs.ErrTokenInvalid.WrapMsg("invalid token")
}

func (contractStubAuthService) AckSessionVersion(_ context.Context, _ *dto.AckSessionVersionReq) (*dto.AckSessionVersionResp, error) {
	return &dto.AckSessionVersionResp{Ok: true}, nil
}

type contractFounderAdapter struct {
	svc *adminsvc.Service
}

func (a *contractFounderAdapter) VerifyFounderToken(ctx context.Context, rawToken string) (*model.User, error) {
	return a.svc.VerifyFounderToken(ctx, rawToken)
}

func (a *contractFounderAdapter) FoundersCount() int {
	return a.svc.GetMe(context.Background(), nil).FoundersCount
}

func assertRegisteredGinRoutesMatch(t *testing.T, label string, got gin.RoutesInfo, want []routeSpec) {
	t.Helper()
	gotSet := make(map[routeSpec]struct{}, len(got))
	for _, r := range got {
		gotSet[routeSpec{Method: r.Method, Path: r.Path}] = struct{}{}
	}
	wantSet := make(map[routeSpec]struct{}, len(want))
	for _, r := range want {
		wantSet[r] = struct{}{}
		if _, ok := gotSet[r]; !ok {
			t.Fatalf("%s router is missing frozen contract route %s %s", label, r.Method, r.Path)
		}
	}
	for r := range gotSet {
		if _, ok := wantSet[r]; !ok {
			t.Fatalf("%s router registered undocumented route %s %s outside frozen contract", label, r.Method, r.Path)
		}
	}
}

func TestOfflineHTTPContractHarness(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const publicSecret = "contract-test-public-jwt-signing-secret-32bytes!"
	const adminSecret = "contract-test-admin-jwt-signing-secret-32bytes!!"

	tokCfg := config.TokenConfig{Secret: publicSecret}.Normalized(1)
	publicJWT := jwt.NewManager(jwt.Options{
		Secret:  publicSecret,
		Expires: time.Hour,
	})
	adminJWT := jwt.NewManager(jwt.Options{
		Secret:  adminSecret,
		Expires: time.Hour,
	})

	authStub := contractStubAuthService{}
	authMW := mw.NewAuthMiddleware(mw.AuthOptions{
		JWT:         publicJWT,
		Validator:   authStub,
		TokenConfig: tokCfg,
	})

	reg := metrics.NewRegistry()

	publicEngine := gin.New()
	publicEngine.Use(gin.Recovery())
	publicEngine.Use(reg.GinMiddleware("public"))
	publicEngine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	publicEngine.GET("/readyz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	publichttp.RegisterRoutes(publicEngine, publichttp.RouterDeps{
		Auth:             authMW,
		AuthService:      authStub,
		LiveKitAPIKey:    "contract-lk-api-key",
		LiveKitAPISecret: "contract-lk-api-secret-0123456789abcdef",
	})

	allExpectedPublic := append(append([]routeSpec(nil), publicBusinessRoutes...), publicProbeRoutes...)
	assertRegisteredGinRoutesMatch(t, "public(:11102)", publicEngine.Routes(), allExpectedPublic)

	adminCore := adminsvc.NewService(adminsvc.Options{
		AdminJWT:    adminJWT,
		OrgFounders: []string{"founder_1"},
		Metrics:     reg,
	})
	founderVerifier := &contractFounderAdapter{svc: adminCore}
	adminEngine := gin.New()
	adminEngine.Use(gin.Recovery())
	adminEngine.Use(reg.GinMiddleware("admin"))
	adminhttp.RegisterRoutes(adminEngine, adminhttp.RouterDeps{
		Verifier:              founderVerifier,
		DisablePublicRegister: true,
	})
	assertRegisteredGinRoutesMatch(t, "admin(:11022)", adminEngine.Routes(), adminBusinessRoutes)

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", reg.Handler())

	publicSrv := httptest.NewServer(publicEngine)
	defer publicSrv.Close()
	adminSrv := httptest.NewServer(adminEngine)
	defer adminSrv.Close()
	metricsSrv := httptest.NewServer(metricsMux)
	defer metricsSrv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	verifyPublicContract(t, client, publicSrv.URL)
	verifyAdminContract(t, client, adminSrv.URL)
	verifyMetricsContract(t, client, metricsSrv.URL)

	// Verify real CheckTokenWS expired-JWT hint header contract on /ws/events.
	now := time.Now().UTC()
	expiredClaims := jwt.AccessClaims{
		UserID:        "10000",
		SessionID:     "sess_contract_1",
		DeviceID:      "dev_contract_1",
		Platform:      "windows",
		PlatformGroup: "desktop",
		TokenVersion:  1,
		AuthEpoch:     1,
		TokenType:     "access",
		RegisteredClaims: jwtv5.RegisteredClaims{
			ID:        "jti-expired-contract",
			ExpiresAt: jwtv5.NewNumericDate(now.Add(-2 * time.Minute)),
			IssuedAt:  jwtv5.NewNumericDate(now.Add(-10 * time.Minute)),
		},
	}
	expiredTok, err := jwtv5.NewWithClaims(jwtv5.SigningMethodHS256, expiredClaims).SignedString([]byte(publicSecret))
	if err != nil {
		t.Fatalf("sign expired contract token: %v", err)
	}
	resp, _ := doRequest(t, client, http.MethodGet, publicSrv.URL+"/ws/events", nil, map[string]string{"token": expiredTok})
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("X-Api-Status-Code") != "token_expired" {
		t.Fatalf("expired /ws/events status=%d hdr=%q, want 401 token_expired", resp.StatusCode, resp.Header.Get("X-Api-Status-Code"))
	}

	// Verify real bindOptionalJSON rejects malformed JSON body on /user/logout with ArgsError instead of swallowing it.
	validTok, _, _, err := publicJWT.CreateAccessToken(jwt.AccessClaims{
		UserID:        "10000",
		SessionID:     "sess_contract_1",
		DeviceID:      "dev_contract_1",
		Platform:      "windows",
		PlatformGroup: "desktop",
		TokenVersion:  1,
		AuthEpoch:     1,
	}, time.Hour)
	if err != nil {
		t.Fatalf("CreateAccessToken: %v", err)
	}
	badLogoutResp, badLogoutRaw := doRequest(t, client, http.MethodPost, publicSrv.URL+"/user/logout",
		[]byte(`{"sessionID":`), map[string]string{"token": validTok})
	if badLogoutResp.StatusCode >= http.StatusInternalServerError {
		t.Fatalf("POST /user/logout malformed JSON returned 5xx: %d %s", badLogoutResp.StatusCode, badLogoutRaw)
	}
	var badLogoutEnv apiEnvelope
	if err := json.Unmarshal(badLogoutRaw, &badLogoutEnv); err != nil {
		t.Fatalf("POST /user/logout invalid JSON envelope: %v (%s)", err, badLogoutRaw)
	}
	if badLogoutEnv.ErrCode != errs.ArgsError {
		t.Fatalf("POST /user/logout malformed JSON errCode = %d, want %d (%s)", badLogoutEnv.ErrCode, errs.ArgsError, badLogoutRaw)
	}
}

func TestLiveHTTPBlackBoxContract(t *testing.T) {
	publicURL := strings.TrimSpace(os.Getenv("COHAVORA_CONTRACT_PUBLIC_URL"))
	adminURL := strings.TrimSpace(os.Getenv("COHAVORA_CONTRACT_ADMIN_URL"))
	metricsURL := strings.TrimSpace(os.Getenv("COHAVORA_CONTRACT_METRICS_URL"))

	if publicURL == "" && adminURL == "" && metricsURL == "" {
		t.Skip("set COHAVORA_CONTRACT_PUBLIC_URL to run live HTTP/WS contract suite")
	}

	client := &http.Client{Timeout: 5 * time.Second}
	t.Run("public", func(t *testing.T) {
		if publicURL == "" {
			t.Skip("set COHAVORA_CONTRACT_PUBLIC_URL to run live HTTP/WS contract suite")
		}
		verifyPublicContract(t, client, publicURL)
	})
	t.Run("admin", func(t *testing.T) {
		if adminURL == "" {
			t.Skip("set COHAVORA_CONTRACT_ADMIN_URL to run live admin contract checks")
		}
		verifyAdminContract(t, client, adminURL)
	})
	t.Run("metrics", func(t *testing.T) {
		if metricsURL == "" {
			t.Skip("set COHAVORA_CONTRACT_METRICS_URL to run live metrics contract checks")
		}
		verifyMetricsContract(t, client, metricsURL)
	})
}
