// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package contract_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

type routeSpec struct {
	Method string
	Path   string
}

var publicBusinessRoutes = []routeSpec{
	// /user (11)
	{http.MethodPost, "/user/login"},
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
	if len(publicBusinessRoutes) != 45 {
		t.Fatalf("public business route count = %d, want 45", len(publicBusinessRoutes))
	}
	if len(publicProbeRoutes) != 2 {
		t.Fatalf("public probe route count = %d, want 2", len(publicProbeRoutes))
	}
	if len(adminBusinessRoutes) != 19 {
		t.Fatalf("admin business route count = %d, want 19", len(adminBusinessRoutes))
	}
	if total := len(publicBusinessRoutes) + len(adminBusinessRoutes); total != 64 {
		t.Fatalf("total business route count = %d, want 64", total)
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

func writeJSONEnvelope(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func TestOfflineHTTPContractHarness(t *testing.T) {
	publicMux := http.NewServeMux()
	publicMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSONEnvelope(w, http.StatusOK, apiresp.Success(map[string]string{"status": "ok"}))
	})
	publicMux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		writeJSONEnvelope(w, http.StatusOK, apiresp.Success(map[string]string{"status": "ready"}))
	})
	publicMux.HandleFunc("/user/login", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			DeviceID string `json:"deviceID"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || strings.TrimSpace(body.DeviceID) == "" {
			writeJSONEnvelope(w, http.StatusOK, apiresp.FromError(errs.NewCodeError(errs.ArgsError, "deviceID required")))
			return
		}
		writeJSONEnvelope(w, http.StatusOK, apiresp.Success(map[string]string{"token": "mock"}))
	})
	publicMux.HandleFunc("/meeting/get_meetings", func(w http.ResponseWriter, r *http.Request) {
		if strings.TrimSpace(r.Header.Get("token")) == "" {
			writeJSONEnvelope(w, http.StatusOK, apiresp.FromError(errs.NewCodeError(errs.TokenInvalidError, "missing token")))
			return
		}
		writeJSONEnvelope(w, http.StatusOK, apiresp.Success(map[string]any{"meetingDetails": []any{}}))
	})
	publicMux.HandleFunc("/ws/events", func(w http.ResponseWriter, r *http.Request) {
		tok := strings.TrimSpace(r.Header.Get("token"))
		statusCode, msg := "token_invalid", "invalid or expired token"
		if tok == "expired" {
			statusCode, msg = "token_expired", "access token expired"
		}
		w.Header().Set("X-Api-Status-Code", statusCode)
		w.Header().Set("X-Api-Message", msg)
		writeJSONEnvelope(w, http.StatusUnauthorized, map[string]any{
			"code":    statusCode,
			"errCode": errs.TokenInvalidError,
			"message": msg,
		})
	})

	adminMux := http.NewServeMux()
	adminMux.HandleFunc("/admin/me", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSONEnvelope(w, http.StatusUnauthorized, apiresp.FromError(errs.NewCodeError(errs.TokenInvalidError, "missing admin token")))
	})

	metricsMux := http.NewServeMux()
	metricsMux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "# HELP cohavora_up Service liveness gauge.\n# TYPE cohavora_up gauge\ncohavora_up 1\n")
	})

	publicSrv := httptest.NewServer(publicMux)
	defer publicSrv.Close()
	adminSrv := httptest.NewServer(adminMux)
	defer adminSrv.Close()
	metricsSrv := httptest.NewServer(metricsMux)
	defer metricsSrv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	verifyPublicContract(t, client, publicSrv.URL)
	verifyAdminContract(t, client, adminSrv.URL)
	verifyMetricsContract(t, client, metricsSrv.URL)

	// Verify expired token hint header contract on /ws/events.
	resp, _ := doRequest(t, client, http.MethodGet, publicSrv.URL+"/ws/events", nil, map[string]string{"token": "expired"})
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("X-Api-Status-Code") != "token_expired" {
		t.Fatalf("expired /ws/events status=%d hdr=%q", resp.StatusCode, resp.Header.Get("X-Api-Status-Code"))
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
