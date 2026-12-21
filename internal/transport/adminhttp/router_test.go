// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package adminhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

type fakeAdminSuite struct {
	founderUser      *model.User
	verifyErr        error
	foundersCount    int
	hasFounderCount  bool
	lastLoginReq     *dto.AdminLoginReq
	lastLogoutUID    string
	lastRegisterReq  *dto.RegisterUserReq
	lastStatusReq    *dto.SetUserAccountStatusReq
	lastForceReq     *dto.ForceLogoutUserReq
	lastJSONBytes    []byte
	lastXLSXBytes    []byte
	lastOpID         string
}

func (f *fakeAdminSuite) VerifyFounderToken(ctx context.Context, rawToken string) (*model.User, error) {
	f.lastOpID = reqctx.FromContext(ctx).OperationID
	if f.verifyErr != nil {
		return nil, f.verifyErr
	}
	if rawToken == "valid-founder-token" && f.founderUser != nil {
		return f.founderUser, nil
	}
	if rawToken == "non-founder-token" {
		return nil, errs.ErrNoPermission.WrapMsg("only server-designated organization founders can perform this action")
	}
	return nil, errs.ErrTokenInvalid.WrapMsg("invalid or expired admin token")
}

func (f *fakeAdminSuite) FoundersCount() int {
	if !f.hasFounderCount {
		return 1
	}
	return f.foundersCount
}

func (f *fakeAdminSuite) Login(ctx context.Context, req *dto.AdminLoginReq) (*dto.AdminLoginResp, error) {
	f.lastOpID = reqctx.FromContext(ctx).OperationID
	cp := *req
	f.lastLoginReq = &cp
	return &dto.AdminLoginResp{AdminAccount: req.Account, AdminToken: "valid-founder-token", Nickname: "Founder"}, nil
}

func (f *fakeAdminSuite) Logout(ctx context.Context, userID string) (*dto.AdminLogoutResp, error) {
	f.lastOpID = reqctx.FromContext(ctx).OperationID
	f.lastLogoutUID = userID
	return &dto.AdminLogoutResp{Ok: true}, nil
}

func (f *fakeAdminSuite) GetMe(_ context.Context, founder *model.User) (*dto.AdminMeResp, error) {
	return &dto.AdminMeResp{
		UserID:        founder.UserID,
		Account:       founder.Account,
		Nickname:      founder.Nickname,
		FoundersCount: f.FoundersCount(),
	}, nil
}

func (f *fakeAdminSuite) SetUserStatus(_ context.Context, req *dto.SetUserAccountStatusReq) (*dto.SetUserAccountStatusResp, error) {
	cp := *req
	f.lastStatusReq = &cp
	return &dto.SetUserAccountStatusResp{Updated: true, KickedSessions: 2}, nil
}

func (f *fakeAdminSuite) ForceLogout(_ context.Context, req *dto.ForceLogoutUserReq) (*dto.RevokeAllUserSessionsResp, error) {
	cp := *req
	f.lastForceReq = &cp
	return &dto.RevokeAllUserSessionsResp{KickedSessions: 3}, nil
}

func (f *fakeAdminSuite) RegisterUser(_ context.Context, req *dto.RegisterUserReq) error {
	cp := *req
	f.lastRegisterReq = &cp
	return nil
}

func (f *fakeAdminSuite) ImportUsersJSON(_ context.Context, r io.Reader) (*dto.ImportUsersResp, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	f.lastJSONBytes = raw
	return &dto.ImportUsersResp{ImportedCount: 1, CreatedCount: 1, TreeVersion: 10}, nil
}

func (f *fakeAdminSuite) ImportUsersXLSX(_ context.Context, r io.Reader) (*dto.ImportUsersResp, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	f.lastXLSXBytes = raw
	return &dto.ImportUsersResp{ImportedCount: 2, CreatedCount: 2, TreeVersion: 11}, nil
}

func newAdminTestRouter(t *testing.T, authLimit int) (*gin.Engine, *fakeAdminSuite, *fakeOrgService) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	suite := &fakeAdminSuite{
		founderUser: &model.User{
			UserID:   "u_founder",
			Account:  "10000",
			Nickname: "Founder",
			Status:   model.UserStatusActive,
		},
	}
	orgSvc := &fakeOrgService{}
	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Admin:       suite,
		Verifier:    suite,
		Registrar:   suite,
		Importer:    suite,
		Org:         orgSvc,
		AuthLimiter: mw.NewIPRateLimiter(authLimit, time.Minute),
	})
	return engine, suite, orgSvc
}

func TestAdminRouter_RegistersExact19Routes(t *testing.T) {
	engine, _, _ := newAdminTestRouter(t, 20)
	routes := engine.Routes()
	if len(routes) != 19 {
		t.Fatalf("registered admin route count = %d, want 19", len(routes))
	}
	want := map[string]bool{
		"GET /":                            true,
		"GET /admin/ui":                    true,
		"GET /admin/ui/*filepath":          true,
		"POST /admin/login":                true,
		"POST /admin/user/register":        true,
		"POST /admin/logout":               true,
		"GET /admin/me":                    true,
		"GET /admin/org/snapshot":          true,
		"POST /admin/org/apply":            true,
		"GET /admin/org/overview":          true,
		"GET /admin/org/memberships":       true,
		"POST /admin/org/users/query":      true,
		"GET /admin/org/employee_records":  true,
		"POST /admin/org/commit":           true,
		"POST /admin/org/upsert_department": true,
		"POST /admin/user/import/json":     true,
		"POST /admin/user/import/xlsx":     true,
		"POST /admin/user/set_status":      true,
		"POST /admin/user/force_logout":    true,
	}
	for _, rt := range routes {
		key := rt.Method + " " + rt.Path
		if !want[key] {
			t.Fatalf("unexpected admin route: %s", key)
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Fatalf("missing admin routes: %+v", want)
	}
}

func TestAdminRouter_AuthHeadersRateLimitsAndHandlers(t *testing.T) {
	engine, suite, orgSvc := newAdminTestRouter(t, 3)

	// 1. AdminCorsHandler OPTIONS returns 204 with exact headers.
	optRec := httptest.NewRecorder()
	engine.ServeHTTP(optRec, httptest.NewRequest(http.MethodOptions, "/admin/org/snapshot", nil))
	if optRec.Code != http.StatusNoContent ||
		optRec.Header().Get("Access-Control-Allow-Origin") != "*" ||
		optRec.Header().Get("Access-Control-Allow-Headers") != "*" ||
		optRec.Header().Get("Access-Control-Allow-Methods") != "GET, POST, PUT, DELETE, OPTIONS" ||
		optRec.Header().Get("Access-Control-Expose-Headers") != "Content-Length, Content-Type" {
		t.Fatalf("unexpected admin OPTIONS response: code=%d hdr=%+v", optRec.Code, optRec.Header())
	}

	// 2. Public registration returns data: null (omitted in apiresp envelope).
	regRec := httptest.NewRecorder()
	regReq := httptest.NewRequest(http.MethodPost, "/admin/user/register", strings.NewReader(`{"nickname":"Bob","account":"bob","password":"secret123"}`))
	regReq.RemoteAddr = "198.51.100.10:1234"
	engine.ServeHTTP(regRec, regReq)
	var regEnv map[string]any
	if err := json.Unmarshal(regRec.Body.Bytes(), &regEnv); err != nil {
		t.Fatal(err)
	}
	if regRec.Code != http.StatusOK || regEnv["errCode"] != float64(0) || regEnv["data"] != nil {
		t.Fatalf("unexpected register response: %s", regRec.Body.String())
	}

	// 3. Rate limiter shares 3-request limit across /admin/login and /admin/user/register for same IP -> 4th gets 429.
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/admin/login", strings.NewReader(`{"account":"10000","password":"pw"}`))
		req.RemoteAddr = "198.51.100.10:1234"
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("login attempt %d status=%d", i, w.Code)
		}
		if !strings.HasPrefix(suite.lastOpID, "adm-") || len(suite.lastOpID) != 16 {
			t.Fatalf("expected synthetic adm- operationID, got %q", suite.lastOpID)
		}
	}
	req4 := httptest.NewRequest(http.MethodPost, "/admin/login", strings.NewReader(`{"account":"10000","password":"pw"}`))
	req4.RemoteAddr = "198.51.100.10:1234"
	w4 := httptest.NewRecorder()
	engine.ServeHTTP(w4, req4)
	if w4.Code != http.StatusTooManyRequests {
		t.Fatalf("4th admin auth attempt status=%d, want 429", w4.Code)
	}

	// 4. RequireFounder 401 (1502) vs 403 (1002).
	wUnauth := httptest.NewRecorder()
	engine.ServeHTTP(wUnauth, httptest.NewRequest(http.MethodGet, "/admin/me", nil))
	var unauthEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wUnauth.Body.Bytes(), &unauthEnv)
	if wUnauth.Code != http.StatusUnauthorized || unauthEnv.ErrCode != errs.TokenInvalidError {
		t.Fatalf("missing token got status=%d body=%s", wUnauth.Code, wUnauth.Body.String())
	}

	reqNonFounder := httptest.NewRequest(http.MethodGet, "/admin/me", nil)
	reqNonFounder.Header.Set("Authorization", "Bearer non-founder-token")
	wForbidden := httptest.NewRecorder()
	engine.ServeHTTP(wForbidden, reqNonFounder)
	var forbiddenEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wForbidden.Body.Bytes(), &forbiddenEnv)
	if wForbidden.Code != http.StatusForbidden || forbiddenEnv.ErrCode != errs.NoPermissionError {
		t.Fatalf("non-founder got status=%d body=%s", wForbidden.Code, wForbidden.Body.String())
	}

	// 5. Founder-only routes accept Authorization: Bearer and set Cache-Control: no-store.
	reqMe := httptest.NewRequest(http.MethodGet, "/admin/me", nil)
	reqMe.Header.Set("Authorization", "Bearer valid-founder-token")
	wMe := httptest.NewRecorder()
	engine.ServeHTTP(wMe, reqMe)
	if wMe.Code != http.StatusOK || wMe.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("/admin/me failed: code=%d cache=%q body=%s", wMe.Code, wMe.Header().Get("Cache-Control"), wMe.Body.String())
	}
	var meEnv struct {
		ErrCode int               `json:"errCode"`
		Data    dto.AdminMeResp   `json:"data"`
	}
	_ = json.Unmarshal(wMe.Body.Bytes(), &meEnv)
	if meEnv.Data.UserID != "u_founder" || meEnv.Data.Account != "10000" {
		t.Fatalf("unexpected /admin/me data: %+v", meEnv.Data)
	}

	// 6. Org delegation works with founder context populated by RequireFounder.
	reqApply := httptest.NewRequest(http.MethodPost, "/admin/org/apply", strings.NewReader(`{"expectedVersion":1,"departments":[],"members":[]}`))
	reqApply.Header.Set("token", "valid-founder-token")
	wApply := httptest.NewRecorder()
	engine.ServeHTTP(wApply, reqApply)
	if wApply.Code != http.StatusOK || orgSvc.lastFounderID != "u_founder" || orgSvc.lastFounderAccount != "10000" {
		t.Fatalf("/admin/org/apply delegation failed: code=%d founder=(%q,%q)", wApply.Code, orgSvc.lastFounderID, orgSvc.lastFounderAccount)
	}

	// 7. Multipart import JSON and XLSX.
	makeMultipart := func(field, filename, content string) (*bytes.Buffer, string) {
		var buf bytes.Buffer
		mwWriter := multipart.NewWriter(&buf)
		fw, err := mwWriter.CreateFormFile(field, filename)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = fw.Write([]byte(content))
		_ = mwWriter.Close()
		return &buf, mwWriter.FormDataContentType()
	}

	jsonBuf, jsonCT := makeMultipart("data", "users.json", `[{"account":"u1","nickname":"U1"}]`)
	reqImpJSON := httptest.NewRequest(http.MethodPost, "/admin/user/import/json", jsonBuf)
	reqImpJSON.Header.Set("token", "valid-founder-token")
	reqImpJSON.Header.Set("Content-Type", jsonCT)
	wImpJSON := httptest.NewRecorder()
	engine.ServeHTTP(wImpJSON, reqImpJSON)
	if wImpJSON.Code != http.StatusOK || string(suite.lastJSONBytes) != `[{"account":"u1","nickname":"U1"}]` {
		t.Fatalf("/admin/user/import/json failed: code=%d body=%s bytes=%q", wImpJSON.Code, wImpJSON.Body.String(), string(suite.lastJSONBytes))
	}

	xlsxBuf, xlsxCT := makeMultipart("data", "users.xlsx", "PK-xlsx-bytes")
	reqImpXLSX := httptest.NewRequest(http.MethodPost, "/admin/user/import/xlsx", xlsxBuf)
	reqImpXLSX.Header.Set("token", "valid-founder-token")
	reqImpXLSX.Header.Set("Content-Type", xlsxCT)
	wImpXLSX := httptest.NewRecorder()
	engine.ServeHTTP(wImpXLSX, reqImpXLSX)
	if wImpXLSX.Code != http.StatusOK || string(suite.lastXLSXBytes) != "PK-xlsx-bytes" {
		t.Fatalf("/admin/user/import/xlsx failed: code=%d body=%s", wImpXLSX.Code, wImpXLSX.Body.String())
	}

	// Missing "data" multipart field returns ArgsError containing "get form file failed".
	badBuf, badCT := makeMultipart("wrong_field", "users.json", `[]`)
	reqImpMissing := httptest.NewRequest(http.MethodPost, "/admin/user/import/json", badBuf)
	reqImpMissing.Header.Set("token", "valid-founder-token")
	reqImpMissing.Header.Set("Content-Type", badCT)
	wImpMissing := httptest.NewRecorder()
	engine.ServeHTTP(wImpMissing, reqImpMissing)
	var impErrEnv struct {
		ErrCode int    `json:"errCode"`
		ErrDlt  string `json:"errDlt"`
	}
	_ = json.Unmarshal(wImpMissing.Body.Bytes(), &impErrEnv)
	if impErrEnv.ErrCode != errs.ArgsError || !strings.Contains(impErrEnv.ErrDlt, "missing or invalid multipart form file") {
		t.Fatalf("missing form file expected ArgsError with sanitized multipart message, got %s", wImpMissing.Body.String())
	}

	// 8. SetUserStatus, ForceLogout, and Logout.
	reqStatus := httptest.NewRequest(http.MethodPost, "/admin/user/set_status", strings.NewReader(`{"userID":"u_2","status":1,"reason":"suspended"}`))
	reqStatus.Header.Set("token", "valid-founder-token")
	wStatus := httptest.NewRecorder()
	engine.ServeHTTP(wStatus, reqStatus)
	if wStatus.Code != http.StatusOK || suite.lastStatusReq == nil || suite.lastStatusReq.UserID != "u_2" || suite.lastStatusReq.Status != 1 {
		t.Fatalf("/admin/user/set_status failed: %d %+v", wStatus.Code, suite.lastStatusReq)
	}

	reqForce := httptest.NewRequest(http.MethodPost, "/admin/user/force_logout", strings.NewReader(`{"userID":"u_2","reason":"audit"}`))
	reqForce.Header.Set("token", "valid-founder-token")
	wForce := httptest.NewRecorder()
	engine.ServeHTTP(wForce, reqForce)
	if wForce.Code != http.StatusOK || suite.lastForceReq == nil || suite.lastForceReq.UserID != "u_2" {
		t.Fatalf("/admin/user/force_logout failed: %d %+v", wForce.Code, suite.lastForceReq)
	}

	reqLogout := httptest.NewRequest(http.MethodPost, "/admin/logout", strings.NewReader(`{}`))
	reqLogout.Header.Set("token", "valid-founder-token")
	wLogout := httptest.NewRecorder()
	engine.ServeHTTP(wLogout, reqLogout)
	if wLogout.Code != http.StatusOK || suite.lastLogoutUID != "u_founder" {
		t.Fatalf("/admin/logout failed: %d uid=%q", wLogout.Code, suite.lastLogoutUID)
	}

	// 9. Zero configured founders returns 403 (1002).
	suite.hasFounderCount = true
	suite.foundersCount = 0
	reqNoFounders := httptest.NewRequest(http.MethodGet, "/admin/me", nil)
	reqNoFounders.Header.Set("token", "valid-founder-token")
	wNoFounders := httptest.NewRecorder()
	engine.ServeHTTP(wNoFounders, reqNoFounders)
	if wNoFounders.Code != http.StatusForbidden {
		t.Fatalf("zero founders status=%d, want 403", wNoFounders.Code)
	}
}

func TestAdminRouter_DisablePublicRegisterAndBodyCaps(t *testing.T) {
	gin.SetMode(gin.TestMode)
	suite := &fakeAdminSuite{
		founderUser: &model.User{UserID: "u_founder", Account: "10000", Nickname: "Founder", Status: model.UserStatusActive},
	}
	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Admin:                 suite,
		Verifier:              suite,
		Registrar:             suite,
		Importer:              suite,
		Org:                   &fakeOrgService{},
		DisablePublicRegister: true,
	})
	if len(engine.Routes()) != 19 {
		t.Fatalf("route count with DisablePublicRegister=true = %d, want 19", len(engine.Routes()))
	}

	wReg := httptest.NewRecorder()
	engine.ServeHTTP(wReg, httptest.NewRequest(http.MethodPost, "/admin/user/register", strings.NewReader(`{"nickname":"Bob","account":"bob","password":"secret123"}`)))
	var regEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wReg.Body.Bytes(), &regEnv)
	if wReg.Code != http.StatusForbidden || regEnv.ErrCode != errs.NoPermissionError {
		t.Fatalf("disabled public register got status=%d body=%s, want 403/1002", wReg.Code, wReg.Body.String())
	}

	// 64 KiB cap on /admin/login and 1 MiB cap on /admin/user/set_status.
	wLoginBig := httptest.NewRecorder()
	bigLogin := `{"account":"10000","password":"` + strings.Repeat("a", (64<<10)+512) + `"}`
	engine.ServeHTTP(wLoginBig, httptest.NewRequest(http.MethodPost, "/admin/login", strings.NewReader(bigLogin)))
	var loginBigEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wLoginBig.Body.Bytes(), &loginBigEnv)
	if loginBigEnv.ErrCode != errs.ArgsError {
		t.Fatalf("oversized /admin/login errCode=%d, want ArgsError (%d)", loginBigEnv.ErrCode, errs.ArgsError)
	}

	wStatusBig := httptest.NewRecorder()
	bigStatus := `{"userID":"u_2","status":1,"reason":"` + strings.Repeat("b", (1<<20)+512) + `"}`
	reqStatusBig := httptest.NewRequest(http.MethodPost, "/admin/user/set_status", strings.NewReader(bigStatus))
	reqStatusBig.Header.Set("token", "valid-founder-token")
	engine.ServeHTTP(wStatusBig, reqStatusBig)
	var statusBigEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wStatusBig.Body.Bytes(), &statusBigEnv)
	if statusBigEnv.ErrCode != errs.ArgsError {
		t.Fatalf("oversized /admin/user/set_status errCode=%d, want ArgsError (%d)", statusBigEnv.ErrCode, errs.ArgsError)
	}
}
