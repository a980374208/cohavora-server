// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package adminhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/transport/adminhttp/web"
)

type fakeOrgService struct {
	lastFounderID      string
	lastFounderAccount string
	lastApplyReq       *ApplyOrgSnapshotReq
	lastCommitReq      *ApplyOrgSnapshotReq
	lastQueryUsersReq  *OrgUserPageQuery
	lastRecordsQuery   *EmployeeRecordsQuery
	lastUpsertReq      *UpsertDepartmentReq
	applyErr           error
	commitErr          error
}

func (f *fakeOrgService) GetSnapshot(_ context.Context) (any, error) {
	return map[string]any{"treeVersion": int64(5), "departments": []any{}}, nil
}

func (f *fakeOrgService) ApplySnapshot(_ context.Context, founderUserID, founderAccount string, req *ApplyOrgSnapshotReq) (any, error) {
	f.lastFounderID = founderUserID
	f.lastFounderAccount = founderAccount
	f.lastApplyReq = req
	if f.applyErr != nil {
		return nil, f.applyErr
	}
	return map[string]any{"treeVersion": int64(6), "notified": true}, nil
}

func (f *fakeOrgService) CommitChanges(_ context.Context, founderUserID, founderAccount string, req *ApplyOrgSnapshotReq) (any, error) {
	f.lastFounderID = founderUserID
	f.lastFounderAccount = founderAccount
	f.lastCommitReq = req
	if f.commitErr != nil {
		return nil, f.commitErr
	}
	return map[string]any{"treeVersion": int64(7), "notified": true}, nil
}

func (f *fakeOrgService) GetOverview(_ context.Context) (any, error) {
	return map[string]any{"treeVersion": int64(5), "userCount": int64(10)}, nil
}

func (f *fakeOrgService) GetMemberships(_ context.Context) (any, error) {
	return map[string]any{"treeVersion": int64(5), "members": []any{}}, nil
}

func (f *fakeOrgService) QueryUsers(_ context.Context, req *OrgUserPageQuery) (any, error) {
	f.lastQueryUsersReq = req
	return map[string]any{"rows": []any{}, "page": int64(1), "pageSize": int64(100), "total": int64(0)}, nil
}

func (f *fakeOrgService) GetEmployeeRecords(_ context.Context, req *EmployeeRecordsQuery) (any, error) {
	f.lastRecordsQuery = req
	return map[string]any{"rows": []any{}, "page": req.Page, "pageSize": int64(100), "total": int64(0)}, nil
}

func (f *fakeOrgService) UpsertDepartment(_ context.Context, req *UpsertDepartmentReq) (any, error) {
	f.lastUpsertReq = req
	return map[string]any{"treeVersion": int64(8), "departments": []any{}}, nil
}

func TestEmbeddedWebAssetsAndStaticRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	staticFS := web.StaticFS()
	for _, name := range []string{"index.html", "app.css", "app.js", "locale.js"} {
		raw, err := fs.ReadFile(staticFS, name)
		if err != nil || len(raw) == 0 {
			t.Fatalf("embedded asset %q missing or empty: err=%v len=%d", name, err, len(raw))
		}
	}

	expectedLocales := []string{
		"en", "zh-CN", "zh-TW", "ja", "de", "es", "fr", "it", "ko",
		"pt-BR", "ru", "tr", "pl", "cs", "ar", "vi", "id",
	}
	indexRaw, err := fs.ReadFile(staticFS, "index.html")
	if err != nil {
		t.Fatalf("read embedded index.html: %v", err)
	}
	indexText := string(indexRaw)
	if !strings.Contains(indexText, `<option value="system"`) {
		t.Fatalf("embedded index.html missing system language option")
	}
	if !strings.Contains(indexText, `dir="ltr"`) {
		t.Fatalf("embedded index.html missing explicit dir=\"ltr\"")
	}
	for _, code := range expectedLocales {
		wantOpt := fmt.Sprintf(`<option value="%s"`, code)
		if count := strings.Count(indexText, wantOpt); count != 2 {
			t.Fatalf("embedded index.html option %q count = %d, want 2 (login + app pickers)", wantOpt, count)
		}
	}
	localeRaw, err := fs.ReadFile(staticFS, "locale.js")
	if err != nil {
		t.Fatalf("read embedded locale.js: %v", err)
	}
	localeText := string(localeRaw)
	for _, code := range expectedLocales {
		if !strings.Contains(localeText, fmt.Sprintf(`"%s"`, code)) {
			t.Fatalf("embedded locale.js missing locale code %q", code)
		}
		if code != "zh-CN" && !strings.Contains(localeText, fmt.Sprintf(`"%s": {`, code)) {
			t.Fatalf("embedded locale.js missing dictionary block for %q", code)
		}
	}

	r := gin.New()
	RegisterStaticUIRoutes(r)

	for _, tc := range []struct {
		path       string
		wantCode   int
		wantCT     string
		wantCache  string
	}{
		{"/", http.StatusOK, "text/html; charset=utf-8", "no-cache, no-store, must-revalidate"},
		{"/admin/ui", http.StatusOK, "text/html; charset=utf-8", "no-cache, no-store, must-revalidate"},
		{"/admin/ui/index.html", http.StatusOK, "text/html; charset=utf-8", "no-cache, no-store, must-revalidate"},
		{"/admin/ui/app.css", http.StatusOK, "text/css; charset=utf-8", "no-cache"},
		{"/admin/ui/app.js", http.StatusOK, "application/javascript; charset=utf-8", "no-cache"},
		{"/admin/ui/locale.js", http.StatusOK, "application/javascript; charset=utf-8", "no-cache"},
		{"/admin/ui/../secret", http.StatusNotFound, "", ""},
		{"/admin/ui/nonexistent.js", http.StatusNotFound, "", ""},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != tc.wantCode {
			t.Fatalf("GET %s status = %d, want %d", tc.path, w.Code, tc.wantCode)
		}
		if tc.wantCT != "" && w.Header().Get("Content-Type") != tc.wantCT {
			t.Fatalf("GET %s Content-Type = %q, want %q", tc.path, w.Header().Get("Content-Type"), tc.wantCT)
		}
		if tc.wantCache != "" && w.Header().Get("Cache-Control") != tc.wantCache {
			t.Fatalf("GET %s Cache-Control = %q, want %q", tc.path, w.Header().Get("Cache-Control"), tc.wantCache)
		}
	}
}

func TestOrgHandler_MaxBytesReader_409Conflict_AndAllEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &fakeOrgService{}
	h := NewOrgHandler(svc)

	r := gin.New()
	r.Use(func(c *gin.Context) {
		c.Set(founderContextKey, &model.User{UserID: "u_founder", Account: "founder"})
		c.Next()
	})
	orgGroup := r.Group("/admin/org")
	orgGroup.GET("/snapshot", h.GetOrgSnapshot)
	orgGroup.POST("/apply", h.ApplyOrgSnapshot)
	orgGroup.GET("/overview", h.GetOrgOverview)
	orgGroup.GET("/memberships", h.GetOrgMemberships)
	orgGroup.POST("/users/query", h.QueryOrgUsers)
	orgGroup.GET("/employee_records", h.GetOrgEmployeeRecords)
	orgGroup.POST("/commit", h.CommitOrgChanges)
	orgGroup.POST("/upsert_department", h.UpsertDepartment)

	// 1. 8 MiB MaxBytesReader enforced on /admin/org/apply and /admin/org/commit.
	oversized8M := append([]byte(`{"departments":[],"members":[],"pad":"`), bytes.Repeat([]byte("a"), 8<<20)...)
	oversized8M = append(oversized8M, []byte(`"}`)...)
	for _, path := range []string{"/admin/org/apply", "/admin/org/commit"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(oversized8M)))
		var env struct {
			ErrCode int `json:"errCode"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &env)
		if env.ErrCode != errs.ArgsError {
			t.Fatalf("%s oversized (>8MiB) errCode = %d, want ArgsError (%d); body=%s", path, env.ErrCode, errs.ArgsError, w.Body.String())
		}
	}

	// 2. 4 MiB MaxBytesReader enforced on /admin/org/users/query.
	oversized4M := append([]byte(`{"search":"`), bytes.Repeat([]byte("b"), 4<<20)...)
	oversized4M = append(oversized4M, []byte(`"}`)...)
	w4M := httptest.NewRecorder()
	r.ServeHTTP(w4M, httptest.NewRequest(http.MethodPost, "/admin/org/users/query", bytes.NewReader(oversized4M)))
	var env4M struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(w4M.Body.Bytes(), &env4M)
	if env4M.ErrCode != errs.ArgsError {
		t.Fatalf("/admin/org/users/query oversized (>4MiB) errCode = %d, want ArgsError (%d)", env4M.ErrCode, errs.ArgsError)
	}

	// 3. Optimistic lock conflict maps repo.ErrOrgWriteSuperseded -> HTTP 409 with exact message.
	svc.applyErr = repo.ErrOrgWriteSuperseded
	svc.commitErr = fmt.Errorf("wrapped: %w", repo.ErrOrgWriteSuperseded)
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/admin/org/apply", `{"expectedVersion":3,"departments":[],"members":[]}`},
		{"/admin/org/commit", `{"expectedVersion":3,"departments":[],"members":[]}`},
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body)))
		if w.Code != http.StatusConflict {
			t.Fatalf("%s conflict status = %d, want 409; body=%s", tc.path, w.Code, w.Body.String())
		}
		var conflictBody struct {
			ErrCode int    `json:"errCode"`
			ErrMsg  string `json:"errMsg"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &conflictBody); err != nil {
			t.Fatalf("unmarshal 409 body failed: %v", err)
		}
		if conflictBody.ErrCode != http.StatusConflict || conflictBody.ErrMsg != orgConflictErrMsg {
			t.Fatalf("%s 409 body mismatch: got %+v, want errMsg=%q", tc.path, conflictBody, orgConflictErrMsg)
		}
	}

	// 4. Success paths & query/body forwarding.
	svc.applyErr = nil
	svc.commitErr = nil

	wSnap := httptest.NewRecorder()
	r.ServeHTTP(wSnap, httptest.NewRequest(http.MethodGet, "/admin/org/snapshot", nil))
	if wSnap.Code != http.StatusOK {
		t.Fatalf("GET /admin/org/snapshot status = %d", wSnap.Code)
	}

	wApply := httptest.NewRecorder()
	r.ServeHTTP(wApply, httptest.NewRequest(http.MethodPost, "/admin/org/apply", strings.NewReader(`{"expectedVersion":5,"departments":[],"members":[]}`)))
	if wApply.Code != http.StatusOK || svc.lastFounderID != "u_founder" || svc.lastFounderAccount != "founder" {
		t.Fatalf("POST /admin/org/apply failed: status=%d founder=(%q,%q)", wApply.Code, svc.lastFounderID, svc.lastFounderAccount)
	}

	wCommitMissingVer := httptest.NewRecorder()
	r.ServeHTTP(wCommitMissingVer, httptest.NewRequest(http.MethodPost, "/admin/org/commit", strings.NewReader(`{"departments":[],"members":[]}`)))
	var envMissingVer struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wCommitMissingVer.Body.Bytes(), &envMissingVer)
	if envMissingVer.ErrCode != errs.ArgsError {
		t.Fatalf("/admin/org/commit without expectedVersion errCode = %d, want ArgsError", envMissingVer.ErrCode)
	}

	wCommit := httptest.NewRecorder()
	r.ServeHTTP(wCommit, httptest.NewRequest(http.MethodPost, "/admin/org/commit", strings.NewReader(`{"expectedVersion":5,"departments":[],"members":[]}`)))
	if wCommit.Code != http.StatusOK || svc.lastCommitReq == nil || *svc.lastCommitReq.ExpectedVersion != 5 {
		t.Fatalf("POST /admin/org/commit failed: status=%d req=%+v", wCommit.Code, svc.lastCommitReq)
	}

	wOver := httptest.NewRecorder()
	r.ServeHTTP(wOver, httptest.NewRequest(http.MethodGet, "/admin/org/overview", nil))
	if wOver.Code != http.StatusOK {
		t.Fatalf("GET /admin/org/overview status = %d", wOver.Code)
	}

	wMem := httptest.NewRecorder()
	r.ServeHTTP(wMem, httptest.NewRequest(http.MethodGet, "/admin/org/memberships", nil))
	if wMem.Code != http.StatusOK {
		t.Fatalf("GET /admin/org/memberships status = %d", wMem.Code)
	}

	wQuery := httptest.NewRecorder()
	r.ServeHTTP(wQuery, httptest.NewRequest(http.MethodPost, "/admin/org/users/query", strings.NewReader(`{"page":2,"search":"alice","scope":"in_org"}`)))
	if wQuery.Code != http.StatusOK || svc.lastQueryUsersReq == nil || svc.lastQueryUsersReq.Page != 2 || svc.lastQueryUsersReq.Search != "alice" {
		t.Fatalf("POST /admin/org/users/query failed: status=%d req=%+v", wQuery.Code, svc.lastQueryUsersReq)
	}

	wRecs := httptest.NewRecorder()
	r.ServeHTTP(wRecs, httptest.NewRequest(http.MethodGet, "/admin/org/employee_records?userID=u_1&status=active&search=eng&page=3", nil))
	if wRecs.Code != http.StatusOK || svc.lastRecordsQuery == nil || svc.lastRecordsQuery.UserID != "u_1" || svc.lastRecordsQuery.Status != "active" || svc.lastRecordsQuery.Search != "eng" || svc.lastRecordsQuery.Page != 3 {
		t.Fatalf("GET /admin/org/employee_records failed: status=%d req=%+v", wRecs.Code, svc.lastRecordsQuery)
	}

	wUpsert := httptest.NewRecorder()
	r.ServeHTTP(wUpsert, httptest.NewRequest(http.MethodPost, "/admin/org/upsert_department", strings.NewReader(`{"path":"R&D/Platform","sortOrder":2}`)))
	if wUpsert.Code != http.StatusOK || svc.lastUpsertReq == nil || svc.lastUpsertReq.Path != "R&D/Platform" || svc.lastUpsertReq.SortOrder != 2 {
		t.Fatalf("POST /admin/org/upsert_department failed: status=%d req=%+v", wUpsert.Code, svc.lastUpsertReq)
	}
}
