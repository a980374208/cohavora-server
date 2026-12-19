// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mw

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	jwtv5 "github.com/golang-jwt/jwt/v5"
	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
)

type fakeTokenValidator struct {
	validateResp *dto.ValidateAccessTokenResp
	validateErr  error
	seenOpID     string
	validateCall int32
}

func (f *fakeTokenValidator) ValidateAccessToken(ctx context.Context, _ *dto.ValidateAccessTokenReq) (*dto.ValidateAccessTokenResp, error) {
	atomic.AddInt32(&f.validateCall, 1)
	f.seenOpID = reqctx.FromContext(ctx).OperationID
	return f.validateResp, f.validateErr
}

func (f *fakeTokenValidator) AckSessionVersion(_ context.Context, _ *dto.AckSessionVersionReq) (*dto.AckSessionVersionResp, error) {
	return &dto.AckSessionVersionResp{Ok: true}, nil
}

type blockingAckValidator struct {
	*fakeTokenValidator
	ackStarted chan struct{}
	ackRelease chan struct{}
	ackCount   int32
	ackOpID    string
}

func (b *blockingAckValidator) AckSessionVersion(ctx context.Context, _ *dto.AckSessionVersionReq) (*dto.AckSessionVersionResp, error) {
	if atomic.AddInt32(&b.ackCount, 1) == 1 {
		b.ackOpID = reqctx.FromContext(ctx).OperationID
		close(b.ackStarted)
		<-b.ackRelease
	}
	return &dto.AckSessionVersionResp{Ok: true}, nil
}

type stubSessionRedis struct {
	goredis.UniversalClient
	values map[string]string
	err    error
}

func (s *stubSessionRedis) Set(_ context.Context, key string, val any, _ time.Duration) *goredis.StatusCmd {
	if s.values == nil {
		s.values = make(map[string]string)
	}
	switch v := val.(type) {
	case []byte:
		s.values[key] = string(v)
	case string:
		s.values[key] = v
	}
	return goredis.NewStatusResult("OK", nil)
}

func (s *stubSessionRedis) MGet(_ context.Context, keys ...string) *goredis.SliceCmd {
	if s.err != nil {
		return goredis.NewSliceResult(nil, s.err)
	}
	out := make([]any, len(keys))
	for i, k := range keys {
		if v, ok := s.values[k]; ok {
			out[i] = v
		}
	}
	return goredis.NewSliceResult(out, nil)
}

func TestCorsAndOperationIDMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)

	pub := gin.New()
	pub.Use(PublicCorsHandler(), ParseOperationID())
	pub.POST("/echo", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"ginOpID": c.GetString(CtxOperationIDKey),
			"ctxOpID": reqctx.FromContext(c.Request.Context()).OperationID,
		})
	})

	// 1. Public OPTIONS preflight returns 204 with CORS headers.
	optReq := httptest.NewRequest(http.MethodOptions, "/echo", nil)
	optRec := httptest.NewRecorder()
	pub.ServeHTTP(optRec, optReq)
	if optRec.Code != http.StatusNoContent {
		t.Fatalf("public OPTIONS status = %d, want 204", optRec.Code)
	}
	if optRec.Header().Get("Access-Control-Allow-Origin") != "*" ||
		optRec.Header().Get("Access-Control-Allow-Headers") != "*" ||
		optRec.Header().Get("Access-Control-Allow-Methods") != "GET, POST, PUT, DELETE, OPTIONS" {
		t.Fatalf("unexpected public CORS headers: %+v", optRec.Header())
	}

	// 2. Public POST without operationID fails with ArgsError (1001).
	noOpRec := httptest.NewRecorder()
	pub.ServeHTTP(noOpRec, httptest.NewRequest(http.MethodPost, "/echo", nil))
	var errEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(noOpRec.Body.Bytes(), &errEnv)
	if noOpRec.Code != http.StatusOK || errEnv.ErrCode != errs.ArgsError {
		t.Fatalf("expected ArgsError (1001) on POST without operationID, got code=%d body=%s", noOpRec.Code, noOpRec.Body.String())
	}

	// 3. Public POST with operationID propagates into Gin and reqctx.
	opReq := httptest.NewRequest(http.MethodPost, "/echo", nil)
	opReq.Header.Set("operationID", "client-op-42")
	opRec := httptest.NewRecorder()
	pub.ServeHTTP(opRec, opReq)
	var echoBody struct {
		GinOpID string `json:"ginOpID"`
		CtxOpID string `json:"ctxOpID"`
	}
	_ = json.Unmarshal(opRec.Body.Bytes(), &echoBody)
	if echoBody.GinOpID != "client-op-42" || echoBody.CtxOpID != "client-op-42" {
		t.Fatalf("operationID mismatch: %+v", echoBody)
	}

	// 4. Admin CORS + EnsureSyntheticOperationID("adm-") synthesizes adm-<12hex>.
	adm := gin.New()
	adm.Use(AdminCorsHandler(), EnsureSyntheticOperationID("adm-"))
	adm.GET("/admin/me", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"hdr":     c.GetHeader("operationID"),
			"ginOpID": c.GetString(CtxOperationIDKey),
			"ctxOpID": reqctx.FromContext(c.Request.Context()).OperationID,
		})
	})

	admOpt := httptest.NewRecorder()
	adm.ServeHTTP(admOpt, httptest.NewRequest(http.MethodOptions, "/admin/me", nil))
	if admOpt.Code != http.StatusNoContent ||
		admOpt.Header().Get("Access-Control-Expose-Headers") != "Content-Length, Content-Type" {
		t.Fatalf("unexpected admin OPTIONS response: code=%d hdr=%+v", admOpt.Code, admOpt.Header())
	}

	admReq := httptest.NewRequest(http.MethodGet, "/admin/me", nil)
	admReq.Header.Set("operationID", "   ")
	admRec := httptest.NewRecorder()
	adm.ServeHTTP(admRec, admReq)
	var admBody struct {
		Hdr     string `json:"hdr"`
		GinOpID string `json:"ginOpID"`
		CtxOpID string `json:"ctxOpID"`
	}
	_ = json.Unmarshal(admRec.Body.Bytes(), &admBody)
	if !strings.HasPrefix(admBody.GinOpID, "adm-") || len(admBody.GinOpID) != 16 ||
		admBody.GinOpID != admBody.Hdr || admBody.GinOpID != admBody.CtxOpID {
		t.Fatalf("unexpected synthetic operationID: %+v", admBody)
	}
}

func TestCheckTokenAndCheckTokenWS_ContractAnd503(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const jwtSecret = "mw-test-secret-0123456789-abcdef"
	jwtMgr := jwt.NewManager(jwt.Options{
		Secret:  jwtSecret,
		Expires: 2 * time.Hour,
	})
	validJWT, _, _, err := jwtMgr.CreateAccessToken(jwt.AccessClaims{
		UserID:        "10000",
		SessionID:     "sess_win",
		DeviceID:      "dev_win",
		Platform:      "windows",
		PlatformGroup: "desktop",
		TokenVersion:  1,
		AuthEpoch:     1,
	}, time.Hour)
	if err != nil {
		t.Fatalf("CreateAccessToken failed: %v", err)
	}
	expiredJWT, err := jwtv5.NewWithClaims(jwtv5.SigningMethodHS256, jwt.AccessClaims{
		UserID:    "10000",
		SessionID: "sess_win",
		RegisteredClaims: jwtv5.RegisteredClaims{
			ExpiresAt: jwtv5.NewNumericDate(time.Now().Add(-5 * time.Minute)),
			IssuedAt:  jwtv5.NewNumericDate(time.Now().Add(-10 * time.Minute)),
		},
	}).SignedString([]byte(jwtSecret))
	if err != nil {
		t.Fatalf("sign expired JWT failed: %v", err)
	}
	sessionlessJWT, _, _, err := jwtMgr.CreateAccessToken(jwt.AccessClaims{
		UserID: "10000",
	}, time.Hour)
	if err != nil {
		t.Fatalf("CreateAccessToken sessionless failed: %v", err)
	}

	val := &fakeTokenValidator{}
	authMW := NewAuthMiddleware(AuthOptions{
		JWT:       jwtMgr,
		Validator: val,
	})

	r := gin.New()
	r.Use(EnsureSyntheticOperationID("srv-"))
	r.GET("/api/ping", authMW.CheckToken(), func(c *gin.Context) {
		rc := reqctx.FromContext(c.Request.Context())
		c.JSON(http.StatusOK, gin.H{
			"userID":        c.GetString(CtxUserIDKey),
			"sessionID":     c.GetString(CtxSessionIDKey),
			"deviceID":      c.GetString(CtxDeviceIDKey),
			"platform":      c.GetString(CtxPlatformKey),
			"platformGroup": c.GetString(CtxPlatformGroupKey),
			"rcUserID":      rc.UserID,
			"rcSessionID":   rc.SessionID,
			"rcOpID":        rc.OperationID,
		})
	})
	r.GET("/ws/events", authMW.CheckTokenWS(), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	// 1. Missing token header -> 1502 on HTTP and 401 token_invalid on WS.
	recMissingHTTP := httptest.NewRecorder()
	r.ServeHTTP(recMissingHTTP, httptest.NewRequest(http.MethodGet, "/api/ping", nil))
	var missingEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(recMissingHTTP.Body.Bytes(), &missingEnv)
	if recMissingHTTP.Code != http.StatusOK || missingEnv.ErrCode != errs.TokenInvalidError {
		t.Fatalf("missing token HTTP got status=%d body=%s", recMissingHTTP.Code, recMissingHTTP.Body.String())
	}

	reqExpHTTP := httptest.NewRequest(http.MethodGet, "/api/ping", nil)
	reqExpHTTP.Header.Set("token", expiredJWT)
	recExpHTTP := httptest.NewRecorder()
	r.ServeHTTP(recExpHTTP, reqExpHTTP)
	var expEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(recExpHTTP.Body.Bytes(), &expEnv)
	if recExpHTTP.Code != http.StatusOK || expEnv.ErrCode != errs.TokenExpiredError {
		t.Fatalf("expired token HTTP got status=%d body=%s", recExpHTTP.Code, recExpHTTP.Body.String())
	}

	recMissingWS := httptest.NewRecorder()
	r.ServeHTTP(recMissingWS, httptest.NewRequest(http.MethodGet, "/ws/events", nil))
	if recMissingWS.Code != http.StatusUnauthorized ||
		recMissingWS.Header().Get("X-Api-Status-Code") != "token_invalid" {
		t.Fatalf("missing token WS got status=%d hdr=%q", recMissingWS.Code, recMissingWS.Header().Get("X-Api-Status-Code"))
	}

	// 2. Sessionless legacy JWT rejected immediately as 1502 without invoking validator.
	for _, path := range []string{"/api/ping", "/ws/events"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("token", sessionlessJWT)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if path == "/ws/events" {
			if w.Code != http.StatusUnauthorized || w.Header().Get("X-Api-Status-Code") != "token_invalid" {
				t.Fatalf("WS accepted/wrongly mapped sessionless JWT: %d %s", w.Code, w.Body.String())
			}
		} else {
			var env struct {
				ErrCode int `json:"errCode"`
			}
			_ = json.Unmarshal(w.Body.Bytes(), &env)
			if env.ErrCode != errs.TokenInvalidError {
				t.Fatalf("HTTP sessionless JWT errCode=%d, want 1502", env.ErrCode)
			}
		}
	}
	if atomic.LoadInt32(&val.validateCall) != 0 {
		t.Fatalf("expected validator not called for missing/sessionless tokens, got %d calls", val.validateCall)
	}

	// 3. Valid JWT populates Gin keys and reqctx.
	val.validateResp = &dto.ValidateAccessTokenResp{
		UserID:        "10000",
		SessionID:     "sess_win",
		DeviceID:      "dev_win",
		Platform:      "windows",
		PlatformGroup: "desktop",
		TokenVersion:  1,
		AuthEpoch:     1,
	}
	reqOK := httptest.NewRequest(http.MethodGet, "/api/ping", nil)
	reqOK.Header.Set("token", validJWT)
	wOK := httptest.NewRecorder()
	r.ServeHTTP(wOK, reqOK)
	if wOK.Code != http.StatusOK {
		t.Fatalf("valid token status=%d body=%s", wOK.Code, wOK.Body.String())
	}
	var okBody map[string]string
	_ = json.Unmarshal(wOK.Body.Bytes(), &okBody)
	if okBody["userID"] != "10000" || okBody["sessionID"] != "sess_win" ||
		okBody["deviceID"] != "dev_win" || okBody["platform"] != "windows" ||
		okBody["platformGroup"] != "desktop" || okBody["rcUserID"] != "10000" ||
		okBody["rcSessionID"] != "sess_win" || !strings.HasPrefix(okBody["rcOpID"], "srv-") {
		t.Fatalf("unexpected bound context: %+v", okBody)
	}

	// 4. All CheckTokenWS 401 mappings.
	val.validateResp = nil
	wsCases := []struct {
		name     string
		tok      string
		err      error
		wantCode string
		wantMsg  string
		wantNum  int
	}{
		{"expired", expiredJWT, nil, "token_expired", "access token expired", errs.TokenExpiredError},
		{"duplicated", validJWT, errs.ErrKickOffMeeting.Wrap(), "duplicated_login", "session replaced by another login", errs.KickOffMeetingError},
		{"disabled", validJWT, errs.ErrAccountDisabled.Wrap(), "account_disabled", "account has been disabled", errs.AccountDisabledError},
		{"password", validJWT, errs.ErrPasswordChanged.Wrap(), "password_changed", "password changed, please login again", errs.PasswordChangedError},
		{"refresh_exp", validJWT, errs.ErrRefreshTokenExpired.Wrap(), "refresh_expired", "session expired, please login again", errs.RefreshTokenExpiredError},
		{"revoked", validJWT, errs.ErrSessionRevoked.Wrap(), "token_revoked", "session has been revoked", errs.SessionRevokedError},
		{"reuse", validJWT, errs.ErrRefreshTokenReuse.Wrap(), "token_revoked", "session has been revoked", errs.RefreshTokenReuseError},
		{"rt_invalid", validJWT, errs.ErrRefreshTokenInvalid.Wrap(), "token_revoked", "session has been revoked", errs.RefreshTokenInvalidError},
		{"not_found_tok", validJWT, errs.ErrUserTokenNotFoundErr.Wrap(), "token_invalid", "invalid or expired token", errs.NotFoundUserTokenErr},
	}
	for _, tc := range wsCases {
		t.Run("ws_"+tc.name, func(t *testing.T) {
			val.validateErr = tc.err
			req := httptest.NewRequest(http.MethodGet, "/ws/events", nil)
			req.Header.Set("token", tc.tok)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != http.StatusUnauthorized {
				t.Fatalf("status=%d, want 401", w.Code)
			}
			if w.Header().Get("X-Api-Status-Code") != tc.wantCode || w.Header().Get("X-Api-Message") != tc.wantMsg {
				t.Fatalf("headers=(%q,%q) want (%q,%q)", w.Header().Get("X-Api-Status-Code"), w.Header().Get("X-Api-Message"), tc.wantCode, tc.wantMsg)
			}
			var wsBody struct {
				Code    string `json:"code"`
				ErrCode int    `json:"errCode"`
				Message string `json:"message"`
			}
			_ = json.Unmarshal(w.Body.Bytes(), &wsBody)
			if wsBody.Code != tc.wantCode || wsBody.ErrCode != tc.wantNum || wsBody.Message != tc.wantMsg {
				t.Fatalf("body=%+v want code=%q errCode=%d msg=%q", wsBody, tc.wantCode, tc.wantNum, tc.wantMsg)
			}
		})
	}

	// 5. Non-auth backend outages return 503 on both CheckToken and CheckTokenWS (without WS auth headers).
	for _, backendErr := range []error{
		errs.ErrDatabase.WrapMsg("mongo down"),
		errs.ErrInternalServer.WrapMsg("internal failure"),
		errs.ErrNetwork.WrapMsg("timeout"),
		context.DeadlineExceeded,
		errors.New("redis connection refused"),
	} {
		val.validateErr = backendErr

		wHTTP := httptest.NewRecorder()
		reqHTTP := httptest.NewRequest(http.MethodGet, "/api/ping", nil)
		reqHTTP.Header.Set("token", validJWT)
		r.ServeHTTP(wHTTP, reqHTTP)
		if wHTTP.Code != http.StatusServiceUnavailable {
			t.Fatalf("HTTP outage status=%d, want 503 for err=%v", wHTTP.Code, backendErr)
		}
		var outHTTP struct {
			ErrCode int    `json:"errCode"`
			ErrMsg  string `json:"errMsg"`
		}
		_ = json.Unmarshal(wHTTP.Body.Bytes(), &outHTTP)
		if outHTTP.ErrCode != errs.ServerInternalError || outHTTP.ErrMsg != "authentication service temporarily unavailable" {
			t.Fatalf("unexpected HTTP 503 body: %s", wHTTP.Body.String())
		}

		wWS := httptest.NewRecorder()
		reqWS := httptest.NewRequest(http.MethodGet, "/ws/events", nil)
		reqWS.Header.Set("token", validJWT)
		r.ServeHTTP(wWS, reqWS)
		if wWS.Code != http.StatusServiceUnavailable {
			t.Fatalf("WS outage status=%d, want 503 for err=%v", wWS.Code, backendErr)
		}
		if wWS.Header().Get("X-Api-Status-Code") != "" || wWS.Header().Get("X-Api-Message") != "" {
			t.Fatalf("WS 503 must omit X-Api-* headers, got %+v", wWS.Header())
		}
		var outWS struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(wWS.Body.Bytes(), &outWS)
		if outWS.Code != "service_unavailable" || outWS.Message != "authentication service temporarily unavailable" {
			t.Fatalf("unexpected WS 503 body: %s", wWS.Body.String())
		}
	}
}

func TestRedisHotPathValidationGraceAsyncAckAndFallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rdb := &stubSessionRedis{values: make(map[string]string)}
	sc := redisrepo.NewSessionCache(rdb, "grace-secret", nil)

	nowMs := time.Now().UnixMilli()
	futureExpMs := nowMs + int64(time.Hour/time.Millisecond)
	ctx := context.Background()

	if err := sc.SetUserEpochCache(ctx, "u_hot", &repo.UserEpochEntry{AuthEpoch: 2, Status: model.UserStatusActive}, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := sc.SetSessionCache(ctx, "sid_hot", &repo.SessionCacheEntry{
		UserID:              "u_hot",
		DeviceID:            "dev_hot",
		Platform:            "windows",
		PlatformGroup:       "desktop",
		TokenVersion:        3,
		CurrentVerAcked:     false,
		AuthEpoch:           2,
		Status:              model.SessionStatusActive,
		PrevVerGraceUntilMs: nowMs + 10_000,
		ExpiresAtMs:         futureExpMs,
	}, time.Hour); err != nil {
		t.Fatal(err)
	}

	ackVal := &blockingAckValidator{
		fakeTokenValidator: &fakeTokenValidator{},
		ackStarted:         make(chan struct{}),
		ackRelease:         make(chan struct{}),
	}
	m := NewAuthMiddleware(AuthOptions{
		Redis:       rdb,
		Validator:   ackVal,
		TokenConfig: config.TokenConfig{AccessVersionGraceSeconds: 30},
	})

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodGet, "/", nil).WithContext(
		reqctx.WithContext(context.Background(), reqctx.RequestContext{OperationID: "op-ack-1"}),
	)

	// 1. Current unacked TokenVersion hits Redis hot path and coalesces async acks.
	curClaims := &jwt.AccessClaims{UserID: "u_hot", SessionID: "sid_hot", TokenVersion: 3, AuthEpoch: 2}
	if _, err := m.validateSessionAt(c, curClaims, "", nowMs); err != nil {
		t.Fatalf("current version hot path failed: %v", err)
	}
	<-ackVal.ackStarted
	for i := 0; i < 6; i++ {
		if _, err := m.validateSessionAt(c, curClaims, "", nowMs); err != nil {
			t.Fatalf("concurrent hot path call %d failed: %v", i, err)
		}
	}
	time.Sleep(20 * time.Millisecond)
	close(ackVal.ackRelease)
	time.Sleep(20 * time.Millisecond)
	if got := atomic.LoadInt32(&ackVal.ackCount); got != 1 {
		t.Fatalf("expected 1 coalesced AckSessionVersion call, got %d", got)
	}
	if ackVal.ackOpID != "op-ack-1" {
		t.Fatalf("expected async ack to carry OperationID op-ack-1, got %q", ackVal.ackOpID)
	}
	if atomic.LoadInt32(&ackVal.validateCall) != 0 {
		t.Fatalf("expected Redis hot path to skip fallback validator")
	}

	// 2. Previous TokenVersion accepted within grace window, rejected after grace window.
	prevClaims := &jwt.AccessClaims{UserID: "u_hot", SessionID: "sid_hot", TokenVersion: 2, AuthEpoch: 2}
	if _, err := m.validateSessionAt(c, prevClaims, "", nowMs+10_000); err != nil {
		t.Fatalf("previous version within grace failed: %v", err)
	}
	if _, err := m.validateSessionAt(c, prevClaims, "", nowMs+10_001); !errs.IsCode(err, errs.SessionRevokedError) {
		t.Fatalf("previous version past grace got %v, want SessionRevokedError", err)
	}

	// 3. Epoch mismatch -> 100013 PasswordChangedError.
	badEpoch := &jwt.AccessClaims{UserID: "u_hot", SessionID: "sid_hot", TokenVersion: 3, AuthEpoch: 1}
	if _, err := m.validateSessionAt(c, badEpoch, "", nowMs); !errs.IsCode(err, errs.PasswordChangedError) {
		t.Fatalf("epoch mismatch got %v, want PasswordChangedError", err)
	}

	// 4. Disabled user -> 100012 AccountDisabledError.
	_ = sc.SetUserEpochCache(ctx, "u_hot", &repo.UserEpochEntry{AuthEpoch: 2, Status: model.UserStatusDisabled}, time.Hour)
	if _, err := m.validateSessionAt(c, curClaims, "", nowMs); !errs.IsCode(err, errs.AccountDisabledError) {
		t.Fatalf("disabled account got %v, want AccountDisabledError", err)
	}
	_ = sc.SetUserEpochCache(ctx, "u_hot", &repo.UserEpochEntry{AuthEpoch: 2, Status: model.UserStatusActive}, time.Hour)

	// 5. LegacySingleToken rejected as SessionRevokedError (100014).
	_ = sc.SetSessionCache(ctx, "sid_leg", &repo.SessionCacheEntry{
		UserID: "u_hot", DeviceID: "dev_hot", Platform: "windows", PlatformGroup: "desktop",
		LegacySingleToken: true, TokenVersion: 1, AuthEpoch: 2, Status: model.SessionStatusActive, ExpiresAtMs: futureExpMs,
	}, time.Hour)
	if _, err := m.validateSessionAt(c, &jwt.AccessClaims{UserID: "u_hot", SessionID: "sid_leg", TokenVersion: 1, AuthEpoch: 2}, "", nowMs); !errs.IsCode(err, errs.SessionRevokedError) {
		t.Fatalf("legacy session got %v, want SessionRevokedError", err)
	}

	// 6. Expiry boundary: ExpiresAtMs <= nowMs rejected as 100015.
	if _, err := m.validateSessionAt(c, curClaims, "", futureExpMs); !errs.IsCode(err, errs.RefreshTokenExpiredError) {
		t.Fatalf("exact expiry boundary got %v, want RefreshTokenExpiredError", err)
	}

	// 7. Redis error falls back to Validator.ValidateAccessToken.
	rdb.err = errors.New("redis down")
	ackVal.validateResp = &dto.ValidateAccessTokenResp{UserID: "u_hot", SessionID: "sid_hot"}
	resp, err := m.validateSessionAt(c, curClaims, "raw-tok", nowMs)
	if err != nil || resp == nil || resp.UserID != "u_hot" || atomic.LoadInt32(&ackVal.validateCall) != 1 {
		t.Fatalf("fallback on Redis error failed: resp=%+v err=%v calls=%d", resp, err, ackVal.validateCall)
	}
}
