// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

type fakeAuthAndValidator struct {
	lastLoginReq      *dto.LoginWithSessionReq
	lastGuestLoginReq *dto.GuestLoginReq
	lastRefreshReq    *dto.RefreshTokenReq
	lastListReq     *dto.ListUserSessionsReq
	lastRevokeReq   *dto.RevokeSessionReq
	lastLogoutReq   *dto.LogoutSessionReq
	lastPasswordReq *dto.ChangePasswordReq
	lastOpID        string
	validateErr     error
	validateResp    *dto.ValidateAccessTokenResp
}

func (f *fakeAuthAndValidator) ValidateAccessToken(ctx context.Context, _ *dto.ValidateAccessTokenReq) (*dto.ValidateAccessTokenResp, error) {
	f.lastOpID = reqctx.FromContext(ctx).OperationID
	if f.validateErr != nil {
		return nil, f.validateErr
	}
	if f.validateResp != nil {
		return f.validateResp, nil
	}
	return &dto.ValidateAccessTokenResp{
		UserID:        "u_pub_1",
		SessionID:     "sess_pub_1",
		DeviceID:      "dev_pub_1",
		Platform:      "windows",
		PlatformGroup: "desktop",
		TokenVersion:  1,
		AuthEpoch:     1,
	}, nil
}

func (f *fakeAuthAndValidator) AckSessionVersion(_ context.Context, _ *dto.AckSessionVersionReq) (*dto.AckSessionVersionResp, error) {
	return &dto.AckSessionVersionResp{Ok: true}, nil
}

func (f *fakeAuthAndValidator) LoginWithSession(ctx context.Context, req *dto.LoginWithSessionReq) (*dto.LoginWithSessionResp, error) {
	cp := *req
	f.lastLoginReq = &cp
	f.lastOpID = reqctx.FromContext(ctx).OperationID
	return &dto.LoginWithSessionResp{UserID: "u_pub_1", SessionID: "sess_1"}, nil
}

func (f *fakeAuthAndValidator) GuestLoginWithSession(ctx context.Context, req *dto.GuestLoginReq) (*dto.LoginWithSessionResp, error) {
	cp := *req
	f.lastGuestLoginReq = &cp
	f.lastOpID = reqctx.FromContext(ctx).OperationID
	nick := strings.TrimSpace(req.Nickname)
	if nick == "" {
		nick = "Guest"
	}
	return &dto.LoginWithSessionResp{
		UserID:      "guest_abcdef0123456789",
		SessionID:   "sess_guest_1",
		AccessToken: "guest_jwt",
		Nickname:    nick,
		IsGuest:     true,
	}, nil
}

func (f *fakeAuthAndValidator) RefreshToken(ctx context.Context, req *dto.RefreshTokenReq) (*dto.RefreshTokenResp, error) {
	cp := *req
	f.lastRefreshReq = &cp
	f.lastOpID = reqctx.FromContext(ctx).OperationID
	return &dto.RefreshTokenResp{SessionID: "sess_1", TokenVersion: 2}, nil
}

func (f *fakeAuthAndValidator) ListUserSessions(_ context.Context, req *dto.ListUserSessionsReq) (*dto.ListUserSessionsResp, error) {
	cp := *req
	f.lastListReq = &cp
	return &dto.ListUserSessionsResp{Sessions: []dto.SessionDTO{{SessionID: req.CurrentSessionID}}}, nil
}

func (f *fakeAuthAndValidator) RevokeSession(_ context.Context, req *dto.RevokeSessionReq) (*dto.RevokeSessionResp, error) {
	cp := *req
	f.lastRevokeReq = &cp
	return &dto.RevokeSessionResp{Revoked: true}, nil
}

func (f *fakeAuthAndValidator) LogoutSession(_ context.Context, req *dto.LogoutSessionReq) (*dto.LogoutSessionResp, error) {
	cp := *req
	f.lastLogoutReq = &cp
	return &dto.LogoutSessionResp{Revoked: true}, nil
}

func (f *fakeAuthAndValidator) ChangePassword(_ context.Context, req *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error) {
	cp := *req
	f.lastPasswordReq = &cp
	return &dto.ChangePasswordResp{}, nil
}

type fakeUserAccountService struct {
	lastReq *dto.GetUsersInfoReq
}

func (f *fakeUserAccountService) GetUsersInfo(_ context.Context, req *dto.GetUsersInfoReq) (*dto.GetUsersInfoResp, error) {
	cp := *req
	f.lastReq = &cp
	return &dto.GetUsersInfoResp{UsersInfo: []*dto.UserPublicInfo{{UserID: "u_1", Nickname: "Alice", Account: "alice"}}}, nil
}

type fakeMeetingAndAgentService struct {
	lastBookReq   *dto.BookMeetingReq
	lastImmedReq  *dto.CreateImmediateMeetingReq
	lastEndReq    *dto.EndMeetingReq
	lastUpdateReq *dto.UpdateMeetingReq
	lastAgentReq  *dto.RequestAgentTokenReq
	agentResp     *dto.RequestAgentTokenResp
}

func (f *fakeMeetingAndAgentService) BookMeeting(_ context.Context, req *dto.BookMeetingReq) (*dto.BookMeetingResp, error) {
	cp := *req
	f.lastBookReq = &cp
	return &dto.BookMeetingResp{E2EERequired: req.E2EERequired}, nil
}

func (f *fakeMeetingAndAgentService) CreateImmediateMeeting(_ context.Context, req *dto.CreateImmediateMeetingReq) (*dto.CreateImmediateMeetingResp, error) {
	cp := *req
	f.lastImmedReq = &cp
	return &dto.CreateImmediateMeetingResp{E2EERequired: req.E2EERequired}, nil
}

func (f *fakeMeetingAndAgentService) JoinMeeting(_ context.Context, _ *dto.JoinMeetingReq) (*dto.JoinMeetingResp, error) {
	return &dto.JoinMeetingResp{LiveKit: &dto.LiveKit{URL: "ws://lk", Token: "tok"}}, nil
}

func (f *fakeMeetingAndAgentService) GetMeetingToken(_ context.Context, req *dto.GetMeetingTokenReq) (*dto.GetMeetingTokenResp, error) {
	return &dto.GetMeetingTokenResp{MeetingID: req.MeetingID, LiveKit: &dto.LiveKit{URL: "ws://lk", Token: "tok"}}, nil
}

func (f *fakeMeetingAndAgentService) UpdateMeeting(_ context.Context, req *dto.UpdateMeetingReq) (*dto.UpdateMeetingResp, error) {
	cp := *req
	f.lastUpdateReq = &cp
	return &dto.UpdateMeetingResp{}, nil
}

func (f *fakeMeetingAndAgentService) GetMeeting(_ context.Context, _ *dto.GetMeetingReq) (*dto.GetMeetingResp, error) {
	return &dto.GetMeetingResp{}, nil
}

func (f *fakeMeetingAndAgentService) GetMeetings(_ context.Context, _ *dto.GetMeetingsReq) (*dto.GetMeetingsResp, error) {
	return &dto.GetMeetingsResp{MeetingDetails: []*dto.MeetingInfoSetting{}}, nil
}

func (f *fakeMeetingAndAgentService) LeaveMeeting(_ context.Context, _ *dto.LeaveMeetingReq) (*dto.LeaveMeetingResp, error) {
	return &dto.LeaveMeetingResp{}, nil
}

func (f *fakeMeetingAndAgentService) EndMeeting(_ context.Context, req *dto.EndMeetingReq) (*dto.EndMeetingResp, error) {
	cp := *req
	f.lastEndReq = &cp
	return &dto.EndMeetingResp{}, nil
}

func (f *fakeMeetingAndAgentService) SetPersonalMeetingSettings(_ context.Context, _ *dto.SetPersonalMeetingSettingsReq) (*dto.SetPersonalMeetingSettingsResp, error) {
	return &dto.SetPersonalMeetingSettingsResp{}, nil
}

func (f *fakeMeetingAndAgentService) GetPersonalMeetingSettings(_ context.Context, _ *dto.GetPersonalMeetingSettingsReq) (*dto.GetPersonalMeetingSettingsResp, error) {
	return &dto.GetPersonalMeetingSettingsResp{Setting: &dto.PersonalMeetingSetting{}}, nil
}

func (f *fakeMeetingAndAgentService) OperateRoomAllStream(_ context.Context, _ *dto.OperateRoomAllStreamReq) (*dto.OperateRoomAllStreamResp, error) {
	return &dto.OperateRoomAllStreamResp{}, nil
}

func (f *fakeMeetingAndAgentService) ModifyMeetingParticipantNickName(_ context.Context, _ *dto.ModifyMeetingParticipantNickNameReq) (*dto.ModifyMeetingParticipantNickNameResp, error) {
	return &dto.ModifyMeetingParticipantNickNameResp{}, nil
}

func (f *fakeMeetingAndAgentService) RemoveParticipants(_ context.Context, _ *dto.RemoveMeetingParticipantsReq) (*dto.RemoveMeetingParticipantsResp, error) {
	return &dto.RemoveMeetingParticipantsResp{}, nil
}

func (f *fakeMeetingAndAgentService) SetMeetingHostInfo(_ context.Context, _ *dto.SetMeetingHostInfoReq) (*dto.SetMeetingHostInfoResp, error) {
	return &dto.SetMeetingHostInfoResp{}, nil
}

func (f *fakeMeetingAndAgentService) RequestAgentToken(_ context.Context, req *dto.RequestAgentTokenReq) (*dto.RequestAgentTokenResp, error) {
	cp := *req
	f.lastAgentReq = &cp
	if f.agentResp != nil {
		return f.agentResp, nil
	}
	return &dto.RequestAgentTokenResp{MeetingID: req.MeetingID, AgentIdentity: "lk-agent-1"}, nil
}

func (f *fakeMeetingAndAgentService) GetAgentStatus(_ context.Context, req *dto.GetAgentStatusReq) (*dto.GetAgentStatusResp, error) {
	return &dto.GetAgentStatusResp{MeetingID: req.MeetingID, Agents: []dto.ExistingAgentInfo{}}, nil
}

type fakeWSGateway struct {
	called bool
	opID   string
	userID string
}

func (f *fakeWSGateway) HandleEvents(c *gin.Context) {
	f.called = true
	f.opID = CallerContext(c).OperationID
	f.userID = OpUserID(c)
	c.Status(http.StatusOK)
}

func newPublicTestRouter(t *testing.T) (*gin.Engine, string, *fakeAuthAndValidator, *fakeUserAccountService, *fakeMeetingAndAgentService, *fakeWSGateway) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	jwtMgr := jwt.NewManager(jwt.Options{
		Secret:  "public-router-test-secret-0123456789",
		Expires: time.Hour,
	})
	tok, _, _, err := jwtMgr.CreateAccessToken(jwt.AccessClaims{
		UserID:        "u_pub_1",
		SessionID:     "sess_pub_1",
		DeviceID:      "dev_pub_1",
		Platform:      "windows",
		PlatformGroup: "desktop",
		TokenVersion:  1,
		AuthEpoch:     1,
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	authSvc := &fakeAuthAndValidator{}
	userSvc := &fakeUserAccountService{}
	meetingSvc := &fakeMeetingAndAgentService{}
	wsGW := &fakeWSGateway{}
	authMW := mw.NewAuthMiddleware(mw.AuthOptions{
		JWT:       jwtMgr,
		Validator: authSvc,
	})

	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Auth:           authMW,
		AuthService:    authSvc,
		UserService:    userSvc,
		ContactService: &fakeContactService{},
		CallService:    &fakeCallService{},
		MeetingService: meetingSvc,
		AgentService:   meetingSvc,
		WSGateway:      wsGW,
		LoginLimiter:   mw.NewIPRateLimiter(120, time.Minute),
		RefreshLimiter: mw.NewDualBucketLimiter(nil, "refresh", 2, 10, time.Minute),
	})
	return engine, tok, authSvc, userSvc, meetingSvc, wsGW
}

func TestPublicRouter_RegistersExact83BusinessRoutesWithoutHealthProbes(t *testing.T) {
	engine, _, _, _, _, _ := newPublicTestRouter(t)
	routes := engine.Routes()
	if len(routes) != 83 {
		t.Fatalf("registered route count = %d, want 83", len(routes))
	}

	want := map[string]string{
		"POST /user/login":                              "",
		"POST /user/guest_login":                        "",
		"POST /user/refresh_token":                      "",
		"POST /user/sessions":                           "",
		"POST /user/revoke_session":                     "",
		"POST /user/get_users_info":                     "",
		"POST /user/update_user_password":               "",
		"POST /user/logout":                             "",
		"POST /user/get_profile":                        "",
		"POST /user/update_profile":                     "",
		"POST /user/register_push_token":                "",
		"POST /user/unregister_push_token":              "",
		"POST /directory/search":                        "",
		"POST /directory/get_org_tree":                  "",
		"POST /directory/get_dept_members":              "",
		"POST /contact/sync_snapshot":                   "",
		"POST /contact/upsert_relation":                 "",
		"POST /contact/remove_relation":                 "",
		"POST /contact/manage_group":                    "",
		"POST /contact/send_request":                    "",
		"POST /contact/handle_request":                  "",
		"POST /contact/list_requests":                   "",
		"POST /call/start":                              "",
		"POST /call/accept":                             "",
		"POST /call/reject":                             "",
		"POST /call/cancel":                             "",
		"POST /call/active":                             "",
		"GET /ws/events":                                "",
		"POST /webhook/livekit":                         "",
		"GET /downloads/i18n/manifest.json":             "",
		"GET /downloads/i18n/:filename":                 "",
		"POST /meeting/book_meeting":                    "",
		"POST /meeting/create_immediate_meeting":        "",
		"POST /meeting/join_meeting":                    "",
		"POST /meeting/get_meeting_token":               "",
		"POST /meeting/request_agent_token":             "",
		"POST /meeting/get_agent_status":                "",
		"POST /meeting/update_meeting":                  "",
		"POST /meeting/get_meeting":                     "",
		"POST /meeting/get_meetings":                    "",
		"POST /meeting/leave_meeting":                   "",
		"POST /meeting/end_meeting":                     "",
		"POST /meeting/set_personal_setting":            "",
		"POST /meeting/get_personal_setting":            "",
		"POST /meeting/operate_meeting_all_stream":      "",
		"POST /meeting/modify_meeting_participant_name": "",
		"POST /meeting/remove_participants":             "",
		"POST /meeting/set_meeting_host_info":           "",
		"POST /guild/list_joined":                       "",
		"POST /guild/create":                            "",
		"POST /guild/update":                            "",
		"POST /guild/delete":                            "",
		"POST /guild/join_by_invite":                    "",
		"POST /guild/leave":                             "",
		"POST /guild/kick_member":                       "",
		"POST /guild/create_invite":                     "",
		"POST /guild/list_members":                      "",
		"POST /guild/update_member_roles":               "",
		"POST /guild/upsert_role":                       "",
		"POST /guild/delete_role":                       "",
		"POST /guild/list_bans":                         "",
		"POST /guild/ban_member":                        "",
		"POST /guild/unban_member":                      "",
		"POST /guild/kick_voice_member":                 "",
		"POST /guild/create_channel":                    "",
		"POST /guild/update_channel":                    "",
		"POST /guild/delete_channel":                    "",
		"POST /guild/set_pref":                          "",
		"POST /guild/join_voice":                        "",
		"POST /guild/update_voice_state":                "",
		"POST /guild/leave_voice":                       "",
		"POST /channel_msg/history":                     "",
		"POST /channel_msg/send":                        "",
		"POST /channel_msg/react":                       "",
		"POST /channel_msg/pin":                         "",
		"POST /channel_msg/delete":                      "",
		"POST /channel_msg/search":                      "",
		"POST /dm/list_threads":                         "",
		"POST /dm/open_thread":                          "",
		"POST /dm/history":                              "",
		"POST /dm/send":                                 "",
		"POST /media/upload":                            "",
		"GET /media/:mediaId":                           "",
	}
	seen := make(map[string]bool, len(routes))
	for _, rt := range routes {
		key := rt.Method + " " + rt.Path
		if _, ok := want[key]; !ok {
			t.Fatalf("unexpected route registered: %s", key)
		}
		seen[key] = true
	}
	for key := range want {
		if !seen[key] {
			t.Fatalf("missing expected route: %s", key)
		}
	}
}

func TestPublicRouter_AuthUserBodyLimitsAndRateLimits(t *testing.T) {
	engine, tok, authSvc, userSvc, _, wsGW := newPublicTestRouter(t)

	// 1. OPTIONS preflight returns 204 without operationID.
	wOpt := httptest.NewRecorder()
	engine.ServeHTTP(wOpt, httptest.NewRequest(http.MethodOptions, "/user/login", nil))
	if wOpt.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS status=%d, want 204", wOpt.Code)
	}

	// 2. /ws/events synthesizes srv-<12hex> operationID when omitted.
	reqWS := httptest.NewRequest(http.MethodGet, "/ws/events", nil)
	reqWS.Header.Set("token", tok)
	wWS := httptest.NewRecorder()
	engine.ServeHTTP(wWS, reqWS)
	if wWS.Code != http.StatusOK || !wsGW.called || !strings.HasPrefix(wsGW.opID, "srv-") || len(wsGW.opID) != 16 {
		t.Fatalf("ws synthetic opID failed: code=%d called=%v opID=%q", wWS.Code, wsGW.called, wsGW.opID)
	}

	// 3. /webhook/livekit synthesizes srv- operationID and skips CheckToken (returns 503 when unconfigured).
	wWH := httptest.NewRecorder()
	engine.ServeHTTP(wWH, httptest.NewRequest(http.MethodPost, "/webhook/livekit", strings.NewReader(`{}`)))
	if wWH.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured webhook status=%d, want 503", wWH.Code)
	}

	// 4. POST /user/login binds ClientIP and enforces 64 KiB body limit.
	reqLogin := httptest.NewRequest(http.MethodPost, "/user/login", strings.NewReader(`{"account":"alice","password":"pw","deviceID":"d1"}`))
	reqLogin.Header.Set("operationID", "op-login-1")
	reqLogin.RemoteAddr = "203.0.113.5:4321"
	wLogin := httptest.NewRecorder()
	engine.ServeHTTP(wLogin, reqLogin)
	if wLogin.Code != http.StatusOK || authSvc.lastLoginReq == nil || authSvc.lastLoginReq.ClientIP != "203.0.113.5" {
		t.Fatalf("login failed: code=%d req=%+v body=%s", wLogin.Code, authSvc.lastLoginReq, wLogin.Body.String())
	}

	oversized := `{"account":"alice","password":"pw","deviceID":"` + strings.Repeat("x", 65<<10) + `"}`
	reqOver := httptest.NewRequest(http.MethodPost, "/user/login", strings.NewReader(oversized))
	reqOver.Header.Set("operationID", "op-login-over")
	wOver := httptest.NewRecorder()
	engine.ServeHTTP(wOver, reqOver)
	var overEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wOver.Body.Bytes(), &overEnv)
	if overEnv.ErrCode != errs.ArgsError {
		t.Fatalf("oversized login body errCode=%d, want 1001", overEnv.ErrCode)
	}

	// 5. POST /user/refresh_token DualBucketLimiter keys primarily on SHA256(refreshToken)[:16]
	// so rotating deviceID values cannot bypass the fine-grained bucket.
	rawRT := "rt_secret_token_value"
	sum := sha256.Sum256([]byte(rawRT))
	wantKey := hex.EncodeToString(sum[:])[:16]
	_ = wantKey

	for i, dev := range []string{"", "rotated_dev_1"} {
		body := `{"refreshToken":"` + rawRT + `","deviceID":"` + dev + `"}`
		req := httptest.NewRequest(http.MethodPost, "/user/refresh_token", strings.NewReader(body))
		req.Header.Set("operationID", "op-rf")
		req.RemoteAddr = "198.51.100.1:1000"
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		if w.Code == http.StatusTooManyRequests {
			t.Fatalf("refresh attempt %d unexpectedly hit 429 early", i)
		}
	}
	reqRF3 := httptest.NewRequest(http.MethodPost, "/user/refresh_token", strings.NewReader(`{"refreshToken":"`+rawRT+`","deviceID":"rotated_dev_2"}`))
	reqRF3.Header.Set("operationID", "op-rf-3")
	reqRF3.RemoteAddr = "198.51.100.2:1000" // different IP + different deviceID, same hashed refresh token key
	wRF3 := httptest.NewRecorder()
	engine.ServeHTTP(wRF3, reqRF3)
	if wRF3.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd refresh attempt with rotated deviceID status=%d, want 429; body=%s", wRF3.Code, wRF3.Body.String())
	}

	// 6. Authenticated /user/* routes: sessions, revoke_session, get_users_info, update_user_password, logout.
	callAuthPost := func(path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("operationID", "op-u")
		req.Header.Set("token", tok)
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}
	if w := callAuthPost("/user/sessions", `{}`); w.Code != http.StatusOK || authSvc.lastListReq.CurrentSessionID != "sess_pub_1" {
		t.Fatalf("/user/sessions failed: %d %+v", w.Code, authSvc.lastListReq)
	}
	if w := callAuthPost("/user/revoke_session", `{"sessionID":"sess_other"}`); w.Code != http.StatusOK || authSvc.lastRevokeReq.TargetSessionID != "sess_other" {
		t.Fatalf("/user/revoke_session failed: %d %+v", w.Code, authSvc.lastRevokeReq)
	}
	if w := callAuthPost("/user/get_users_info", `{"userIDs":["u_1"]}`); w.Code != http.StatusOK || len(userSvc.lastReq.UserIDs) != 1 {
		t.Fatalf("/user/get_users_info failed: %d %+v", w.Code, userSvc.lastReq)
	}
	if w := callAuthPost("/user/update_user_password", `{"currentPassword":"old","password":"newpass123"}`); w.Code != http.StatusOK || authSvc.lastPasswordReq.UserID != "u_pub_1" {
		t.Fatalf("/user/update_user_password failed: %d %+v", w.Code, authSvc.lastPasswordReq)
	}
	if w := callAuthPost("/user/logout", `{}`); w.Code != http.StatusOK || authSvc.lastLogoutReq.SessionID != "sess_pub_1" || authSvc.lastLogoutReq.UserID != "u_pub_1" {
		t.Fatalf("/user/logout failed: %d %+v", w.Code, authSvc.lastLogoutReq)
	}

	// Oversized (>1 MiB) JSON body on general and optional-body public routes returns ArgsError (1001).
	oversizedPub := `{"userID":"` + strings.Repeat("x", (1<<20)+1024) + `"}`
	for _, p := range []string{"/user/get_users_info", "/user/logout"} {
		wBig := callAuthPost(p, oversizedPub)
		var bigEnv struct {
			ErrCode int `json:"errCode"`
		}
		_ = json.Unmarshal(wBig.Body.Bytes(), &bigEnv)
		if bigEnv.ErrCode != errs.ArgsError {
			t.Fatalf("%s oversized (>1MiB) errCode=%d, want ArgsError (%d); body=%s", p, bigEnv.ErrCode, errs.ArgsError, wBig.Body.String())
		}
	}
}

func TestPublicRouter_MeetingE2EEEndTypeAndAgentConflict(t *testing.T) {
	engine, tok, _, _, meetingSvc, _ := newPublicTestRouter(t)

	doMeeting := func(path, body string, hdrs map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
		req.Header.Set("operationID", "op-m")
		req.Header.Set("token", tok)
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}

	// 1. E2EE header validation on BookMeeting and CreateImmediateMeeting only.
	for _, path := range []string{"/meeting/book_meeting", "/meeting/create_immediate_meeting"} {
		wBad := doMeeting(path, `{}`, map[string]string{"X-Meeting-E2EE-Required": "maybe"})
		var badEnv struct {
			ErrCode int `json:"errCode"`
		}
		_ = json.Unmarshal(wBad.Body.Bytes(), &badEnv)
		if badEnv.ErrCode != errs.ArgsError {
			t.Fatalf("%s invalid E2EE header errCode=%d, want 1001", path, badEnv.ErrCode)
		}

		wTrue := doMeeting(path, `{}`, map[string]string{"X-Meeting-E2EE-Required": "true"})
		if wTrue.Code != http.StatusOK {
			t.Fatalf("%s true E2EE failed: %d", path, wTrue.Code)
		}
	}
	if meetingSvc.lastBookReq.E2EERequired == nil || !*meetingSvc.lastBookReq.E2EERequired ||
		meetingSvc.lastImmedReq.E2EERequired == nil || !*meetingSvc.lastImmedReq.E2EERequired {
		t.Fatalf("E2EE policy not propagated on creation")
	}

	// JoinMeeting ignores bogus X-Meeting-E2EE-Required header (never rejects or overrides).
	wJoin := doMeeting("/meeting/join_meeting", `{"meetingID":"m1"}`, map[string]string{"X-Meeting-E2EE-Required": "maybe"})
	var joinEnv struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wJoin.Body.Bytes(), &joinEnv)
	if joinEnv.ErrCode != 0 {
		t.Fatalf("join_meeting must ignore X-Meeting-E2EE-Required, got errCode=%d", joinEnv.ErrCode)
	}

	// 2. EndMeeting requires explicit endType 0 or 1.
	for _, tc := range []struct {
		body    string
		wantErr bool
	}{
		{`{"meetingID":"m1"}`, true},
		{`{"meetingID":"m1","endType":null}`, true},
		{`{"meetingID":"m1","endType":99}`, true},
		{`{"meetingID":"m1","endType":0}`, false},
		{`{"meetingID":"m1","endType":1}`, false},
	} {
		wEnd := doMeeting("/meeting/end_meeting", tc.body, nil)
		var env struct {
			ErrCode int `json:"errCode"`
		}
		_ = json.Unmarshal(wEnd.Body.Bytes(), &env)
		if (env.ErrCode != 0) != tc.wantErr {
			t.Fatalf("end_meeting %s errCode=%d, wantErr=%v", tc.body, env.ErrCode, tc.wantErr)
		}
	}

	// 3. RequestAgentToken conflict projects HTTP 200 with errCode 200005.
	meetingSvc.agentResp = &dto.RequestAgentTokenResp{
		MeetingID: "m_agent_1",
		Conflict:  true,
		ExistingAgent: &dto.ExistingAgentInfo{
			Identity:       "lk-agent-translator-u2",
			Name:           "AI Agent",
			OwnerUserID:    "u_2",
			Role:           "translator",
			State:          "active",
			TargetLanguage: "en",
		},
	}
	wAgent := doMeeting("/meeting/request_agent_token", `{"meetingID":"m_agent_1","role":"translator"}`, nil)
	if wAgent.Code != http.StatusOK {
		t.Fatalf("request_agent_token conflict HTTP status=%d, want 200", wAgent.Code)
	}
	var agentEnv struct {
		ErrCode int    `json:"errCode"`
		ErrMsg  string `json:"errMsg"`
		Data    struct {
			MeetingID     string                 `json:"meetingID"`
			ExistingAgent *dto.ExistingAgentInfo `json:"existingAgent"`
		} `json:"data"`
	}
	if err := json.Unmarshal(wAgent.Body.Bytes(), &agentEnv); err != nil {
		t.Fatal(err)
	}
	if agentEnv.ErrCode != errs.MeetingAgentAlreadyOnlineError ||
		agentEnv.ErrMsg != "An online agent already exists in this meeting room." ||
		agentEnv.Data.MeetingID != "m_agent_1" ||
		agentEnv.Data.ExistingAgent == nil ||
		agentEnv.Data.ExistingAgent.Identity != "lk-agent-translator-u2" {
		t.Fatalf("unexpected 200005 conflict payload: %s", wAgent.Body.String())
	}
}

func TestPublicRouter_Stage2RateLimiting(t *testing.T) {
	gin.SetMode(gin.TestMode)
	jwtMgr := jwt.NewManager(jwt.Options{Secret: "stage2-rl-secret-0123456789abcdef", Expires: time.Hour})
	tok, _, _, err := jwtMgr.CreateAccessToken(jwt.AccessClaims{
		UserID:        "10001",
		SessionID:     "sess_rl_1",
		DeviceID:      "dev_rl_1",
		Platform:      "windows",
		PlatformGroup: "desktop",
		TokenVersion:  1,
		AuthEpoch:     1,
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	authSvc := &fakeAuthAndValidator{}
	meetingSvc := &fakeMeetingAndAgentService{}
	authMW := mw.NewAuthMiddleware(mw.AuthOptions{JWT: jwtMgr, Validator: authSvc})

	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Auth:                   authMW,
		AuthService:            authSvc,
		UserService:            &fakeUserAccountService{},
		ContactService:         &fakeContactService{},
		CallService:            &fakeCallService{},
		MeetingService:         meetingSvc,
		AgentService:           meetingSvc,
		WSGateway:              &fakeWSGateway{},
		LoginLimiter:           mw.NewIPRateLimiter(120, time.Minute),
		LoginAccountLimiter:    mw.NewDualBucketLimiter(nil, "login_account", 2, 0, time.Minute),
		RefreshLimiter:         mw.NewDualBucketLimiter(nil, "refresh", 10, 60, time.Minute),
		PasswordLimiter:        mw.NewDualBucketLimiter(nil, "password_update", 2, 10, time.Minute),
		CallStartLimiter:       mw.NewDualBucketLimiter(nil, "call_start", 2, 10, time.Minute),
		DirectorySearchLimiter: mw.NewDualBucketLimiter(nil, "directory_search", 2, 10, time.Minute),
		ContactRequestLimiter:  mw.NewDualBucketLimiter(nil, "contact_send_request", 2, 10, time.Minute),
		MeetingCreateLimiter:   mw.NewDualBucketLimiter(nil, "meeting_create", 2, 10, time.Minute),
		MeetingJoinLimiter:     mw.NewDualBucketLimiter(nil, "meeting_join", 2, 10, time.Minute),
		MeetingTokenLimiter:    mw.NewDualBucketLimiter(nil, "meeting_token", 2, 10, time.Minute),
	})

	doPost := func(path, body, tokenHeader, remoteAddr string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("operationID", "op-stage2-rl")
		if tokenHeader != "" {
			req.Header.Set("token", tokenHeader)
		}
		req.RemoteAddr = remoteAddr
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}

	// 1. Login per-account limit caps Alice (case-insensitive) at 2 without blocking Bob on the same shared NAT IP.
	for i := 0; i < 2; i++ {
		if w := doPost("/user/login", `{"account":"Alice","password":"pw","deviceID":"d1"}`, "", "10.0.0.5:1234"); w.Code != http.StatusOK {
			t.Fatalf("alice login %d status = %d, want 200", i+1, w.Code)
		}
	}
	if w := doPost("/user/login", `{"account":"ALICE","password":"pw","deviceID":"d1"}`, "", "10.0.0.5:1234"); w.Code != http.StatusTooManyRequests {
		t.Fatalf("alice 3rd login status = %d, want 429 (body=%s)", w.Code, w.Body.String())
	}
	if w := doPost("/user/login", `{"account":"bob","password":"pw","deviceID":"d2"}`, "", "10.0.0.5:1234"); w.Code != http.StatusOK {
		t.Fatalf("bob login on same IP must not be blocked by alice account bucket, status = %d", w.Code)
	}

	// 2. Password update, call start, directory search, contact request, meeting create/join/token enforce 429 after 2 requests per user.
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/user/update_user_password", `{"currentPassword":"old","newPassword":"new"}`},
		{"/call/start", `{"calleeUserID":"10002","callType":"audio"}`},
		{"/directory/search", `{"keyword":"alice"}`},
		{"/contact/send_request", `{"toUserID":"10002","greeting":"hi"}`},
		{"/meeting/create_immediate_meeting", `{"meetingInfo":{"meetingName":"rl-test"}}`},
		{"/meeting/join_meeting", `{"meetingID":"123456789"}`},
		{"/meeting/get_meeting_token", `{"meetingID":"123456789"}`},
	} {
		for i := 0; i < 2; i++ {
			if w := doPost(tc.path, tc.body, tok, "10.0.0.9:4321"); w.Code != http.StatusOK {
				t.Fatalf("%s attempt %d status = %d, want 200 (body=%s)", tc.path, i+1, w.Code, w.Body.String())
			}
		}
		w := doPost(tc.path, tc.body, tok, "10.0.0.9:4321")
		if w.Code != http.StatusTooManyRequests {
			t.Fatalf("%s 3rd attempt status = %d, want 429 (body=%s)", tc.path, w.Code, w.Body.String())
		}
	}
}

func TestPublicRouter_GuestLoginAndAccountOnlyRouteGuards(t *testing.T) {
	gin.SetMode(gin.TestMode)
	jwtMgr := jwt.NewManager(jwt.Options{
		Secret:  "public-router-guest-secret-0123456789",
		Expires: time.Hour,
	})
	guestTok, _, _, err := jwtMgr.CreateAccessToken(jwt.AccessClaims{
		UserID:        "guest_0123456789abcdef",
		SessionID:     "sess_guest_1",
		DeviceID:      "dev_guest_1",
		Platform:      "android",
		PlatformGroup: "mobile",
		TokenVersion:  1,
		IsGuest:       true,
		Nickname:      "GuestAlice",
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	authSvc := &fakeAuthAndValidator{
		validateResp: &dto.ValidateAccessTokenResp{
			UserID:        "guest_0123456789abcdef",
			SessionID:     "sess_guest_1",
			DeviceID:      "dev_guest_1",
			Platform:      "android",
			PlatformGroup: "mobile",
			TokenVersion:  1,
			IsGuest:       true,
			Nickname:      "GuestAlice",
		},
	}
	meetingSvc := &fakeMeetingAndAgentService{}
	authMW := mw.NewAuthMiddleware(mw.AuthOptions{JWT: jwtMgr, Validator: authSvc})
	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Auth:           authMW,
		AuthService:    authSvc,
		UserService:    &fakeUserAccountService{},
		ContactService: &fakeContactService{},
		CallService:    &fakeCallService{},
		MeetingService: meetingSvc,
		AgentService:   meetingSvc,
		WSGateway:      &fakeWSGateway{},
	})

	doPost := func(path, body, tokenHeader string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("operationID", "op-guest-guard")
		if tokenHeader != "" {
			req.Header.Set("token", tokenHeader)
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}

	// 1. Guest login succeeds without existing token when deviceID is supplied.
	wLogin := doPost("/user/guest_login", `{"nickname":"GuestAlice","deviceID":"dev_guest_1","platform":"android"}`, "")
	if wLogin.Code != http.StatusOK || !strings.Contains(wLogin.Body.String(), `"errCode":0`) || authSvc.lastGuestLoginReq == nil {
		t.Fatalf("guest_login failed: code=%d body=%s", wLogin.Code, wLogin.Body.String())
	}

	// 2. Guest token is allowed on quick meeting, join meeting, get_meeting_token, leave_meeting, and logout.
	for _, allowed := range []struct {
		path string
		body string
	}{
		{"/meeting/create_immediate_meeting", `{}`},
		{"/meeting/join_meeting", `{"meetingID":"123456789"}`},
		{"/meeting/get_meeting_token", `{"meetingID":"123456789"}`},
		{"/meeting/leave_meeting", `{"meetingID":"123456789"}`},
		{"/user/logout", `{}`},
	} {
		w := doPost(allowed.path, allowed.body, guestTok)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"errCode":0`) {
			t.Fatalf("expected guest allowed on %s, got code=%d body=%s", allowed.path, w.Code, w.Body.String())
		}
	}

	// 3. Guest token is rejected with ErrNoPermission (1002) on book_meeting, directory, contact, call, profile, and sessions.
	for _, blocked := range []struct {
		path string
		body string
	}{
		{"/meeting/book_meeting", `{}`},
		{"/meeting/request_agent_token", `{"meetingID":"123456789"}`},
		{"/directory/search", `{"keyword":"a"}`},
		{"/directory/get_org_tree", `{}`},
		{"/contact/sync_snapshot", `{}`},
		{"/call/start", `{"calleeUserID":"10000"}`},
		{"/user/sessions", `{}`},
		{"/user/get_profile", `{}`},
		{"/user/update_user_password", `{"currentPassword":"a","password":"b"}`},
		{"/guild/list_joined", `{}`},
		{"/guild/create", `{"name":"Test"}`},
		{"/guild/upsert_role", `{"guildId":"12345678","name":"VIP"}`},
		{"/guild/delete_role", `{"guildId":"12345678","roleId":"role_1"}`},
		{"/guild/list_bans", `{"guildId":"12345678"}`},
		{"/guild/ban_member", `{"guildId":"12345678","targetUserId":"10002"}`},
		{"/guild/unban_member", `{"guildId":"12345678","targetUserId":"10002"}`},
		{"/channel_msg/send", `{"guildId":"12345678","channelId":"ch_1","content":"hi"}`},
		{"/dm/list_threads", `{}`},
		{"/media/upload", `{"dataBase64":"AAAA"}`},
	} {
		w := doPost(blocked.path, blocked.body, guestTok)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"errCode":1002`) {
			t.Fatalf("expected guest rejected (1002) on %s, got code=%d body=%s", blocked.path, w.Code, w.Body.String())
		}
	}

	// 4. Guest token is rejected on account WebSocket stream GET /ws/events with 403 no_permission.
	wsReq := httptest.NewRequest(http.MethodGet, "/ws/events", nil)
	wsReq.Header.Set("token", guestTok)
	wWS := httptest.NewRecorder()
	engine.ServeHTTP(wWS, wsReq)
	if wWS.Code != http.StatusForbidden || wWS.Header().Get("X-Api-Status-Code") != "no_permission" {
		t.Fatalf("expected guest rejected (403 no_permission) on /ws/events, got code=%d hdr=%q body=%s",
			wWS.Code, wWS.Header().Get("X-Api-Status-Code"), wWS.Body.String())
	}
}
