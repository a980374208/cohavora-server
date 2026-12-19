// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
)

type fakeCallService struct {
	lastStartReq      *dto.StartCallReq
	lastAcceptReq     *dto.AcceptCallReq
	lastRejectReq     *dto.RejectCallReq
	lastCancelReq     *dto.CancelCallReq
	lastActiveReq     *dto.GetActiveIncomingCallReq
	lastRegPushReq    *dto.RegisterPushTokenReq
	lastUnregPushReq  *dto.UnregisterPushTokenReq
	lastWebhookReq    *dto.LiveKitWebhookEventReq
	lastRC            reqctx.RequestContext
	activeSession     *dto.CallSessionDTO
	webhookErr        error
	serviceErr        error
}

func (f *fakeCallService) StartCall(ctx context.Context, req *dto.StartCallReq) (*dto.StartCallResp, error) {
	cp := *req
	f.lastStartReq = &cp
	f.lastRC = reqctx.FromContext(ctx)
	if f.serviceErr != nil {
		return nil, f.serviceErr
	}
	return &dto.StartCallResp{Session: dto.CallSessionDTO{CallID: "c1", CallerUserID: req.CallerUserID, CalleeUserID: req.CalleeUserID}}, nil
}

func (f *fakeCallService) AcceptCall(ctx context.Context, req *dto.AcceptCallReq) (*dto.AcceptCallResp, error) {
	cp := *req
	f.lastAcceptReq = &cp
	f.lastRC = reqctx.FromContext(ctx)
	return &dto.AcceptCallResp{Session: dto.CallSessionDTO{CallID: req.CallID, CalleeUserID: req.CalleeUserID}}, nil
}

func (f *fakeCallService) RejectCall(ctx context.Context, req *dto.RejectCallReq) (*dto.RejectCallResp, error) {
	cp := *req
	f.lastRejectReq = &cp
	f.lastRC = reqctx.FromContext(ctx)
	return &dto.RejectCallResp{CallID: req.CallID, State: dto.CallStateRejected}, nil
}

func (f *fakeCallService) CancelCall(ctx context.Context, req *dto.CancelCallReq) (*dto.CancelCallResp, error) {
	cp := *req
	f.lastCancelReq = &cp
	f.lastRC = reqctx.FromContext(ctx)
	return &dto.CancelCallResp{CallID: req.CallID, State: dto.CallStateCancelled}, nil
}

func (f *fakeCallService) GetActiveIncomingCall(ctx context.Context, req *dto.GetActiveIncomingCallReq) (*dto.GetActiveIncomingCallResp, error) {
	cp := *req
	f.lastActiveReq = &cp
	f.lastRC = reqctx.FromContext(ctx)
	return &dto.GetActiveIncomingCallResp{Session: f.activeSession}, nil
}

func (f *fakeCallService) RegisterPushToken(ctx context.Context, req *dto.RegisterPushTokenReq) (*dto.RegisterPushTokenResp, error) {
	cp := *req
	f.lastRegPushReq = &cp
	f.lastRC = reqctx.FromContext(ctx)
	return &dto.RegisterPushTokenResp{Registered: true}, nil
}

func (f *fakeCallService) UnregisterPushToken(ctx context.Context, req *dto.UnregisterPushTokenReq) (*dto.UnregisterPushTokenResp, error) {
	cp := *req
	f.lastUnregPushReq = &cp
	f.lastRC = reqctx.FromContext(ctx)
	return &dto.UnregisterPushTokenResp{Unregistered: true}, nil
}

func (f *fakeCallService) HandleLiveKitWebhookEvent(ctx context.Context, req *dto.LiveKitWebhookEventReq) (*dto.LiveKitWebhookEventResp, error) {
	cp := *req
	f.lastWebhookReq = &cp
	f.lastRC = reqctx.FromContext(ctx)
	if f.webhookErr != nil {
		return nil, f.webhookErr
	}
	return &dto.LiveKitWebhookEventResp{Handled: true}, nil
}

type fakeContactService struct {
	lastOpUserID string
	lastOpID     string
	lastScope    string
}

func (f *fakeContactService) capture(ctx context.Context, opUser string) {
	f.lastOpUserID = opUser
	f.lastOpID = reqctx.FromContext(ctx).OperationID
}

func (f *fakeContactService) GetUserProfile(ctx context.Context, req *dto.GetUserProfileReq) (*dto.GetUserProfileResp, error) {
	f.capture(ctx, req.OperatorUserID)
	return &dto.GetUserProfileResp{Profile: dto.UserProfileDTO{UserID: req.TargetUserID}}, nil
}

func (f *fakeContactService) UpdateUserProfile(ctx context.Context, req *dto.UpdateUserProfileReq) (*dto.UpdateUserProfileResp, error) {
	f.capture(ctx, req.UserID)
	return &dto.UpdateUserProfileResp{Profile: dto.UserProfileDTO{UserID: req.UserID}}, nil
}

func (f *fakeContactService) SearchDirectory(ctx context.Context, req *dto.SearchDirectoryReq) (*dto.SearchDirectoryResp, error) {
	f.capture(ctx, req.OperatorUserID)
	f.lastScope = req.Scope
	return &dto.SearchDirectoryResp{Total: 1, Users: []dto.UserProfileDTO{{UserID: "u_2"}}}, nil
}

func (f *fakeContactService) GetOrgTree(ctx context.Context, req *dto.GetOrgTreeReq) (*dto.GetOrgTreeResp, error) {
	f.capture(ctx, req.OperatorUserID)
	return &dto.GetOrgTreeResp{TreeVersion: 3, Departments: []dto.OrgDepartmentDTO{}}, nil
}

func (f *fakeContactService) GetDeptMembers(ctx context.Context, req *dto.GetDeptMembersReq) (*dto.GetDeptMembersResp, error) {
	f.capture(ctx, req.OperatorUserID)
	return &dto.GetDeptMembersResp{DeptID: req.DeptID, Members: []dto.DeptMemberDTO{}}, nil
}

func (f *fakeContactService) SyncContactSnapshot(ctx context.Context, req *dto.SyncContactSnapshotReq) (*dto.SyncContactSnapshotResp, error) {
	f.capture(ctx, req.UserID)
	return &dto.SyncContactSnapshotResp{Contacts: []dto.ContactRelationDTO{}, Groups: []dto.ContactGroupDTO{}}, nil
}

func (f *fakeContactService) UpsertContactRelation(ctx context.Context, req *dto.UpsertContactRelationReq) (*dto.UpsertContactRelationResp, error) {
	f.capture(ctx, req.OwnerUserID)
	return &dto.UpsertContactRelationResp{Relation: dto.ContactRelationDTO{OwnerUserID: req.OwnerUserID, TargetUserID: req.TargetUserID}}, nil
}

func (f *fakeContactService) RemoveContactRelation(ctx context.Context, req *dto.RemoveContactRelationReq) (*dto.RemoveContactRelationResp, error) {
	f.capture(ctx, req.OwnerUserID)
	return &dto.RemoveContactRelationResp{Removed: true}, nil
}

func (f *fakeContactService) ManageContactGroup(ctx context.Context, req *dto.ManageContactGroupReq) (*dto.ManageContactGroupResp, error) {
	f.capture(ctx, req.OwnerUserID)
	return &dto.ManageContactGroupResp{Groups: []dto.ContactGroupDTO{}}, nil
}

func (f *fakeContactService) SendContactRequest(ctx context.Context, req *dto.SendContactRequestReq) (*dto.SendContactRequestResp, error) {
	f.capture(ctx, req.FromUserID)
	return &dto.SendContactRequestResp{AutoAccepted: false}, nil
}

func (f *fakeContactService) HandleContactRequest(ctx context.Context, req *dto.HandleContactRequestReq) (*dto.HandleContactRequestResp, error) {
	f.capture(ctx, req.OperatorUserID)
	return &dto.HandleContactRequestResp{}, nil
}

func (f *fakeContactService) ListContactRequests(ctx context.Context, req *dto.ListContactRequestsReq) (*dto.ListContactRequestsResp, error) {
	f.capture(ctx, req.UserID)
	return &dto.ListContactRequestsResp{Requests: []dto.ContactRequestDTO{}}, nil
}

func injectReqCtx(rc reqctx.RequestContext) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request = c.Request.WithContext(reqctx.WithContext(c.Request.Context(), rc))
		c.Next()
	}
}

func TestCallAndPushHandlers_EnforceCallerIdentityAndBindJSON(t *testing.T) {
	gin.SetMode(gin.TestMode)
	callSvc := &fakeCallService{
		activeSession: &dto.CallSessionDTO{CallID: "call_active_1", CalleeUserID: "u_auth", State: dto.CallStateRinging},
	}
	h := NewCallHandler(callSvc)

	r := gin.New()
	r.Use(injectReqCtx(reqctx.RequestContext{
		OperationID: "op-call-1",
		UserID:      "u_auth",
		SessionID:   "sess_1",
		DeviceID:    "dev_1",
		Platform:    "windows",
	}))
	r.POST("/call/start", h.StartCall)
	r.POST("/call/accept", h.AcceptCall)
	r.POST("/call/reject", h.RejectCall)
	r.POST("/call/cancel", h.CancelCall)
	r.POST("/call/active", h.GetActiveIncomingCall)
	r.POST("/user/register_push_token", h.RegisterPushToken)
	r.POST("/user/unregister_push_token", h.UnregisterPushToken)

	// 1. Spoofed callerUserID in /call/start is overwritten by OpUserID.
	req := httptest.NewRequest(http.MethodPost, "/call/start", bytes.NewBufferString(`{"callerUserID":"attacker","calleeUserID":"u_2"}`))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK || callSvc.lastStartReq == nil || callSvc.lastStartReq.CallerUserID != "u_auth" {
		t.Fatalf("/call/start failed: code=%d req=%+v body=%s", w.Code, callSvc.lastStartReq, w.Body.String())
	}
	if callSvc.lastRC.SessionID != "sess_1" || callSvc.lastRC.OperationID != "op-call-1" {
		t.Fatalf("unexpected reqctx propagation: %+v", callSvc.lastRC)
	}

	// 2. Empty body allowed on /call/active and binds u_auth.
	reqActive := httptest.NewRequest(http.MethodPost, "/call/active", bytes.NewBufferString(`{}`))
	wActive := httptest.NewRecorder()
	r.ServeHTTP(wActive, reqActive)
	if wActive.Code != http.StatusOK || callSvc.lastActiveReq == nil || callSvc.lastActiveReq.UserID != "u_auth" {
		t.Fatalf("/call/active failed: code=%d req=%+v body=%s", wActive.Code, callSvc.lastActiveReq, wActive.Body.String())
	}

	// 3. Invalid JSON on /call/accept returns ArgsError (1001).
	reqBad := httptest.NewRequest(http.MethodPost, "/call/accept", bytes.NewBufferString(`{bad`))
	wBad := httptest.NewRecorder()
	r.ServeHTTP(wBad, reqBad)
	var env struct {
		ErrCode int `json:"errCode"`
	}
	_ = json.Unmarshal(wBad.Body.Bytes(), &env)
	if env.ErrCode != errs.ArgsError {
		t.Fatalf("expected ArgsError (1001), got %d body=%s", env.ErrCode, wBad.Body.String())
	}

	// 4. Push token register/unregister overwrite spoofed userID.
	reqPush := httptest.NewRequest(http.MethodPost, "/user/register_push_token", bytes.NewBufferString(`{"userID":"attacker","deviceID":"d1","platform":"android","provider":"mipush","token":"t1"}`))
	wPush := httptest.NewRecorder()
	r.ServeHTTP(wPush, reqPush)
	if wPush.Code != http.StatusOK || callSvc.lastRegPushReq == nil || callSvc.lastRegPushReq.UserID != "u_auth" {
		t.Fatalf("/user/register_push_token failed: code=%d req=%+v", wPush.Code, callSvc.lastRegPushReq)
	}

	reqUnreg := httptest.NewRequest(http.MethodPost, "/user/unregister_push_token", bytes.NewBufferString(`{"userID":"attacker","deviceID":"d1","provider":"mipush"}`))
	wUnreg := httptest.NewRecorder()
	r.ServeHTTP(wUnreg, reqUnreg)
	if wUnreg.Code != http.StatusOK || callSvc.lastUnregPushReq == nil || callSvc.lastUnregPushReq.UserID != "u_auth" {
		t.Fatalf("/user/unregister_push_token failed: code=%d req=%+v", wUnreg.Code, callSvc.lastUnregPushReq)
	}

	// 5. Accept, Reject, Cancel overwrite callee/caller IDs.
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/call/accept", `{"callID":"c1","calleeUserID":"spoof"}`},
		{"/call/reject", `{"callID":"c1","calleeUserID":"spoof","reason":"busy"}`},
		{"/call/cancel", `{"callID":"c1","callerUserID":"spoof"}`},
	} {
		req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewBufferString(tc.body))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("%s failed: %d %s", tc.path, w.Code, w.Body.String())
		}
	}
	if callSvc.lastAcceptReq.CalleeUserID != "u_auth" || callSvc.lastRejectReq.CalleeUserID != "u_auth" || callSvc.lastCancelReq.CallerUserID != "u_auth" {
		t.Fatalf("caller/callee IDs not overwritten: accept=%+v reject=%+v cancel=%+v", callSvc.lastAcceptReq, callSvc.lastRejectReq, callSvc.lastCancelReq)
	}
}

func TestContactAndDirectoryHandlers_AllRoutesAndGinFallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	contactSvc := &fakeContactService{}
	h := NewContactHandler(contactSvc)

	r := gin.New()
	// Exercise Gin key fallback (no reqctx pre-wrapped on Request.Context).
	r.Use(func(c *gin.Context) {
		c.Set(CtxUserIDKey, "u_gin")
		c.Set(CtxOperationIDKey, "op_gin")
		c.Next()
	})
	r.POST("/user/get_profile", h.GetUserProfile)
	r.POST("/user/update_profile", h.UpdateUserProfile)
	r.POST("/directory/search", h.SearchDirectory)
	r.POST("/directory/get_org_tree", h.GetOrgTree)
	r.POST("/directory/get_dept_members", h.GetDeptMembers)
	r.POST("/contact/sync_snapshot", h.SyncContactSnapshot)
	r.POST("/contact/upsert_relation", h.UpsertContactRelation)
	r.POST("/contact/remove_relation", h.RemoveContactRelation)
	r.POST("/contact/manage_group", h.ManageContactGroup)
	r.POST("/contact/send_request", h.SendContactRequest)
	r.POST("/contact/handle_request", h.HandleContactRequest)
	r.POST("/contact/list_requests", h.ListContactRequests)

	routes := []struct {
		path string
		body string
	}{
		{"/user/get_profile", `{"operatorUserID":"spoof","targetUserID":"u2"}`},
		{"/user/update_profile", `{"userID":"spoof","nickname":"Alice"}`},
		{"/directory/search", `{"operatorUserID":"spoof","keyword":"ali","scope":"all"}`},
		{"/directory/get_org_tree", ``},
		{"/directory/get_dept_members", `{"operatorUserID":"spoof","deptID":"d1"}`},
		{"/contact/sync_snapshot", ``},
		{"/contact/upsert_relation", `{"ownerUserID":"spoof","targetUserID":"u2"}`},
		{"/contact/remove_relation", `{"ownerUserID":"spoof","targetUserID":"u2"}`},
		{"/contact/manage_group", `{"ownerUserID":"spoof","action":"create","name":"Team"}`},
		{"/contact/send_request", `{"fromUserID":"spoof","toUserID":"u2"}`},
		{"/contact/handle_request", `{"operatorUserID":"spoof","requestID":"r1","accept":true}`},
		{"/contact/list_requests", ``},
	}
	for _, rt := range routes {
		contactSvc.lastOpUserID = ""
		contactSvc.lastOpID = ""
		req := httptest.NewRequest(http.MethodPost, rt.path, bytes.NewBufferString(rt.body))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		var env struct {
			ErrCode int `json:"errCode"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || w.Code != http.StatusOK || env.ErrCode != 0 {
			t.Fatalf("%s failed: status=%d err=%v body=%s", rt.path, w.Code, err, w.Body.String())
		}
		if contactSvc.lastOpUserID != "u_gin" || contactSvc.lastOpID != "op_gin" {
			t.Fatalf("%s did not receive Gin fallback context: user=%q op=%q", rt.path, contactSvc.lastOpUserID, contactSvc.lastOpID)
		}
	}
}

func TestLiveKitWebhookHandler_503_401_200_And_500(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const apiKey = "lk-test-key"
	const apiSecret = "lk-test-secret-0123456789-abcdef"

	// 1. Unconfigured handler -> 503 Service Unavailable.
	unconfHandler := NewLiveKitWebhookHandler("", "", nil, nil)
	rUnconf := gin.New()
	rUnconf.POST("/webhook/livekit", unconfHandler.HandleWebhook)
	w503 := httptest.NewRecorder()
	rUnconf.ServeHTTP(w503, httptest.NewRequest(http.MethodPost, "/webhook/livekit", bytes.NewBufferString(`{}`)))
	if w503.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured webhook status = %d, want 503", w503.Code)
	}

	// 2. Configured handler -> bad signature returns 401 Unauthorized.
	svc := &fakeCallService{}
	h := NewLiveKitWebhookHandler(apiKey, apiSecret, svc, nil)
	r := gin.New()
	r.POST("/webhook/livekit", h.HandleWebhook)

	reqBad := httptest.NewRequest(http.MethodPost, "/webhook/livekit", bytes.NewBufferString(`{"event":"participant_joined"}`))
	reqBad.Header.Set("Authorization", "Bearer invalid.jwt.token")
	w401 := httptest.NewRecorder()
	r.ServeHTTP(w401, reqBad)
	if w401.Code != http.StatusUnauthorized {
		t.Fatalf("bad webhook signature status = %d, want 401", w401.Code)
	}

	// 3. Valid LiveKit webhook JWT + SHA256 body checksum -> 200 OK and delegates normalized event.
	evt := &livekit.WebhookEvent{
		Id:        "EV_123",
		CreatedAt: 1700000000,
		Event:     "participant_joined",
		Room:      &livekit.Room{Name: "900000001"},
		Participant: &livekit.ParticipantInfo{
			Identity: "u_10001",
			Kind:     livekit.ParticipantInfo_STANDARD,
		},
	}
	payload, err := protojson.Marshal(evt)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	tok, err := auth.NewAccessToken(apiKey, apiSecret).
		SetSha256(base64.StdEncoding.EncodeToString(sum[:])).
		ToJWT()
	if err != nil {
		t.Fatal(err)
	}

	reqOK := httptest.NewRequest(http.MethodPost, "/webhook/livekit", bytes.NewReader(payload))
	reqOK.Header.Set("Authorization", tok)
	reqOK.Header.Set("Content-Type", "application/webhook+json")
	w200 := httptest.NewRecorder()
	r.ServeHTTP(w200, reqOK)
	if w200.Code != http.StatusOK {
		t.Fatalf("valid webhook status = %d, want 200", w200.Code)
	}
	if svc.lastWebhookReq == nil || svc.lastWebhookReq.EventID != "EV_123" ||
		svc.lastWebhookReq.RoomName != "900000001" || svc.lastWebhookReq.ParticipantIdentity != "u_10001" {
		t.Fatalf("unexpected forwarded webhook req: %+v", svc.lastWebhookReq)
	}

	// 4. Service processing error -> 500 Internal Server Error.
	svc.webhookErr = errors.New("redis failure")
	reqErr := httptest.NewRequest(http.MethodPost, "/webhook/livekit", bytes.NewReader(payload))
	reqErr.Header.Set("Authorization", tok)
	reqErr.Header.Set("Content-Type", "application/webhook+json")
	w500 := httptest.NewRecorder()
	r.ServeHTTP(w500, reqErr)
	if w500.Code != http.StatusInternalServerError {
		t.Fatalf("webhook service error status = %d, want 500", w500.Code)
	}
}
