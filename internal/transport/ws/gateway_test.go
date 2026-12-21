// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

type fakeWSSessionValidator struct {
	mu          sync.Mutex
	valErr      error
	calls       int
	valOpIDs    []string
	listResp    *dto.ListUserSessionsResp
	listErr     error
	listOpIDs   []string
	requireOpID bool
}

func (f *fakeWSSessionValidator) ValidateAccessToken(ctx context.Context, _ *dto.ValidateAccessTokenReq) (*dto.ValidateAccessTokenResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	opID := reqctx.FromContext(ctx).OperationID
	f.valOpIDs = append(f.valOpIDs, opID)
	if f.requireOpID && strings.TrimSpace(opID) == "" {
		return nil, errs.ErrArgs.WrapMsg("ctx missing operationID")
	}
	if f.valErr != nil {
		return nil, f.valErr
	}
	return &dto.ValidateAccessTokenResp{UserID: "u1", SessionID: "s1"}, nil
}

func (f *fakeWSSessionValidator) ListUserSessions(ctx context.Context, _ *dto.ListUserSessionsReq) (*dto.ListUserSessionsResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	opID := reqctx.FromContext(ctx).OperationID
	f.listOpIDs = append(f.listOpIDs, opID)
	if f.requireOpID && strings.TrimSpace(opID) == "" {
		return nil, errs.ErrArgs.WrapMsg("ctx missing operationID")
	}
	return f.listResp, f.listErr
}

type fakeWSActiveCallFinder struct {
	session *dto.CallSessionDTO
}

func (f *fakeWSActiveCallFinder) GetActiveIncomingCall(_ context.Context, _ *dto.GetActiveIncomingCallReq) (*dto.GetActiveIncomingCallResp, error) {
	return &dto.GetActiveIncomingCallResp{Session: f.session}, nil
}

type stubWSRedis struct {
	goredis.UniversalClient
	mgetVals     []any
	mgetErr      error
	publishedCh  string
	publishedRaw string
}

func (s *stubWSRedis) MGet(_ context.Context, keys ...string) *goredis.SliceCmd {
	out := make([]any, len(keys))
	copy(out, s.mgetVals)
	return goredis.NewSliceResult(out, s.mgetErr)
}

func (s *stubWSRedis) Publish(_ context.Context, channel string, message any) *goredis.IntCmd {
	s.publishedCh = channel
	switch v := message.(type) {
	case []byte:
		s.publishedRaw = string(v)
	case string:
		s.publishedRaw = v
	}
	return goredis.NewIntResult(1, nil)
}

func TestWebSocketConnectHelloPingWatchCapAndKickClose(t *testing.T) {
	gin.SetMode(gin.TestMode)
	reg := metrics.NewRegistry()
	sessions := &fakeWSSessionValidator{
		listResp: &dto.ListUserSessionsResp{
			Sessions: []dto.SessionDTO{
				{SessionID: "sess_1", DeviceID: "dev_1", Platform: "windows", PlatformGroup: "desktop", IsCurrent: true, Online: true},
			},
		},
	}
	calls := &fakeWSActiveCallFinder{
		session: &dto.CallSessionDTO{
			CallID:       "call_ring_1",
			CallerUserID: "u_caller",
			CalleeUserID: "u_1",
			State:        dto.CallStateRinging,
		},
	}

	gw := NewGateway(Options{
		CallFinder: calls,
		Sessions:   sessions,
		Metrics:    reg,
	})
	defer gw.Close()

	r := gin.New()
	r.GET("/ws/events", func(c *gin.Context) {
		ctx := reqctx.WithContext(c.Request.Context(), reqctx.RequestContext{
			OperationID:   "op-ws-1",
			UserID:        "u_1",
			SessionID:     "sess_1",
			DeviceID:      "dev_1",
			Platform:      "windows",
			PlatformGroup: "desktop",
		})
		c.Request = c.Request.WithContext(ctx)
		gw.HandleEvents(c)
	})

	srv := httptest.NewServer(r)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/events?since_seq=0"
	hdr := http.Header{}
	hdr.Set("token", "tok_live_1")
	wsConn, resp, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("websocket dial failed: %v (resp=%v)", err, resp)
	}
	defer wsConn.Close()

	// 1. Expect hello_ok frame with activeIncomingCall and activeSessions.
	_ = wsConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, rawHello, err := wsConn.ReadMessage()
	if err != nil {
		t.Fatalf("read hello_ok failed: %v", err)
	}
	var helloEnv events.Envelope
	if err := json.Unmarshal(rawHello, &helloEnv); err != nil || helloEnv.Type != events.TypeHelloOK {
		t.Fatalf("unexpected hello envelope: err=%v env=%+v raw=%s", err, helloEnv, rawHello)
	}
	var helloPayload struct {
		SyncResetRequired  bool                `json:"syncResetRequired"`
		ActiveIncomingCall *dto.CallSessionDTO `json:"activeIncomingCall"`
		ActiveSessions     []dto.SessionDTO    `json:"activeSessions"`
		SelfPresence       events.PresenceRecord `json:"selfPresence"`
	}
	if err := json.Unmarshal(helloEnv.Payload, &helloPayload); err != nil {
		t.Fatalf("unmarshal hello payload: %v", err)
	}
	if helloPayload.ActiveIncomingCall == nil || helloPayload.ActiveIncomingCall.CallID != "call_ring_1" {
		t.Fatalf("expected activeIncomingCall call_ring_1, got %+v", helloPayload.ActiveIncomingCall)
	}
	if len(helloPayload.ActiveSessions) != 1 || helloPayload.ActiveSessions[0].SessionID != "sess_1" {
		t.Fatalf("expected activeSessions in hello_ok, got %+v", helloPayload.ActiveSessions)
	}
	if gw.ActiveConnCount() != 1 {
		t.Fatalf("ActiveConnCount = %d, want 1", gw.ActiveConnCount())
	}

	// 2. Watch caps: >500 fixedUserIDs and >200 userIDs must be capped to 500 and 200.
	fixed := make([]string, 550)
	for i := range fixed {
		fixed[i] = fmt.Sprintf("f_%03d", i)
	}
	view := make([]string, 250)
	for i := range view {
		view[i] = fmt.Sprintf("v_%03d", i)
	}
	watchMsg, _ := json.Marshal(clientFrame{
		Type:         "presence.watch",
		FixedUserIDs: fixed,
		UserIDs:      view,
	})
	if err := wsConn.WriteMessage(websocket.TextMessage, watchMsg); err != nil {
		t.Fatalf("write presence.watch failed: %v", err)
	}

	// Send ping #1 (away) -> expect pong with selfPresence.status == away.
	if err := wsConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping","manualStatus":"away"}`)); err != nil {
		t.Fatalf("write ping #1 failed: %v", err)
	}
	_, rawPong, err := wsConn.ReadMessage()
	if err != nil {
		t.Fatalf("read pong #1 failed: %v", err)
	}
	var pongEnv events.Envelope
	if err := json.Unmarshal(rawPong, &pongEnv); err != nil || pongEnv.Type != events.TypePong {
		t.Fatalf("unexpected pong envelope: err=%v raw=%s", err, rawPong)
	}
	var pongPayload struct {
		SelfPresence events.PresenceRecord `json:"selfPresence"`
	}
	if err := json.Unmarshal(pongEnv.Payload, &pongPayload); err != nil || pongPayload.SelfPresence.Status != events.PresenceAway {
		t.Fatalf("expected away selfPresence in pong, got %+v err=%v", pongPayload, err)
	}

	// Verify watch caps enforced on server conn.
	gw.mu.RLock()
	var srvConn *clientConn
	for _, c := range gw.conns["u_1"] {
		srvConn = c
	}
	gw.mu.RUnlock()
	if srvConn == nil {
		t.Fatal("missing registered server conn")
	}
	srvConn.watchMu.RLock()
	fixedLen := len(srvConn.fixedWatch)
	viewLen := len(srvConn.viewportWatch)
	srvConn.watchMu.RUnlock()
	if fixedLen != maxFixedWatch || viewLen != maxViewportWatch {
		t.Fatalf("watch caps mismatch: fixed=%d (want %d), view=%d (want %d)", fixedLen, maxFixedWatch, viewLen, maxViewportWatch)
	}

	// Fanout presence update for watched user arrives as presence.changed_batch with MeetingID redacted.
	gw.fanoutPresence(events.PresenceRecord{UserID: "f_001", Status: events.PresenceInMeeting, MeetingID: "m_9"})
	_, rawBatch, err := wsConn.ReadMessage()
	if err != nil {
		t.Fatalf("read presence.changed_batch failed: %v", err)
	}
	var batchEnv events.Envelope
	if err := json.Unmarshal(rawBatch, &batchEnv); err != nil || batchEnv.Type != events.TypePresenceChangedBatch {
		t.Fatalf("expected presence.changed_batch, got err=%v raw=%s", err, rawBatch)
	}
	var batchPayload struct {
		Items []events.PresenceRecord `json:"items"`
	}
	if err := json.Unmarshal(batchEnv.Payload, &batchPayload); err != nil || len(batchPayload.Items) != 1 {
		t.Fatalf("unexpected presence batch payload: %s err=%v", string(batchEnv.Payload), err)
	}
	if batchPayload.Items[0].UserID != "f_001" || batchPayload.Items[0].Status != events.PresenceInMeeting || batchPayload.Items[0].MeetingID != "" {
		t.Fatalf("expected non-self presence MeetingID redacted, got %+v", batchPayload.Items[0])
	}

	// 3. Ping #2 -> normal pong; Ping #3 triggers ValidateAccessToken -> revoked causes session.kicked + close 4001.
	if err := wsConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping"}`)); err != nil {
		t.Fatalf("write ping #2 failed: %v", err)
	}
	_, rawPong2, err := wsConn.ReadMessage()
	if err != nil {
		t.Fatalf("read pong #2 failed: %v", err)
	}
	if !strings.Contains(string(rawPong2), `"pong"`) {
		t.Fatalf("expected pong #2, got %s", rawPong2)
	}

	sessions.mu.Lock()
	sessions.valErr = errs.ErrSessionRevoked.WrapMsg("revoked")
	sessions.mu.Unlock()

	if err := wsConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping"}`)); err != nil {
		t.Fatalf("write ping #3 failed: %v", err)
	}

	var gotKick bool
	var gotClose4001 bool
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, msg, rErr := wsConn.ReadMessage()
		if rErr != nil {
			var ce *websocket.CloseError
			if errors.As(rErr, &ce) && ce.Code == closeCodeKicked {
				gotClose4001 = true
			}
			break
		}
		if strings.Contains(string(msg), events.TypeSessionKicked) {
			gotKick = true
		}
	}
	if !gotKick || !gotClose4001 {
		t.Fatalf("expected session.kicked + close 4001, gotKick=%v gotClose4001=%v", gotKick, gotClose4001)
	}
}

func TestGatewayCloseClosesConnectionsAndResetsMetric(t *testing.T) {
	gin.SetMode(gin.TestMode)
	reg := metrics.NewRegistry()
	gw := NewGateway(Options{Metrics: reg})

	r := gin.New()
	r.GET("/ws/events", func(c *gin.Context) {
		ctx := reqctx.WithContext(c.Request.Context(), reqctx.RequestContext{
			UserID: "u_close", SessionID: "sess_close", Platform: "web", PlatformGroup: "web",
		})
		c.Request = c.Request.WithContext(ctx)
		gw.HandleEvents(c)
	})
	srv := httptest.NewServer(r)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/events"
	wsConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer wsConn.Close()
	_, _, _ = wsConn.ReadMessage() // hello_ok

	if gw.ActiveConnCount() != 1 {
		t.Fatalf("expected 1 active conn, got %d", gw.ActiveConnCount())
	}
	gw.Close()
	if gw.ActiveConnCount() != 0 {
		t.Fatalf("expected 0 active conns after Close(), got %d", gw.ActiveConnCount())
	}
}

func TestDeliverToUserSanitizesSessionKickedAndRespectsKeepSessionID(t *testing.T) {
	gw := &Gateway{
		gatewayID: "gw_test",
		conns:     make(map[string]map[string]*clientConn),
		watchers:  make(map[string]map[*clientConn]struct{}),
	}
	oldConn := &clientConn{
		id:        "conn_old",
		userID:    "u1",
		sessionID: "old",
		sendCh:    make(chan []byte, 4),
		closeCh:   make(chan struct{}),
	}
	newConn := &clientConn{
		id:        "conn_new",
		userID:    "u1",
		sessionID: "new",
		token:     "new-jwt-secret-token",
		sendCh:    make(chan []byte, 4),
		closeCh:   make(chan struct{}),
	}
	gw.conns["u1"] = map[string]*clientConn{
		oldConn.id: oldConn,
		newConn.id: newConn,
	}

	payload, _ := json.Marshal(events.SessionKickedPayload{
		Reason:        "duplicated_login",
		KeepSessionID: newConn.sessionID,
	})
	rawEnv, _ := json.Marshal(events.Envelope{
		Type:        events.TypeSessionKicked,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     payload,
	})
	gw.deliverToUser("u1", rawEnv)

	select {
	case msg := <-oldConn.sendCh:
		if strings.Contains(string(msg), newConn.token) || strings.Contains(string(msg), "keepSessionID") {
			t.Fatalf("session.kicked leaked routing info: %s", string(msg))
		}
		var env events.Envelope
		if err := json.Unmarshal(msg, &env); err != nil || env.Type != events.TypeSessionKicked {
			t.Fatalf("invalid kicked envelope: err=%v env=%+v", err, env)
		}
	case <-time.After(50 * time.Millisecond):
		t.Fatal("old connection did not receive session.kicked frame")
	}
	select {
	case msg := <-newConn.sendCh:
		t.Fatalf("new connection with keepSessionID should NOT receive kick frame, got %s", msg)
	default:
	}
}

func TestSlowConsumerClosesConnectionInsteadOfDroppingFrames(t *testing.T) {
	conn := &clientConn{
		id:      "conn_slow",
		userID:  "u_slow",
		sendCh:  make(chan []byte, 1),
		closeCh: make(chan struct{}),
	}
	conn.enqueue([]byte(`{"type":"first"}`))
	select {
	case <-conn.closeCh:
		t.Fatal("closeCh must stay open while buffer has capacity")
	default:
	}
	conn.enqueue([]byte(`{"type":"overflow"}`))
	select {
	case <-conn.closeCh:
	default:
		t.Fatal("expected slow consumer enqueue overflow to close connection")
	}
}

func TestMultiPlatformCoexistenceAndSameGroupMutualExclusion(t *testing.T) {
	gw := NewGateway(Options{})
	win := &clientConn{id: "c_win", userID: "u1", sessionID: "sess_win", platform: "windows", platformGroup: "desktop", token: "t_win", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	ohos := &clientConn{id: "c_ohos", userID: "u1", sessionID: "sess_ohos", platform: "harmonyos", platformGroup: "mobile", token: "t_ohos", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	if stale, _, ok := gw.registerConn(win); !ok || len(stale) != 0 {
		t.Fatalf("unexpected stale/ok: ok=%v stale=%+v", ok, stale)
	}
	if stale, _, ok := gw.registerConn(ohos); !ok || len(stale) != 0 {
		t.Fatalf("desktop and mobile must coexist: ok=%v stale=%+v", ok, stale)
	}
	mac := &clientConn{id: "c_mac", userID: "u1", sessionID: "sess_mac", platform: "macos", platformGroup: "desktop", token: "t_mac", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	if stale, _, ok := gw.registerConn(mac); !ok || len(stale) != 1 || stale[0].id != "c_win" {
		t.Fatalf("expected macos login to supersede windows conn, got ok=%v stale=%+v", ok, stale)
	}
	gw.unregisterConn(win)
	android := &clientConn{id: "c_and", userID: "u1", sessionID: "sess_and", platform: "android", platformGroup: "mobile", token: "t_and", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	if stale, _, ok := gw.registerConn(android); !ok || len(stale) != 1 || stale[0].id != "c_ohos" {
		t.Fatalf("expected android login to supersede harmonyos conn, got ok=%v stale=%+v", ok, stale)
	}
}

type fakeWSLivenessValidator struct {
	fakeWSSessionValidator
	livenessErr   error
	livenessCalls int
}

func (f *fakeWSLivenessValidator) ValidateSessionLiveness(_ context.Context, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.livenessCalls++
	return f.livenessErr
}

func TestGatewayHeartbeatPrefersSessionLivenessOverRotatedHandshakeToken(t *testing.T) {
	lv := &fakeWSLivenessValidator{
		// Simulate rotated access token: ValidateAccessToken would fail with SessionRevoked,
		// while ValidateSessionLiveness confirms the session itself is active.
		fakeWSSessionValidator: fakeWSSessionValidator{
			valErr: errs.ErrSessionRevoked.WrapMsg("access token version superseded"),
		},
		livenessErr: nil,
	}
	gw := &Gateway{
		rdb:      &stubWSRedis{mgetVals: []any{nil, nil}},
		sessions: lv,
	}
	// Even without conn.token (or with a superseded handshake JWT), heartbeat must not kick active session.
	conn := &clientConn{id: "c_rot", userID: "u1", sessionID: "s1", token: ""}
	if got := gw.checkHeartbeatSession(context.Background(), conn); got != "" {
		t.Fatalf("expected active session liveness to prevent false kick, got %q", got)
	}
	if lv.livenessCalls != 1 || lv.calls != 0 {
		t.Fatalf("expected ValidateSessionLiveness called once and ValidateAccessToken skipped, got liveness=%d access=%d", lv.livenessCalls, lv.calls)
	}

	lv.livenessErr = errs.ErrPasswordChanged.WrapMsg("epoch mismatch")
	if got := gw.checkHeartbeatSession(context.Background(), conn); got != model.RevokeReasonPasswordChanged {
		t.Fatalf("expected password_changed kick reason, got %q", got)
	}
}

func TestGatewayHeartbeatSessionValidationAndOperationID(t *testing.T) {
	sc := &fakeWSSessionValidator{
		requireOpID: true,
		valErr:      errs.ErrSessionRevoked.WrapMsg("revoked"),
		listResp: &dto.ListUserSessionsResp{
			Sessions: []dto.SessionDTO{{SessionID: "s_1", Platform: "windows", PlatformGroup: "desktop", Online: true}},
		},
	}
	rdb := &stubWSRedis{mgetVals: []any{nil, nil}}
	gw := &Gateway{
		rdb:      rdb,
		eventHub: events.NewHub(rdb),
		sessions: sc,
	}
	conn := &clientConn{id: "c_hb", userID: "u1", sessionID: "s1", token: "tok1"}
	if got := gw.checkHeartbeatSession(context.Background(), conn); got == "" {
		t.Fatal("expected cache miss + revoked fallback to trigger kick")
	}
	sc.mu.Lock()
	valOpID := sc.valOpIDs[0]
	sc.valErr = errs.ErrTokenExpired.Wrap()
	sc.mu.Unlock()
	if !strings.HasPrefix(valOpID, "ws-hb-") {
		t.Fatalf("expected ws-hb operationID, got %q", valOpID)
	}
	if got := gw.checkHeartbeatSession(context.Background(), conn); got != "" {
		t.Fatalf("access token expiry must not kick WS heartbeat, got %q", got)
	}

	gw.notifySessionDevicesChanged("u1", "offline", "macos")
	sc.mu.Lock()
	listOpID := sc.listOpIDs[0]
	sc.mu.Unlock()
	if !strings.HasPrefix(listOpID, "ws-dev-") {
		t.Fatalf("expected ws-dev operationID, got %q", listOpID)
	}
	wantCh := events.UserShardPubSubChannel(events.UserShardIndex("u1"))
	if rdb.publishedCh != wantCh || !strings.Contains(rdb.publishedRaw, events.TypeSessionDevicesChanged) {
		t.Fatalf("expected session.devices_changed published to %s, got ch=%q raw=%q", wantCh, rdb.publishedCh, rdb.publishedRaw)
	}

	// Expired session and retired legacy sessions kick on Redis fast path.
	for _, tc := range []struct {
		name string
		json string
		want string
	}{
		{"expired", `{"uid":"u1","did":"dev1","plat":"windows","pg":"desktop","status":"active","ep":1,"expMs":1}`, "session_expired"},
		{"zero_exp", `{"uid":"u1","did":"dev1","plat":"windows","pg":"desktop","status":"active","ep":1,"expMs":0}`, "session_expired"},
		{"legacy_flag", `{"uid":"u1","did":"dev1","plat":"windows","pg":"desktop","legacySingleToken":true,"status":"active","ep":1,"expMs":4102444800000}`, model.RevokeReasonTokenRevoked},
	} {
		gwCase := &Gateway{rdb: &stubWSRedis{mgetVals: []any{tc.json, `{"ep":1,"status":0}`}}, sessions: sc}
		if got := gwCase.checkHeartbeatSession(context.Background(), conn); got != tc.want {
			t.Fatalf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}

	// Invalid session contract dropped before fanout.
	c := &clientConn{id: "socket", sessionID: "s", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	gwContract := &Gateway{conns: map[string]map[string]*clientConn{"u": {"socket": c}}}
	gwContract.deliverToUser("u", []byte(`{"type":"session.kicked","major":2,"minor":0,"capabilities":["allSessions"],"requiredCapabilities":["allSessions"],"payload":{"reason":"logout"}}`))
	if len(c.sendCh) != 0 {
		t.Fatal("invalid session event reached client")
	}
}

type fakePresenceAuthorizer struct {
	mu      sync.Mutex
	allowed map[string]bool
	err     error
}

func (f *fakePresenceAuthorizer) FilterWatchablePresenceTargets(_ context.Context, viewerUserID string, targetUserIDs []string) (map[string]struct{}, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	out := make(map[string]struct{})
	for _, id := range targetUserIDs {
		if id == viewerUserID || f.allowed[id] {
			out[id] = struct{}{}
		}
	}
	return out, nil
}

type fakeRecoverableCallFinder struct {
	mu       sync.Mutex
	pending  map[string]json.RawMessage
	ackCalls []string
}

func (f *fakeRecoverableCallFinder) GetActiveIncomingCall(_ context.Context, _ *dto.GetActiveIncomingCallReq) (*dto.GetActiveIncomingCallResp, error) {
	return &dto.GetActiveIncomingCallResp{}, nil
}

func (f *fakeRecoverableCallFinder) PeekPendingAcceptedCall(_ context.Context, userID, sessionID string) (json.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	raw, ok := f.pending[userID+":"+sessionID]
	if !ok {
		return nil, nil
	}
	return raw, nil
}

func (f *fakeRecoverableCallFinder) AckPendingAcceptedCall(_ context.Context, userID, sessionID, callID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := userID + ":" + sessionID
	f.ackCalls = append(f.ackCalls, key+":"+callID)
	raw, ok := f.pending[key]
	if !ok {
		return nil
	}
	var payload struct {
		Session struct {
			CallID string `json:"callID"`
		} `json:"session"`
	}
	if json.Unmarshal(raw, &payload) == nil && payload.Session.CallID == callID {
		delete(f.pending, key)
	}
	return nil
}

func TestGatewayTargetedRoutingPendingCallRecoveryAndPresenceVisibility(t *testing.T) {
	// 1. Targeted and excluded session routing on PubSub user shard events.
	gw := NewGateway(Options{})
	connA := &clientConn{id: "c_a", userID: "u_alice", sessionID: "sess_a", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	connB := &clientConn{id: "c_b", userID: "u_alice", sessionID: "sess_b", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	gw.conns["u_alice"] = map[string]*clientConn{connA.id: connA, connB.id: connB}

	targetRaw, err := events.MarshalTargetedShardedUserEvent(
		"u_alice",
		[]string{"sess_a"},
		nil,
		[]byte(`{"type":"call.accepted","payload":{"liveKit":{"token":"secret_tok"}}}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	gw.handlePubSubMessage(&goredis.Message{
		Channel: events.UserShardPubSubChannel(events.UserShardIndex("u_alice")),
		Payload: string(targetRaw),
	})

	select {
	case msg := <-connA.sendCh:
		if !strings.Contains(string(msg), "secret_tok") {
			t.Fatalf("connA missing targeted payload: %s", msg)
		}
	default:
		t.Fatal("targeted session sess_a did not receive call.accepted")
	}
	select {
	case msg := <-connB.sendCh:
		t.Fatalf("non-targeted session sess_b must NOT receive call.accepted, got %s", msg)
	default:
	}

	exclRaw, err := events.MarshalTargetedShardedUserEvent(
		"u_alice",
		nil,
		[]string{"sess_a"},
		[]byte(`{"type":"call.handled_elsewhere","payload":{"callID":"c1","action":"accepted"}}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	gw.handlePubSubMessage(&goredis.Message{
		Channel: events.UserShardPubSubChannel(events.UserShardIndex("u_alice")),
		Payload: string(exclRaw),
	})

	select {
	case msg := <-connB.sendCh:
		if !strings.Contains(string(msg), "call.handled_elsewhere") {
			t.Fatalf("connB missing handled_elsewhere payload: %s", msg)
		}
	default:
		t.Fatal("non-excluded session sess_b did not receive call.handled_elsewhere")
	}
	select {
	case msg := <-connA.sendCh:
		t.Fatalf("excluded session sess_a must NOT receive handled_elsewhere, got %s", msg)
	default:
	}

	// 2. queuePresence strips non-self MeetingID and preserves self MeetingID.
	connA.queuePresence(events.PresenceRecord{UserID: "u_alice", Status: events.PresenceInMeeting, MeetingID: "m_self"})
	connA.queuePresence(events.PresenceRecord{UserID: "u_other", Status: events.PresenceInMeeting, MeetingID: "m_secret"})
	drained := connA.drainPresence()
	gotSelf, gotOther := "", "unset"
	for _, rec := range drained {
		if rec.UserID == "u_alice" {
			gotSelf = rec.MeetingID
		} else if rec.UserID == "u_other" {
			gotOther = rec.MeetingID
		}
	}
	if gotSelf != "m_self" || gotOther != "" {
		t.Fatalf("presence MeetingID redaction mismatch: self=%q other=%q", gotSelf, gotOther)
	}

	// 3. PresenceAuthorizer filters watch targets, fails closed on error, and prunes revoked watches.
	authz := &fakePresenceAuthorizer{allowed: map[string]bool{"u_friend": true}}
	gwAuth := NewGateway(Options{PresenceAuthorizer: authz})
	cWatch := &clientConn{id: "c_w", userID: "u_me", sessionID: "s_me", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	gwAuth.conns["u_me"] = map[string]*clientConn{cWatch.id: cWatch}
	gwAuth.handlePresenceWatch(cWatch, clientFrame{
		Type:         "presence.watch",
		FixedUserIDs: []string{"u_me", "u_friend", "u_stranger"},
		UserIDs:      []string{"u_stranger_2"},
	})
	if !cWatch.isWatching("u_friend") || cWatch.isWatching("u_stranger") || cWatch.isWatching("u_stranger_2") {
		t.Fatalf("watch authorization failed: friend=%v stranger=%v stranger2=%v",
			cWatch.isWatching("u_friend"), cWatch.isWatching("u_stranger"), cWatch.isWatching("u_stranger_2"))
	}
	// Revoke friend and run pruneUnauthorizedWatches.
	authz.mu.Lock()
	authz.allowed["u_friend"] = false
	authz.mu.Unlock()
	gwAuth.pruneUnauthorizedWatches(context.Background(), cWatch)
	if cWatch.isWatching("u_friend") {
		t.Fatal("expected revoked watch target u_friend pruned")
	}
	// Fail-closed to self-only when PresenceAuthorizer returns error.
	authz.mu.Lock()
	authz.err = errors.New("contact store unavailable")
	authz.mu.Unlock()
	gwAuth.handlePresenceWatch(cWatch, clientFrame{
		Type:         "presence.watch",
		FixedUserIDs: []string{"u_me", "u_friend"},
	})
	if cWatch.isWatching("u_friend") || !cWatch.isWatching("u_me") {
		t.Fatalf("expected fail-closed watch to keep only self, friend=%v self=%v", cWatch.isWatching("u_friend"), cWatch.isWatching("u_me"))
	}

	// 4. WebSocket reconnect recovers pending call.accepted strictly for matching CallerSessionID.
	gin.SetMode(gin.TestMode)
	finder := &fakeRecoverableCallFinder{
		pending: map[string]json.RawMessage{
			"u_alice:sess_caller_1": json.RawMessage(`{"session":{"callID":"c_rec_1"},"liveKit":{"token":"tok_recovered"}}`),
		},
	}
	gwRec := NewGateway(Options{CallFinder: finder})
	r := gin.New()
	r.GET("/ws/events", func(c *gin.Context) {
		sid := c.Query("sid")
		ctx := reqctx.WithContext(c.Request.Context(), reqctx.RequestContext{
			UserID: "u_alice", SessionID: sid, Platform: "windows", PlatformGroup: "desktop",
		})
		c.Request = c.Request.WithContext(ctx)
		gwRec.HandleEvents(c)
	})
	srv := httptest.NewServer(r)
	defer srv.Close()

	// Wrong session connects first: receives hello_ok only and does NOT consume pending call.accepted.
	wsOther, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/events?sid=sess_caller_other", nil)
	if err != nil {
		t.Fatalf("dial other session failed: %v", err)
	}
	defer wsOther.Close()
	_, _, err = wsOther.ReadMessage() // hello_ok
	if err != nil {
		t.Fatalf("read hello_ok other failed: %v", err)
	}
	_ = wsOther.SetReadDeadline(time.Now().Add(120 * time.Millisecond))
	if _, msg, rErr := wsOther.ReadMessage(); rErr == nil {
		t.Fatalf("wrong session must not receive recovered call.accepted, got %s", msg)
	}

	// Matching caller session reconnects twice before ACK: both receive hello_ok then recovered call.accepted.
	for attempt := 1; attempt <= 2; attempt++ {
		wsMatch, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/events?sid=sess_caller_1", nil)
		if err != nil {
			t.Fatalf("attempt %d dial matching session failed: %v", attempt, err)
		}
		_, _, err = wsMatch.ReadMessage() // hello_ok
		if err != nil {
			wsMatch.Close()
			t.Fatalf("attempt %d read hello_ok match failed: %v", attempt, err)
		}
		_ = wsMatch.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, recRaw, err := wsMatch.ReadMessage()
		if err != nil {
			wsMatch.Close()
			t.Fatalf("attempt %d expected recovered call.accepted frame, got err=%v", attempt, err)
		}
		var recEnv events.Envelope
		if err := json.Unmarshal(recRaw, &recEnv); err != nil || recEnv.Type != events.TypeCallAccepted || !strings.Contains(string(recEnv.Payload), "tok_recovered") {
			wsMatch.Close()
			t.Fatalf("attempt %d unexpected recovered frame: err=%v raw=%s", attempt, err, recRaw)
		}
		if attempt == 2 {
			// Empty, whitespace-only, and overlong callIDs must be ignored cleanly without invoking ACK.
			invalidFrames := []string{
				`{"type":"call.accepted.ack","callID":""}`,
				`{"type":"call.accepted.ack","callID":"   "}`,
				fmt.Sprintf(`{"type":"call.accepted.ack","callID":"%s"}`, strings.Repeat("x", maxAckCallIDLen+1)),
			}
			for _, f := range invalidFrames {
				if err := wsMatch.WriteMessage(websocket.TextMessage, []byte(f)); err != nil {
					wsMatch.Close()
					t.Fatalf("write invalid ack frame failed: %v", err)
				}
			}
			// Wrong callID must not delete pending record.
			if err := wsMatch.WriteMessage(websocket.TextMessage, []byte(`{"type":"call.accepted.ack","callID":"c_wrong"}`)); err != nil {
				wsMatch.Close()
				t.Fatalf("write wrong ack frame failed: %v", err)
			}
			// Send valid ping/pong as barrier to guarantee server processed preceding frames.
			if err := wsMatch.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping"}`)); err != nil {
				wsMatch.Close()
				t.Fatalf("write barrier ping failed: %v", err)
			}
			if _, _, err := wsMatch.ReadMessage(); err != nil {
				wsMatch.Close()
				t.Fatalf("read barrier pong failed: %v", err)
			}
			finder.mu.Lock()
			if len(finder.ackCalls) != 1 || finder.ackCalls[0] != "u_alice:sess_caller_1:c_wrong" {
				finder.mu.Unlock()
				wsMatch.Close()
				t.Fatalf("unexpected ackCalls before valid ACK: %+v", finder.ackCalls)
			}
			finder.mu.Unlock()

			// Matching ACK stops subsequent redelivery.
			if err := wsMatch.WriteMessage(websocket.TextMessage, []byte(`{"type":"call.accepted.ack","callID":"c_rec_1"}`)); err != nil {
				wsMatch.Close()
				t.Fatalf("write valid ack frame failed: %v", err)
			}
			if err := wsMatch.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping"}`)); err != nil {
				wsMatch.Close()
				t.Fatalf("write valid ack barrier ping failed: %v", err)
			}
			if _, _, err := wsMatch.ReadMessage(); err != nil {
				wsMatch.Close()
				t.Fatalf("read valid ack barrier pong failed: %v", err)
			}
		}
		wsMatch.Close()
	}

	// Reconnect after valid ACK must receive hello_ok only.
	wsAfterAck, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/events?sid=sess_caller_1", nil)
	if err != nil {
		t.Fatalf("dial after ack failed: %v", err)
	}
	defer wsAfterAck.Close()
	if _, _, err := wsAfterAck.ReadMessage(); err != nil {
		t.Fatalf("read hello_ok after ack failed: %v", err)
	}
	_ = wsAfterAck.SetReadDeadline(time.Now().Add(120 * time.Millisecond))
	if _, msg, rErr := wsAfterAck.ReadMessage(); rErr == nil {
		t.Fatalf("expected no redelivery after ACK, got %s", msg)
	}
}

func TestGatewayHeartbeatEpochCacheMissFallsBackToSessionLiveness(t *testing.T) {
	lv := &fakeWSLivenessValidator{
		livenessErr: errs.ErrPasswordChanged.WrapMsg("epoch mismatch"),
	}
	gw := &Gateway{
		rdb: &stubWSRedis{mgetVals: []any{
			`{"uid":"u1","did":"dev1","plat":"windows","pg":"desktop","status":"active","ep":1,"expMs":4102444800000}`,
			nil,
		}},
		sessions: lv,
	}
	conn := &clientConn{id: "c_epoch_miss", userID: "u1", sessionID: "s1", token: "tok1"}
	if got := gw.checkHeartbeatSession(context.Background(), conn); got != model.RevokeReasonPasswordChanged {
		t.Fatalf("expected epoch cache miss fallback kick reason password_changed, got %q", got)
	}
	if lv.livenessCalls != 1 {
		t.Fatalf("expected ValidateSessionLiveness called once on epoch miss, got %d", lv.livenessCalls)
	}

	lv.livenessErr = nil
	if got := gw.checkHeartbeatSession(context.Background(), conn); got != "" {
		t.Fatalf("expected valid session self-heal to keep conn alive, got %q", got)
	}
}

func TestGatewayEventDrivenWatchPruningAndClosedShutdownGate(t *testing.T) {
	// 1. Contact relation and org tree events trigger watch pruning.
	authz := &fakePresenceAuthorizer{allowed: map[string]bool{"u_friend": true, "u_colleague": true}}
	gw := NewGateway(Options{PresenceAuthorizer: authz})
	defer gw.Close()
	cWatch := &clientConn{id: "c_evt", userID: "u_me", sessionID: "s_me", sendCh: make(chan []byte, 8), closeCh: make(chan struct{})}
	if _, _, ok := gw.registerConn(cWatch); !ok {
		t.Fatal("registerConn failed")
	}
	gw.handlePresenceWatch(cWatch, clientFrame{
		Type:         "presence.watch",
		FixedUserIDs: []string{"u_friend", "u_colleague"},
	})
	if !cWatch.isWatching("u_friend") || !cWatch.isWatching("u_colleague") {
		t.Fatal("expected initial watches active")
	}

	authz.mu.Lock()
	authz.allowed["u_friend"] = false
	authz.mu.Unlock()
	contactRaw, _ := json.Marshal(events.Envelope{Type: events.TypeContactRelationUpdated})
	gw.deliverToUser("u_me", contactRaw)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && cWatch.isWatching("u_friend") {
		time.Sleep(10 * time.Millisecond)
	}
	if cWatch.isWatching("u_friend") {
		t.Fatal("expected contact.relation_updated to prune u_friend")
	}

	authz.mu.Lock()
	authz.allowed["u_colleague"] = false
	authz.mu.Unlock()
	orgRaw, _ := json.Marshal(events.Envelope{Type: events.TypeOrgTreeUpdated})
	gw.broadcastRaw(orgRaw)

	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && cWatch.isWatching("u_colleague") {
		time.Sleep(10 * time.Millisecond)
	}
	if cWatch.isWatching("u_colleague") {
		t.Fatal("expected org.tree_updated to prune u_colleague")
	}

	// 2. Shutdown gate rejects new registrations, HTTP upgrade requests, and outbound writes.
	gw.Close()
	gw.Close() // idempotent
	postCloseConn := &clientConn{id: "c_post", userID: "u_me", sessionID: "s_post", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	if _, _, ok := gw.registerConn(postCloseConn); ok {
		t.Fatal("expected registerConn rejected after Close()")
	}
	beforeSendLen := len(cWatch.sendCh)
	gw.broadcastRaw([]byte(`{"type":"org.tree_updated"}`))
	gw.deliverToUser("u_me", []byte(`{"type":"contact.relation_updated"}`))
	gw.fanoutPresence(events.PresenceRecord{UserID: "u_me", Status: events.PresenceOnline})
	if len(cWatch.sendCh) != beforeSendLen {
		t.Fatalf("unexpected writes delivered after Close(), before=%d after=%d", beforeSendLen, len(cWatch.sendCh))
	}
	if len(cWatch.drainPresence()) != 0 {
		t.Fatal("unexpected presence queued after Close()")
	}

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/ws/events", func(c *gin.Context) {
		ctx := reqctx.WithContext(c.Request.Context(), reqctx.RequestContext{
			UserID: "u_me", SessionID: "s_new",
		})
		c.Request = c.Request.WithContext(ctx)
		gw.HandleEvents(c)
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/ws/events", nil)
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("HandleEvents after Close() status=%d, want 503", rec.Code)
	}
}
