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

	// Fanout presence update for watched user arrives as presence.changed_batch.
	gw.fanoutPresence(events.PresenceRecord{UserID: "f_001", Status: events.PresenceInMeeting, MeetingID: "m_9"})
	_, rawBatch, err := wsConn.ReadMessage()
	if err != nil {
		t.Fatalf("read presence.changed_batch failed: %v", err)
	}
	var batchEnv events.Envelope
	if err := json.Unmarshal(rawBatch, &batchEnv); err != nil || batchEnv.Type != events.TypePresenceChangedBatch {
		t.Fatalf("expected presence.changed_batch, got err=%v raw=%s", err, rawBatch)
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
	if stale, _ := gw.registerConn(win); len(stale) != 0 {
		t.Fatalf("unexpected stale: %+v", stale)
	}
	if stale, _ := gw.registerConn(ohos); len(stale) != 0 {
		t.Fatalf("desktop and mobile must coexist: %+v", stale)
	}
	mac := &clientConn{id: "c_mac", userID: "u1", sessionID: "sess_mac", platform: "macos", platformGroup: "desktop", token: "t_mac", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	if stale, _ := gw.registerConn(mac); len(stale) != 1 || stale[0].id != "c_win" {
		t.Fatalf("expected macos login to supersede windows conn, got %+v", stale)
	}
	gw.unregisterConn(win)
	android := &clientConn{id: "c_and", userID: "u1", sessionID: "sess_and", platform: "android", platformGroup: "mobile", token: "t_and", sendCh: make(chan []byte, 4), closeCh: make(chan struct{})}
	if stale, _ := gw.registerConn(android); len(stale) != 1 || stale[0].id != "c_ohos" {
		t.Fatalf("expected android login to supersede harmonyos conn, got %+v", stale)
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
