// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
)

type memTestStore struct {
	mu      sync.Mutex
	records []*DeviceToken
	pruned  []string
	findErr error
	findCnt atomic.Int32
}

func (s *memTestStore) FindByUserID(_ context.Context, userID string) ([]*DeviceToken, error) {
	s.findCnt.Add(1)
	if s.findErr != nil {
		return nil, s.findErr
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*DeviceToken
	for _, r := range s.records {
		if r.UserID == userID {
			cp := *r
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *memTestStore) DeleteByProviderToken(_ context.Context, provider, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruned = append(s.pruned, provider+":"+token)
	kept := s.records[:0]
	for _, r := range s.records {
		if r.Provider == provider && r.Token == token {
			continue
		}
		kept = append(kept, r)
	}
	s.records = kept
	return nil
}

type fakeProvider struct {
	name string
	fn   func(target *DeviceToken, msg WakePayload) SendResult
}

func (f *fakeProvider) Name() string { return f.name }
func (f *fakeProvider) Send(_ context.Context, target *DeviceToken, msg WakePayload) SendResult {
	return f.fn(target, msg)
}

func generateTestServiceAccountJSON(t *testing.T, tokenURI string) string {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
	}
	pemBlock := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	sa := map[string]string{
		"type":         "service_account",
		"project_id":   "cohavora-test-proj",
		"client_email": "push@cohavora-test-proj.iam.gserviceaccount.com",
		"private_key":  string(pemBlock),
		"token_uri":    tokenURI,
	}
	raw, err := json.Marshal(sa)
	if err != nil {
		t.Fatalf("Marshal SA: %v", err)
	}
	return string(raw)
}

func TestPlatformAndProviderValidation(t *testing.T) {
	for _, p := range []string{"android", " IOS ", "ohos"} {
		if !IsValidPlatform(p) {
			t.Fatalf("expected valid platform %q", p)
		}
	}
	for _, p := range []string{"", "windows", "web"} {
		if IsValidPlatform(p) {
			t.Fatalf("expected invalid platform %q", p)
		}
	}
	for _, prov := range []string{
		ProviderMiPush, ProviderFCM, ProviderHMS, ProviderOPPO,
		ProviderVivo, ProviderHonor, ProviderAPNsVoIP, ProviderOHOSPush, " WEBHOOK ",
	} {
		if !IsValidProvider(prov) {
			t.Fatalf("expected valid provider %q", prov)
		}
	}
	if IsValidProvider("unknown_vendor") {
		t.Fatal("expected unknown_vendor invalid")
	}
}

func TestDisabledDispatcherAndGuards(t *testing.T) {
	store := &memTestStore{
		records: []*DeviceToken{
			{UserID: "u1", DeviceID: "d1", Platform: PlatformAndroid, Provider: ProviderWebhook, Token: "tok1"},
		},
	}

	// Disabled dispatcher succeeds even with empty provider configs and never queries store.
	d, err := NewDispatcher(config.PushConfig{
		Enable:     false,
		TimeoutSec: 3,
		MiPush:     config.MiPushConfig{Enable: true}, // intentionally missing AppSecret
	}, store, nil)
	if err != nil {
		t.Fatalf("disabled NewDispatcher should not fail: %v", err)
	}
	if d.Enabled() {
		t.Fatal("expected Enabled() == false")
	}
	d.DispatchCallWake(context.Background(), "u1", WakePayload{Type: EventCallIncoming, CallID: "call_1"})
	if store.findCnt.Load() != 0 {
		t.Fatalf("disabled dispatcher should not query store, got %d calls", store.findCnt.Load())
	}

	// Nil dispatcher safety.
	var nilDisp *Dispatcher
	if nilDisp.Enabled() {
		t.Fatal("nil dispatcher should not report Enabled")
	}
	nilDisp.DispatchCallWake(context.Background(), "u1", WakePayload{Type: EventCallIncoming, CallID: "call_1"})

	// Enabled dispatcher with missing userID/callID or store lookup error short-circuits cleanly.
	enabled := NewDispatcherWithProviders(store, 0, zap.NewNop())
	enabled.DispatchCallWake(context.Background(), "", WakePayload{Type: EventCallIncoming, CallID: "call_1"})
	enabled.DispatchCallWake(context.Background(), "u1", WakePayload{Type: EventCallIncoming, CallID: ""})
	if store.findCnt.Load() != 0 {
		t.Fatalf("expected empty userID/callID to short-circuit before store query, got %d", store.findCnt.Load())
	}

	errStore := &memTestStore{findErr: errors.New("db timeout")}
	errDisp := NewDispatcherWithProviders(errStore, time.Second, zap.NewNop(), &fakeProvider{
		name: ProviderWebhook,
		fn: func(_ *DeviceToken, _ WakePayload) SendResult {
			t.Fatal("provider should not be called when store lookup fails")
			return SendResult{}
		},
	})
	errDisp.DispatchCallWake(context.Background(), "u1", WakePayload{Type: EventCallIncoming, CallID: "call_1"})
	if errStore.findCnt.Load() != 1 {
		t.Fatalf("expected 1 FindByUserID attempt, got %d", errStore.findCnt.Load())
	}

	// Enabled dispatcher propagates provider config errors.
	if _, err := NewDispatcher(config.PushConfig{
		Enable: true,
		MiPush: config.MiPushConfig{Enable: true},
	}, store, zap.NewNop()); err == nil {
		t.Fatal("expected NewDispatcher to fail on enabled MiPush without appSecret")
	}
	if _, err := NewDispatcher(config.PushConfig{
		Enable: true,
		FCM:    config.FCMConfig{Enable: true},
	}, store, zap.NewNop()); err == nil {
		t.Fatal("expected NewDispatcher to fail on enabled FCM without service account")
	}
}

func TestWakePayloadPrivacyGuarantees(t *testing.T) {
	// Struct-level guarantee: only minimal wake metadata fields are exposed in JSON.
	typ := reflect.TypeOf(WakePayload{})
	var jsonFields []string
	for i := 0; i < typ.NumField(); i++ {
		tag := typ.Field(i).Tag.Get("json")
		name := strings.Split(tag, ",")[0]
		if name != "" && name != "-" {
			jsonFields = append(jsonFields, name)
		}
	}
	if len(jsonFields) != 3 {
		t.Fatalf("WakePayload must expose only 3 JSON fields (type, callID, expiresAtMs), got %v", jsonFields)
	}

	raw, err := json.Marshal(WakePayload{
		Type:        EventCallIncoming,
		CallID:      "call_privacy_1",
		ExpiresAtMs: 1790000000000,
		TTLSeconds:  30,
	})
	if err != nil {
		t.Fatalf("marshal WakePayload: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal WakePayload: %v", err)
	}
	if _, hasTTL := decoded["TTLSeconds"]; hasTTL {
		t.Fatalf("TTLSeconds must have json:\"-\", got %s", raw)
	}
	if _, hasTTL2 := decoded["ttlSeconds"]; hasTTL2 {
		t.Fatalf("ttlSeconds must not serialize into JSON, got %s", raw)
	}
	if len(decoded) != 3 || decoded["type"] != EventCallIncoming || decoded["callID"] != "call_privacy_1" {
		t.Fatalf("unexpected WakePayload JSON: %+v", decoded)
	}
}

func TestWebhookProviderDeliverySecretAndStatusClassification(t *testing.T) {
	var (
		gotSecret  string
		gotCT      string
		gotBody    map[string]any
		nextStatus atomic.Int32
		nextBody   atomic.Value
	)
	nextStatus.Store(http.StatusOK)
	nextBody.Store(`{"ok":true}`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSecret = r.Header.Get("X-Cohavora-Push-Secret")
		gotCT = r.Header.Get("Content-Type")
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.WriteHeader(int(nextStatus.Load()))
		_, _ = w.Write([]byte(nextBody.Load().(string)))
	}))
	defer srv.Close()

	if _, err := NewWebhookProvider(config.WebhookPushConfig{Enable: true, URL: "  "}, srv.Client()); err == nil {
		t.Fatal("expected empty webhook URL rejected")
	}

	disp, err := NewDispatcher(config.PushConfig{
		Enable:     true,
		TimeoutSec: 3,
		Webhook: config.WebhookPushConfig{
			Enable: true,
			URL:    srv.URL,
			Secret: "wh_secret_xyz",
		},
	}, &memTestStore{}, zap.NewNop())
	if err != nil {
		t.Fatalf("NewDispatcher webhook failed: %v", err)
	}
	if !disp.Enabled() {
		t.Fatal("expected enabled dispatcher")
	}
	wp, ok := disp.providers[ProviderWebhook].(*WebhookProvider)
	if !ok || wp.Name() != ProviderWebhook {
		t.Fatalf("expected registered WebhookProvider, got %#v", disp.providers)
	}

	target := &DeviceToken{
		UserID:   "10004",
		DeviceID: "dev_wh_1",
		Platform: PlatformIOS,
		Provider: ProviderWebhook,
		Token:    "wh_tok_123",
	}
	msg := WakePayload{
		Type:        EventCallIncoming,
		CallID:      "call_wh_1",
		ExpiresAtMs: 1790000005000,
		TTLSeconds:  25,
	}

	res := wp.Send(context.Background(), target, msg)
	if !res.Delivered || res.TokenInvalid || res.Err != nil || res.ProviderCode != "200" {
		t.Fatalf("expected webhook delivery ok, got %+v", res)
	}
	if gotSecret != "wh_secret_xyz" {
		t.Fatalf("X-Cohavora-Push-Secret = %q, want wh_secret_xyz", gotSecret)
	}
	if gotCT != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", gotCT)
	}
	// Privacy check: webhook envelope must not leak userID, raw token, or caller/meeting PII.
	for _, forbidden := range []string{"userID", "token", "callerNickname", "callerUserID", "meetingTitle", "meetingID"} {
		if _, exists := gotBody[forbidden]; exists {
			t.Fatalf("webhook body leaked %s: %+v", forbidden, gotBody)
		}
	}
	payloadMap := gotBody["payload"].(map[string]any)
	if len(payloadMap) != 3 || payloadMap["type"] != EventCallIncoming || payloadMap["callID"] != "call_wh_1" {
		t.Fatalf("unexpected webhook nested payload: %+v", payloadMap)
	}

	// 200 with {"tokenInvalid":true} marks token invalid.
	nextBody.Store(`{"tokenInvalid":true}`)
	resAckInvalid := wp.Send(context.Background(), target, msg)
	if resAckInvalid.Delivered || !resAckInvalid.TokenInvalid {
		t.Fatalf("expected tokenInvalid=true on ack, got %+v", resAckInvalid)
	}

	// 404 / 410 mark token invalid; 500 does not mark token invalid.
	for _, code := range []int{http.StatusNotFound, http.StatusGone} {
		nextStatus.Store(int32(code))
		nextBody.Store(`error`)
		r := wp.Send(context.Background(), target, msg)
		if r.Delivered || !r.TokenInvalid || r.Err == nil {
			t.Fatalf("expected status %d -> TokenInvalid=true, got %+v", code, r)
		}
	}
	nextStatus.Store(http.StatusInternalServerError)
	r500 := wp.Send(context.Background(), target, msg)
	if r500.Delivered || r500.TokenInvalid || r500.Err == nil {
		t.Fatalf("expected status 500 -> TokenInvalid=false, got %+v", r500)
	}

	// Empty secret omits X-Cohavora-Push-Secret header.
	noSecretWP, err := NewWebhookProvider(config.WebhookPushConfig{Enable: true, URL: srv.URL}, srv.Client())
	if err != nil {
		t.Fatalf("NewWebhookProvider without secret failed: %v", err)
	}
	nextStatus.Store(http.StatusOK)
	nextBody.Store(`{"ok":true}`)
	gotSecret = "stale"
	if r := noSecretWP.Send(context.Background(), target, msg); !r.Delivered || gotSecret != "" {
		t.Fatalf("expected empty secret to omit X-Cohavora-Push-Secret, got header=%q res=%+v", gotSecret, r)
	}

	// Empty token marks invalid without network call.
	rEmpty := wp.Send(context.Background(), &DeviceToken{DeviceID: "d", Token: " "}, msg)
	if !rEmpty.TokenInvalid || rEmpty.Delivered {
		t.Fatalf("expected empty webhook token -> TokenInvalid=true, got %+v", rEmpty)
	}
}

func TestMiPushProviderClassificationAndMinimalPayload(t *testing.T) {
	var authHeader string
	var capturedForm url.Values
	var respStatus atomic.Int32
	var respBody atomic.Value
	respStatus.Store(http.StatusOK)
	respBody.Store(`{"result":"ok","code":0}`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeader = r.Header.Get("Authorization")
		raw, _ := io.ReadAll(r.Body)
		capturedForm, _ = url.ParseQuery(string(raw))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(int(respStatus.Load()))
		_, _ = w.Write([]byte(respBody.Load().(string)))
	}))
	defer srv.Close()

	if _, err := NewMiPushProvider(config.MiPushConfig{Enable: true}, srv.Client()); err == nil {
		t.Fatal("expected missing appSecret rejected")
	}

	provider, err := NewMiPushProvider(config.MiPushConfig{
		Enable:      true,
		AppSecret:   "mi_secret_abc",
		PackageName: "com.cohavora.android",
		Endpoint:    srv.URL,
		ChannelID:   "cohavora_incoming_calls",
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewMiPushProvider: %v", err)
	}

	target := &DeviceToken{
		UserID:   "10004",
		DeviceID: "dev_mi",
		Platform: PlatformAndroid,
		Provider: ProviderMiPush,
		Token:    "reg_xiaomi_999",
		AppID:    "com.cohavora.custom",
	}
	res := provider.Send(context.Background(), target, WakePayload{
		Type:        EventCallIncoming,
		CallID:      "call_mi_01",
		ExpiresAtMs: 1790000001000,
		TTLSeconds:  1, // clamped up to 5000ms
	})
	if !res.Delivered || res.TokenInvalid || res.Err != nil {
		t.Fatalf("expected mipush delivered, got %+v", res)
	}
	if authHeader != "key=mi_secret_abc" {
		t.Fatalf("unexpected mipush Authorization header: %q", authHeader)
	}
	if capturedForm.Get("pass_through") != "1" ||
		capturedForm.Get("registration_id") != "reg_xiaomi_999" ||
		capturedForm.Get("restricted_package_name") != "com.cohavora.custom" ||
		capturedForm.Get("time_to_live") != "5000" ||
		capturedForm.Get("extra.channel_id") != "cohavora_incoming_calls" {
		t.Fatalf("unexpected mipush form fields: %+v", capturedForm)
	}

	var decoded map[string]any
	payloadStr := capturedForm.Get("payload")
	if err := json.Unmarshal([]byte(payloadStr), &decoded); err != nil {
		t.Fatalf("unmarshal mipush payload: %v", err)
	}
	if len(decoded) != 3 || decoded["type"] != EventCallIncoming || decoded["callID"] != "call_mi_01" {
		t.Fatalf("unexpected mipush payload: %+v", decoded)
	}
	for _, forbidden := range []string{"callerNickname", "callerUserID", "meetingTitle", "meetingID"} {
		if strings.Contains(payloadStr, forbidden) {
			t.Fatalf("mipush payload leaked forbidden field %s: %s", forbidden, payloadStr)
		}
	}

	// Error classification: 20301, 20302, reason="not registered" -> TokenInvalid=true; 10016/500 -> TokenInvalid=false.
	for _, body := range []string{
		`{"result":"error","code":20301,"reason":"Invalid registration id"}`,
		`{"result":"error","code":20302,"description":"Target device unregistered"}`,
		`{"result":"error","code":99999,"reason":"Device not registered"}`,
	} {
		respStatus.Store(http.StatusOK)
		respBody.Store(body)
		r := provider.Send(context.Background(), target, WakePayload{Type: EventCallCancelled, CallID: "call_mi_01"})
		if r.Delivered || !r.TokenInvalid || r.Err == nil {
			t.Fatalf("expected TokenInvalid=true for %s, got %+v", body, r)
		}
	}

	respStatus.Store(http.StatusInternalServerError)
	respBody.Store(`{"result":"error","code":10016,"reason":"service unavailable"}`)
	rTransient := provider.Send(context.Background(), target, WakePayload{Type: EventCallCancelled, CallID: "call_mi_01"})
	if rTransient.Delivered || rTransient.TokenInvalid || rTransient.Err == nil {
		t.Fatalf("expected transient error with TokenInvalid=false, got %+v", rTransient)
	}

	// Upper-bound TTL clamp (>60s -> 60000ms).
	respStatus.Store(http.StatusOK)
	respBody.Store(`{"result":"ok","code":0}`)
	rMax := provider.Send(context.Background(), target, WakePayload{Type: EventCallIncoming, CallID: "call_mi_02", TTLSeconds: 120})
	if !rMax.Delivered || capturedForm.Get("time_to_live") != "60000" {
		t.Fatalf("expected TTL clamped to 60000ms, got ttl=%q res=%+v", capturedForm.Get("time_to_live"), rMax)
	}
}

func TestFCMProviderOAuthCachingRetryAndErrorClassification(t *testing.T) {
	var oauthSeq atomic.Int32
	var sendAuthHeader string
	var capturedBody map[string]any
	var mode atomic.Value
	mode.Store("ok")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth2/v4/token":
			time.Sleep(10 * time.Millisecond)
			n := oauthSeq.Add(1)
			tok := "tok_initial"
			if n > 1 {
				tok = "tok_refreshed"
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"` + tok + `","expires_in":3600,"token_type":"Bearer"}`))
		case "/v1/projects/cohavora-test-proj/messages:send":
			sendAuthHeader = r.Header.Get("Authorization")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &capturedBody)
			switch mode.Load().(string) {
			case "ok":
				_, _ = w.Write([]byte(`{"name":"projects/cohavora-test-proj/messages/1"}`))
			case "401_once":
				if sendAuthHeader == "Bearer tok_initial" {
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error":{"code":401,"status":"UNAUTHENTICATED"}}`))
					return
				}
				_, _ = w.Write([]byte(`{"name":"projects/cohavora-test-proj/messages/retry"}`))
			case "unregistered":
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"UNREGISTERED"}]}}`))
			case "detail_not_registered":
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"Not registered","status":"BAD_REQUEST","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"REGISTRATION_TOKEN_NOT_REGISTERED"}]}}`))
			case "invalid_reg_token":
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"The registration token is not a valid FCM registration token","status":"INVALID_ARGUMENT"}}`))
			case "invalid_other":
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"Invalid TTL format","status":"INVALID_ARGUMENT"}}`))
			case "503":
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"code":503,"message":"Unavailable","status":"UNAVAILABLE"}}`))
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// Verify ServiceAccountFile loading path.
	saFile := filepath.Join(t.TempDir(), "sa.json")
	if err := os.WriteFile(saFile, []byte(generateTestServiceAccountJSON(t, srv.URL+"/oauth2/v4/token")), 0o600); err != nil {
		t.Fatalf("write saFile: %v", err)
	}
	provider, err := NewFCMProvider(config.FCMConfig{
		Enable:             true,
		ServiceAccountFile: saFile,
		EndpointBase:       srv.URL,
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewFCMProvider: %v", err)
	}

	// Concurrent getAccessToken must coalesce via singleflight to 1 OAuth call.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, gErr := provider.getAccessToken(context.Background()); gErr != nil {
				t.Errorf("concurrent getAccessToken failed: %v", gErr)
			}
		}()
	}
	wg.Wait()
	if oauthSeq.Load() != 1 {
		t.Fatalf("expected 1 singleflight OAuth call, got %d", oauthSeq.Load())
	}

	target := &DeviceToken{
		UserID:   "10004",
		DeviceID: "dev_fcm",
		Platform: PlatformAndroid,
		Provider: ProviderFCM,
		Token:    "fcm_reg_token_xyz",
	}
	msg := WakePayload{
		Type:        EventCallIncoming,
		CallID:      "call_fcm_1",
		ExpiresAtMs: 1790000000000,
		TTLSeconds:  90, // clamped to max 60s
	}

	res := provider.Send(context.Background(), target, msg)
	if !res.Delivered || res.TokenInvalid || res.Err != nil {
		t.Fatalf("expected delivered success, got %+v", res)
	}
	if sendAuthHeader != "Bearer tok_initial" {
		t.Fatalf("unexpected Authorization header: %q", sendAuthHeader)
	}
	msgMap := capturedBody["message"].(map[string]any)
	androidMap := msgMap["android"].(map[string]any)
	if androidMap["priority"] != "HIGH" || androidMap["ttl"] != "60s" {
		t.Fatalf("unexpected android config: %+v", androidMap)
	}
	if _, hasNotif := msgMap["notification"]; hasNotif {
		t.Fatal("FCM wake must be data-only")
	}
	dataMap := msgMap["data"].(map[string]any)
	if len(dataMap) != 3 || dataMap["type"] != EventCallIncoming || dataMap["callID"] != "call_fcm_1" {
		t.Fatalf("unexpected FCM data payload: %+v", dataMap)
	}

	// 401 invalidates cached token and retries once.
	mode.Store("401_once")
	resRetry := provider.Send(context.Background(), target, msg)
	if !resRetry.Delivered || resRetry.Err != nil {
		t.Fatalf("expected 401 retry to refresh token and succeed, got %+v", resRetry)
	}
	if oauthSeq.Load() != 2 {
		t.Fatalf("expected 2 OAuth calls after 401 refresh, got %d", oauthSeq.Load())
	}

	// Error classification: UNREGISTERED, detail REGISTRATION_TOKEN_NOT_REGISTERED & INVALID_ARGUMENT(registration token) -> TokenInvalid=true.
	for _, m := range []string{"unregistered", "detail_not_registered", "invalid_reg_token"} {
		mode.Store(m)
		r := provider.Send(context.Background(), target, msg)
		if r.Delivered || !r.TokenInvalid || r.Err == nil {
			t.Fatalf("expected mode=%s -> TokenInvalid=true, got %+v", m, r)
		}
	}

	// Lower-bound TTL clamp (<5s -> 5s).
	mode.Store("ok")
	rMin := provider.Send(context.Background(), target, WakePayload{Type: EventCallIncoming, CallID: "call_fcm_min", TTLSeconds: 1})
	if !rMin.Delivered || capturedBody["message"].(map[string]any)["android"].(map[string]any)["ttl"] != "5s" {
		t.Fatalf("expected FCM TTL clamped to 5s, got body=%+v res=%+v", capturedBody, rMin)
	}

	// Other INVALID_ARGUMENT and 503 -> TokenInvalid=false.
	for _, m := range []string{"invalid_other", "503"} {
		mode.Store(m)
		r := provider.Send(context.Background(), target, msg)
		if r.Delivered || r.TokenInvalid || r.Err == nil {
			t.Fatalf("expected mode=%s -> TokenInvalid=false, got %+v", m, r)
		}
	}
}

func TestDispatcherFanOutAndInvalidTokenCleanup(t *testing.T) {
	store := &memTestStore{
		records: []*DeviceToken{
			{UserID: "u_bob", DeviceID: "d1", Platform: PlatformAndroid, Provider: ProviderMiPush, Token: "tok_mi_ok"},
			{UserID: "u_bob", DeviceID: "d2", Platform: PlatformAndroid, Provider: ProviderFCM, Token: "tok_fcm_dead"},
			{UserID: "u_bob", DeviceID: "d3", Platform: PlatformIOS, Provider: ProviderAPNsVoIP, Token: "tok_apns_reserved"},
			{UserID: "u_bob", DeviceID: "d4", Platform: PlatformOHOS, Provider: ProviderWebhook, Token: "tok_wh_err"},
		},
	}

	var mu sync.Mutex
	sentTo := make([]string, 0, 3)
	d := NewDispatcherWithProviders(
		store,
		2*time.Second,
		zap.NewNop(),
		&fakeProvider{
			name: ProviderMiPush,
			fn: func(target *DeviceToken, msg WakePayload) SendResult {
				mu.Lock()
				sentTo = append(sentTo, target.Provider+":"+msg.CallID)
				mu.Unlock()
				return SendResult{Delivered: true}
			},
		},
		&fakeProvider{
			name: ProviderFCM,
			fn: func(target *DeviceToken, msg WakePayload) SendResult {
				mu.Lock()
				sentTo = append(sentTo, target.Provider+":"+msg.CallID)
				mu.Unlock()
				return SendResult{Delivered: false, TokenInvalid: true, ProviderCode: "UNREGISTERED"}
			},
		},
		&fakeProvider{
			name: ProviderWebhook,
			fn: func(target *DeviceToken, msg WakePayload) SendResult {
				mu.Lock()
				sentTo = append(sentTo, target.Provider+":"+msg.CallID)
				mu.Unlock()
				return SendResult{Delivered: false, TokenInvalid: false, Err: errors.New("upstream 502")}
			},
		},
	)

	d.DispatchCallWake(context.Background(), "u_bob", WakePayload{
		Type:   EventCallIncoming,
		CallID: "call_fanout_1",
	})

	if len(sentTo) != 3 {
		t.Fatalf("expected 3 registered provider sends (reserved apns skipped), got %v", sentTo)
	}
	if len(store.pruned) != 1 || store.pruned[0] != "fcm:tok_fcm_dead" {
		t.Fatalf("expected only invalid fcm token pruned, got %v", store.pruned)
	}
	remaining, _ := store.FindByUserID(context.Background(), "u_bob")
	if len(remaining) != 3 {
		t.Fatalf("expected 3 remaining records (mipush + reserved apns + webhook transient error), got %d", len(remaining))
	}
}

func TestPushEndpointValidationAndRedirectBlocking(t *testing.T) {
	// Reject non-loopback HTTP endpoints and URL credentials across push providers.
	if _, err := NewWebhookProvider(config.WebhookPushConfig{URL: "http://evil.example.com/hook"}, nil); err == nil {
		t.Fatal("expected webhook to reject non-loopback http URL")
	}
	if _, err := NewWebhookProvider(config.WebhookPushConfig{URL: "https://user:pass@hook.example.com/cb"}, nil); err == nil {
		t.Fatal("expected webhook to reject URL userinfo")
	}
	for _, badPushURL := range []string{
		"https://10.0.0.1/hook",
		"https://169.254.169.254/latest/meta-data",
		"https://100.64.0.1/hook",
		"https://2130706433/hook",
		"https://127.0.0.1.nip.io/hook",
		"https://internal.local/hook",
	} {
		if _, err := NewWebhookProvider(config.WebhookPushConfig{URL: badPushURL}, nil); err == nil {
			t.Fatalf("expected webhook to reject private/rebind push URL %q", badPushURL)
		}
	}
	if _, err := NewMiPushProvider(config.MiPushConfig{
		AppSecret: "sec",
		Endpoint:  "http://push.example.com/send",
	}, nil); err == nil {
		t.Fatal("expected mipush to reject non-loopback http endpoint")
	}
	if _, err := NewFCMProvider(config.FCMConfig{
		ServiceAccountJSON: generateTestServiceAccountJSON(t, "http://oauth.example.com/token"),
	}, nil); err == nil {
		t.Fatal("expected fcm to reject non-loopback http token_uri")
	}

	// Verify HTTP 302 redirects are NOT followed so credentials/secrets never leak to redirect targets.
	var targetHits atomic.Int32
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectTarget.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, redirectTarget.URL+"/steal", http.StatusFound)
	}))
	defer redirector.Close()

	wh, err := NewWebhookProvider(config.WebhookPushConfig{
		URL:    redirector.URL + "/hook",
		Secret: "top-secret-header",
	}, redirector.Client())
	if err != nil {
		t.Fatalf("NewWebhookProvider loopback failed: %v", err)
	}
	resWH := wh.Send(context.Background(), &DeviceToken{DeviceID: "d1", Platform: PlatformAndroid, Provider: ProviderWebhook, Token: "t1"}, WakePayload{Type: EventCallIncoming, CallID: "c1"})
	if resWH.Delivered {
		t.Fatalf("expected webhook 302 redirect not treated as delivered: %+v", resWH)
	}

	mi, err := NewMiPushProvider(config.MiPushConfig{
		AppSecret: "mi-secret",
		Endpoint:  redirector.URL + "/mipush",
	}, redirector.Client())
	if err != nil {
		t.Fatalf("NewMiPushProvider loopback failed: %v", err)
	}
	resMi := mi.Send(context.Background(), &DeviceToken{DeviceID: "d1", Platform: PlatformAndroid, Provider: ProviderMiPush, Token: "t1"}, WakePayload{Type: EventCallIncoming, CallID: "c1"})
	if resMi.Delivered {
		t.Fatalf("expected mipush 302 redirect not treated as delivered: %+v", resMi)
	}

	fcm, err := NewFCMProvider(config.FCMConfig{
		ServiceAccountJSON: generateTestServiceAccountJSON(t, redirector.URL+"/token"),
		EndpointBase:       redirector.URL,
	}, redirector.Client())
	if err != nil {
		t.Fatalf("NewFCMProvider loopback failed: %v", err)
	}
	resFCM := fcm.Send(context.Background(), &DeviceToken{DeviceID: "d1", Platform: PlatformAndroid, Provider: ProviderFCM, Token: "t1"}, WakePayload{Type: EventCallIncoming, CallID: "c1"})
	if resFCM.Delivered {
		t.Fatalf("expected fcm 302 redirect not treated as delivered: %+v", resFCM)
	}

	if targetHits.Load() != 0 {
		t.Fatalf("redirect target received %d requests, want 0", targetHits.Load())
	}
}
