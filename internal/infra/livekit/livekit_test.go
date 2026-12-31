// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package livekit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/livekit/protocol/auth"
	lkproto "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twitchtv/twirp"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/wire/meetingnotify"
)

// memUniversalClient is a thread-safe in-memory goredis.UniversalClient stub
// supporting the exact Redis primitives used by signalAdmission.
type memUniversalClient struct {
	goredis.UniversalClient
	mu   sync.Mutex
	data map[string]string
}

func newMemUniversalClient() *memUniversalClient {
	return &memUniversalClient{
		data: make(map[string]string),
	}
}

func (m *memUniversalClient) Get(_ context.Context, key string) *goredis.StringCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	if !ok {
		return goredis.NewStringResult("", goredis.Nil)
	}
	return goredis.NewStringResult(v, nil)
}

func (m *memUniversalClient) Set(_ context.Context, key string, value interface{}, _ time.Duration) *goredis.StatusCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = fmt.Sprint(value)
	return goredis.NewStatusResult("OK", nil)
}

func (m *memUniversalClient) SetNX(_ context.Context, key string, value interface{}, _ time.Duration) *goredis.BoolCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.data[key]; exists {
		return goredis.NewBoolResult(false, nil)
	}
	m.data[key] = fmt.Sprint(value)
	return goredis.NewBoolResult(true, nil)
}

func (m *memUniversalClient) Del(_ context.Context, keys ...string) *goredis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, k := range keys {
		if _, ok := m.data[k]; ok {
			delete(m.data, k)
			n++
		}
	}
	return goredis.NewIntResult(n, nil)
}

type memRedisErr string

func (e memRedisErr) Error() string { return string(e) }
func (memRedisErr) RedisError()      {}

func (m *memUniversalClient) EvalSha(_ context.Context, _ string, _ []string, _ ...interface{}) *goredis.Cmd {
	return goredis.NewCmdResult(nil, memRedisErr("NOSCRIPT No matching script. Please use EVAL."))
}

func (m *memUniversalClient) Eval(_ context.Context, _ string, keys []string, args ...interface{}) *goredis.Cmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(keys) == 1 && len(args) == 1 {
		if cur, ok := m.data[keys[0]]; ok && cur == fmt.Sprint(args[0]) {
			delete(m.data, keys[0])
			return goredis.NewCmdResult(int64(1), nil)
		}
	}
	return goredis.NewCmdResult(int64(0), nil)
}

func (m *memUniversalClient) snapshot(key string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	return v, ok
}

type goldenCaseRow struct {
	Camera     int   `json:"camera"`
	Microphone int   `json:"microphone"`
	Unknown    bool  `json:"unknown"`
	Wire       []int `json:"wire"`
}

func writeTwirpResponse(w http.ResponseWriter, msg proto.Message) {
	raw, err := proto.Marshal(msg)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func writeTwirpError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"code": code,
		"msg":  msg,
	})
}

func TestNewClientURLConversionAndAccessors(t *testing.T) {
	c := NewClient(config.LiveKitConfig{
		URL:       []string{" wss://edge-a.example.com ", "", "wss://edge-b.example.com"},
		InnerURL:  "ws://127.0.0.1:17883",
		APIKey:    "lk_key_1",
		APISecret: "lk_secret_1",
	}, nil)

	if c.hostURL != "http://127.0.0.1:17883" {
		t.Fatalf("hostURL = %q, want http://127.0.0.1:17883", c.hostURL)
	}
	gotURLs := []string{c.JoinURL(), c.JoinURL(), c.JoinURL()}
	wantURLs := []string{"wss://edge-a.example.com", "wss://edge-b.example.com", "wss://edge-a.example.com"}
	if !reflect.DeepEqual(gotURLs, wantURLs) {
		t.Fatalf("round-robin JoinURL = %v, want %v", gotURLs, wantURLs)
	}

	k, s := c.WebhookCredentials()
	if k != "lk_key_1" || s != "lk_secret_1" {
		t.Fatalf("WebhookCredentials = (%q, %q), want (lk_key_1, lk_secret_1)", k, s)
	}

	fallbackClient := NewClient(config.LiveKitConfig{
		URL:       []string{"wss://sfu.example.com"},
		APIKey:    "k",
		APISecret: "s",
	}, zap.NewNop())
	if fallbackClient.hostURL != "https://sfu.example.com" {
		t.Fatalf("fallback hostURL = %q, want https://sfu.example.com", fallbackClient.hostURL)
	}
}

func TestGetJoinTokenClaimsAndListenerPermissions(t *testing.T) {
	const (
		apiKey    = "devkey_join"
		apiSecret = "super_secret_join_signing_key_123456"
	)
	c := NewClient(config.LiveKitConfig{
		URL:                    []string{"ws://127.0.0.1:17880"},
		APIKey:                 apiKey,
		APISecret:              apiSecret,
		JoinTokenExpireSeconds: 1800,
	}, zap.NewNop())

	meta := &dto.ParticipantMetaData{
		UserInfo: &dto.UserInfo{
			UserID:   "10001",
			Nickname: "Alice",
			Account:  "alice",
			FaceURL:  "https://cdn.example.com/alice.png",
		},
	}

	tokenStr, liveURL, err := c.GetJoinToken(context.Background(), "room-101", "10001", meta, false)
	if err != nil {
		t.Fatalf("GetJoinToken(speaker) failed: %v", err)
	}
	if liveURL != "ws://127.0.0.1:17880" {
		t.Fatalf("liveURL = %q, want ws://127.0.0.1:17880", liveURL)
	}

	var claims signalClaims
	parsed, err := jwt.ParseWithClaims(tokenStr, &claims, func(_ *jwt.Token) (any, error) {
		return []byte(apiSecret), nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}))
	if err != nil || !parsed.Valid {
		t.Fatalf("jwt.ParseWithClaims failed: err=%v valid=%v", err, parsed != nil && parsed.Valid)
	}
	if claims.Issuer != apiKey || claims.Subject != "10001" || claims.Name != "Alice" {
		t.Fatalf("unexpected registered/name claims: %+v", claims)
	}
	if claims.ExpiresAt == nil || claims.NotBefore == nil || claims.ExpiresAt.Time.Sub(claims.NotBefore.Time) != 1800*time.Second {
		t.Fatalf("unexpected token TTL: nbf=%v exp=%v", claims.NotBefore, claims.ExpiresAt)
	}
	if claims.Video == nil || !claims.Video.RoomJoin || claims.Video.Room != "room-101" {
		t.Fatalf("unexpected video room grant: %+v", claims.Video)
	}
	if !claims.Video.GetCanPublish() || !claims.Video.GetCanSubscribe() || !claims.Video.GetCanPublishData() || claims.Video.GetCanUpdateOwnMetadata() {
		t.Fatalf("unexpected speaker permissions: %+v", claims.Video)
	}

	var decodedMeta dto.ParticipantMetaData
	if err := json.Unmarshal([]byte(claims.Metadata), &decodedMeta); err != nil {
		t.Fatalf("unmarshal token metadata failed: %v", err)
	}
	if !reflect.DeepEqual(&decodedMeta, meta) {
		t.Fatalf("decoded metadata = %+v, want %+v", &decodedMeta, meta)
	}

	// Listener token must deny publishing media/data while allowing subscribe.
	listenerTok, _, err := c.GetJoinToken(context.Background(), "room-101", "10002", nil, true)
	if err != nil {
		t.Fatalf("GetJoinToken(listener) failed: %v", err)
	}
	var listenerClaims signalClaims
	if _, err := jwt.ParseWithClaims(listenerTok, &listenerClaims, func(_ *jwt.Token) (any, error) {
		return []byte(apiSecret), nil
	}); err != nil {
		t.Fatalf("parse listener token failed: %v", err)
	}
	if listenerClaims.Video == nil || listenerClaims.Video.GetCanPublish() || !listenerClaims.Video.GetCanSubscribe() || listenerClaims.Video.GetCanPublishData() {
		t.Fatalf("unexpected listener permissions: %+v", listenerClaims.Video)
	}

	// Validation errors.
	if _, _, err := c.GetJoinToken(context.Background(), "", "u1", nil, false); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError for empty roomID, got %v", err)
	}
	if _, _, err := c.GetJoinToken(context.Background(), "r1", " ", nil, false); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError for empty identity, got %v", err)
	}
}

func TestGetAgentJoinTokenClaimsAndGrant(t *testing.T) {
	const (
		apiKey    = "devkey_agent"
		apiSecret = "super_secret_agent_signing_key_123456"
	)
	c := NewClient(config.LiveKitConfig{
		URL:       []string{"wss://rtc.cohavora.local"},
		APIKey:    apiKey,
		APISecret: apiSecret,
	}, zap.NewNop())

	opts := AgentTokenOptions{
		RoomID:         "000000042",
		AgentIdentity:  AgentIdentityPrefix + "translator-10001-abc123",
		DisplayName:    "AI Translator\x00\x1f",
		OwnerUserID:    "10001",
		Role:           "translator",
		SourceLanguage: "zh",
		TargetLanguage: "en",
		TTLSeconds:     900,
	}
	tokenStr, liveURL, expUnix, err := c.GetAgentJoinToken(context.Background(), opts)
	if err != nil {
		t.Fatalf("GetAgentJoinToken failed: %v", err)
	}
	if liveURL != "wss://rtc.cohavora.local" {
		t.Fatalf("liveURL = %q, want wss://rtc.cohavora.local", liveURL)
	}

	var claims liveKitAgentClaims
	parsed, err := jwt.ParseWithClaims(tokenStr, &claims, func(_ *jwt.Token) (any, error) {
		return []byte(apiSecret), nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}))
	if err != nil || !parsed.Valid {
		t.Fatalf("jwt.ParseWithClaims(agent) failed: err=%v valid=%v", err, parsed != nil && parsed.Valid)
	}

	if claims.Issuer != apiKey || claims.Subject != opts.AgentIdentity || claims.Kind != "agent" {
		t.Fatalf("unexpected agent claims: iss=%q sub=%q kind=%q", claims.Issuer, claims.Subject, claims.Kind)
	}
	if claims.Name != "AI Translator" {
		t.Fatalf("sanitized Name = %q, want %q", claims.Name, "AI Translator")
	}
	if claims.ExpiresAt == nil || claims.ExpiresAt.Unix() != expUnix {
		t.Fatalf("exp claim = %v, want %d", claims.ExpiresAt, expUnix)
	}
	if claims.NotBefore == nil || claims.ExpiresAt.Time.Sub(claims.NotBefore.Time) != 900*time.Second {
		t.Fatalf("unexpected agent TTL: nbf=%v exp=%v", claims.NotBefore, claims.ExpiresAt)
	}

	wantAttrs := map[string]string{
		"lk.agent.state":             "initializing",
		"cohavora.agent.role":        "translator",
		"cohavora.agent.owner":       "10001",
		"cohavora.agent.source_lang": "zh",
		"cohavora.agent.target_lang": "en",
	}
	if !reflect.DeepEqual(claims.Attributes, wantAttrs) {
		t.Fatalf("attributes = %+v, want %+v", claims.Attributes, wantAttrs)
	}

	var meta agentParticipantMetadata
	if err := json.Unmarshal([]byte(claims.Metadata), &meta); err != nil {
		t.Fatalf("unmarshal agent metadata: %v", err)
	}
	if meta.Role != "agent" || meta.AgentRole != "translator" || meta.OwnerUserID != "10001" ||
		meta.SourceLanguage != "zh" || meta.TargetLanguage != "en" {
		t.Fatalf("unexpected agent metadata: %+v", meta)
	}

	wantGrant := liveKitAgentVideoGrant{
		RoomJoin:             true,
		Room:                 "000000042",
		CanPublish:           false,
		CanSubscribe:         false,
		CanPublishData:       true,
		CanUpdateOwnMetadata: true,
		Hidden:               true,
	}
	if claims.Video != wantGrant {
		t.Fatalf("agent video grant = %+v, want %+v", claims.Video, wantGrant)
	}
}

func TestTwirpRoomServiceOperationsAndGoldenSendRoomData(t *testing.T) {
	const (
		apiKey    = "twirp_key"
		apiSecret = "twirp_secret_key_for_mock_server_123456"
	)

	var (
		mu             sync.Mutex
		capturedSend   []*lkproto.SendDataRequest
		capturedMutes  []*lkproto.MuteRoomTrackRequest
		capturedUpdate *lkproto.UpdateRoomMetadataRequest
		capturedPart   *lkproto.UpdateParticipantRequest
		roomDeleted    bool
		kickedID       string
		missingRoom    atomic.Bool
	)

	roomMeta := &dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated: &dto.SystemGeneratedMeetingInfo{
					MeetingID:     "000000009",
					CreatorUserID: "10001",
					Status:        dto.MeetingStatusInProgress,
				},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{
					Title:      "Weekly Architecture",
					HostUserID: "10001",
				},
			},
			Setting: &dto.MeetingSetting{
				CanParticipantsEnableCamera:     true,
				CanParticipantsUnmuteMicrophone: true,
				CanParticipantsShareScreen:      true,
			},
		},
	}
	roomMetaBytes, _ := json.Marshal(roomMeta)
	partMeta := &dto.ParticipantMetaData{
		UserInfo: &dto.UserInfo{UserID: "10001", Nickname: "Alice"},
	}
	partMetaBytes, _ := json.Marshal(partMeta)
	agentMetaBytes, _ := json.Marshal(agentParticipantMetadata{
		Role:           "agent",
		AgentRole:      "transcriber",
		OwnerUserID:    "10001",
		TargetLanguage: "en",
	})

	twirpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHdr := r.Header.Get("Authorization")
		if !strings.HasPrefix(authHdr, "Bearer ") {
			writeTwirpError(w, http.StatusUnauthorized, string(twirp.Unauthenticated), "missing bearer token")
			return
		}
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			writeTwirpError(w, http.StatusBadRequest, string(twirp.Malformed), err.Error())
			return
		}

		switch r.URL.Path {
		case "/twirp/livekit.RoomService/CreateRoom":
			var req lkproto.CreateRoomRequest
			_ = proto.Unmarshal(rawBody, &req)
			writeTwirpResponse(w, &lkproto.Room{
				Sid:          "RM_mock_009",
				Name:         req.Name,
				EmptyTimeout: req.EmptyTimeout,
				Metadata:     req.Metadata,
			})
		case "/twirp/livekit.RoomService/ListRooms":
			var req lkproto.ListRoomsRequest
			_ = proto.Unmarshal(rawBody, &req)
			if missingRoom.Load() {
				writeTwirpResponse(w, &lkproto.ListRoomsResponse{})
				return
			}
			writeTwirpResponse(w, &lkproto.ListRoomsResponse{
				Rooms: []*lkproto.Room{
					{
						Sid:      "RM_mock_009",
						Name:     "000000009",
						Metadata: string(roomMetaBytes),
					},
				},
			})
		case "/twirp/livekit.RoomService/UpdateRoomMetadata":
			var req lkproto.UpdateRoomMetadataRequest
			_ = proto.Unmarshal(rawBody, &req)
			mu.Lock()
			capturedUpdate = &req
			mu.Unlock()
			writeTwirpResponse(w, &lkproto.Room{Sid: "RM_mock_009", Name: req.Room, Metadata: req.Metadata})
		case "/twirp/livekit.RoomService/DeleteRoom":
			mu.Lock()
			roomDeleted = true
			mu.Unlock()
			writeTwirpResponse(w, &lkproto.DeleteRoomResponse{})
		case "/twirp/livekit.RoomService/RemoveParticipant":
			var req lkproto.RoomParticipantIdentity
			_ = proto.Unmarshal(rawBody, &req)
			mu.Lock()
			kickedID = req.Identity
			mu.Unlock()
			writeTwirpResponse(w, &lkproto.RemoveParticipantResponse{})
		case "/twirp/livekit.RoomService/GetParticipant":
			var req lkproto.RoomParticipantIdentity
			_ = proto.Unmarshal(rawBody, &req)
			if req.Identity == "missing-user" {
				writeTwirpError(w, http.StatusNotFound, string(twirp.NotFound), "participant does not exist")
				return
			}
			if req.Identity == "screen-audio-only" {
				writeTwirpResponse(w, &lkproto.ParticipantInfo{
					Sid:      "PA_SCR_ONLY",
					Identity: req.Identity,
					Name:     "Presenter",
					Metadata: string(partMetaBytes),
					Tracks: []*lkproto.TrackInfo{
						{Sid: "TR_SCR_AUD_ONLY", Type: lkproto.TrackType_AUDIO, Source: lkproto.TrackSource_SCREEN_SHARE_AUDIO, Name: "screen_audio"},
					},
				})
				return
			}
			writeTwirpResponse(w, &lkproto.ParticipantInfo{
				Sid:      "PA_10001",
				Identity: req.Identity,
				Name:     "Alice",
				Metadata: string(partMetaBytes),
				Tracks: []*lkproto.TrackInfo{
					{Sid: "TR_AUD_1", Type: lkproto.TrackType_AUDIO, Source: lkproto.TrackSource_MICROPHONE, Name: "mic"},
					{Sid: "TR_SCR_AUD_1", Type: lkproto.TrackType_AUDIO, Source: lkproto.TrackSource_SCREEN_SHARE_AUDIO, Name: "screen_audio"},
					{Sid: "TR_VID_1", Type: lkproto.TrackType_VIDEO, Source: lkproto.TrackSource_CAMERA, Name: "cam"},
					{Sid: "TR_SCR_1", Type: lkproto.TrackType_VIDEO, Source: lkproto.TrackSource_SCREEN_SHARE, Name: "screen"},
				},
			})
		case "/twirp/livekit.RoomService/MutePublishedTrack":
			var req lkproto.MuteRoomTrackRequest
			_ = proto.Unmarshal(rawBody, &req)
			mu.Lock()
			capturedMutes = append(capturedMutes, &req)
			mu.Unlock()
			writeTwirpResponse(w, &lkproto.MuteRoomTrackResponse{
				Track: &lkproto.TrackInfo{Sid: req.TrackSid, Muted: req.Muted},
			})
		case "/twirp/livekit.RoomService/UpdateParticipant":
			var req lkproto.UpdateParticipantRequest
			_ = proto.Unmarshal(rawBody, &req)
			mu.Lock()
			capturedPart = &req
			mu.Unlock()
			writeTwirpResponse(w, &lkproto.ParticipantInfo{Identity: req.Identity, Metadata: req.Metadata, Name: req.Name})
		case "/twirp/livekit.RoomService/ListParticipants":
			if missingRoom.Load() {
				writeTwirpError(w, http.StatusNotFound, string(twirp.NotFound), "room does not exist")
				return
			}
			writeTwirpResponse(w, &lkproto.ListParticipantsResponse{
				Participants: []*lkproto.ParticipantInfo{
					{
						Identity: "10001",
						Name:     "Alice",
						State:    lkproto.ParticipantInfo_ACTIVE,
						Kind:     lkproto.ParticipantInfo_STANDARD,
						Metadata: string(partMetaBytes),
					},
					{
						Identity: AgentIdentityPrefix + "transcriber-10001-aa11",
						Name:     "AI Note",
						State:    lkproto.ParticipantInfo_ACTIVE,
						Kind:     lkproto.ParticipantInfo_AGENT,
						Metadata: string(agentMetaBytes),
					},
					{
						Identity: AgentIdentityPrefix + "disconnected",
						Name:     "Offline Agent",
						State:    lkproto.ParticipantInfo_DISCONNECTED,
						Kind:     lkproto.ParticipantInfo_AGENT,
						Metadata: string(agentMetaBytes),
					},
				},
			})
		case "/twirp/livekit.RoomService/SendData":
			var req lkproto.SendDataRequest
			if err := proto.Unmarshal(rawBody, &req); err != nil {
				writeTwirpError(w, http.StatusBadRequest, string(twirp.Malformed), err.Error())
				return
			}
			mu.Lock()
			capturedSend = append(capturedSend, &req)
			mu.Unlock()
			writeTwirpResponse(w, &lkproto.SendDataResponse{})
		default:
			writeTwirpError(w, http.StatusNotFound, string(twirp.NotFound), "unknown twirp method")
		}
	}))
	defer twirpSrv.Close()

	c := NewClient(config.LiveKitConfig{
		URL:                 []string{"ws://127.0.0.1:17880"},
		InnerURL:            twirpSrv.URL,
		APIKey:              apiKey,
		APISecret:           apiSecret,
		EmptyTimeoutSeconds: 420,
	}, zap.NewNop())

	ctx := context.Background()

	sid, joinTok, joinURL, err := c.CreateRoom(ctx, "000000009", "10001", roomMeta, partMeta)
	if err != nil {
		t.Fatalf("CreateRoom failed: %v", err)
	}
	if sid != "RM_mock_009" || joinTok == "" || joinURL != "ws://127.0.0.1:17880" {
		t.Fatalf("CreateRoom unexpected result: sid=%q tokEmpty=%v url=%q", sid, joinTok == "", joinURL)
	}

	gotSID, err := c.RoomExists(ctx, "000000009")
	if err != nil || gotSID != "RM_mock_009" {
		t.Fatalf("RoomExists = (%q, %v), want (RM_mock_009, nil)", gotSID, err)
	}

	gotRoomMeta, err := c.GetRoomData(ctx, "000000009")
	if err != nil {
		t.Fatalf("GetRoomData failed: %v", err)
	}
	if gotRoomMeta.Detail == nil || gotRoomMeta.Detail.Info == nil ||
		gotRoomMeta.Detail.Info.CreatorDefinedMeeting == nil ||
		gotRoomMeta.Detail.Info.CreatorDefinedMeeting.Title != "Weekly Architecture" {
		t.Fatalf("unexpected GetRoomData result: %+v", gotRoomMeta)
	}

	allRooms, err := c.GetAllRooms(ctx)
	if err != nil || len(allRooms) != 1 || allRooms[0].GetName() != "000000009" {
		t.Fatalf("GetAllRooms = (%+v, %v)", allRooms, err)
	}

	if err := c.UpdateMetadata(ctx, roomMeta); err != nil {
		t.Fatalf("UpdateMetadata failed: %v", err)
	}
	if capturedUpdate == nil || capturedUpdate.Room != "000000009" {
		t.Fatalf("UpdateRoomMetadata captured = %+v", capturedUpdate)
	}

	ids, err := c.GetParticipantUserIDs(ctx, "000000009")
	if err != nil || len(ids) != 3 {
		t.Fatalf("GetParticipantUserIDs = (%v, %v), want 3 entries", ids, err)
	}

	agents, err := c.ListOnlineAgents(ctx, "000000009")
	if err != nil {
		t.Fatalf("ListOnlineAgents failed: %v", err)
	}
	if len(agents) != 1 || agents[0].Identity != AgentIdentityPrefix+"transcriber-10001-aa11" || agents[0].Role != "transcriber" {
		t.Fatalf("ListOnlineAgents = %+v, want 1 active transcriber", agents)
	}

	if err := c.UpdateParticipantData(ctx, &dto.ParticipantMetaData{
		UserInfo: &dto.UserInfo{UserID: "10001", Nickname: "Alice Updated"},
	}, "000000009", "10001"); err != nil {
		t.Fatalf("UpdateParticipantData failed: %v", err)
	}
	if capturedPart == nil || capturedPart.Name != "Alice Updated" {
		t.Fatalf("UpdateParticipant captured = %+v", capturedPart)
	}

	if sid, err := c.GetParticipantSID(ctx, "000000009", "10001"); err != nil || sid != "PA_10001" {
		t.Fatalf("GetParticipantSID = (%q, %v)", sid, err)
	}
	if _, err := c.GetParticipantSID(ctx, "000000009", "missing-user"); err == nil {
		t.Fatal("missing participant returned a successful lookup")
	}
	gotPartMeta, err := c.GetParticipantMetaData(ctx, "000000009", "10001")
	if err != nil || gotPartMeta.UserInfo == nil || gotPartMeta.UserInfo.Nickname != "Alice" {
		t.Fatalf("GetParticipantMetaData = (%+v, %v)", gotPartMeta, err)
	}

	// Toggle audio & camera video streams (must exclude both TR_SCR_AUD_1 and TR_SCR_1).
	if err := c.ToggleMediaStream(ctx, "000000009", "10001", AudioTrack, true); err != nil {
		t.Fatalf("ToggleMediaStream(audio) failed: %v", err)
	}
	if err := c.ToggleMediaStream(ctx, "000000009", "10001", VideoTrack, true); err != nil {
		t.Fatalf("ToggleMediaStream(video, mute=true) failed: %v", err)
	}
	if err := c.ToggleMediaStream(ctx, "000000009", "10001", VideoTrack, false); err != nil {
		t.Fatalf("ToggleMediaStream(video, mute=false) failed: %v", err)
	}
	if len(capturedMutes) != 3 ||
		capturedMutes[0].TrackSid != "TR_AUD_1" || !capturedMutes[0].Muted ||
		capturedMutes[1].TrackSid != "TR_VID_1" || !capturedMutes[1].Muted ||
		capturedMutes[2].TrackSid != "TR_VID_1" || capturedMutes[2].Muted {
		t.Fatalf("unexpected MutePublishedTrack calls (screen share video & audio must be excluded): %+v", capturedMutes)
	}
	if errScreenOnly := c.ToggleMediaStream(ctx, "000000009", "screen-audio-only", AudioTrack, true); !errors.Is(errScreenOnly, errs.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound when only SCREEN_SHARE_AUDIO is published, got %v", errScreenOnly)
	}
	if len(capturedMutes) != 3 {
		t.Fatalf("expected SCREEN_SHARE_AUDIO track never muted, got %+v", capturedMutes)
	}

	// Missing participant & missing room map cleanly to ErrRecordNotFound.
	errMissingPart := c.ToggleMediaStream(ctx, "000000009", "missing-user", AudioTrack, true)
	if !errors.Is(errMissingPart, errs.ErrRecordNotFound) || !c.IsNotFound(errMissingPart) {
		t.Fatalf("expected ErrRecordNotFound for missing participant, got %v", errMissingPart)
	}
	missingRoom.Store(true)
	if _, err := c.RoomExists(ctx, "000000009"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound for missing room, got %v", err)
	}
	if agentsOnMissing, err := c.ListOnlineAgents(ctx, "000000009"); err != nil || agentsOnMissing != nil {
		t.Fatalf("ListOnlineAgents on missing room = (%v, %v), want (nil, nil)", agentsOnMissing, err)
	}
	missingRoom.Store(false)

	// Golden SendRoomData byte-for-byte verification against stream_operate_golden.json.
	goldenPath := filepath.Join("..", "..", "..", "docs", "specs", "fixtures", "stream_operate_golden.json")
	goldenRaw, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden fixture %s: %v", goldenPath, err)
	}
	var rows []goldenCaseRow
	if err := json.Unmarshal(goldenRaw, &rows); err != nil {
		t.Fatalf("unmarshal golden fixture: %v", err)
	}

	triBool := func(state int) *meetingnotify.BoolValue {
		if state < 0 {
			return nil
		}
		return &meetingnotify.BoolValue{Value: state == 1}
	}

	targets := []string{"member"}
	for idx, row := range rows {
		if row.Unknown {
			continue
		}
		wantBytes := make([]byte, len(row.Wire))
		for i, b := range row.Wire {
			wantBytes[i] = byte(b)
		}
		notify := &meetingnotify.NotifyMeetingData{
			OperatorUserID: "host",
			MessageType: &meetingnotify.NotifyMeetingData_StreamOperateData{
				StreamOperateData: &meetingnotify.StreamOperateData{
					Operation: []*meetingnotify.UserOperationData{
						{
							UserID:            "member",
							CameraOnEntry:     triBool(row.Camera),
							MicrophoneOnEntry: triBool(row.Microphone),
						},
					},
				},
			},
		}

		var targetPtr *[]string
		if idx%2 == 0 {
			targetPtr = &targets
		}
		if err := c.SendRoomData(ctx, "000000009", targetPtr, notify); err != nil {
			t.Fatalf("SendRoomData golden case %d failed: %v", idx, err)
		}

		mu.Lock()
		gotReq := capturedSend[len(capturedSend)-1]
		mu.Unlock()
		if gotReq.GetRoom() != "000000009" {
			t.Fatalf("case %d room = %q, want 000000009", idx, gotReq.GetRoom())
		}
		if gotReq.GetKind() != lkproto.DataPacket_RELIABLE {
			t.Fatalf("case %d kind = %v, want RELIABLE", idx, gotReq.GetKind())
		}
		if gotReq.GetTopic() != "system" {
			t.Fatalf("case %d topic = %q, want system", idx, gotReq.GetTopic())
		}
		if idx%2 == 0 && !reflect.DeepEqual(gotReq.GetDestinationIdentities(), targets) {
			t.Fatalf("case %d destination identities = %v, want %v", idx, gotReq.GetDestinationIdentities(), targets)
		}
		if idx%2 != 0 && len(gotReq.GetDestinationIdentities()) != 0 {
			t.Fatalf("case %d expected broadcast empty destination identities, got %v", idx, gotReq.GetDestinationIdentities())
		}
		if !bytes.Equal(gotReq.GetData(), wantBytes) {
			t.Fatalf("case %d wire bytes mismatch:\ngot:  %v\nwant: %v", idx, gotReq.GetData(), wantBytes)
		}
	}

	if err := c.RemoveParticipant(ctx, "000000009", "10002"); err != nil || kickedID != "10002" {
		t.Fatalf("RemoveParticipant err=%v kicked=%q", err, kickedID)
	}
	if err := c.CloseRoom(ctx, "000000009"); err != nil || !roomDeleted {
		t.Fatalf("CloseRoom err=%v deleted=%v", err, roomDeleted)
	}
}

func TestProtectedSignalAdmissionServeHTTPAndRevocation(t *testing.T) {
	const (
		apiKey    = "sig_key"
		apiSecret = "sig_secret_must_be_long_enough_for_hs256"
	)

	var (
		mu              sync.Mutex
		upstreamHits    int
		lastUpstreamReq *http.Request
		removedUsers    []string
	)

	// Upstream mock simulates both LiveKit signaling endpoints (/rtc*) and Twirp RoomService.
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/twirp/livekit.RoomService/RemoveParticipant" {
			raw, _ := io.ReadAll(r.Body)
			var req lkproto.RoomParticipantIdentity
			_ = proto.Unmarshal(raw, &req)
			mu.Lock()
			removedUsers = append(removedUsers, req.Identity)
			mu.Unlock()
			writeTwirpResponse(w, &lkproto.RemoveParticipantResponse{})
			return
		}
		mu.Lock()
		upstreamHits++
		lastUpstreamReq = r.Clone(context.Background())
		mu.Unlock()
		w.Header().Set("X-Upstream", "livekit")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok:" + r.URL.Path))
	}))
	defer upstreamSrv.Close()

	// Validation checks on NewProtected.
	rdb := newMemUniversalClient()
	if _, err := NewProtected(config.LiveKitConfig{
		InnerURL:       upstreamSrv.URL,
		SignalVersions: []string{},
		APIKey:         apiKey,
		APISecret:      apiSecret,
	}, rdb, nil); err == nil {
		t.Fatal("expected error when SignalVersions is explicitly empty")
	}
	if _, err := NewProtected(config.LiveKitConfig{
		InnerURL:       upstreamSrv.URL,
		SignalVersions: []string{"v2"},
		APIKey:         apiKey,
		APISecret:      apiSecret,
	}, rdb, nil); err == nil {
		t.Fatal("expected error for unknown signaling version")
	}
	if _, err := NewProtected(config.LiveKitConfig{
		InnerURL:  upstreamSrv.URL,
		APIKey:    apiKey,
		APISecret: apiSecret,
	}, nil, nil); err == nil {
		t.Fatal("expected error for nil redis client")
	}

	protected, err := NewProtected(config.LiveKitConfig{
		URL:                    []string{"ws://127.0.0.1:17880"},
		InnerURL:               upstreamSrv.URL,
		SignalVersions:         []string{"v0", "v1"},
		APIKey:                 apiKey,
		APISecret:              apiSecret,
		JoinTokenExpireSeconds: 3600,
	}, rdb, zap.NewNop())
	if err != nil {
		t.Fatalf("NewProtected failed: %v", err)
	}

	proxySrv := httptest.NewServer(protected)
	defer proxySrv.Close()
	httpClient := proxySrv.Client()
	ctx := context.Background()

	// Issue a valid admission-bound participant ticket.
	ticket, _, err := protected.GetJoinToken(ctx, "room-sig", "user-1", &dto.ParticipantMetaData{
		UserInfo: &dto.UserInfo{UserID: "user-1", Nickname: "Bob"},
	}, false)
	if err != nil {
		t.Fatalf("GetJoinToken failed: %v", err)
	}

	// Verify v0, v1, /rtc/validate, and /rtc/v1/validate are proxied and query secrets stripped.
	for _, path := range []string{"/rtc", "/rtc/v1", "/rtc/validate", "/rtc/v1/validate"} {
		req, _ := http.NewRequest(http.MethodGet, proxySrv.URL+path+"?access_token="+ticket+"&attributes=evil&protocol=12", nil)
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != "ok:"+path {
			t.Fatalf("GET %s = (%d, %q), want (200, ok:%s)", path, resp.StatusCode, body, path)
		}
		if resp.Header.Get("X-Upstream") != "livekit" {
			t.Fatalf("GET %s missing upstream response header", path)
		}
		mu.Lock()
		uReq := lastUpstreamReq
		mu.Unlock()
		if uReq.URL.Query().Has("access_token") || uReq.URL.Query().Has("attributes") {
			t.Fatalf("upstream query leaked sensitive params: %s", uReq.URL.RawQuery)
		}
		if uReq.URL.Query().Get("protocol") != "12" {
			t.Fatalf("upstream query dropped non-sensitive param: %s", uReq.URL.RawQuery)
		}
		if uReq.Header.Get("Authorization") != "Bearer "+ticket {
			t.Fatalf("upstream Authorization header = %q, want Bearer ticket", uReq.Header.Get("Authorization"))
		}
	}

	// Verify Redis admission lock was released immediately on upstream response.
	lockKey := admissionKey("room-sig", "user-1") + ":lock"
	if _, locked := rdb.snapshot(lockKey); locked {
		t.Fatalf("expected admission lock %s released after response", lockKey)
	}

	// OPTIONS preflight on /validate routes returns 204 with CORS headers.
	for _, path := range []string{"/rtc/validate", "/rtc/v1/validate"} {
		req, _ := http.NewRequest(http.MethodOptions, proxySrv.URL+path, nil)
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("OPTIONS %s failed: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent ||
			resp.Header.Get("Access-Control-Allow-Origin") != "*" ||
			resp.Header.Get("Access-Control-Allow-Methods") != http.MethodGet ||
			resp.Header.Get("Access-Control-Allow-Headers") != "Authorization" {
			t.Fatalf("OPTIONS %s unexpected status=%d headers=%+v", path, resp.StatusCode, resp.Header)
		}
	}

	// Unknown signaling version -> 404; unsupported method -> 405; publish query -> 400.
	resp404, err := httpClient.Get(proxySrv.URL + "/rtc/v2?access_token=" + ticket)
	if err != nil {
		t.Fatalf("GET /rtc/v2 failed: %v", err)
	}
	resp404.Body.Close()
	if resp404.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /rtc/v2 status = %d, want 404", resp404.StatusCode)
	}

	// Disabled signaling version in config -> 404.
	v0Only, err := NewProtected(config.LiveKitConfig{
		InnerURL:       upstreamSrv.URL,
		SignalVersions: []string{"v0"},
		APIKey:         apiKey,
		APISecret:      apiSecret,
	}, rdb, zap.NewNop())
	if err != nil {
		t.Fatalf("NewProtected(v0Only) failed: %v", err)
	}
	v0Rec := httptest.NewRecorder()
	v0Only.ServeHTTP(v0Rec, httptest.NewRequest(http.MethodGet, "/rtc/v1?access_token="+ticket, nil))
	if v0Rec.Code != http.StatusNotFound {
		t.Fatalf("disabled /rtc/v1 status = %d, want 404", v0Rec.Code)
	}

	resp405, err := httpClient.Post(proxySrv.URL+"/rtc", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /rtc failed: %v", err)
	}
	resp405.Body.Close()
	if resp405.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST /rtc status = %d, want 405", resp405.StatusCode)
	}

	resp400, err := httpClient.Get(proxySrv.URL + "/rtc?publish=1&access_token=" + ticket)
	if err != nil {
		t.Fatalf("GET /rtc?publish=1 failed: %v", err)
	}
	resp400.Body.Close()
	if resp400.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET /rtc?publish=1 status = %d, want 400", resp400.StatusCode)
	}

	// Missing or invalid ticket -> 401.
	resp401, err := httpClient.Get(proxySrv.URL + "/rtc?access_token=not-a-jwt")
	if err != nil {
		t.Fatalf("GET /rtc invalid token failed: %v", err)
	}
	resp401.Body.Close()
	if resp401.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /rtc invalid token status = %d, want 401", resp401.StatusCode)
	}

	// Agent token carries admission claim & CanUpdateOwnMetadata=true -> /rtc allowed, /rtc/v1 returns 404 (forces v0).
	agentTok, _, _, err := protected.GetAgentJoinToken(ctx, AgentTokenOptions{
		RoomID:        "room-sig",
		AgentIdentity: AgentIdentityPrefix + "translator-user1",
		OwnerUserID:   "user-1",
	})
	if err != nil {
		t.Fatalf("protected GetAgentJoinToken failed: %v", err)
	}
	reqAgentV1, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/rtc/v1", nil)
	reqAgentV1.Header.Set("Authorization", "Bearer "+agentTok)
	respAgentV1, err := httpClient.Do(reqAgentV1)
	if err != nil {
		t.Fatalf("agent /rtc/v1 failed: %v", err)
	}
	respAgentV1.Body.Close()
	if respAgentV1.StatusCode != http.StatusNotFound {
		t.Fatalf("agent /rtc/v1 status = %d, want 404 fallback to v0", respAgentV1.StatusCode)
	}
	reqAgentV0, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/rtc", nil)
	reqAgentV0.Header.Set("Authorization", "Bearer "+agentTok)
	respAgentV0, err := httpClient.Do(reqAgentV0)
	if err != nil {
		t.Fatalf("agent /rtc failed: %v", err)
	}
	respAgentV0.Body.Close()
	if respAgentV0.StatusCode != http.StatusOK {
		t.Fatalf("agent /rtc status = %d, want 200", respAgentV0.StatusCode)
	}

	// KickParticipant blocks admission key, removes participant, and revokes existing ticket (403).
	if err := protected.KickParticipant(ctx, "room-sig", "user-1"); err != nil {
		t.Fatalf("KickParticipant failed: %v", err)
	}
	admKey := admissionKey("room-sig", "user-1")
	expectedKey := fmt.Sprintf("om:lk:admission:%x", sha256.Sum256([]byte("8:room-siguser-1")))
	if admKey != expectedKey {
		t.Fatalf("admissionKey = %q, want %q", admKey, expectedKey)
	}
	if val, ok := rdb.snapshot(admKey); !ok || !strings.HasPrefix(val, blockedAdmission) {
		t.Fatalf("expected blocked admission value in redis, got (%q, %v)", val, ok)
	}
	mu.Lock()
	hitsBeforeRevoked := upstreamHits
	mu.Unlock()

	reqRevoked, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/rtc", nil)
	reqRevoked.Header.Set("Authorization", "Bearer "+ticket)
	respRevoked, err := httpClient.Do(reqRevoked)
	if err != nil {
		t.Fatalf("GET /rtc revoked ticket failed: %v", err)
	}
	respRevoked.Body.Close()
	if respRevoked.StatusCode != http.StatusForbidden {
		t.Fatalf("revoked ticket status = %d, want 403", respRevoked.StatusCode)
	}
	mu.Lock()
	hitsAfterRevoked := upstreamHits
	mu.Unlock()
	if hitsAfterRevoked != hitsBeforeRevoked {
		t.Fatalf("revoked ticket reached upstream proxy! hits %d -> %d", hitsBeforeRevoked, hitsAfterRevoked)
	}

	// Uninvited GetJoinToken remains rejected while blocked.
	if _, _, err := protected.GetJoinToken(ctx, "room-sig", "user-1", nil, false); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected ErrMeetingAuthCheck for kicked user without re-invite, got %v", err)
	}

	// InvitationAdmissionVersion snapshots blocked state without unblocking; GetInvitedJoinToken unblocks it.
	ver, err := protected.InvitationAdmissionVersion(ctx, "room-sig", "user-1")
	if err != nil || !strings.HasPrefix(ver, blockedAdmission) {
		t.Fatalf("InvitationAdmissionVersion = (%q, %v), want blocked:*", ver, err)
	}
	if _, _, err := protected.GetInvitedJoinToken(ctx, "room-sig", "user-1", nil, "stale-version"); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected ErrMeetingAuthCheck for stale admission version, got %v", err)
	}
	invitedTok, _, err := protected.GetInvitedJoinToken(ctx, "room-sig", "user-1", nil, ver)
	if err != nil {
		t.Fatalf("GetInvitedJoinToken failed: %v", err)
	}

	reqInvited, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/rtc/v1", nil)
	reqInvited.Header.Set("Authorization", "Bearer "+invitedTok)
	respInvited, err := httpClient.Do(reqInvited)
	if err != nil {
		t.Fatalf("GET /rtc/v1 invited ticket failed: %v", err)
	}
	respInvited.Body.Close()
	if respInvited.StatusCode != http.StatusOK {
		t.Fatalf("invited ticket status = %d, want 200", respInvited.StatusCode)
	}

	mu.Lock()
	gotRemoved := append([]string(nil), removedUsers...)
	mu.Unlock()
	if !reflect.DeepEqual(gotRemoved, []string{"user-1"}) {
		t.Fatalf("removedUsers = %v, want [user-1]", gotRemoved)
	}

	// EvictParticipantSession revokes active signaling ticket (403) without blocking future JoinMeeting.
	if err := protected.EvictParticipantSession(ctx, "room-sig", "user-1"); err != nil {
		t.Fatalf("EvictParticipantSession failed: %v", err)
	}
	reqEvicted, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/rtc/v1", nil)
	reqEvicted.Header.Set("Authorization", "Bearer "+invitedTok)
	respEvicted, err := httpClient.Do(reqEvicted)
	if err != nil {
		t.Fatalf("GET /rtc/v1 evicted ticket failed: %v", err)
	}
	respEvicted.Body.Close()
	if respEvicted.StatusCode != http.StatusForbidden {
		t.Fatalf("evicted ticket status = %d, want 403", respEvicted.StatusCode)
	}
	if freshTok, _, err := protected.GetJoinToken(ctx, "room-sig", "user-1", nil, false); err != nil || freshTok == "" {
		t.Fatalf("expected fresh uninvited GetJoinToken allowed after EvictParticipantSession, got (%q, %v)", freshTok, err)
	}

	// EvictParticipantSession preserves an existing host-kick blocked:* state; ClearParticipantBlock removes it.
	if err := protected.KickParticipant(ctx, "room-sig", "user-1"); err != nil {
		t.Fatalf("second KickParticipant failed: %v", err)
	}
	if err := protected.EvictParticipantSession(ctx, "room-sig", "user-1"); err != nil {
		t.Fatalf("EvictParticipantSession after kick failed: %v", err)
	}
	if _, _, err := protected.GetJoinToken(ctx, "room-sig", "user-1", nil, false); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected blocked:* preserved after EvictParticipantSession, got %v", err)
	}
	if err := protected.ClearParticipantBlock(ctx, "room-sig", "user-1"); err != nil {
		t.Fatalf("ClearParticipantBlock failed: %v", err)
	}
	if unblockedTok, _, err := protected.GetJoinToken(ctx, "room-sig", "user-1", nil, false); err != nil || unblockedTok == "" {
		t.Fatalf("expected GetJoinToken allowed after ClearParticipantBlock, got (%q, %v)", unblockedTok, err)
	}
}

func TestIsNotFoundErrorIgnoresRoutingTwirpNotFound(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"unknown twirp method", twirp.NewError(twirp.NotFound, "unknown twirp method"), false},
		{"endpoint not found twirp", twirp.NewError(twirp.NotFound, "endpoint not found"), false},
		{"endpoint not found plain", errors.New("endpoint not found"), false},
		{"generic not found", errors.New("route not found"), false},
		{"room does not exist twirp", twirp.NewError(twirp.NotFound, "requested room does not exist"), true},
		{"participant does not exist twirp", twirp.NewError(twirp.NotFound, "participant does not exist"), true},
		{"track is not found plain", errors.New("track is not found"), true},
		{"record not found sentinel", errs.ErrRecordNotFound.WrapMsg("meeting missing"), true},
	}
	for _, tc := range cases {
		if got := isNotFoundError(tc.err); got != tc.want {
			t.Errorf("%s: isNotFoundError(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

func TestStage4GetJoinTokenWithGrant_SourceScopingAndZeroSources(t *testing.T) {
	const (
		apiKey    = "devkey_s4"
		apiSecret = "super_secret_s4_signing_key_123456"
	)
	c := NewClient(config.LiveKitConfig{
		URL:                    []string{"ws://127.0.0.1:17880"},
		APIKey:                 apiKey,
		APISecret:              apiSecret,
		JoinTokenExpireSeconds: 1800,
	}, zap.NewNop())

	parseGrant := func(tok string) *auth.VideoGrant {
		t.Helper()
		var claims signalClaims
		parsed, err := jwt.ParseWithClaims(tok, &claims, func(_ *jwt.Token) (any, error) {
			return []byte(apiSecret), nil
		}, jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}))
		if err != nil || !parsed.Valid || claims.Video == nil {
			t.Fatalf("parse JWT failed: err=%v valid=%v video=%+v", err, parsed != nil && parsed.Valid, claims.Video)
		}
		return claims.Video
	}

	// 1. Full 4-source grant (host / co-host / direct_call)
	fullTok, _, err := c.GetJoinTokenWithGrant(context.Background(), "room-s4", "u_host", nil, FullMediaPublishGrant())
	if err != nil {
		t.Fatalf("full grant token failed: %v", err)
	}
	fullGrant := parseGrant(fullTok)
	if !fullGrant.GetCanPublish() || !fullGrant.GetCanPublishData() || !fullGrant.GetCanSubscribe() || fullGrant.GetCanUpdateOwnMetadata() {
		t.Fatalf("unexpected full grant flags: %+v", fullGrant)
	}
	for _, src := range []lkproto.TrackSource{
		lkproto.TrackSource_CAMERA,
		lkproto.TrackSource_MICROPHONE,
		lkproto.TrackSource_SCREEN_SHARE,
		lkproto.TrackSource_SCREEN_SHARE_AUDIO,
	} {
		if !fullGrant.GetCanPublishSource(src) {
			t.Fatalf("expected full grant to allow %v, sources=%v", src, fullGrant.CanPublishSources)
		}
	}

	// 2. Partial attendee grant (camera + mic only, screen share blocked)
	partialGrantSpec := ComputeAttendeeMediaPublishGrant(true, true, false)
	partialTok, _, err := c.GetJoinTokenWithGrant(context.Background(), "room-s4", "u_att1", nil, partialGrantSpec)
	if err != nil {
		t.Fatalf("partial grant token failed: %v", err)
	}
	partialGrant := parseGrant(partialTok)
	if !partialGrant.GetCanPublish() || !partialGrant.GetCanPublishData() || !partialGrant.GetCanSubscribe() {
		t.Fatalf("unexpected partial grant flags: %+v", partialGrant)
	}
	if !partialGrant.GetCanPublishSource(lkproto.TrackSource_CAMERA) || !partialGrant.GetCanPublishSource(lkproto.TrackSource_MICROPHONE) {
		t.Fatalf("expected camera+mic allowed, got %v", partialGrant.CanPublishSources)
	}
	if partialGrant.GetCanPublishSource(lkproto.TrackSource_SCREEN_SHARE) || partialGrant.GetCanPublishSource(lkproto.TrackSource_SCREEN_SHARE_AUDIO) {
		t.Fatalf("expected screen share sources denied, got %v", partialGrant.CanPublishSources)
	}

	// 3. Zero-source attendee grant MUST set CanPublish=false while keeping CanPublishData=true & CanSubscribe=true
	// (guarding against LiveKit's empty CanPublishSources + CanPublish=true => allow-all trap).
	zeroGrantSpec := ComputeAttendeeMediaPublishGrant(false, false, false)
	zeroTok, _, err := c.GetJoinTokenWithGrant(context.Background(), "room-s4", "u_att2", nil, zeroGrantSpec)
	if err != nil {
		t.Fatalf("zero grant token failed: %v", err)
	}
	zeroGrant := parseGrant(zeroTok)
	if zeroGrant.GetCanPublish() {
		t.Fatalf("expected CanPublish=false when 0 sources allowed, got %+v", zeroGrant)
	}
	if len(zeroGrant.CanPublishSources) != 0 {
		t.Fatalf("expected empty CanPublishSources when CanPublish=false, got %v", zeroGrant.CanPublishSources)
	}
	if !zeroGrant.GetCanPublishData() || !zeroGrant.GetCanSubscribe() {
		t.Fatalf("expected CanPublishData=true and CanSubscribe=true even when media blocked, got %+v", zeroGrant)
	}
	if zeroGrant.GetCanPublishSource(lkproto.TrackSource_MICROPHONE) || zeroGrant.GetCanPublishSource(lkproto.TrackSource_CAMERA) {
		t.Fatalf("zero grant must deny all media track sources")
	}

	// 4. MediaPublishGrantMatchesPermission exact reconciliation check
	matchedPerm := &lkproto.ParticipantPermission{
		CanSubscribe:      true,
		CanPublish:        true,
		CanPublishData:    true,
		CanUpdateMetadata: false,
		CanPublishSources: []lkproto.TrackSource{lkproto.TrackSource_MICROPHONE, lkproto.TrackSource_CAMERA},
	}
	if !MediaPublishGrantMatchesPermission(partialGrantSpec, matchedPerm) {
		t.Fatal("expected MediaPublishGrantMatchesPermission to treat unordered source sets as equal")
	}
	if MediaPublishGrantMatchesPermission(zeroGrantSpec, matchedPerm) {
		t.Fatal("expected mismatch between zeroGrantSpec and camera+mic permission")
	}
	zeroPerm := &lkproto.ParticipantPermission{
		CanSubscribe:      true,
		CanPublish:        false,
		CanPublishData:    true,
		CanUpdateMetadata: false,
	}
	if !MediaPublishGrantMatchesPermission(zeroGrantSpec, zeroPerm) {
		t.Fatal("expected zeroGrantSpec to match zeroPerm")
	}
}
