// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/livekit/protocol/auth"
	lklivekit "github.com/livekit/protocol/livekit"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
	"github.com/a980374208/cohavora-server/internal/repo/store"
	dmsvc "github.com/a980374208/cohavora-server/internal/service/dm"
	guildsvc "github.com/a980374208/cohavora-server/internal/service/guild"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

func TestPublicHTTP_GuildChannelMsgDmRoutesAndCompositeLiveKitWebhook(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const lkKey = "lk-guild-wh-key"
	const lkSecret = "lk-guild-wh-secret-0123456789-abcdef"

	jwtMgr := jwt.NewManager(jwt.Options{
		Secret:  "guild-dm-http-test-secret-0123456789",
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
	authMW := mw.NewAuthMiddleware(mw.AuthOptions{JWT: jwtMgr, Validator: authSvc})
	guildDB := store.NewMemoryGuildDB()
	voice := redisrepo.NewGuildVoiceStore(nil)
	gSvc := guildsvc.NewService(guildsvc.Options{Guilds: guildDB, VoiceStore: voice})
	dSvc := dmsvc.NewService(dmsvc.Options{Guilds: guildDB})
	callSvc := &fakeCallService{}

	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Auth:                 authMW,
		AuthService:          authSvc,
		CallService:          callSvc,
		GuildService:         gSvc,
		DirectMessageService: dSvc,
		LiveKitAPIKey:        lkKey,
		LiveKitAPISecret:     lkSecret,
	})

	callRaw := func(path string, body any) (int, int, map[string]json.RawMessage) {
		t.Helper()
		var rawBody []byte
		if body != nil {
			rawBody, _ = json.Marshal(body)
		}
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(rawBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("operationID", "op-guild-http")
		req.Header.Set("token", tok)
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		var env struct {
			ErrCode int                        `json:"errCode"`
			ErrMsg  string                     `json:"errMsg"`
			Data    map[string]json.RawMessage `json:"data"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &env)
		return w.Code, env.ErrCode, env.Data
	}

	callJSON := func(path string, body any) map[string]json.RawMessage {
		t.Helper()
		httpCode, errCode, data := callRaw(path, body)
		if httpCode != http.StatusOK || errCode != 0 {
			t.Fatalf("%s failed: http=%d errCode=%d", path, httpCode, errCode)
		}
		return data
	}

	// 1. Create guild, list joined, join voice, update voice state.
	createData := callJSON("/guild/create", map[string]any{
		"name":        "HTTP Guild",
		"templateKey": "free",
	})
	var snap dto.GuildSnapshot
	_ = json.Unmarshal(createData["guild"], &snap)
	if snap.GuildID == "" || len(snap.Channels) == 0 {
		t.Fatalf("unexpected created guild snapshot: %+v", snap)
	}
	_ = callJSON("/guild/list_joined", nil)
	_ = callJSON("/guild/list_members", map[string]any{"guildId": snap.GuildID})

	var voiceChID, textChID string
	for _, ch := range snap.Channels {
		if ch.Kind == model.ChannelKindVoice {
			voiceChID = ch.ChannelID
		} else if ch.Kind == model.ChannelKindText {
			textChID = ch.ChannelID
		}
	}
	_ = callJSON("/guild/join_voice", map[string]any{
		"guildId":   snap.GuildID,
		"channelId": voiceChID,
	})
	_ = callJSON("/guild/update_voice_state", map[string]any{
		"guildId":      snap.GuildID,
		"channelId":    voiceChID,
		"selfDeafened": true,
	})

	// 2. Signed LiveKit webhook `track_published` with `SCREEN_SHARE` on `guild_<gid>_vc_<cid>` updates guild voice state!
	guildRoomName := model.FormatGuildVoiceRoomName(snap.GuildID, voiceChID)
	sendWebhook := func(evt *lklivekit.WebhookEvent) {
		t.Helper()
		payload, mErr := protojson.Marshal(evt)
		if mErr != nil {
			t.Fatal(mErr)
		}
		sum := sha256.Sum256(payload)
		whTok, tErr := auth.NewAccessToken(lkKey, lkSecret).
			SetSha256(base64.StdEncoding.EncodeToString(sum[:])).
			ToJWT()
		if tErr != nil {
			t.Fatal(tErr)
		}
		req := httptest.NewRequest(http.MethodPost, "/webhook/livekit", bytes.NewReader(payload))
		req.Header.Set("Authorization", whTok)
		req.Header.Set("Content-Type", "application/webhook+json")
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("webhook %s status = %d, want 200", evt.GetEvent(), w.Code)
		}
	}

	member, err := voice.GetVoiceState(context.Background(), snap.GuildID, "u_pub_1")
	if err != nil || member == nil || member.JoinID == "" {
		t.Fatalf("missing active voice join: %v", err)
	}
	meta, err := json.Marshal(dto.ParticipantMetaData{GuildVoiceJoinID: member.JoinID})
	if err != nil {
		t.Fatal(err)
	}
	sendWebhook(&lklivekit.WebhookEvent{
		Id:        "EV_GUILD_SS_1",
		CreatedAt: time.Now().Unix() + 5,
		Event:     "track_published",
		Room:      &lklivekit.Room{Name: guildRoomName, Sid: "room-1"},
		Participant: &lklivekit.ParticipantInfo{
			Identity: "u_pub_1",
			Sid:      "participant-1",
			Metadata: string(meta),
			Kind:     lklivekit.ParticipantInfo_STANDARD,
		},
		Track: &lklivekit.TrackInfo{
			Sid:    "TR_1",
			Source: lklivekit.TrackSource_SCREEN_SHARE,
		},
	})
	if callSvc.lastWebhookReq != nil {
		t.Fatalf("guild room webhook must NOT route to callSvc, got %+v", callSvc.lastWebhookReq)
	}
	joinedAfterWH := callJSON("/guild/list_joined", nil)
	if !strings.Contains(string(joinedAfterWH["guilds"]), `"screenSharing":true`) {
		t.Fatalf("expected screenSharing:true after LiveKit webhook, got %s", joinedAfterWH["guilds"])
	}
	bound, err := voice.GetVoiceState(context.Background(), snap.GuildID, "u_pub_1")
	if err != nil || bound == nil || bound.RoomSID != "room-1" || bound.ParticipantSID != "participant-1" {
		t.Fatalf("voice instance not forwarded: %+v %v", bound, err)
	}

	// Non-guild room webhook still routes cleanly to callSvc!
	sendWebhook(&lklivekit.WebhookEvent{
		Id:        "EV_MEET_1",
		CreatedAt: time.Now().Unix() + 6,
		Event:     "participant_joined",
		Room:      &lklivekit.Room{Name: "900000001"},
		Participant: &lklivekit.ParticipantInfo{
			Identity: "u_pub_1",
			Kind:     lklivekit.ParticipantInfo_STANDARD,
		},
	})
	if callSvc.lastWebhookReq == nil || callSvc.lastWebhookReq.RoomName != "900000001" {
		t.Fatalf("expected meeting room webhook routed to callSvc, got %+v", callSvc.lastWebhookReq)
	}

	// 3. Channel msg send / history / react / pin / search / delete + leave_voice.
	msgData := callJSON("/channel_msg/send", map[string]any{
		"guildId":   snap.GuildID,
		"channelId": textChID,
		"content":   "Hello Oopz HTTP",
	})
	var sentMsg dto.ChannelMessageDto
	_ = json.Unmarshal(msgData["message"], &sentMsg)
	_ = callJSON("/channel_msg/history", map[string]any{"guildId": snap.GuildID, "channelId": textChID})
	_ = callJSON("/channel_msg/react", map[string]any{
		"guildId": snap.GuildID, "channelId": textChID, "messageId": sentMsg.MessageID, "emoji": "👍", "add": true,
	})
	_ = callJSON("/channel_msg/pin", map[string]any{
		"guildId": snap.GuildID, "channelId": textChID, "messageId": sentMsg.MessageID, "pinned": true,
	})
	_ = callJSON("/channel_msg/search", map[string]any{
		"guildId": snap.GuildID, "keyword": "Oopz",
	})
	_ = callJSON("/channel_msg/delete", map[string]any{
		"guildId": snap.GuildID, "channelId": textChID, "messageId": sentMsg.MessageID,
	})
	_ = callJSON("/guild/leave_voice", map[string]any{
		"guildId": snap.GuildID, "channelId": voiceChID,
	})

	// 4. DM open_thread rejected (320006) for pure stranger with no shared guild; succeeds once peer joins shared guild!
	if _, errCode, _ := callRaw("/dm/open_thread", map[string]any{"peerUserId": "u_peer_2"}); errCode != errs.DmBlockedByPrivacyError {
		t.Fatalf("expected stranger /dm/open_thread rejected with 320006, got %d", errCode)
	}
	if _, err := gSvc.JoinByInvite(context.Background(), &dto.JoinGuildByInviteReq{
		OperatorUserID: "u_peer_2",
		CodeOrGuildID:  snap.GuildID,
	}); err != nil {
		t.Fatal(err)
	}
	openDm := callJSON("/dm/open_thread", map[string]any{"peerUserId": "u_peer_2"})
	var dmTh dto.DmThreadDto
	_ = json.Unmarshal(openDm["thread"], &dmTh)
	_ = callJSON("/dm/send", map[string]any{
		"threadId": dmTh.ThreadID,
		"content":  "DM via HTTP",
	})
	_ = callJSON("/dm/list_threads", nil)
	_ = callJSON("/dm/history", map[string]any{"threadId": dmTh.ThreadID})
}

func TestPublicHTTP_GuildChannelMsgAndDmRateLimiters(t *testing.T) {
	gin.SetMode(gin.TestMode)
	jwtMgr := jwt.NewManager(jwt.Options{Secret: "guild-rl-test-secret-0123456789abc", Expires: time.Hour})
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
	authMW := mw.NewAuthMiddleware(mw.AuthOptions{JWT: jwtMgr, Validator: authSvc})
	guildDB := store.NewMemoryGuildDB()
	gSvc := guildsvc.NewService(guildsvc.Options{Guilds: guildDB})
	dSvc := dmsvc.NewService(dmsvc.Options{Guilds: guildDB})

	created, err := gSvc.CreateGuild(context.Background(), &dto.CreateGuildReq{
		OperatorUserID: "u_pub_1",
		Name:           "RL Guild",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = gSvc.JoinByInvite(context.Background(), &dto.JoinGuildByInviteReq{
		OperatorUserID: "u_peer_rl",
		CodeOrGuildID:  created.Guild.GuildID,
	})
	var textChID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindText {
			textChID = ch.ChannelID
			break
		}
	}

	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Auth:                    authMW,
		AuthService:             authSvc,
		GuildService:            gSvc,
		DirectMessageService:    dSvc,
		GuildCreateLimiter:      mw.NewDualBucketLimiter(nil, "guild_create", 2, 10, time.Minute),
		GuildJoinLimiter:        mw.NewDualBucketLimiter(nil, "guild_join", 2, 10, time.Minute),
		ChannelMsgSendLimiter:   mw.NewDualBucketLimiter(nil, "channel_msg_send", 2, 10, time.Minute),
		ChannelMsgSearchLimiter: mw.NewDualBucketLimiter(nil, "channel_msg_search", 2, 10, time.Minute),
		DmSendLimiter:           mw.NewDualBucketLimiter(nil, "dm_send", 2, 10, time.Minute),
		MediaUploadLimiter:      mw.NewDualBucketLimiter(nil, "media_upload", 2, 10, time.Minute),
	})

	var tinyPNGBuf bytes.Buffer
	if err := png.Encode(&tinyPNGBuf, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	tinyPNGB64 := base64.StdEncoding.EncodeToString(tinyPNGBuf.Bytes())

	for _, tc := range []struct {
		path string
		body string
	}{
		{"/guild/create", `{"name":"RL"}`},
		{"/guild/join_by_invite", `{"codeOrGuildId":"` + created.Guild.GuildID + `"}`},
		{"/channel_msg/send", `{"guildId":"` + created.Guild.GuildID + `","channelId":"` + textChID + `","content":"hi"}`},
		{"/channel_msg/search", `{"guildId":"` + created.Guild.GuildID + `","keyword":"hi"}`},
		{"/dm/send", `{"peerUserId":"u_peer_rl","content":"hello"}`},
		{"/media/upload", `{"dataBase64":"` + tinyPNGB64 + `"}`},
	} {
		for i := 0; i < 2; i++ {
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("operationID", "op-rl")
			req.Header.Set("token", tok)
			req.RemoteAddr = "10.0.0.42:5555"
			w := httptest.NewRecorder()
			engine.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("%s attempt %d status = %d, want 200 (%s)", tc.path, i+1, w.Code, w.Body.String())
			}
		}
		req3 := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		req3.Header.Set("Content-Type", "application/json")
		req3.Header.Set("operationID", "op-rl")
		req3.Header.Set("token", tok)
		req3.RemoteAddr = "10.0.0.42:5555"
		w3 := httptest.NewRecorder()
		engine.ServeHTTP(w3, req3)
		if w3.Code != http.StatusTooManyRequests {
			t.Fatalf("%s 3rd attempt status = %d, want 429 (%s)", tc.path, w3.Code, w3.Body.String())
		}
	}
}

func TestPublicHTTP_MediaUploadAndGetHeadersAndValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	jwtMgr := jwt.NewManager(jwt.Options{Secret: "media-http-test-secret-0123456789abc", Expires: time.Hour})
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
	authMW := mw.NewAuthMiddleware(mw.AuthOptions{JWT: jwtMgr, Validator: authSvc})
	gSvc := guildsvc.NewService(guildsvc.Options{Guilds: store.NewMemoryGuildDB()})

	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Auth:         authMW,
		AuthService:  authSvc,
		GuildService: gSvc,
	})

	upload := func(body map[string]any) (int, int, dto.UploadMediaResp) {
		t.Helper()
		rawBody, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/media/upload", bytes.NewReader(rawBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("operationID", "op-media-up")
		req.Header.Set("token", tok)
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		var env struct {
			ErrCode int                 `json:"errCode"`
			Data    dto.UploadMediaResp `json:"data"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &env)
		return w.Code, env.ErrCode, env.Data
	}

	// 1. Valid PNG upload (raw base64) and >1 MiB payload permitted by 8 MiB body cap.
	var validPNGBuf bytes.Buffer
	imgPNG := image.NewRGBA(image.Rect(0, 0, 4, 3))
	imgPNG.Set(0, 0, color.RGBA{R: 0x20, G: 0x80, B: 0xF0, A: 0xFF})
	if err := png.Encode(&validPNGBuf, imgPNG); err != nil {
		t.Fatal(err)
	}
	pngBytes := append(validPNGBuf.Bytes(), bytes.Repeat([]byte{0x42}, (1<<20)+128)...)
	httpCode, errCode, pngResp := upload(map[string]any{
		"dataBase64": base64.StdEncoding.EncodeToString(pngBytes),
		"mimeType":   "text/html", // untrusted client MIME must be ignored in favor of magic bytes
		"width":      1280,        // untrusted client dimensions must be replaced with real decoded header dimensions
		"height":     720,
	})
	if httpCode != http.StatusOK || errCode != 0 || !strings.HasPrefix(pngResp.MediaID, "m_") ||
		pngResp.URL != "/media/"+pngResp.MediaID || pngResp.MimeType != "image/png" ||
		pngResp.SizeBytes != int64(len(pngBytes)) || pngResp.Width != 4 || pngResp.Height != 3 {
		t.Fatalf("PNG upload failed: http=%d err=%d resp=%+v", httpCode, errCode, pngResp)
	}

	// 2. GET /media/:mediaId serves raw bytes with strict security and immutable cache headers (no operationID/token needed).
	wGet := httptest.NewRecorder()
	engine.ServeHTTP(wGet, httptest.NewRequest(http.MethodGet, pngResp.URL, nil))
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", pngResp.URL, wGet.Code)
	}
	if wGet.Header().Get("Content-Type") != "image/png" ||
		wGet.Header().Get("Content-Disposition") != "inline" ||
		wGet.Header().Get("X-Content-Type-Options") != "nosniff" ||
		wGet.Header().Get("Cache-Control") != "public, max-age=31536000, immutable" {
		t.Fatalf("unexpected GET media headers: %+v", wGet.Header())
	}
	if !bytes.Equal(wGet.Body.Bytes(), pngBytes) {
		t.Fatalf("GET media body length=%d, want %d exact bytes", wGet.Body.Len(), len(pngBytes))
	}

	// 3. Valid JPEG upload via data:image/jpeg;base64, URI prefix.
	var validJPEGBuf bytes.Buffer
	imgJPG := image.NewRGBA(image.Rect(0, 0, 8, 6))
	if err := jpeg.Encode(&validJPEGBuf, imgJPG, nil); err != nil {
		t.Fatal(err)
	}
	jpegBytes := validJPEGBuf.Bytes()
	_, jpgErr, jpgResp := upload(map[string]any{
		"dataBase64": "data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(jpegBytes),
		"width":      640,
		"height":     480,
	})
	if jpgErr != 0 || jpgResp.MimeType != "image/jpeg" || jpgResp.Width != 8 || jpgResp.Height != 6 {
		t.Fatalf("JPEG data URI upload failed: err=%d resp=%+v", jpgErr, jpgResp)
	}

	// 4. SVG / HTML / arbitrary binary rejected with ErrArgs (1001).
	for _, bad := range [][]byte{
		[]byte(`<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`),
		[]byte(`<html><body>xss</body></html>`),
		[]byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07},
	} {
		_, badCode, _ := upload(map[string]any{
			"dataBase64": base64.StdEncoding.EncodeToString(bad),
		})
		if badCode != errs.ArgsError {
			t.Fatalf("expected ArgsError (1001) for rejected payload %q, got %d", string(bad), badCode)
		}
	}

	// 5. GET unknown media returns 404; invalid mediaId returns 400.
	w404 := httptest.NewRecorder()
	engine.ServeHTTP(w404, httptest.NewRequest(http.MethodGet, "/media/m_does_not_exist", nil))
	if w404.Code != http.StatusNotFound {
		t.Fatalf("GET unknown media status = %d, want 404", w404.Code)
	}
	w400 := httptest.NewRecorder()
	engine.ServeHTTP(w400, httptest.NewRequest(http.MethodGet, "/media/not_valid_id", nil))
	if w400.Code != http.StatusBadRequest {
		t.Fatalf("GET invalid mediaId status = %d, want 400", w400.Code)
	}
}

func TestPublicHTTP_GuildIconRolesAndBlacklistHandlers(t *testing.T) {
	gin.SetMode(gin.TestMode)
	jwtMgr := jwt.NewManager(jwt.Options{Secret: "guild-roles-bans-http-secret-0123456789", Expires: time.Hour})
	tokOwner, _, _, err := jwtMgr.CreateAccessToken(jwt.AccessClaims{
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
	authMW := mw.NewAuthMiddleware(mw.AuthOptions{JWT: jwtMgr, Validator: authSvc})
	guildDB := store.NewMemoryGuildDB()
	gSvc := guildsvc.NewService(guildsvc.Options{Guilds: guildDB})

	engine := gin.New()
	RegisterRoutes(engine, RouterDeps{
		Auth:         authMW,
		AuthService:  authSvc,
		GuildService: gSvc,
	})

	callRaw := func(path string, body any) (int, int, map[string]json.RawMessage) {
		t.Helper()
		rawBody, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(rawBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("operationID", "op-guild-rbac-ban")
		req.Header.Set("token", tokOwner)
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		var env struct {
			ErrCode int                        `json:"errCode"`
			Data    map[string]json.RawMessage `json:"data"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &env)
		return w.Code, env.ErrCode, env.Data
	}

	// 1. Create guild with iconUrl, update iconUrl, clear iconUrl.
	code, errCode, createData := callRaw("/guild/create", map[string]any{
		"name":    "RBAC Guild",
		"iconUrl": "/media/m_icon_abc",
	})
	if code != http.StatusOK || errCode != 0 {
		t.Fatalf("/guild/create failed: http=%d err=%d", code, errCode)
	}
	var snap dto.GuildSnapshot
	_ = json.Unmarshal(createData["guild"], &snap)
	if snap.IconURL != "/media/m_icon_abc" {
		t.Fatalf("expected iconUrl=/media/m_icon_abc, got %q", snap.IconURL)
	}

	_, errCode, updData := callRaw("/guild/update", map[string]any{
		"guildId": snap.GuildID,
		"iconUrl": "",
	})
	if errCode != 0 {
		t.Fatalf("/guild/update clear iconUrl failed: err=%d", errCode)
	}
	var updSnap dto.GuildSnapshot
	_ = json.Unmarshal(updData["guild"], &updSnap)
	if updSnap.IconURL != "" {
		t.Fatalf("expected cleared iconUrl, got %q", updSnap.IconURL)
	}

	// 2. UpsertRole (create + update) and DeleteRole.
	_, errCode, upsertData := callRaw("/guild/upsert_role", map[string]any{
		"guildId":     snap.GuildID,
		"name":        "Moderator",
		"description": "Community moderators",
		"colorHex":    "#3B82F6",
		"permissions": model.PermViewChannel | model.PermManageMessages,
		"hoist":       true,
		"mentionable": true,
	})
	if errCode != 0 {
		t.Fatalf("/guild/upsert_role create failed: err=%d", errCode)
	}
	var createdRole dto.GuildRoleDto
	_ = json.Unmarshal(upsertData["role"], &createdRole)
	if createdRole.RoleID == "" || createdRole.Name != "Moderator" || !createdRole.Hoist || !createdRole.Mentionable {
		t.Fatalf("unexpected created role: %+v", createdRole)
	}

	_, errCode, delRoleData := callRaw("/guild/delete_role", map[string]any{
		"guildId": snap.GuildID,
		"roleId":  createdRole.RoleID,
	})
	if errCode != 0 {
		t.Fatalf("/guild/delete_role failed: err=%d", errCode)
	}
	var remainingRoles []dto.GuildRoleDto
	_ = json.Unmarshal(delRoleData["roles"], &remainingRoles)
	if len(remainingRoles) != 4 {
		t.Fatalf("expected 4 system roles left, got %d", len(remainingRoles))
	}

	// 3. BanMember, ListBans (with keyword), JoinByInvite blocked (320003), UnbanMember, JoinByInvite succeeds.
	if _, err := gSvc.JoinByInvite(context.Background(), &dto.JoinGuildByInviteReq{
		OperatorUserID: "u_target_ban",
		CodeOrGuildID:  snap.GuildID,
	}); err != nil {
		t.Fatal(err)
	}
	_, errCode, banData := callRaw("/guild/ban_member", map[string]any{
		"guildId":      snap.GuildID,
		"targetUserId": "u_target_ban",
		"reason":       "Violation",
	})
	if errCode != 0 {
		t.Fatalf("/guild/ban_member failed: err=%d", errCode)
	}
	var banDTO dto.GuildBanDto
	_ = json.Unmarshal(banData["ban"], &banDTO)
	if banDTO.UserID != "u_target_ban" || banDTO.Reason != "Violation" {
		t.Fatalf("unexpected ban dto: %+v", banDTO)
	}

	_, errCode, listBansData := callRaw("/guild/list_bans", map[string]any{
		"guildId": snap.GuildID,
		"keyword": "violation",
	})
	if errCode != 0 {
		t.Fatalf("/guild/list_bans failed: err=%d", errCode)
	}
	var total int
	var bans []dto.GuildBanDto
	_ = json.Unmarshal(listBansData["total"], &total)
	_ = json.Unmarshal(listBansData["bans"], &bans)
	if total != 1 || len(bans) != 1 || bans[0].UserID != "u_target_ban" {
		t.Fatalf("unexpected /guild/list_bans response: total=%d bans=%+v", total, bans)
	}

	if _, jErr := gSvc.JoinByInvite(context.Background(), &dto.JoinGuildByInviteReq{
		OperatorUserID: "u_target_ban",
		CodeOrGuildID:  snap.GuildID,
	}); !errs.IsCode(jErr, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected banned user rejected with 320003, got %v", jErr)
	}

	_, errCode, _ = callRaw("/guild/unban_member", map[string]any{
		"guildId":      snap.GuildID,
		"targetUserId": "u_target_ban",
	})
	if errCode != 0 {
		t.Fatalf("/guild/unban_member failed: err=%d", errCode)
	}
	if _, jErr := gSvc.JoinByInvite(context.Background(), &dto.JoinGuildByInviteReq{
		OperatorUserID: "u_target_ban",
		CodeOrGuildID:  snap.GuildID,
	}); jErr != nil {
		t.Fatalf("expected unbanned user able to rejoin, got %v", jErr)
	}
}
