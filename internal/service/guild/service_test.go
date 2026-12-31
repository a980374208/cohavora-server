// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package guild

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/gif"
	"image/png"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"
	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
)

type stubGuildUserStore struct {
	users map[string]*model.User
}

func (s *stubGuildUserStore) Create(context.Context, []*model.User) error { return nil }
func (s *stubGuildUserStore) FindByUserIDs(_ context.Context, ids []string) ([]*model.User, error) {
	var out []*model.User
	for _, id := range ids {
		if u, ok := s.users[id]; ok {
			cp := *u
			out = append(out, &cp)
		}
	}
	return out, nil
}
func (s *stubGuildUserStore) FindWithError(ctx context.Context, ids []string) ([]*model.User, error) {
	return s.FindByUserIDs(ctx, ids)
}
func (s *stubGuildUserStore) GetByAccount(_ context.Context, account string) (*model.User, error) {
	account = strings.TrimSpace(account)
	for _, u := range s.users {
		if u != nil && u.Account == account {
			cp := *u
			return &cp, nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
}
func (s *stubGuildUserStore) FindByAccounts(context.Context, []string) ([]*model.User, error) {
	return nil, nil
}
func (s *stubGuildUserStore) TakeByExactIdentifier(context.Context, string) (*model.User, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubGuildUserStore) SearchByPrefix(context.Context, string, string, []string, int64, int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}
func (s *stubGuildUserStore) ListAll(context.Context, string, int64, int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}
func (s *stubGuildUserStore) UpdateProfile(context.Context, string, string, map[string]any) error {
	return nil
}
func (s *stubGuildUserStore) UpdatePassword(context.Context, string, string, string) (int64, error) {
	return 1, nil
}
func (s *stubGuildUserStore) IncrementAuthEpoch(context.Context, string, string) (int64, error) {
	return 1, nil
}
func (s *stubGuildUserStore) UpdateStatusAndBumpEpoch(context.Context, string, string, int32) (int64, error) {
	return 1, nil
}
func (s *stubGuildUserStore) NextUserID(context.Context) (string, error) { return "10099", nil }

type recordingGuildRTC struct {
	client       *livekit.Client
	mu           sync.Mutex
	removed      [][2]string
	closedRooms  []string
	lastGrant    livekit.MediaPublishGrant
}

func (r *recordingGuildRTC) GetJoinTokenWithGrant(
	ctx context.Context,
	roomID, identity string,
	metadata *dto.ParticipantMetaData,
	grant livekit.MediaPublishGrant,
) (string, string, error) {
	r.mu.Lock()
	r.lastGrant = grant
	r.mu.Unlock()
	return r.client.GetJoinTokenWithGrant(ctx, roomID, identity, metadata, grant)
}

func (r *recordingGuildRTC) RemoveParticipant(_ context.Context, roomID, userID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removed = append(r.removed, [2]string{roomID, userID})
	return nil
}

func (r *recordingGuildRTC) CloseRoom(_ context.Context, roomID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closedRooms = append(r.closedRooms, roomID)
	return nil
}

func newTestGuildEnv() (*Service, *recordingGuildRTC) {
	users := &stubGuildUserStore{
		users: map[string]*model.User{
			"10000": {UserID: "10000", Account: "10000", Nickname: "OwnerAlice", Signature: "Guild Founder"},
			"10001": {UserID: "10001", Account: "10001", Nickname: "TextAdminBob", Signature: "Mod"},
			"10002": {UserID: "10002", Account: "10002", Nickname: "VoiceAdminCarol"},
			"10003": {UserID: "10003", Account: "10003", Nickname: "MemberDave"},
			"10004": {UserID: "10004", Account: "10004", Nickname: "OutsiderEve"},
		},
	}
	lkClient := livekit.NewClient(config.LiveKitConfig{
		URL:       []string{"wss://rtc.cohavora.test"},
		InnerURL:  "http://127.0.0.1:7880",
		APIKey:    "APIGuildTestKey",
		APISecret: "GuildLiveKitTestSecret0123456789abcdef",
	}, nil)
	recRTC := &recordingGuildRTC{client: lkClient}
	svc := NewService(Options{
		Users: users,
		RTC:   recRTC,
	})
	return svc, recRTC
}

func assertExactJSONKeys(t *testing.T, label string, v any, wantKeys []string) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%s marshal failed: %v", label, err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("%s unmarshal map failed: %v", label, err)
	}
	got := make([]string, 0, len(m))
	for k := range m {
		got = append(got, k)
	}
	slices.Sort(got)
	want := append([]string(nil), wantKeys...)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s JSON keys = %v, want %v (raw=%s)", label, got, want, raw)
	}
}

func TestGuildTemplatesRolesPermissionsInviteAndDTOContract(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestGuildEnv()

	// 1. Verify all 6 templates seed expected text & voice channel counts and 4 system roles.
	templateExpectations := []struct {
		key       string
		wantText  int
		wantVoice int
	}{
		{"free", 1, 1},
		{"friends_play", 2, 3},
		{"clan_guild", 3, 4},
		{"community", 3, 2},
		{"fan_club", 3, 2},
		{"study_hub", 3, 2},
	}
	for _, tc := range templateExpectations {
		res, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
			OperatorUserID: "10000",
			Name:           "Tpl-" + tc.key,
			TemplateKey:    tc.key,
		})
		if err != nil {
			t.Fatalf("CreateGuild(%s) failed: %v", tc.key, err)
		}
		g := res.Guild
		if !isEightDigitNumeric(g.GuildID) || len(g.InviteCode) != 8 {
			t.Fatalf("CreateGuild(%s) invalid guildId=%q or inviteCode=%q", tc.key, g.GuildID, g.InviteCode)
		}
		if len(g.Roles) != 4 || g.MyPermissions != model.PermAll {
			t.Fatalf("CreateGuild(%s) roles=%d perms=%d, want 4 and 4095", tc.key, len(g.Roles), g.MyPermissions)
		}
		var textCnt, voiceCnt, catCnt int
		for _, ch := range g.Channels {
			switch ch.Kind {
			case model.ChannelKindCategory:
				catCnt++
			case model.ChannelKindText:
				textCnt++
			case model.ChannelKindVoice:
				voiceCnt++
			}
		}
		if catCnt != 2 || textCnt != tc.wantText || voiceCnt != tc.wantVoice {
			t.Fatalf("template %s channels = (cat=%d, text=%d, voice=%d), want (2, %d, %d)",
				tc.key, catCnt, textCnt, voiceCnt, tc.wantText, tc.wantVoice)
		}
	}

	// 2. Create primary test guild ("friends_play") and verify DTO JSON field keys match frozen contract.
	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "10000",
		Name:           "Oopz 开黑大本营",
		TemplateKey:    "friends_play",
		RegionTag:      "cn-east",
	})
	if err != nil {
		t.Fatal(err)
	}
	guild := created.Guild
	assertExactJSONKeys(t, "GuildSnapshot", guild, []string{
		"guildId", "name", "iconText", "iconColor", "description", "ownerUserId", "templateKey", "regionTag",
		"inviteCode", "inviteOnly", "myNickname", "muteUntilMs", "allowDirectMessages", "suppressEveryone", "unreadCount",
		"roles", "myRoleIds", "myPermissions", "channels", "voiceStates",
	})
	assertExactJSONKeys(t, "GuildRoleDto", guild.Roles[0], []string{
		"roleId", "guildId", "key", "name", "colorHex", "permissions", "position", "isSystem",
	})
	assertExactJSONKeys(t, "GuildChannelDto", guild.Channels[0], []string{
		"channelId", "guildId", "parentId", "kind", "name", "topic", "position", "userLimit",
		"bitrateKbps", "defaultCollapsed", "exposeVoicePresence", "locked", "overwrites", "lastMsgSeq", "lastMsgPreview",
		"lastMsgAtMs", "unreadCount", "muteUntilMs", "followed", "collapsed", "lastReadSeq",
	})

	// 3. Join by inviteCode (10001), join by 8-digit guildId (10002), join by secondary invite (10003), invalid invite -> 320002.
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "10001",
		CodeOrGuildID:  "INVALID!",
	}); !errs.IsCode(err, errs.GuildInviteInvalidError) {
		t.Fatalf("expected GuildInviteInvalidError (320002), got %v", err)
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "10001",
		CodeOrGuildID:  guild.InviteCode,
	}); err != nil {
		t.Fatalf("join by inviteCode failed: %v", err)
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "10002",
		CodeOrGuildID:  guild.GuildID,
	}); err != nil {
		t.Fatalf("join by 8-digit guildId failed: %v", err)
	}
	invResp, err := svc.CreateInvite(ctx, &dto.CreateGuildInviteReq{
		OperatorUserID: "10001",
		GuildID:        guild.GuildID,
	})
	if err != nil || len(invResp.InviteCode) != 8 {
		t.Fatalf("CreateInvite failed: %+v err=%v", invResp, err)
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "10003",
		CodeOrGuildID:  invResp.InviteCode,
	}); err != nil {
		t.Fatalf("join by newly created inviteCode failed: %v", err)
	}

	// 4. Owner cannot leave -> 320007; outsider denied -> 320003.
	if _, err := svc.LeaveGuild(ctx, &dto.LeaveGuildReq{
		OperatorUserID: "10000",
		GuildID:        guild.GuildID,
	}); !errs.IsCode(err, errs.GuildOwnerCannotLeaveError) {
		t.Fatalf("expected GuildOwnerCannotLeaveError (320007), got %v", err)
	}
	if _, err := svc.ListMembers(ctx, &dto.ListGuildMembersReq{
		OperatorUserID: "10004",
		GuildID:        guild.GuildID,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected GuildPermissionDeniedError (320003) for outsider, got %v", err)
	}

	// 5. Role matrix enforcement: assign text_admin to 10001 and voice_admin to 10002.
	roleIDByKey := map[string]string{}
	for _, r := range guild.Roles {
		roleIDByKey[r.Key] = r.RoleID
	}
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "10000",
		GuildID:        guild.GuildID,
		TargetUserID:   "10001",
		RoleIDs:        []string{roleIDByKey[model.RoleKeyTextAdmin]},
	}); err != nil {
		t.Fatalf("UpdateMemberRoles text_admin failed: %v", err)
	}
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "10000",
		GuildID:        guild.GuildID,
		TargetUserID:   "10002",
		RoleIDs:        []string{roleIDByKey[model.RoleKeyVoiceAdmin]},
	}); err != nil {
		t.Fatalf("UpdateMemberRoles voice_admin failed: %v", err)
	}

	// text_admin can create text channel, but cannot create voice channel.
	newTextCh, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "10001",
		GuildID:        guild.GuildID,
		Kind:           model.ChannelKindText,
		Name:           "攻略专区",
		Topic:          "战术分享",
	})
	if err != nil {
		t.Fatalf("text_admin CreateChannel(text) failed: %v", err)
	}
	if _, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "10001",
		GuildID:        guild.GuildID,
		Kind:           model.ChannelKindVoice,
		Name:           "越权语音房",
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected text_admin denied on CreateChannel(voice), got %v", err)
	}

	// voice_admin can create, update, and delete voice channel.
	newVoiceCh, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "10002",
		GuildID:        guild.GuildID,
		Kind:           model.ChannelKindVoice,
		Name:           "临时语音房",
		UserLimit:      4,
	})
	if err != nil {
		t.Fatalf("voice_admin CreateChannel(voice) failed: %v", err)
	}
	renamed := "升级语音房"
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "10002",
		GuildID:        guild.GuildID,
		ChannelID:      newVoiceCh.Channel.ChannelID,
		Name:           &renamed,
	}); err != nil {
		t.Fatalf("voice_admin UpdateChannel failed: %v", err)
	}
	if _, err := svc.DeleteChannel(ctx, &dto.DeleteChannelReq{
		OperatorUserID: "10002",
		GuildID:        guild.GuildID,
		ChannelID:      newVoiceCh.Channel.ChannelID,
	}); err != nil {
		t.Fatalf("voice_admin DeleteChannel failed: %v", err)
	}

	// 6. Channel messaging (on both text channel AND voice channel!), pin, react, delete, search, and set_pref.
	var voiceRoomCh dto.GuildChannelDto
	for _, ch := range guild.Channels {
		if ch.Kind == model.ChannelKindVoice && ch.UserLimit == 2 {
			voiceRoomCh = ch
			break
		}
	}

	sent1, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "10003",
		GuildID:        guild.GuildID,
		ChannelID:      newTextCh.Channel.ChannelID,
		ClientMsgID:    "cmsg-idemp-1",
		Kind:           "text",
		Content:        "今晚八点准时集合打团！",
		Mentions:       []string{"10001"},
	})
	if err != nil {
		t.Fatalf("ChannelMsgSend(text) failed: %v", err)
	}
	assertExactJSONKeys(t, "ChannelMessageDto", sent1.Message, []string{
		"messageId", "guildId", "channelId", "seq", "senderUserId", "senderNickname",
		"senderRoleColor", "kind", "content", "inviteChannelId", "inviteChannelName",
		"replyToId", "replySenderName", "replyPreview", "mentions", "reactions",
		"pinned", "createdAtMs", "deleted",
	})
	// Retry with same clientMsgId is idempotent (same messageId and seq).
	sentDup, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "10003",
		GuildID:        guild.GuildID,
		ChannelID:      newTextCh.Channel.ChannelID,
		ClientMsgID:    "cmsg-idemp-1",
		Content:        "今晚八点准时集合打团！",
	})
	if err != nil || sentDup.Message.MessageID != sent1.Message.MessageID || sentDup.Message.Seq != 1 {
		t.Fatalf("clientMsgId idempotency failed: %+v err=%v", sentDup, err)
	}

	// Send side-chat message directly inside a `kind=="voice"` channel + reply + voice_invite!
	voiceChatMsg, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID:  "10001",
		GuildID:         guild.GuildID,
		ChannelID:       voiceRoomCh.ChannelID,
		Kind:            "voice_invite",
		Content:         "来双人黑屋连麦",
		InviteChannelID: voiceRoomCh.ChannelID,
	})
	if err != nil || voiceChatMsg.Message.InviteChannelName != "双人黑屋" {
		t.Fatalf("voice-channel chat / voice_invite failed: %+v err=%v", voiceChatMsg, err)
	}

	// React add/remove, Pin (member denied -> 320003, text_admin allowed), Search, SetPref, Delete.
	reacted, err := svc.ChannelMsgReact(ctx, &dto.ChannelMsgReactReq{
		OperatorUserID: "10001",
		GuildID:        guild.GuildID,
		ChannelID:      newTextCh.Channel.ChannelID,
		MessageID:      sent1.Message.MessageID,
		Emoji:          "🔥",
		Add:            true,
	})
	if err != nil || len(reacted.Message.Reactions) != 1 || !reacted.Message.Reactions[0].Me {
		t.Fatalf("ChannelMsgReact add failed: %+v err=%v", reacted, err)
	}
	if _, err := svc.ChannelMsgPin(ctx, &dto.ChannelMsgPinReq{
		OperatorUserID: "10003",
		GuildID:        guild.GuildID,
		ChannelID:      newTextCh.Channel.ChannelID,
		MessageID:      sent1.Message.MessageID,
		Pinned:         true,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected plain member denied on ChannelMsgPin, got %v", err)
	}
	pinned, err := svc.ChannelMsgPin(ctx, &dto.ChannelMsgPinReq{
		OperatorUserID: "10001",
		GuildID:        guild.GuildID,
		ChannelID:      newTextCh.Channel.ChannelID,
		MessageID:      sent1.Message.MessageID,
		Pinned:         true,
	})
	if err != nil || !pinned.Message.Pinned {
		t.Fatalf("text_admin ChannelMsgPin failed: %+v err=%v", pinned, err)
	}
	histPinned, err := svc.ChannelMsgHistory(ctx, &dto.ChannelMsgHistoryReq{
		OperatorUserID: "10001",
		GuildID:        guild.GuildID,
		ChannelID:      newTextCh.Channel.ChannelID,
		PinnedOnly:     true,
	})
	if err != nil || len(histPinned.Messages) != 1 {
		t.Fatalf("ChannelMsgHistory pinnedOnly failed: %+v err=%v", histPinned, err)
	}
	searched, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "10001",
		GuildID:        guild.GuildID,
		Keyword:        "八点准时",
	})
	if err != nil || len(searched.Messages) != 1 {
		t.Fatalf("ChannelMsgSearch failed: %+v err=%v", searched, err)
	}

	muteForever := int64(-1)
	readSeq := int64(1)
	followed := true
	prefResp, err := svc.SetPref(ctx, &dto.SetGuildPrefReq{
		OperatorUserID:      "10001",
		GuildID:             guild.GuildID,
		ChannelID:           newTextCh.Channel.ChannelID,
		MuteDurationMinutes: &muteForever,
		Followed:            &followed,
		MarkReadSeq:         &readSeq,
	})
	if err != nil || prefResp.MuteUntilMs != -1 || !prefResp.Followed || prefResp.LastReadSeq != 1 {
		t.Fatalf("SetPref failed: %+v err=%v", prefResp, err)
	}

	if _, err := svc.ChannelMsgDelete(ctx, &dto.ChannelMsgDeleteReq{
		OperatorUserID: "10003",
		GuildID:        guild.GuildID,
		ChannelID:      newTextCh.Channel.ChannelID,
		MessageID:      sent1.Message.MessageID,
	}); err != nil {
		t.Fatalf("sender ChannelMsgDelete failed: %v", err)
	}
}

func TestGuildVoiceMutexDeafenUserLimitLiveKitTokenAndWebhookScreenShare(t *testing.T) {
	ctx := context.Background()
	svc, recRTC := newTestGuildEnv()

	g1Resp, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "10000",
		Name:           "Guild One",
		TemplateKey:    "friends_play",
	})
	if err != nil {
		t.Fatal(err)
	}
	g2Resp, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "10000",
		Name:           "Guild Two",
		TemplateKey:    "free",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, uid := range []string{"10001", "10002", "10003"} {
		_, _ = svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{OperatorUserID: uid, CodeOrGuildID: g1Resp.Guild.GuildID})
	}

	// Find the 2-person voice room ("双人黑屋", userLimit=2) in g1 and voice room in g2.
	var twoPersonVC, otherVC1 string
	for _, ch := range g1Resp.Guild.Channels {
		if ch.Kind == model.ChannelKindVoice {
			if ch.UserLimit == 2 {
				twoPersonVC = ch.ChannelID
			} else if otherVC1 == "" {
				otherVC1 = ch.ChannelID
			}
		}
	}
	var g2VC string
	for _, ch := range g2Resp.Guild.Channels {
		if ch.Kind == model.ChannelKindVoice {
			g2VC = ch.ChannelID
			break
		}
	}

	// 1. JoinVoice with selfDeafened=true normalizes selfMuted=true and issues valid LiveKit JWT for `guild_<gid>_vc_<cid>`.
	jv1, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "10000",
		GuildID:        g1Resp.Guild.GuildID,
		ChannelID:      twoPersonVC,
		SelfMuted:      false,
		SelfDeafened:   true,
	})
	if err != nil {
		t.Fatalf("JoinVoice failed: %v", err)
	}
	wantRoom := model.FormatGuildVoiceRoomName(g1Resp.Guild.GuildID, twoPersonVC)
	if jv1.RoomName != wantRoom || jv1.LiveKitURL != "wss://rtc.cohavora.test" || jv1.Token == "" {
		t.Fatalf("unexpected JoinVoice response: %+v", jv1)
	}
	if len(jv1.VoiceStates) != 1 || !jv1.VoiceStates[0].SelfDeafened || !jv1.VoiceStates[0].SelfMuted {
		t.Fatalf("expected selfDeafened->selfMuted normalization, got %+v", jv1.VoiceStates)
	}
	assertExactJSONKeys(t, "VoiceMemberStateDto", jv1.VoiceStates[0], []string{
		"guildId", "channelId", "userId", "nickname", "avatarColor", "roleBadge",
		"selfMuted", "selfDeafened", "serverMuted", "screenSharing", "shareTitle",
		"cameraOn", "joinedAtMs",
	})

	parsedTok, err := jwtv5.Parse(jv1.Token, func(*jwtv5.Token) (any, error) {
		return []byte("GuildLiveKitTestSecret0123456789abcdef"), nil
	})
	if err != nil || !parsedTok.Valid {
		t.Fatalf("LiveKit JWT verification failed: %v", err)
	}

	// 2. Second user fills 2-person room; third user is rejected with VoiceChannelFullError (320005)!
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "10001",
		GuildID:        g1Resp.Guild.GuildID,
		ChannelID:      twoPersonVC,
	}); err != nil {
		t.Fatalf("2nd user JoinVoice failed: %v", err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "10002",
		GuildID:        g1Resp.Guild.GuildID,
		ChannelID:      twoPersonVC,
	}); !errs.IsCode(err, errs.VoiceChannelFullError) {
		t.Fatalf("expected VoiceChannelFullError (320005), got %v", err)
	}

	// 3. Single-account cross-guild voice mutex: 10000 joins Guild Two's voice channel -> automatically leaves Guild One's 2-person room!
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "10000",
		GuildID:        g2Resp.Guild.GuildID,
		ChannelID:      g2VC,
	}); err != nil {
		t.Fatalf("cross-guild JoinVoice failed: %v", err)
	}
	// Now 10002 can enter twoPersonVC in Guild One because 10000 was evicted by single-account mutex!
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "10002",
		GuildID:        g1Resp.Guild.GuildID,
		ChannelID:      twoPersonVC,
	}); err != nil {
		t.Fatalf("expected 10002 allowed after 10000 cross-guild switch freed slot, got %v", err)
	}

	// 4. LiveKit Webhook SCREEN_SHARE track_published / track_unpublished & participant_left sync!
	twoPersonRoom := model.FormatGuildVoiceRoomName(g1Resp.Guild.GuildID, twoPersonVC)
	voiceMembers, err := svc.voice.ListChannelVoiceStates(ctx, g1Resp.Guild.GuildID, twoPersonVC)
	if err != nil || len(voiceMembers) != 2 {
		t.Fatalf("missing voice joins: %+v %v", voiceMembers, err)
	}
	for _, member := range voiceMembers {
		if member.JoinID == "" {
			t.Fatal("missing join instance")
		}
		if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
			Event: "participant_joined", RoomName: twoPersonRoom, RoomSID: "room-1", GuildVoiceJoinID: member.JoinID,
			ParticipantIdentity: member.UserID, ParticipantSID: "p-" + member.UserID,
		}); err != nil {
			t.Fatal(err)
		}
	}
	whPub, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt-ss-on",
		ParticipantSID:      "p-10001",
		RoomSID:             "room-1",
		Event:               "track_published",
		RoomName:            twoPersonRoom,
		ParticipantIdentity: "10001",
		TrackSource:         "SCREEN_SHARE",
	})
	if err != nil || !whPub.Handled {
		t.Fatalf("webhook track_published SCREEN_SHARE failed: %+v err=%v", whPub, err)
	}
	membersResp, err := svc.ListMembers(ctx, &dto.ListGuildMembersReq{
		OperatorUserID: "10001",
		GuildID:        g1Resp.Guild.GuildID,
	})
	if err != nil {
		t.Fatal(err)
	}
	foundSharing := false
	for _, m := range membersResp.Members {
		if m.UserID == "10001" && m.ActiveChannelID == twoPersonVC && m.ScreenSharing && m.Online {
			foundSharing = true
		}
	}
	if !foundSharing {
		t.Fatalf("expected member 10001 screenSharing=true via webhook, got %+v", membersResp.Members)
	}

	_, err = svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt-ss-off",
		ParticipantSID:      "p-10001",
		RoomSID:             "room-1",
		Event:               "track_unpublished",
		RoomName:            twoPersonRoom,
		ParticipantIdentity: "10001",
		TrackSource:         "SCREEN_SHARE",
	})
	if err != nil {
		t.Fatal(err)
	}
	stAfterUnpub, _ := svc.voice.GetVoiceState(ctx, g1Resp.Guild.GuildID, "10001")
	if stAfterUnpub == nil || stAfterUnpub.ScreenSharing {
		t.Fatalf("expected screenSharing=false after track_unpublished, got %+v", stAfterUnpub)
	}

	// 5. KickVoiceMember disconnects participant from LiveKit and removes voice state.
	if _, err := svc.KickVoiceMember(ctx, &dto.KickVoiceMemberReq{
		OperatorUserID: "10000",
		GuildID:        g1Resp.Guild.GuildID,
		ChannelID:      twoPersonVC,
		TargetUserID:   "10002",
	}); err != nil {
		t.Fatalf("KickVoiceMember failed: %v", err)
	}
	if stKicked, _ := svc.voice.GetVoiceState(ctx, g1Resp.Guild.GuildID, "10002"); stKicked != nil {
		t.Fatalf("expected 10002 voice state cleared after kick, got %+v", stKicked)
	}
	recRTC.mu.Lock()
	removedCount := len(recRTC.removed)
	recRTC.mu.Unlock()
	if removedCount < 2 {
		t.Fatalf("expected RemoveParticipant called for cross-guild eviction and kick, got %d", removedCount)
	}

	// 6. Webhook room_finished clears remaining participants.
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:  "evt-room-fin",
		RoomSID:  "room-1",
		Event:    "room_finished",
		RoomName: twoPersonRoom,
	}); err != nil {
		t.Fatal(err)
	}
	rem, _ := svc.voice.ListChannelVoiceStates(ctx, g1Resp.Guild.GuildID, twoPersonVC)
	if len(rem) != 0 {
		t.Fatalf("expected voice channel empty after room_finished webhook, got %+v", rem)
	}
}

type faultInjectVoiceStore struct {
	repo.GuildVoiceStateStore
	failUpdate atomic.Bool
}

func (f *faultInjectVoiceStore) UpdateVoiceState(
	ctx context.Context,
	guildID, channelID, userID string,
	fn func(cur *model.VoiceMemberState) error,
) (*model.VoiceMemberState, error) {
	if f.failUpdate.Load() {
		return nil, errors.New("injected transient redis failure")
	}
	return f.GuildVoiceStateStore.UpdateVoiceState(ctx, guildID, channelID, userID, fn)
}

type recordedDurableEvent struct {
	UserID    string
	EventType string
	Payload   string
}

type recordingHubRedis struct {
	goredis.UniversalClient
	mu              sync.Mutex
	kv              map[string]string
	guildPublishes  []string
	durablePayloads []string
	durableEvents   []recordedDurableEvent
}

func (r *recordingHubRedis) Get(_ context.Context, key string) *goredis.StringCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.kv != nil {
		if v, ok := r.kv[key]; ok {
			return goredis.NewStringResult(v, nil)
		}
	}
	return goredis.NewStringResult("", goredis.Nil)
}

func (r *recordingHubRedis) HGet(_ context.Context, _ string, _ string) *goredis.StringCmd {
	return goredis.NewStringResult("", goredis.Nil)
}

func (r *recordingHubRedis) EvalSha(_ context.Context, _ string, keys []string, args ...any) *goredis.Cmd {
	r.mu.Lock()
	if len(keys) == 1 && strings.HasPrefix(keys[0], "om:presence:meeting:") {
		deleted := int64(0)
		if r.kv != nil {
			if cur, ok := r.kv[keys[0]]; ok {
				expected := ""
				if len(args) > 0 {
					expected = fmt.Sprint(args[0])
				}
				if expected == "" || cur == expected {
					delete(r.kv, keys[0])
					deleted = 1
				}
			}
		}
		r.mu.Unlock()
		return goredis.NewCmdResult(deleted, nil)
	}
	if len(args) >= 4 {
		r.durablePayloads = append(r.durablePayloads, fmt.Sprint(args[3]))
	}
	if len(args) >= 6 {
		var evtType, uid string
		_ = json.Unmarshal([]byte(fmt.Sprint(args[1])), &evtType)
		_ = json.Unmarshal([]byte(fmt.Sprint(args[5])), &uid)
		r.durableEvents = append(r.durableEvents, recordedDurableEvent{
			UserID:    uid,
			EventType: evtType,
			Payload:   fmt.Sprint(args[3]),
		})
	}
	seq := int64(len(r.durablePayloads))
	r.mu.Unlock()
	return goredis.NewCmdResult(seq, nil)
}

func (r *recordingHubRedis) Publish(_ context.Context, _ string, msg any) *goredis.IntCmd {
	r.mu.Lock()
	switch v := msg.(type) {
	case []byte:
		r.guildPublishes = append(r.guildPublishes, string(v))
	case string:
		r.guildPublishes = append(r.guildPublishes, v)
	}
	r.mu.Unlock()
	return goredis.NewIntResult(1, nil)
}

type noopPresencePipeliner struct {
	goredis.Pipeliner
}

func (noopPresencePipeliner) HGetAll(_ context.Context, _ string) *goredis.MapStringStringCmd {
	return goredis.NewMapStringStringResult(map[string]string{}, nil)
}

func (noopPresencePipeliner) Get(_ context.Context, _ string) *goredis.StringCmd {
	return goredis.NewStringResult("", goredis.Nil)
}

func (noopPresencePipeliner) Exec(_ context.Context) ([]goredis.Cmder, error) {
	return nil, nil
}

func (r *recordingHubRedis) Pipeline() goredis.Pipeliner {
	return noopPresencePipeliner{}
}

func TestGuildP1P2ConcurrencyWebhookRoleHierarchyAndMessageGuards(t *testing.T) {
	ctx := context.Background()
	faultVoice := &faultInjectVoiceStore{GuildVoiceStateStore: redisrepo.NewGuildVoiceStore(nil)}
	hubRDB := &recordingHubRedis{}
	svc := NewService(Options{
		VoiceStore: faultVoice,
		EventHub:   events.NewHub(hubRDB),
	})

	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "owner_1",
		Name:           "Hardened Guild",
		TemplateKey:    "friends_play",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID

	roleIDByKey := map[string]string{}
	for _, r := range created.Guild.Roles {
		roleIDByKey[r.Key] = r.RoleID
	}
	var twoSeatVC, otherVC, textCh string
	for _, ch := range created.Guild.Channels {
		switch ch.Kind {
		case model.ChannelKindVoice:
			if ch.UserLimit == 2 {
				twoSeatVC = ch.ChannelID
			} else if otherVC == "" {
				otherVC = ch.ChannelID
			}
		case model.ChannelKindText:
			if textCh == "" {
				textCh = ch.ChannelID
			}
		}
	}

	// Join 25 members.
	for i := 0; i < 25; i++ {
		uid := fmt.Sprintf("u_%02d", i)
		if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
			OperatorUserID: uid,
			CodeOrGuildID:  gid,
		}); err != nil {
			t.Fatalf("join %s: %v", uid, err)
		}
	}

	// 1. P1-1: 20 goroutines stampede a `userLimit: 2` voice channel -> strictly 2 win, 18 get VoiceChannelFullError (320005).
	var wg sync.WaitGroup
	var okCount, fullCount atomic.Int32
	for i := 0; i < 20; i++ {
		uid := fmt.Sprintf("u_%02d", i)
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			_, jErr := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
				OperatorUserID: u,
				GuildID:        gid,
				ChannelID:      twoSeatVC,
			})
			if jErr == nil {
				okCount.Add(1)
			} else if errs.IsCode(jErr, errs.VoiceChannelFullError) {
				fullCount.Add(1)
			} else {
				t.Errorf("unexpected JoinVoice error for %s: %v", u, jErr)
			}
		}(uid)
	}
	wg.Wait()
	if okCount.Load() != 2 || fullCount.Load() != 18 {
		t.Fatalf("concurrent userLimit=2 stampede: ok=%d full=%d, want 2 and 18", okCount.Load(), fullCount.Load())
	}
	activeInTwoSeat, _ := svc.voice.ListChannelVoiceStates(ctx, gid, twoSeatVC)
	if len(activeInTwoSeat) != 2 {
		t.Fatalf("active voice count = %d, want 2", len(activeInTwoSeat))
	}
	_, _ = svc.voice.LeaveRoomAll(ctx, gid, twoSeatVC)

	// 2. P1-1: Late `participant_joined` webhook must NEVER ghost-resurrect a user who left or switched rooms.
	_, err = svc.JoinVoice(ctx, &dto.JoinVoiceReq{OperatorUserID: "u_00", GuildID: gid, ChannelID: otherVC})
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt-late-join-1",
		CreatedAt:           100,
		Event:               "participant_joined",
		RoomName:            model.FormatGuildVoiceRoomName(gid, twoSeatVC),
		ParticipantIdentity: "u_00",
	})
	if err != nil {
		t.Fatal(err)
	}
	curU00, _ := svc.voice.GetVoiceState(ctx, gid, "u_00")
	if curU00 == nil || curU00.ChannelID != otherVC {
		t.Fatalf("late participant_joined hijacked u_00 out of otherVC: %+v", curU00)
	}

	// 3. P1-1: Webhook dedup rollback on failure + monotonic CreatedAt timestamp guard against out-of-order track_published.
	otherRoom := model.FormatGuildVoiceRoomName(gid, otherVC)
	otherState, err := svc.voice.GetVoiceState(ctx, gid, "u_00")
	if err != nil || otherState == nil {
		t.Fatalf("missing switched voice state: %v", err)
	}
	faultVoice.failUpdate.Store(true)
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt-retryable-ss",
		GuildVoiceJoinID:    otherState.JoinID,
		CreatedAt:           200,
		Event:               "track_published",
		RoomName:            otherRoom,
		ParticipantIdentity: "u_00",
		TrackSource:         "SCREEN_SHARE",
	}); err == nil {
		t.Fatal("expected injected error on first webhook attempt")
	}
	faultVoice.failUpdate.Store(false)
	// Retry with identical EventID must succeed because dedup key was rolled back!
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt-retryable-ss",
		GuildVoiceJoinID:    otherState.JoinID,
		CreatedAt:           200,
		Event:               "track_published",
		RoomName:            otherRoom,
		ParticipantIdentity: "u_00",
		TrackSource:         "SCREEN_SHARE",
	}); err != nil {
		t.Fatalf("webhook retry after rollback failed: %v", err)
	}
	if cur, _ := svc.voice.GetVoiceState(ctx, gid, "u_00"); cur == nil || !cur.ScreenSharing {
		t.Fatalf("expected screenSharing=true after retry, got %+v", cur)
	}

	// Newer track_unpublished at CreatedAt=300 turns off screen share; late track_published at CreatedAt=250 must be ignored!
	_, _ = svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID: "evt-ss-300", CreatedAt: 300, Event: "track_unpublished",
		GuildVoiceJoinID: otherState.JoinID,
		RoomName:         otherRoom, ParticipantIdentity: "u_00", TrackSource: "SCREEN_SHARE",
	})
	_, _ = svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID: "evt-ss-stale-250", CreatedAt: 250, Event: "track_published",
		GuildVoiceJoinID: otherState.JoinID,
		RoomName:         otherRoom, ParticipantIdentity: "u_00", TrackSource: "SCREEN_SHARE",
	})
	if cur, _ := svc.voice.GetVoiceState(ctx, gid, "u_00"); cur == nil || cur.ScreenSharing {
		t.Fatalf("out-of-order track_published overwrote newer track_unpublished: %+v", cur)
	}

	// 4. P1-3: Role Position hierarchy on UpdateMemberRoles and KickVoiceMember + owner protection.
	// Owner grants `admin` (pos 100) to u_01, `text_admin` (pos 80) to u_02, `voice_admin` (pos 70) to u_03 & u_04.
	_, _ = svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1", GuildID: gid, TargetUserID: "u_01", RoleIDs: []string{roleIDByKey[model.RoleKeyAdmin]},
	})
	_, _ = svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1", GuildID: gid, TargetUserID: "u_02", RoleIDs: []string{roleIDByKey[model.RoleKeyTextAdmin]},
	})
	_, _ = svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1", GuildID: gid, TargetUserID: "u_03", RoleIDs: []string{roleIDByKey[model.RoleKeyVoiceAdmin]},
	})
	_, _ = svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1", GuildID: gid, TargetUserID: "u_04", RoleIDs: []string{roleIDByKey[model.RoleKeyVoiceAdmin]},
	})

	// Non-owner admin u_01 (pos 100) CANNOT grant `admin` (pos 100) to u_05, and CANNOT modify fellow admin!
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "u_01", GuildID: gid, TargetUserID: "u_05", RoleIDs: []string{roleIDByKey[model.RoleKeyAdmin]},
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("non-owner admin must not grant admin role, got %v", err)
	}
	// Non-owner admin u_01 (pos 100) CAN grant `voice_admin` (pos 70) to u_05.
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "u_01", GuildID: gid, TargetUserID: "u_05", RoleIDs: []string{roleIDByKey[model.RoleKeyVoiceAdmin]},
	}); err != nil {
		t.Fatalf("non-owner admin should be able to grant lower role voice_admin: %v", err)
	}

	// Owner, u_02 (text_admin 80), and u_04 (voice_admin 70) join voice; u_03 (voice_admin 70) tries to kick them -> ALL denied!
	for _, u := range []string{"owner_1", "u_02", "u_04"} {
		_, _ = svc.JoinVoice(ctx, &dto.JoinVoiceReq{OperatorUserID: u, GuildID: gid, ChannelID: otherVC})
	}
	for _, protectedTarget := range []string{"owner_1", "u_02", "u_04"} {
		if _, err := svc.KickVoiceMember(ctx, &dto.KickVoiceMemberReq{
			OperatorUserID: "u_03", GuildID: gid, ChannelID: otherVC, TargetUserID: protectedTarget,
		}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
			t.Fatalf("voice_admin u_03 must not kick %s, got %v", protectedTarget, err)
		}
	}

	// Kicking a member (u_10) who is NOT in the voice channel must NOT broadcast a fake `guild.voice_state_updated(left:true)`.
	hubRDB.mu.Lock()
	pubBeforeNoopKick := len(hubRDB.guildPublishes)
	hubRDB.mu.Unlock()
	if _, err := svc.KickVoiceMember(ctx, &dto.KickVoiceMemberReq{
		OperatorUserID: "u_03", GuildID: gid, ChannelID: otherVC, TargetUserID: "u_10",
	}); err != nil {
		t.Fatalf("noop KickVoiceMember failed: %v", err)
	}
	hubRDB.mu.Lock()
	pubAfterNoopKick := len(hubRDB.guildPublishes)
	hubRDB.mu.Unlock()
	if pubAfterNoopKick != pubBeforeNoopKick {
		t.Fatalf("noop KickVoiceMember emitted %d unexpected guild broadcast(s)", pubAfterNoopKick-pubBeforeNoopKick)
	}

	// P2-1: UpdateChannel broadcasts `toChannelDTO(updated, nil)` without leaking operator's personal followed/collapsed/muteUntilMs!
	followTrue := true
	collapseTrue := true
	muteMin := int64(60)
	_, err = svc.SetPref(ctx, &dto.SetGuildPrefReq{
		OperatorUserID:      "owner_1",
		GuildID:             gid,
		ChannelID:           textCh,
		Followed:            &followTrue,
		Collapsed:           &collapseTrue,
		MuteDurationMinutes: &muteMin,
	})
	if err != nil {
		t.Fatal(err)
	}
	hubRDB.mu.Lock()
	durableIdx := len(hubRDB.durablePayloads)
	hubRDB.mu.Unlock()
	newTopic := "干净广播主题"
	updResp, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		ChannelID:      textCh,
		Topic:          &newTopic,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !updResp.Channel.Followed || !updResp.Channel.Collapsed || updResp.Channel.MuteUntilMs == 0 {
		t.Fatalf("expected operator HTTP response to preserve personal channel prefs, got %+v", updResp.Channel)
	}
	hubRDB.mu.Lock()
	broadcastPayloads := append([]string(nil), hubRDB.durablePayloads[durableIdx:]...)
	hubRDB.mu.Unlock()
	if len(broadcastPayloads) == 0 {
		t.Fatal("expected guild.structure_updated durable broadcasts")
	}
	for _, rawP := range broadcastPayloads {
		if strings.Contains(rawP, `"followed":true`) || strings.Contains(rawP, `"collapsed":true`) {
			t.Fatalf("UpdateChannel leaked operator personal prefs into guild.structure_updated broadcast: %s", rawP)
		}
	}

	// 5. P2: SetPref clamps markReadSeq to 0 when ch.LastMsgSeq == 0.
	hugeSeq := int64(999999)
	pref0, err := svc.SetPref(ctx, &dto.SetGuildPrefReq{
		OperatorUserID: "u_01",
		GuildID:        gid,
		ChannelID:      textCh,
		MarkReadSeq:    &hugeSeq,
	})
	if err != nil || pref0.LastReadSeq != 0 {
		t.Fatalf("SetPref on empty channel must clamp LastReadSeq to 0, got %+v err=%v", pref0, err)
	}

	// 6. P2/P3: Voice-admin can pin message in voice channel; deleting latest message updates channel LastMsgPreview;
	// regex metacharacters in search keyword are literal-escaped safely.
	vMsg, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "u_06", GuildID: gid, ChannelID: otherVC, Content: "Literal (a+)+$ [regex]?",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ChannelMsgPin(ctx, &dto.ChannelMsgPinReq{
		OperatorUserID: "u_03", GuildID: gid, ChannelID: otherVC, MessageID: vMsg.Message.MessageID, Pinned: true,
	}); err != nil {
		t.Fatalf("voice_admin should be allowed to pin message in voice channel: %v", err)
	}
	srch, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "u_06", GuildID: gid, ChannelID: otherVC, Keyword: "(a+)+$ [regex]?",
	})
	if err != nil || len(srch.Messages) != 1 {
		t.Fatalf("literal regex search failed: %+v err=%v", srch, err)
	}
	if _, err := svc.ChannelMsgDelete(ctx, &dto.ChannelMsgDeleteReq{
		OperatorUserID: "u_06", GuildID: gid, ChannelID: otherVC, MessageID: vMsg.Message.MessageID,
	}); err != nil {
		t.Fatal(err)
	}
	snapAfterDel, err := svc.ListJoinedGuilds(ctx, &dto.ListJoinedGuildsReq{OperatorUserID: "u_06"})
	if err != nil {
		t.Fatal(err)
	}
	var gotPreview string
	for _, ch := range snapAfterDel.Guilds[0].Channels {
		if ch.ChannelID == otherVC {
			gotPreview = ch.LastMsgPreview
		}
	}
	if gotPreview != "[最新一条消息已被删除]" {
		t.Fatalf("expected LastMsgPreview updated after deleting latest message, got %q", gotPreview)
	}
}

func TestGuildUpdateDeleteKickMemberAndNickname(t *testing.T) {
	ctx := context.Background()
	svc, recRTC := newTestGuildEnv()

	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "10000",
		Name:           "初始服务器",
		TemplateKey:    "free",
		RegionTag:      "自建节点",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "10001",
		CodeOrGuildID:  gid,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "10002",
		CodeOrGuildID:  gid,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Non-admin cannot update guild.
	newName := "改名服务器"
	if _, err := svc.UpdateGuild(ctx, &dto.UpdateGuildReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		Name:           &newName,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected permission denied for non-admin UpdateGuild, got %v", err)
	}

	// 2. Owner updates guild metadata.
	newIcon := "新"
	newColor := "#2ECC71"
	newDesc := "专属开黑语音基地"
	newRegion := "华南(深圳)"
	upd, err := svc.UpdateGuild(ctx, &dto.UpdateGuildReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           &newName,
		IconText:       &newIcon,
		IconColor:      &newColor,
		Description:    &newDesc,
		RegionTag:      &newRegion,
	})
	if err != nil {
		t.Fatalf("owner UpdateGuild failed: %v", err)
	}
	if upd.Guild.Name != newName || upd.Guild.IconText != newIcon ||
		upd.Guild.IconColor != newColor || upd.Guild.Description != newDesc ||
		upd.Guild.RegionTag != newRegion {
		t.Fatalf("unexpected UpdateGuild result: %+v", upd.Guild)
	}

	// 3. Per-guild member nickname via SetPref reflects in GuildSnapshot & ListMembers.
	customNick := "狙神小陈"
	prefResp, err := svc.SetPref(ctx, &dto.SetGuildPrefReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		Nickname:       &customNick,
	})
	if err != nil || prefResp.Nickname != customNick {
		t.Fatalf("SetPref nickname failed: %+v err=%v", prefResp, err)
	}
	memResp, err := svc.ListMembers(ctx, &dto.ListGuildMembersReq{
		OperatorUserID: "10000",
		GuildID:        gid,
	})
	if err != nil {
		t.Fatal(err)
	}
	foundCustomNick := false
	for _, m := range memResp.Members {
		if m.UserID == "10001" && m.Nickname == customNick {
			foundCustomNick = true
		}
	}
	if !foundCustomNick {
		t.Fatalf("expected ListMembers to use per-guild nickname %q, got %+v", customNick, memResp.Members)
	}

	// 4. KickMember removes target and forbids kicking owner.
	if _, err := svc.KickMember(ctx, &dto.KickGuildMemberReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		TargetUserID:   "10000",
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected permission denied when member kicks owner, got %v", err)
	}
	if _, err := svc.KickMember(ctx, &dto.KickGuildMemberReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		TargetUserID:   "10001",
	}); err != nil {
		t.Fatalf("owner KickMember failed: %v", err)
	}
	list10001, err := svc.ListJoinedGuilds(ctx, &dto.ListJoinedGuildsReq{OperatorUserID: "10001"})
	if err != nil || len(list10001.Guilds) != 0 {
		t.Fatalf("kicked member should no longer see guild, got %+v err=%v", list10001, err)
	}

	// 5. Non-owner cannot DeleteGuild; owner DeleteGuild closes active voice rooms and cascades removal.
	var vcID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindVoice {
			vcID = ch.ChannelID
			break
		}
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "10002",
		GuildID:        gid,
		ChannelID:      vcID,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.DeleteGuild(ctx, &dto.DeleteGuildReq{
		OperatorUserID: "10002",
		GuildID:        gid,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected permission denied for non-owner DeleteGuild, got %v", err)
	}
	if _, err := svc.DeleteGuild(ctx, &dto.DeleteGuildReq{
		OperatorUserID: "10000",
		GuildID:        gid,
	}); err != nil {
		t.Fatalf("owner DeleteGuild failed: %v", err)
	}
	if len(recRTC.closedRooms) == 0 {
		t.Fatalf("expected DeleteGuild to close active LiveKit voice room")
	}
	listOwner, err := svc.ListJoinedGuilds(ctx, &dto.ListJoinedGuildsReq{OperatorUserID: "10000"})
	if err != nil || len(listOwner.Guilds) != 0 {
		t.Fatalf("owner should see 0 guilds after DeleteGuild, got %+v err=%v", listOwner, err)
	}
	listOther, err := svc.ListJoinedGuilds(ctx, &dto.ListJoinedGuildsReq{OperatorUserID: "10002"})
	if err != nil || len(listOther.Guilds) != 0 {
		t.Fatalf("former member should see 0 guilds after DeleteGuild, got %+v err=%v", listOther, err)
	}
}

func TestChannelEditPermissionsOverwritesAndLockedChannelAdminBypass(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestGuildEnv()

	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "owner_1",
		Name:           "权限测试服",
		TemplateKey:    "free",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	var adminRoleID, voiceCatID, voiceChID, textChID string
	for _, r := range created.Guild.Roles {
		if r.Key == model.RoleKeyAdmin {
			adminRoleID = r.RoleID
		}
	}
	for _, ch := range created.Guild.Channels {
		switch ch.Kind {
		case model.ChannelKindCategory:
			if ch.Name == "语音频道" {
				voiceCatID = ch.ChannelID
			}
		case model.ChannelKindVoice:
			voiceChID = ch.ChannelID
		case model.ChannelKindText:
			textChID = ch.ChannelID
		}
	}

	for _, uid := range []string{"admin_1", "member_1", "member_2"} {
		if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
			OperatorUserID: uid,
			CodeOrGuildID:  gid,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		TargetUserID:   "admin_1",
		RoleIDs:        []string{adminRoleID},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Both creator and admin can edit category (name + defaultCollapsed); ordinary member is denied.
	catName := "语音分组"
	collapseDef := true
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID:   "member_1",
		GuildID:          gid,
		ChannelID:        voiceCatID,
		Name:             &catName,
		DefaultCollapsed: &collapseDef,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("ordinary member must not edit category, got %v", err)
	}
	catUpd, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID:   "admin_1",
		GuildID:          gid,
		ChannelID:        voiceCatID,
		Name:             &catName,
		DefaultCollapsed: &collapseDef,
	})
	if err != nil {
		t.Fatalf("admin should be able to edit category: %v", err)
	}
	if catUpd.Channel.Name != catName || !catUpd.Channel.DefaultCollapsed {
		t.Fatalf("unexpected updated category: %+v", catUpd.Channel)
	}

	// Newly joined user sees category collapsed by default.
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "newbie_1",
		CodeOrGuildID:  gid,
	}); err != nil {
		t.Fatal(err)
	}
	newbieList, err := svc.ListJoinedGuilds(ctx, &dto.ListJoinedGuildsReq{OperatorUserID: "newbie_1"})
	if err != nil || len(newbieList.Guilds) != 1 {
		t.Fatalf("newbie list failed: %v", err)
	}
	foundCollapsedCat := false
	for _, ch := range newbieList.Guilds[0].Channels {
		if ch.ChannelID == voiceCatID {
			if !ch.DefaultCollapsed || !ch.Collapsed {
				t.Fatalf("newbie should see defaultCollapsed category as collapsed, got %+v", ch)
			}
			foundCollapsedCat = true
		}
	}
	if !foundCollapsedCat {
		t.Fatalf("category %s missing from newbie snapshot", voiceCatID)
	}

	// 2. Admin locks voice channel with password "8888"; creator can also edit voice channel.
	pwd := "8888"
	lockedResp, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "admin_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
		Password:       &pwd,
	})
	if err != nil || !lockedResp.Channel.Locked {
		t.Fatalf("admin failed to lock voice channel: resp=%+v err=%v", lockedResp, err)
	}
	vcName := "秘密语音频道"
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
		Name:           &vcName,
	}); err != nil {
		t.Fatalf("creator should be able to edit voice channel: %v", err)
	}

	// 3. Ordinary member requires password; wrong/empty password fails with ChannelPasswordError (320008); right password succeeds.
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
		Password:       "",
	}); !errs.IsCode(err, errs.ChannelPasswordError) {
		t.Fatalf("expected ChannelPasswordError for member with empty password, got %v", err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
		Password:       "1234",
	}); !errs.IsCode(err, errs.ChannelPasswordError) {
		t.Fatalf("expected ChannelPasswordError for member with wrong password, got %v", err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
		Password:       "8888",
	}); err != nil {
		t.Fatalf("member with correct password should join locked voice channel: %v", err)
	}

	// 4. Creator and Admin enter locked voice channel with NO password!
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
		Password:       "",
	}); err != nil {
		t.Fatalf("creator must bypass locked channel password: %v", err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "admin_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
		Password:       "",
	}); err != nil {
		t.Fatalf("admin must bypass locked channel password: %v", err)
	}

	// 5. Locked text channel also enforces password for ordinary member and bypasses for admin/creator.
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "admin_1",
		GuildID:        gid,
		ChannelID:      textChID,
		Password:       &pwd,
	}); err != nil {
		t.Fatalf("admin failed to lock text channel: %v", err)
	}
	if _, err := svc.ChannelMsgHistory(ctx, &dto.ChannelMsgHistoryReq{
		OperatorUserID: "member_1",
		GuildID:        gid,
		ChannelID:      textChID,
	}); !errs.IsCode(err, errs.ChannelPasswordError) {
		t.Fatalf("expected ChannelPasswordError for member reading locked text channel, got %v", err)
	}
	if _, err := svc.ChannelMsgHistory(ctx, &dto.ChannelMsgHistoryReq{
		OperatorUserID: "admin_1",
		GuildID:        gid,
		ChannelID:      textChID,
	}); err != nil {
		t.Fatalf("admin must bypass locked text channel password: %v", err)
	}
	if _, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "member_1",
		GuildID:        gid,
		ChannelID:      textChID,
		Content:        "hello with pwd",
		Password:       "8888",
	}); err != nil {
		t.Fatalf("member with valid password should send to locked text channel: %v", err)
	}

	// 6. Channel overwrites: deny PermConnectVoice for @everyone, allow specifically for member_2.
	ovs := []dto.ChannelPermOverwriteDto{
		{
			TargetType: model.ChannelOverwriteTargetEveryone,
			TargetID:   model.ChannelOverwriteTargetEveryone,
			Deny:       model.PermConnectVoice,
		},
		{
			TargetType: model.ChannelOverwriteTargetMember,
			TargetID:   "member_2",
			Allow:      model.PermConnectVoice,
		},
	}
	emptyPwd := ""
	unlockedResp, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "admin_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
		Password:       &emptyPwd,
		Overwrites:     &ovs,
	})
	if err != nil || unlockedResp.Channel.Locked || len(unlockedResp.Channel.Overwrites) != 2 {
		t.Fatalf("unexpected unlock + overwrites result: resp=%+v err=%v", unlockedResp, err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected member_1 blocked by @everyone Deny PermConnectVoice, got %v", err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_2",
		GuildID:        gid,
		ChannelID:      voiceChID,
	}); err != nil {
		t.Fatalf("expected member_2 allowed by member Allow PermConnectVoice overwrite: %v", err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "admin_1",
		GuildID:        gid,
		ChannelID:      voiceChID,
	}); err != nil {
		t.Fatalf("admin must never be blocked by @everyone Deny overwrite: %v", err)
	}
}

func TestMediaUploadAvatarPropagationImageStickerAndCoMemberAuth(t *testing.T) {
	ctx := context.Background()
	users := &stubGuildUserStore{
		users: map[string]*model.User{
			"10000": {UserID: "10000", Account: "10000", Nickname: "OwnerAlice", AvatarURL: "/media/m_alice_v1"},
			"10001": {UserID: "10001", Account: "10001", Nickname: "MemberBob", AvatarURL: "https://cdn.example.com/bob.png"},
			"10002": {UserID: "10002", Account: "10002", Nickname: "OutsiderEve"},
		},
	}
	svc := NewService(Options{Users: users})

	// 1. Media upload: PNG, JPEG (data URI), WebP, GIF succeed with real parsed dimensions; SVG/invalid/oversized fail.
	pngRaw := makeValidPNGBytes(4, 3)
	upPNG, err := svc.UploadMedia(ctx, &dto.UploadMediaReq{
		OperatorUserID: "10000",
		DataBase64:     base64.StdEncoding.EncodeToString(pngRaw),
		MimeType:       "application/octet-stream",
		Width:          99999,
		Height:         -10,
	})
	if err != nil || !strings.HasPrefix(upPNG.MediaID, "m_") || upPNG.URL != "/media/"+upPNG.MediaID ||
		upPNG.MimeType != "image/png" || upPNG.Width != 4 || upPNG.Height != 3 {
		t.Fatalf("UploadMedia PNG failed: resp=%+v err=%v", upPNG, err)
	}
	fetched, err := svc.GetMedia(ctx, upPNG.MediaID)
	if err != nil || !bytes.Equal(fetched.Data, pngRaw) || fetched.MimeType != "image/png" {
		t.Fatalf("GetMedia failed: blob=%+v err=%v", fetched, err)
	}

	webpRaw := makeWebPVP8L(16, 12)
	if upW, err := svc.UploadMedia(ctx, &dto.UploadMediaReq{
		OperatorUserID: "10000",
		DataBase64:     "data:image/webp;base64," + base64.StdEncoding.EncodeToString(webpRaw),
	}); err != nil || upW.MimeType != "image/webp" || upW.Width != 16 || upW.Height != 12 {
		t.Fatalf("UploadMedia WebP failed: resp=%+v err=%v", upW, err)
	}
	gifRaw := makeValidGIFBytes(2, 2)
	if upG, err := svc.UploadMedia(ctx, &dto.UploadMediaReq{
		OperatorUserID: "10000",
		DataBase64:     base64.StdEncoding.EncodeToString(gifRaw),
	}); err != nil || upG.MimeType != "image/gif" || upG.Width != 2 || upG.Height != 2 {
		t.Fatalf("UploadMedia GIF failed: resp=%+v err=%v", upG, err)
	}
	if _, err := svc.UploadMedia(ctx, &dto.UploadMediaReq{
		OperatorUserID: "10000",
		DataBase64:     base64.StdEncoding.EncodeToString([]byte(`<svg></svg>`)),
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected SVG rejected with ArgsError, got %v", err)
	}
	oversized := append(append([]byte(nil), pngRaw...), bytes.Repeat([]byte{0x00}, (4*1024*1024)+1)...)
	if _, err := svc.UploadMedia(ctx, &dto.UploadMediaReq{
		OperatorUserID: "10000",
		DataBase64:     base64.StdEncoding.EncodeToString(oversized),
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected >4MiB image rejected with ArgsError, got %v", err)
	}

	// 2. Guild setup, ListMembers avatar + operator online fallback, and FilterCoMemberUserIDs.
	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{OperatorUserID: "10000", Name: "Media Guild"})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	var textChID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindText {
			textChID = ch.ChannelID
			break
		}
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{OperatorUserID: "10001", CodeOrGuildID: gid}); err != nil {
		t.Fatal(err)
	}

	memResp, err := svc.ListMembers(ctx, &dto.ListGuildMembersReq{OperatorUserID: "10000", GuildID: gid})
	if err != nil || len(memResp.Members) != 2 {
		t.Fatalf("ListMembers failed: resp=%+v err=%v", memResp, err)
	}
	for _, m := range memResp.Members {
		if m.UserID == "10000" {
			if m.AvatarURL != "/media/m_alice_v1" || !m.Online || m.PresenceStatus != events.PresenceOnline {
				t.Fatalf("expected operator online + avatar populated, got %+v", m)
			}
		}
		if m.UserID == "10001" && m.AvatarURL != "https://cdn.example.com/bob.png" {
			t.Fatalf("expected member 10001 avatar populated, got %+v", m)
		}
	}

	coSet, err := svc.FilterCoMemberUserIDs(ctx, "10000", []string{"10000", "10001", "10002"})
	if err != nil {
		t.Fatalf("FilterCoMemberUserIDs failed: %v", err)
	}
	if _, ok := coSet["10000"]; !ok {
		t.Fatalf("expected self in FilterCoMemberUserIDs, got %+v", coSet)
	}
	if _, ok := coSet["10001"]; !ok {
		t.Fatalf("expected co-member 10001 in FilterCoMemberUserIDs, got %+v", coSet)
	}
	if _, ok := coSet["10002"]; ok {
		t.Fatalf("expected outsider 10002 excluded from FilterCoMemberUserIDs, got %+v", coSet)
	}

	// 3. Channel image message (including PermUploadFiles denial check) and sticker message.
	imgMsg, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		ChannelID:      textChID,
		Kind:           model.MessageKindImage,
		ImageURL:       upPNG.URL,
		ImageWidth:     1024,
		ImageHeight:    768,
		Content:        "战利品截图",
	})
	if err != nil {
		t.Fatalf("ChannelMsgSend(image) failed: %v", err)
	}
	if imgMsg.Message.Kind != model.MessageKindImage || imgMsg.Message.ImageURL != upPNG.URL ||
		imgMsg.Message.ImageWidth != 1024 || imgMsg.Message.ImageHeight != 768 ||
		imgMsg.Message.SenderAvatarURL != "https://cdn.example.com/bob.png" {
		t.Fatalf("unexpected image message DTO: %+v", imgMsg.Message)
	}
	if ch, _ := svc.guilds.GetChannel(ctx, gid, textChID); ch == nil || ch.LastMsgPreview != "[图片] 战利品截图" {
		t.Fatalf("unexpected channel image preview: %+v", ch)
	}

	// Deny PermUploadFiles for 10001 via channel overwrite -> image send must fail with GuildPermissionDeniedError!
	denyUpload := []dto.ChannelPermOverwriteDto{{
		TargetType: model.ChannelOverwriteTargetMember,
		TargetID:   "10001",
		Deny:       model.PermUploadFiles,
	}}
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		ChannelID:      textChID,
		Overwrites:     &denyUpload,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		ChannelID:      textChID,
		Kind:           model.MessageKindImage,
		ImageURL:       upPNG.URL,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected missing PermUploadFiles denied (320003), got %v", err)
	}

	// Sticker message succeeds and sets preview "[动态表情]"; empty or >64 runes rejected.
	if _, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		ChannelID:      textChID,
		Kind:           model.MessageKindSticker,
		Content:        strings.Repeat("a", 65),
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected >64 rune sticker rejected, got %v", err)
	}
	stMsg, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		ChannelID:      textChID,
		Kind:           model.MessageKindSticker,
		Content:        "fist_pump",
	})
	if err != nil || stMsg.Message.Kind != model.MessageKindSticker || stMsg.Message.Content != "fist_pump" {
		t.Fatalf("ChannelMsgSend(sticker) failed: %+v err=%v", stMsg, err)
	}
	if ch, _ := svc.guilds.GetChannel(ctx, gid, textChID); ch == nil || ch.LastMsgPreview != "[动态表情]" {
		t.Fatalf("unexpected channel sticker preview: %+v", ch)
	}

	// 4. Updating user's avatar overlays immediately on ChannelMsgHistory and ChannelMsgSearch!
	users.users["10001"].AvatarURL = "/media/m_bob_new_avatar"
	hist, err := svc.ChannelMsgHistory(ctx, &dto.ChannelMsgHistoryReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		ChannelID:      textChID,
	})
	if err != nil || len(hist.Messages) != 2 {
		t.Fatalf("ChannelMsgHistory failed: %+v err=%v", hist, err)
	}
	for _, m := range hist.Messages {
		if m.SenderAvatarURL != "/media/m_bob_new_avatar" {
			t.Fatalf("expected overlaid senderAvatarUrl=/media/m_bob_new_avatar in history, got %+v", m)
		}
	}
	srch, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Keyword:        "战利品",
	})
	if err != nil || len(srch.Messages) != 1 || srch.Messages[0].SenderAvatarURL != "/media/m_bob_new_avatar" {
		t.Fatalf("expected overlaid senderAvatarUrl in ChannelMsgSearch, got %+v err=%v", srch, err)
	}
}

func TestGuildIconURLCreateUpdateClearAndValidation(t *testing.T) {
	ctx := context.Background()
	hubRDB := &recordingHubRedis{}
	svc := NewService(Options{
		EventHub: events.NewHub(hubRDB),
	})

	// 1. Invalid iconUrl rejected on CreateGuild.
	for _, bad := range []string{
		"javascript:alert(1)",
		"ftp://example.com/icon.png",
		"/media/../etc/passwd",
		"/media/bad_prefix",
		"https://user:pass@example.com/icon.png",
	} {
		if _, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
			OperatorUserID: "10000",
			Name:           "Bad Icon Guild",
			IconURL:        bad,
		}); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("CreateGuild(iconUrl=%q) err=%v, want ArgsError", bad, err)
		}
	}

	// 2. Valid /media/m_... iconUrl persisted on CreateGuild and returned in GuildSnapshot JSON.
	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "10000",
		Name:           "Icon Guild",
		IconURL:        "/media/m_guild_icon_01",
	})
	if err != nil {
		t.Fatalf("CreateGuild with valid iconUrl failed: %v", err)
	}
	if created.Guild.IconURL != "/media/m_guild_icon_01" {
		t.Fatalf("created iconUrl = %q, want /media/m_guild_icon_01", created.Guild.IconURL)
	}
	rawSnap, _ := json.Marshal(created.Guild)
	if !strings.Contains(string(rawSnap), `"iconUrl":"/media/m_guild_icon_01"`) {
		t.Fatalf("expected iconUrl in GuildSnapshot JSON, got %s", rawSnap)
	}

	// 3. UpdateGuild rejects invalid iconUrl, updates to https URL, emits iconUrl in guild.structure_updated, and clears with "".
	badURL := "file:///etc/passwd"
	if _, err := svc.UpdateGuild(ctx, &dto.UpdateGuildReq{
		OperatorUserID: "10000",
		GuildID:        created.Guild.GuildID,
		IconURL:        &badURL,
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("UpdateGuild invalid iconUrl err=%v, want ArgsError", err)
	}

	httpsURL := "https://cdn.example.com/guild/logo.png"
	upd, err := svc.UpdateGuild(ctx, &dto.UpdateGuildReq{
		OperatorUserID: "10000",
		GuildID:        created.Guild.GuildID,
		IconURL:        &httpsURL,
	})
	if err != nil || upd.Guild.IconURL != httpsURL {
		t.Fatalf("UpdateGuild(https) failed: %+v err=%v", upd, err)
	}
	foundUpdatedEvent := false
	for _, ev := range hubRDB.durableEvents {
		if ev.EventType == events.TypeGuildStructureUpdated && strings.Contains(ev.Payload, `"iconUrl":"https://cdn.example.com/guild/logo.png"`) {
			foundUpdatedEvent = true
		}
	}
	if !foundUpdatedEvent {
		t.Fatalf("expected guild.structure_updated payload to contain updated iconUrl, events=%+v", hubRDB.durableEvents)
	}

	emptyURL := ""
	cleared, err := svc.UpdateGuild(ctx, &dto.UpdateGuildReq{
		OperatorUserID: "10000",
		GuildID:        created.Guild.GuildID,
		IconURL:        &emptyURL,
	})
	if err != nil || cleared.Guild.IconURL != "" {
		t.Fatalf("UpdateGuild(clear iconUrl) failed: %+v err=%v", cleared, err)
	}
	rawCleared, _ := json.Marshal(cleared.Guild)
	if strings.Contains(string(rawCleared), `"iconUrl"`) {
		t.Fatalf("expected cleared iconUrl omitted from GuildSnapshot JSON, got %s", rawCleared)
	}
}

func TestGuildRoleCRUDPermissionsDetachAndLimits(t *testing.T) {
	ctx := context.Background()
	hubRDB := &recordingHubRedis{}
	users := &stubGuildUserStore{
		users: map[string]*model.User{
			"10000": {UserID: "10000", Account: "owner", Nickname: "OwnerAlice"},
			"10001": {UserID: "10001", Account: "role_mgr", Nickname: "RoleMgrBob"},
			"10002": {UserID: "10002", Account: "member", Nickname: "MemberCarol"},
		},
	}
	svc := NewService(Options{
		Users:    users,
		EventHub: events.NewHub(hubRDB),
	})

	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "10000",
		Name:           "Role CRUD Guild",
		TemplateKey:    "free",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	_, _ = svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{OperatorUserID: "10001", CodeOrGuildID: gid})
	_, _ = svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{OperatorUserID: "10002", CodeOrGuildID: gid})

	var adminRoleID, memberRoleID string
	for _, r := range created.Guild.Roles {
		if r.Key == model.RoleKeyAdmin {
			adminRoleID = r.RoleID
		} else if r.Key == model.RoleKeyMember {
			memberRoleID = r.RoleID
		}
	}
	var textChID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindText {
			textChID = ch.ChannelID
			break
		}
	}

	// 1. Regular member cannot create roles.
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10002",
		GuildID:        gid,
		Name:           "Denied",
		Permissions:    model.PermViewChannel,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("regular member UpsertRole err=%v, want GuildPermissionDeniedError", err)
	}

	// 2. Validation checks: empty name, >48 runes name, >200 runes description, bad colorHex.
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           "   ",
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("empty role name err=%v, want ArgsError", err)
	}
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           strings.Repeat("名", 49),
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf(">48 rune role name err=%v, want ArgsError", err)
	}
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           "Valid",
		Description:    strings.Repeat("描", 201),
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf(">200 rune role desc err=%v, want ArgsError", err)
	}
	for _, badColor := range []string{"red", "#12345", "#1234567", "#GGGGGG"} {
		if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
			OperatorUserID: "10000",
			GuildID:        gid,
			Name:           "BadColor",
			ColorHex:       badColor,
		}); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("bad colorHex %q err=%v, want ArgsError", badColor, err)
		}
	}

	// 3. Owner creates custom role with extra metadata and clamped permissions; creates a PermManageRoles role for 10001 and a PermAdmin custom role.
	vipResp, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           "  VIP 成员  ",
		Description:    "赞助与荣誉会员",
		ColorHex:       "#F59E0B",
		Permissions:    model.PermViewChannel | model.PermSendMessages | (int64(1) << 50), // high bit must be clamped
		Hoist:          true,
		Mentionable:    true,
	})
	if err != nil {
		t.Fatalf("owner UpsertRole(create VIP) failed: %v", err)
	}
	vip := vipResp.Role
	if vip.Key != model.RoleKeyCustom || vip.IsSystem || vip.Name != "VIP 成员" ||
		vip.Description != "赞助与荣誉会员" || vip.ColorHex != "#F59E0B" ||
		!vip.Hoist || !vip.Mentionable ||
		vip.Permissions != (model.PermViewChannel|model.PermSendMessages) ||
		vip.Position <= 10 || vip.Position >= 100 {
		t.Fatalf("unexpected created VIP role: %+v", vip)
	}
	if len(vipResp.Roles) != 5 {
		t.Fatalf("expected 5 roles after create, got %d", len(vipResp.Roles))
	}

	roleMgrResp, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           "角色管理员",
		ColorHex:       "",
		Permissions:    model.PermViewChannel | model.PermManageRoles,
	})
	if err != nil {
		t.Fatal(err)
	}
	customAdminResp, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           "副总管",
		ColorHex:       "#EF4444",
		Permissions:    model.PermAdministrator,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		TargetUserID:   "10001",
		RoleIDs:        []string{roleMgrResp.Role.RoleID},
	}); err != nil {
		t.Fatal(err)
	}

	// 4. Non-admin with PermManageRoles security checks.
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		RoleID:         adminRoleID,
		Name:           "HackedAdmin",
		Permissions:    model.PermAll,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("non-admin editing admin system role err=%v, want GuildPermissionDeniedError", err)
	}
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		Name:           "SneakyAdmin",
		Permissions:    model.PermAdministrator,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("non-admin creating PermAdministrator role err=%v, want GuildPermissionDeniedError", err)
	}
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		RoleID:         vip.RoleID,
		Name:           "VIP+",
		Permissions:    model.PermViewChannel | model.PermAdministrator,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("non-admin adding PermAdministrator bit err=%v, want GuildPermissionDeniedError", err)
	}
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		RoleID:         customAdminResp.Role.RoleID,
		Name:           "DemotedAdmin",
		Permissions:    model.PermViewChannel,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("non-admin removing PermAdministrator bit err=%v, want GuildPermissionDeniedError", err)
	}
	if _, err := svc.DeleteRole(ctx, &dto.DeleteGuildRoleReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		RoleID:         customAdminResp.Role.RoleID,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("non-admin deleting role with PermAdministrator err=%v, want GuildPermissionDeniedError", err)
	}

	// Non-admin with PermManageRoles CAN edit non-admin VIP role.
	updVip, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		RoleID:         vip.RoleID,
		Name:           "VIP 精英",
		Description:    "",
		ColorHex:       "#10B981",
		Permissions:    model.PermViewChannel | model.PermSendMessages | model.PermUploadFiles,
		Hoist:          false,
		Mentionable:    false,
	})
	if err != nil || updVip.Role.Name != "VIP 精英" || updVip.Role.Description != "" || updVip.Role.Hoist || updVip.Role.Mentionable {
		t.Fatalf("non-admin edit non-admin role failed: %+v err=%v", updVip, err)
	}

	// 5. Updating admin system role forces PermAdministrator bit ON.
	updAdmin, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		RoleID:         adminRoleID,
		Name:           "超级管理员",
		ColorHex:       "#FF6B6B",
		Permissions:    model.PermViewChannel, // omits PermAdministrator
		Hoist:          true,
	})
	if err != nil || (updAdmin.Role.Permissions&model.PermAdministrator) == 0 {
		t.Fatalf("admin role must keep PermAdministrator ON, got %+v err=%v", updAdmin, err)
	}

	// 6. System roles cannot be deleted even by owner.
	if _, err := svc.DeleteRole(ctx, &dto.DeleteGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		RoleID:         memberRoleID,
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("deleting system role err=%v, want GuildPermissionDeniedError", err)
	}

	// 7. Attach VIP role to member 10002 AND channel overwrites, then DeleteRole verifies detachment!
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		TargetUserID:   "10002",
		RoleIDs:        []string{memberRoleID, vip.RoleID},
	}); err != nil {
		t.Fatal(err)
	}
	overwrites := []dto.ChannelPermOverwriteDto{
		{TargetType: model.ChannelOverwriteTargetEveryone, TargetID: "everyone", Deny: model.PermSendMessages},
		{TargetType: model.ChannelOverwriteTargetRole, TargetID: vip.RoleID, Allow: model.PermSendMessages},
		{TargetType: model.ChannelOverwriteTargetMember, TargetID: "10002", Allow: model.PermUploadFiles},
	}
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		ChannelID:      textChID,
		Overwrites:     &overwrites,
	}); err != nil {
		t.Fatal(err)
	}

	delResp, err := svc.DeleteRole(ctx, &dto.DeleteGuildRoleReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		RoleID:         vip.RoleID,
	})
	if err != nil || delResp.RoleID != vip.RoleID {
		t.Fatalf("DeleteRole failed: %+v err=%v", delResp, err)
	}
	for _, r := range delResp.Roles {
		if r.RoleID == vip.RoleID {
			t.Fatalf("deleted role still present in DeleteRoleResp.Roles")
		}
	}
	mem10002, err := svc.guilds.GetMember(ctx, gid, "10002")
	if err != nil || slices.Contains(mem10002.RoleIDs, vip.RoleID) {
		t.Fatalf("expected deleted role stripped from guild_member.role_ids, got %+v err=%v", mem10002, err)
	}
	chAfterDel, err := svc.guilds.GetChannel(ctx, gid, textChID)
	if err != nil || len(chAfterDel.Overwrites) != 2 {
		t.Fatalf("expected role overwrite stripped while preserving everyone/member overwrites, got %+v err=%v", chAfterDel, err)
	}
	for _, ov := range chAfterDel.Overwrites {
		if ov.TargetType == model.ChannelOverwriteTargetRole && ov.TargetID == vip.RoleID {
			t.Fatalf("role overwrite was not removed: %+v", chAfterDel.Overwrites)
		}
	}

	// Verify WS structure_updated events for role_upserted & role_deleted.
	var sawUpsertEvt, sawDeleteEvt bool
	for _, ev := range hubRDB.durableEvents {
		if ev.EventType == events.TypeGuildStructureUpdated {
			if strings.Contains(ev.Payload, `"action":"role_upserted"`) && strings.Contains(ev.Payload, `"roles":[`) {
				sawUpsertEvt = true
			}
			if strings.Contains(ev.Payload, `"action":"role_deleted"`) && strings.Contains(ev.Payload, `"roleId":"`+vip.RoleID+`"`) {
				sawDeleteEvt = true
			}
		}
	}
	if !sawUpsertEvt || !sawDeleteEvt {
		t.Fatalf("expected role_upserted (%v) and role_deleted (%v) WS events", sawUpsertEvt, sawDeleteEvt)
	}

	// 8. Enforce max 100 roles per guild.
	existingRoles, _ := svc.guilds.ListRoles(ctx, gid)
	for i := len(existingRoles); i < maxGuildRoles; i++ {
		if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
			OperatorUserID: "10000",
			GuildID:        gid,
			Name:           fmt.Sprintf("Custom-%03d", i),
			Permissions:    model.PermViewChannel,
		}); err != nil {
			t.Fatalf("creating role %d failed unexpectedly: %v", i, err)
		}
	}
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           "Role-101-Overflow",
		Permissions:    model.PermViewChannel,
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected 101st role rejected with ArgsError, got %v", err)
	}
}

func TestGuildBlacklistBanUnbanListVoiceEvictAndJoinGuard(t *testing.T) {
	ctx := context.Background()
	hubRDB := &recordingHubRedis{}
	users := &stubGuildUserStore{
		users: map[string]*model.User{
			"10000": {UserID: "10000", Account: "owner_acc", Nickname: "OwnerAlice", AvatarURL: "/media/m_owner"},
			"10001": {UserID: "10001", Account: "admin_acc", Nickname: "AdminBob", AvatarURL: "/media/m_bob"},
			"10002": {UserID: "10002", Account: "role_mgr_acc", Nickname: "RoleMgrCarol"},
			"10003": {UserID: "10003", Account: "dave_account", Nickname: "TroublemakerDave", AvatarURL: "/media/m_dave"},
			"10004": {UserID: "10004", Account: "eve_account", Nickname: "OutsiderEve", AvatarURL: "https://cdn.example.com/eve.png"},
		},
	}
	lkClient := livekit.NewClient(config.LiveKitConfig{
		URL:       []string{"wss://rtc.cohavora.test"},
		InnerURL:  "http://127.0.0.1:7880",
		APIKey:    "APIGuildTestKey",
		APISecret: "GuildLiveKitTestSecret0123456789abcdef",
	}, nil)
	recRTC := &recordingGuildRTC{client: lkClient}
	svc := NewService(Options{
		Users:    users,
		RTC:      recRTC,
		EventHub: events.NewHub(hubRDB),
	})

	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "10000",
		Name:           "Blacklist Guild",
		TemplateKey:    "free",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	var adminRoleID string
	for _, r := range created.Guild.Roles {
		if r.Key == model.RoleKeyAdmin {
			adminRoleID = r.RoleID
		}
	}
	var voiceChID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindVoice {
			voiceChID = ch.ChannelID
			break
		}
	}

	roleMgrRole, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		Name:           "角色查看员",
		Permissions:    model.PermViewChannel | model.PermManageRoles,
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, uid := range []string{"10001", "10002", "10003"} {
		if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{OperatorUserID: uid, CodeOrGuildID: gid}); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "10000", GuildID: gid, TargetUserID: "10001", RoleIDs: []string{adminRoleID},
	})
	_, _ = svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "10000", GuildID: gid, TargetUserID: "10002", RoleIDs: []string{roleMgrRole.Role.RoleID},
	})

	// 1. Permission boundaries: regular member denied ListBans/BanMember/UnbanMember; PermManageRoles can ListBans but cannot Ban/Unban.
	if _, err := svc.ListBans(ctx, &dto.ListGuildBansReq{OperatorUserID: "10003", GuildID: gid}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("member ListBans err=%v, want GuildPermissionDeniedError", err)
	}
	if _, err := svc.ListBans(ctx, &dto.ListGuildBansReq{OperatorUserID: "10002", GuildID: gid}); err != nil {
		t.Fatalf("PermManageRoles ListBans failed: %v", err)
	}
	if _, err := svc.BanMember(ctx, &dto.BanGuildMemberReq{OperatorUserID: "10002", GuildID: gid, TargetUserID: "10003"}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("PermManageRoles BanMember err=%v, want GuildPermissionDeniedError", err)
	}
	if _, err := svc.UnbanMember(ctx, &dto.UnbanGuildMemberReq{OperatorUserID: "10002", GuildID: gid, TargetUserID: "10003"}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("PermManageRoles UnbanMember err=%v, want GuildPermissionDeniedError", err)
	}

	// 2. Reject banning self, owner, non-existent user, or another admin by non-owner admin.
	if _, err := svc.BanMember(ctx, &dto.BanGuildMemberReq{OperatorUserID: "10000", GuildID: gid, TargetUserID: "10000"}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("self ban err=%v, want GuildPermissionDeniedError", err)
	}
	if _, err := svc.BanMember(ctx, &dto.BanGuildMemberReq{OperatorUserID: "10001", GuildID: gid, TargetUserID: "10000"}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("ban owner err=%v, want GuildPermissionDeniedError", err)
	}
	if _, err := svc.BanMember(ctx, &dto.BanGuildMemberReq{OperatorUserID: "10001", GuildID: gid, TargetUserID: "no_such_user"}); !errs.IsCode(err, errs.RecordNotFoundError) {
		t.Fatalf("ban unknown user err=%v, want RecordNotFoundError", err)
	}

	// 3. Target 10003 joins voice channel; Admin 10001 bans 10003 by UserID -> membership removed, voice evicted, LiveKit RemoveParticipant called, WS events emitted!
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{OperatorUserID: "10003", GuildID: gid, ChannelID: voiceChID}); err != nil {
		t.Fatal(err)
	}
	longReason := "  " + strings.Repeat("刷屏", 120) + "  " // 240 runes -> capped to 200 runes
	ban1, err := svc.BanMember(ctx, &dto.BanGuildMemberReq{
		OperatorUserID: "10001",
		GuildID:        gid,
		TargetUserID:   "10003",
		Reason:         longReason,
	})
	if err != nil {
		t.Fatalf("BanMember(10003) failed: %v", err)
	}
	if ban1.Ban.UserID != "10003" || ban1.Ban.Account != "dave_account" || ban1.Ban.Nickname != "TroublemakerDave" ||
		ban1.Ban.AvatarURL != "/media/m_dave" || ban1.Ban.OperatorUserID != "10001" ||
		ban1.Ban.OperatorNickname != "AdminBob" || len([]rune(ban1.Ban.Reason)) != 200 {
		t.Fatalf("unexpected BanMember dto: %+v", ban1.Ban)
	}
	if mem, _ := svc.guilds.GetMember(ctx, gid, "10003"); mem != nil {
		t.Fatalf("expected banned member removed from guild_member")
	}
	if vs, _ := svc.voice.GetVoiceState(ctx, gid, "10003"); vs != nil {
		t.Fatalf("expected banned member evicted from voice state, got %+v", vs)
	}
	if len(recRTC.removed) == 0 || recRTC.removed[len(recRTC.removed)-1][1] != "10003" {
		t.Fatalf("expected LiveKit RemoveParticipant for banned member 10003, got %+v", recRTC.removed)
	}
	var sawBannedLeftToTarget, sawStructureUpdated bool
	for _, ev := range hubRDB.durableEvents {
		if ev.UserID == "10003" && ev.EventType == events.TypeGuildLeft &&
			strings.Contains(ev.Payload, `"kicked":true`) && strings.Contains(ev.Payload, `"banned":true`) {
			sawBannedLeftToTarget = true
		}
		if ev.EventType == events.TypeGuildStructureUpdated && strings.Contains(ev.Payload, `"action":"member_banned"`) {
			sawStructureUpdated = true
		}
	}
	if !sawBannedLeftToTarget || !sawStructureUpdated {
		t.Fatalf("expected guild.left(banned=true) to target (%v) and guild.structure_updated (%v)", sawBannedLeftToTarget, sawStructureUpdated)
	}

	// 4. Ban outsider 10004 by Account ("eve_account") after short delay so newest-first ordering is deterministic.
	time.Sleep(5 * time.Millisecond)
	ban2, err := svc.BanMember(ctx, &dto.BanGuildMemberReq{
		OperatorUserID: "10000",
		GuildID:        gid,
		TargetUserID:   "eve_account",
		Reason:         "Spam Bot",
	})
	if err != nil {
		t.Fatalf("BanMember by account failed: %v", err)
	}
	if ban2.Ban.UserID != "10004" || ban2.Ban.Account != "eve_account" || ban2.Ban.OperatorNickname != "OwnerAlice" {
		t.Fatalf("unexpected ban by account result: %+v", ban2.Ban)
	}

	// 5. JoinByInvite blocked for banned users (both by inviteCode and by 8-digit guildId) with 320003.
	for _, code := range []string{created.Guild.InviteCode, gid} {
		_, jErr := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{OperatorUserID: "10003", CodeOrGuildID: code})
		if !errs.IsCode(jErr, errs.GuildPermissionDeniedError) || !strings.Contains(jErr.Error(), "banned") {
			t.Fatalf("JoinByInvite(%s) for banned user err=%v, want GuildPermissionDeniedError(banned)", code, jErr)
		}
	}

	// 6. ListBans newest-first ordering and case-insensitive keyword filtering on userId/account/nickname/reason.
	allBans, err := svc.ListBans(ctx, &dto.ListGuildBansReq{OperatorUserID: "10000", GuildID: gid})
	if err != nil || allBans.Total != 2 || len(allBans.Bans) != 2 || allBans.Bans[0].UserID != "10004" || allBans.Bans[1].UserID != "10003" {
		t.Fatalf("ListBans newest-first mismatch: %+v err=%v", allBans, err)
	}
	for _, kw := range []string{"EVE_ACCOUNT", "outsider", "spam bot", "10004"} {
		filtered, fErr := svc.ListBans(ctx, &dto.ListGuildBansReq{OperatorUserID: "10000", GuildID: gid, Keyword: kw})
		if fErr != nil || filtered.Total != 1 || filtered.Bans[0].UserID != "10004" {
			t.Fatalf("ListBans(keyword=%q) mismatch: %+v err=%v", kw, filtered, fErr)
		}
	}

	// 7. Unban by UserID (10003) and by Account ("eve_account"); unbanned user can rejoin!
	if _, err := svc.UnbanMember(ctx, &dto.UnbanGuildMemberReq{OperatorUserID: "10000", GuildID: gid, TargetUserID: "10003"}); err != nil {
		t.Fatalf("UnbanMember(10003) failed: %v", err)
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{OperatorUserID: "10003", CodeOrGuildID: gid}); err != nil {
		t.Fatalf("unbanned user 10003 failed to rejoin: %v", err)
	}
	unbanEve, err := svc.UnbanMember(ctx, &dto.UnbanGuildMemberReq{OperatorUserID: "10000", GuildID: gid, TargetUserID: "eve_account"})
	if err != nil || unbanEve.TargetUserID != "10004" {
		t.Fatalf("UnbanMember by account failed: %+v err=%v", unbanEve, err)
	}
	afterUnban, err := svc.ListBans(ctx, &dto.ListGuildBansReq{OperatorUserID: "10000", GuildID: gid})
	if err != nil || afterUnban.Total != 0 || len(afterUnban.Bans) != 0 {
		t.Fatalf("expected 0 bans after unbanning all, got %+v err=%v", afterUnban, err)
	}

	// 8. DeleteGuildCascade cleans up guild_ban entries.
	if _, err := svc.BanMember(ctx, &dto.BanGuildMemberReq{OperatorUserID: "10000", GuildID: gid, TargetUserID: "10004", Reason: "cleanup check"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.DeleteGuild(ctx, &dto.DeleteGuildReq{OperatorUserID: "10000", GuildID: gid}); err != nil {
		t.Fatal(err)
	}
	if leftBans, _ := svc.guilds.ListBans(ctx, gid); len(leftBans) != 0 {
		t.Fatalf("expected DeleteGuildCascade to clean up guild_ban, got %+v", leftBans)
	}
}

func makeValidPNGBytes(w, h int) []byte {
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 0x11, G: 0x22, B: 0x33, A: 0xFF})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func makeValidGIFBytes(w, h int) []byte {
	img := image.NewPaletted(image.Rect(0, 0, w, h), color.Palette{color.Black, color.White})
	var buf bytes.Buffer
	if err := gif.Encode(&buf, img, nil); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func makeSyntheticPNGHeader(width, height uint32) []byte {
	var buf bytes.Buffer
	buf.Write(pngMagicBytes)
	ihdrData := make([]byte, 13)
	binary.BigEndian.PutUint32(ihdrData[0:4], width)
	binary.BigEndian.PutUint32(ihdrData[4:8], height)
	ihdrData[8] = 8 // bit depth
	ihdrData[9] = 2 // RGB
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], 13)
	buf.Write(lenBuf[:])
	chunkType := []byte("IHDR")
	buf.Write(chunkType)
	buf.Write(ihdrData)
	crc := crc32.NewIEEE()
	_, _ = crc.Write(chunkType)
	_, _ = crc.Write(ihdrData)
	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], crc.Sum32())
	buf.Write(crcBuf[:])
	return buf.Bytes()
}

func makeWebPVP8(w, h int) []byte {
	raw := make([]byte, 30)
	copy(raw[0:4], "RIFF")
	binary.LittleEndian.PutUint32(raw[4:8], 22)
	copy(raw[8:12], "WEBP")
	copy(raw[12:16], "VP8 ")
	binary.LittleEndian.PutUint32(raw[16:20], 10)
	raw[20] = 0x00
	raw[23], raw[24], raw[25] = 0x9d, 0x01, 0x2a
	binary.LittleEndian.PutUint16(raw[26:28], uint16(w)&0x3FFF)
	binary.LittleEndian.PutUint16(raw[28:30], uint16(h)&0x3FFF)
	return raw
}

func makeWebPVP8L(w, h int) []byte {
	raw := make([]byte, 25)
	copy(raw[0:4], "RIFF")
	binary.LittleEndian.PutUint32(raw[4:8], 17)
	copy(raw[8:12], "WEBP")
	copy(raw[12:16], "VP8L")
	binary.LittleEndian.PutUint32(raw[16:20], 5)
	raw[20] = 0x2f
	bits := uint32((w-1)&0x3FFF) | (uint32((h-1)&0x3FFF) << 14)
	binary.LittleEndian.PutUint32(raw[21:25], bits)
	return raw
}

func makeWebPVP8X(w, h int) []byte {
	raw := make([]byte, 30)
	copy(raw[0:4], "RIFF")
	binary.LittleEndian.PutUint32(raw[4:8], 22)
	copy(raw[8:12], "WEBP")
	copy(raw[12:16], "VP8X")
	binary.LittleEndian.PutUint32(raw[16:20], 10)
	wm1 := uint32(w - 1)
	hm1 := uint32(h - 1)
	raw[24], raw[25], raw[26] = byte(wm1), byte(wm1>>8), byte(wm1>>16)
	raw[27], raw[28], raw[29] = byte(hm1), byte(hm1>>8), byte(hm1>>16)
	return raw
}

func TestGuildP0SecuritySearchReactInviteOnlyExposeVoiceAndMediaBomb(t *testing.T) {
	ctx := context.Background()
	hubRDB := &recordingHubRedis{}
	svc := NewService(Options{
		EventHub: events.NewHub(hubRDB),
	})

	// 1. InviteOnly=true rejects 8-digit guildId direct join while allowing real inviteCode.
	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "owner_1",
		Name:           "Invite Only Guild",
		TemplateKey:    "free",
		InviteOnly:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	if !created.Guild.InviteOnly {
		t.Fatalf("expected InviteOnly=true on created guild snapshot")
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "member_denied",
		CodeOrGuildID:  gid,
	}); !errs.IsCode(err, errs.GuildInviteInvalidError) || !strings.Contains(err.Error(), "invite code") {
		t.Fatalf("expected 8-digit guildId rejected for inviteOnly guild, got %v", err)
	}
	for _, uid := range []string{"member_allowed", "member_denied"} {
		if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
			OperatorUserID: uid,
			CodeOrGuildID:  created.Guild.InviteCode,
		}); err != nil {
			t.Fatalf("join %s by real inviteCode failed: %v", uid, err)
		}
	}
	// Toggling InviteOnly=false via UpdateGuild permits 8-digit guildId join again.
	inviteOnlyFalse := false
	updGuild, err := svc.UpdateGuild(ctx, &dto.UpdateGuildReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		InviteOnly:     &inviteOnlyFalse,
	})
	if err != nil || updGuild.Guild.InviteOnly {
		t.Fatalf("UpdateGuild(inviteOnly=false) failed: resp=%+v err=%v", updGuild, err)
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "member_late",
		CodeOrGuildID:  gid,
	}); err != nil {
		t.Fatalf("expected 8-digit guildId join allowed after InviteOnly=false, got %v", err)
	}

	// 2. Private & password-locked channels: ChannelMsgSearch, ChannelMsgReact, unlock memory, and WS filtered fanout.
	var publicTextChID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindText {
			publicTextChID = ch.ChannelID
			break
		}
	}
	privChResp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID:      "owner_1",
		GuildID:             gid,
		Kind:                model.ChannelKindText,
		Name:                "核心机密文字",
		ExposeVoicePresence: true, // non-voice channel must force ExposeVoicePresence=false
		Overwrites: []dto.ChannelPermOverwriteDto{
			{TargetType: model.ChannelOverwriteTargetEveryone, TargetID: model.ChannelOverwriteTargetEveryone, Deny: model.PermViewChannel},
			{TargetType: model.ChannelOverwriteTargetMember, TargetID: "member_allowed", Allow: model.PermViewChannel},
		},
	})
	if err != nil || privChResp.Channel.ExposeVoicePresence {
		t.Fatalf("CreateChannel(private text) failed or leaked exposeVoicePresence: resp=%+v err=%v", privChResp, err)
	}
	privChID := privChResp.Channel.ChannelID

	lockedChResp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		Kind:           model.ChannelKindText,
		Name:           "密码文字房",
		Password:       "secret99",
	})
	if err != nil || !lockedChResp.Channel.Locked {
		t.Fatalf("CreateChannel(locked text) failed: resp=%+v err=%v", lockedChResp, err)
	}
	lockedChID := lockedChResp.Channel.ChannelID

	// Owner sends messages containing the same keyword in all 3 channels.
	if _, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "owner_1", GuildID: gid, ChannelID: publicTextChID, Content: "AlphaKeyword public",
	}); err != nil {
		t.Fatal(err)
	}
	hubRDB.mu.Lock()
	privPubIdx := len(hubRDB.guildPublishes)
	hubRDB.mu.Unlock()
	if _, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "owner_1", GuildID: gid, ChannelID: privChID, Content: "AlphaKeyword private",
	}); err != nil {
		t.Fatal(err)
	}
	lockedMsg, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "owner_1", GuildID: gid, ChannelID: lockedChID, Content: "AlphaKeyword locked",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Verify private and locked channel WS events used filtered broadcast excluding unauthorized member_denied.
	hubRDB.mu.Lock()
	restrictedPubs := append([]string(nil), hubRDB.guildPublishes[privPubIdx:]...)
	hubRDB.mu.Unlock()
	if len(restrictedPubs) != 2 {
		t.Fatalf("expected 2 filtered guild publishes for private+locked msgs, got %d", len(restrictedPubs))
	}
	privEvt, ok := events.ParseShardedGuildEventFull([]byte(restrictedPubs[0]))
	if !ok || !privEvt.HasAllowedUserFilter || !slices.Contains(privEvt.AllowedUserIDs, "owner_1") ||
		!slices.Contains(privEvt.AllowedUserIDs, "member_allowed") || slices.Contains(privEvt.AllowedUserIDs, "member_denied") {
		t.Fatalf("private channel WS filter mismatch: ok=%v evt=%+v", ok, privEvt)
	}
	lockedEvt, ok := events.ParseShardedGuildEventFull([]byte(restrictedPubs[1]))
	if !ok || !lockedEvt.HasAllowedUserFilter || !slices.Contains(lockedEvt.AllowedUserIDs, "owner_1") ||
		slices.Contains(lockedEvt.AllowedUserIDs, "member_denied") {
		t.Fatalf("locked channel WS filter mismatch: ok=%v evt=%+v", ok, lockedEvt)
	}

	// Unauthorized member_denied: guild-wide search sees ONLY public message; targeted search & react rejected.
	deniedGuildSearch, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "member_denied", GuildID: gid, Keyword: "AlphaKeyword",
	})
	if err != nil || len(deniedGuildSearch.Messages) != 1 || deniedGuildSearch.Messages[0].ChannelID != publicTextChID {
		t.Fatalf("member_denied guild-wide search leaked restricted messages: %+v err=%v", deniedGuildSearch, err)
	}
	if _, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "member_denied", GuildID: gid, ChannelID: privChID, Keyword: "AlphaKeyword",
	}); !errs.IsCode(err, errs.GuildPermissionDeniedError) {
		t.Fatalf("expected GuildPermissionDeniedError searching private channel, got %v", err)
	}
	if _, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "member_denied", GuildID: gid, ChannelID: lockedChID, Keyword: "AlphaKeyword",
	}); !errs.IsCode(err, errs.ChannelPasswordError) {
		t.Fatalf("expected ChannelPasswordError searching locked channel without password, got %v", err)
	}
	if _, err := svc.ChannelMsgReact(ctx, &dto.ChannelMsgReactReq{
		OperatorUserID: "member_denied", GuildID: gid, ChannelID: lockedChID, MessageID: lockedMsg.Message.MessageID, Emoji: "👍", Add: true,
	}); !errs.IsCode(err, errs.ChannelPasswordError) {
		t.Fatalf("expected ChannelPasswordError reacting in locked channel without password, got %v", err)
	}

	// member_allowed sees public + private (still excludes locked until unlocked).
	allowedGuildSearch, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "member_allowed", GuildID: gid, Keyword: "AlphaKeyword",
	})
	if err != nil || len(allowedGuildSearch.Messages) != 2 {
		t.Fatalf("member_allowed guild-wide search expected 2 msgs (public+private), got %+v err=%v", allowedGuildSearch, err)
	}

	// member_denied unlocks locked channel via ChannelMsgReact with correct password -> subsequent react & guild-wide search succeed without re-passing password!
	if _, err := svc.ChannelMsgReact(ctx, &dto.ChannelMsgReactReq{
		OperatorUserID: "member_denied", GuildID: gid, ChannelID: lockedChID, MessageID: lockedMsg.Message.MessageID, Emoji: "👍", Add: true, Password: "secret99",
	}); err != nil {
		t.Fatalf("ChannelMsgReact with valid password failed: %v", err)
	}
	if _, err := svc.ChannelMsgReact(ctx, &dto.ChannelMsgReactReq{
		OperatorUserID: "member_denied", GuildID: gid, ChannelID: lockedChID, MessageID: lockedMsg.Message.MessageID, Emoji: "👍", Add: false,
	}); err != nil {
		t.Fatalf("ChannelMsgReact after unlock session memory failed: %v", err)
	}
	unlockedSearch, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "member_denied", GuildID: gid, Keyword: "AlphaKeyword",
	})
	if err != nil || len(unlockedSearch.Messages) != 2 {
		t.Fatalf("member_denied search after unlock expected 2 msgs (public+locked), got %+v err=%v", unlockedSearch, err)
	}

	// Rotating channel password invalidates previous unlock session.
	newPwd := "rotated42"
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "owner_1", GuildID: gid, ChannelID: lockedChID, Password: &newPwd,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ChannelMsgSearch(ctx, &dto.ChannelMsgSearchReq{
		OperatorUserID: "member_denied", GuildID: gid, ChannelID: lockedChID, Keyword: "AlphaKeyword",
	}); !errs.IsCode(err, errs.ChannelPasswordError) {
		t.Fatalf("expected ChannelPasswordError after password rotation invalidated unlock cache, got %v", err)
	}

	// 3. Hidden voice channel ExposeVoicePresence=false hides VoiceStates & ListMembers; ExposeVoicePresence=true exposes participants + ShareTitle.
	hiddenVCResp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID:      "owner_1",
		GuildID:             gid,
		Kind:                model.ChannelKindVoice,
		Name:                "高管语音房",
		Topic:               "机密会议议题",
		ExposeVoicePresence: false,
		Overwrites: []dto.ChannelPermOverwriteDto{
			{TargetType: model.ChannelOverwriteTargetEveryone, TargetID: model.ChannelOverwriteTargetEveryone, Deny: model.PermViewChannel},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	hiddenVCID := hiddenVCResp.Channel.ChannelID
	hubRDB.mu.Lock()
	vcPubIdx := len(hubRDB.guildPublishes)
	hubRDB.mu.Unlock()
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "owner_1", GuildID: gid, ChannelID: hiddenVCID,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpdateVoiceState(ctx, &dto.UpdateVoiceStateReq{
		OperatorUserID: "owner_1", GuildID: gid, ChannelID: hiddenVCID, ScreenSharing: true, ShareTitle: "机密演示文稿",
	}); err != nil {
		t.Fatal(err)
	}

	// Verify hidden voice WS event was filtered and excluded member_denied.
	hubRDB.mu.Lock()
	vcPubs := append([]string(nil), hubRDB.guildPublishes[vcPubIdx:]...)
	hubRDB.mu.Unlock()
	if len(vcPubs) == 0 {
		t.Fatal("expected voice state publish for hidden voice channel")
	}
	vcEvt, ok := events.ParseShardedGuildEventFull([]byte(vcPubs[0]))
	if !ok || !vcEvt.HasAllowedUserFilter || slices.Contains(vcEvt.AllowedUserIDs, "member_denied") || !slices.Contains(vcEvt.AllowedUserIDs, "owner_1") {
		t.Fatalf("hidden voice WS filter mismatch: ok=%v evt=%+v", ok, vcEvt)
	}

	// With ExposeVoicePresence=false, member_denied sees neither channel nor voiceState nor member activeChannel.
	snapHidden, err := svc.ListJoinedGuilds(ctx, &dto.ListJoinedGuildsReq{OperatorUserID: "member_denied"})
	if err != nil || len(snapHidden.Guilds) != 1 {
		t.Fatalf("ListJoinedGuilds failed: %+v err=%v", snapHidden, err)
	}
	for _, ch := range snapHidden.Guilds[0].Channels {
		if ch.ChannelID == hiddenVCID {
			t.Fatalf("hidden voice channel with ExposeVoicePresence=false must not appear in snapshot")
		}
	}
	if len(snapHidden.Guilds[0].VoiceStates) != 0 {
		t.Fatalf("hidden voice states must be filtered out when ExposeVoicePresence=false, got %+v", snapHidden.Guilds[0].VoiceStates)
	}
	memHidden, err := svc.ListMembers(ctx, &dto.ListGuildMembersReq{OperatorUserID: "member_denied", GuildID: gid})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range memHidden.Members {
		if m.UserID == "owner_1" && (m.ActiveChannelID != "" || m.ActiveChannelName != "" || m.ScreenSharing) {
			t.Fatalf("ListMembers leaked hidden voice presence for owner_1: %+v", m)
		}
	}

	// Flip ExposeVoicePresence=true -> member_denied sees sanitized channel projection + owner VoiceState (with ShareTitle) + ListMembers activeChannel!
	exposeTrue := true
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID:      "owner_1",
		GuildID:             gid,
		ChannelID:           hiddenVCID,
		ExposeVoicePresence: &exposeTrue,
	}); err != nil {
		t.Fatal(err)
	}
	snapExposed, err := svc.ListJoinedGuilds(ctx, &dto.ListJoinedGuildsReq{OperatorUserID: "member_denied"})
	if err != nil || len(snapExposed.Guilds) != 1 {
		t.Fatalf("ListJoinedGuilds(exposed) failed: %+v err=%v", snapExposed, err)
	}
	var projectedHiddenVC *dto.GuildChannelDto
	for i := range snapExposed.Guilds[0].Channels {
		if snapExposed.Guilds[0].Channels[i].ChannelID == hiddenVCID {
			projectedHiddenVC = &snapExposed.Guilds[0].Channels[i]
			break
		}
	}
	if projectedHiddenVC == nil || !projectedHiddenVC.ExposeVoicePresence ||
		projectedHiddenVC.Topic != "" || len(projectedHiddenVC.Overwrites) != 0 ||
		projectedHiddenVC.LastMsgPreview != "" || projectedHiddenVC.UnreadCount != 0 {
		t.Fatalf("unexpected exposed voice channel projection: %+v", projectedHiddenVC)
	}
	if len(snapExposed.Guilds[0].VoiceStates) != 1 || snapExposed.Guilds[0].VoiceStates[0].UserID != "owner_1" ||
		snapExposed.Guilds[0].VoiceStates[0].ShareTitle != "机密演示文稿" {
		t.Fatalf("expected exposed voice state with ShareTitle, got %+v", snapExposed.Guilds[0].VoiceStates)
	}
	memExposed, err := svc.ListMembers(ctx, &dto.ListGuildMembersReq{OperatorUserID: "member_denied", GuildID: gid})
	if err != nil {
		t.Fatal(err)
	}
	foundExposedOwner := false
	for _, m := range memExposed.Members {
		if m.UserID == "owner_1" && m.ActiveChannelID == hiddenVCID && m.ActiveChannelName == "高管语音房" && m.ScreenSharing {
			foundExposedOwner = true
		}
	}
	if !foundExposedOwner {
		t.Fatalf("expected ListMembers to expose active voice channel when ExposeVoicePresence=true, got %+v", memExposed.Members)
	}

	// 4. UploadMedia rejects malformed PNG headers and oversized pixel-bomb headers (both >8192 dim and >32MP total pixels),
	// while accepting valid VP8 and VP8X WebP headers with exact parsed dimensions.
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"malformed_png_magic_only", append(append([]byte(nil), pngMagicBytes...), 0x01, 0x02, 0x03)},
		{"png_bomb_64mp_8000x8000", makeSyntheticPNGHeader(8000, 8000)},
		{"png_bomb_dim_9000x100", makeSyntheticPNGHeader(9000, 100)},
		{"webp_bomb_vp8x_8000x8000", makeWebPVP8X(8000, 8000)},
		{"webp_truncated", []byte("RIFF\x10\x00\x00\x00WEBPVP8 ")},
	} {
		if _, err := svc.UploadMedia(ctx, &dto.UploadMediaReq{
			OperatorUserID: "owner_1",
			DataBase64:     base64.StdEncoding.EncodeToString(tc.raw),
		}); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("UploadMedia(%s) err=%v, want ArgsError", tc.name, err)
		}
	}
	if upVP8, err := svc.UploadMedia(ctx, &dto.UploadMediaReq{
		OperatorUserID: "owner_1",
		DataBase64:     base64.StdEncoding.EncodeToString(makeWebPVP8(640, 480)),
	}); err != nil || upVP8.Width != 640 || upVP8.Height != 480 {
		t.Fatalf("UploadMedia(VP8 640x480) failed: resp=%+v err=%v", upVP8, err)
	}
	if upVP8X, err := svc.UploadMedia(ctx, &dto.UploadMediaReq{
		OperatorUserID: "owner_1",
		DataBase64:     base64.StdEncoding.EncodeToString(makeWebPVP8X(1280, 720)),
	}); err != nil || upVP8X.Width != 1280 || upVP8X.Height != 720 {
		t.Fatalf("UploadMedia(VP8X 1280x720) failed: resp=%+v err=%v", upVP8X, err)
	}
}

type patrolGuildRTC struct {
	*recordingGuildRTC
	pmu          sync.Mutex
	rooms        []*lklivekit.Room
	participants map[string][]string
	partErr      map[string]error
}

func (p *patrolGuildRTC) GetAllRooms(_ context.Context) ([]*lklivekit.Room, error) {
	p.pmu.Lock()
	defer p.pmu.Unlock()
	return append([]*lklivekit.Room(nil), p.rooms...), nil
}

func (p *patrolGuildRTC) GetParticipantUserIDs(_ context.Context, roomID string) ([]string, error) {
	p.pmu.Lock()
	defer p.pmu.Unlock()
	if err, ok := p.partErr[roomID]; ok {
		return nil, err
	}
	if ids, ok := p.participants[roomID]; ok {
		return append([]string(nil), ids...), nil
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("room does not exist")
}

func TestGuildVoiceEvictionOnPasswordOverwriteAndRoleChanges(t *testing.T) {
	ctx := context.Background()
	hubRDB := &recordingHubRedis{}
	lkClient := livekit.NewClient(config.LiveKitConfig{
		URL:       []string{"wss://rtc.cohavora.test"},
		InnerURL:  "http://127.0.0.1:7880",
		APIKey:    "APIGuildTestKey",
		APISecret: "GuildLiveKitTestSecret0123456789abcdef",
	}, nil)
	recRTC := &recordingGuildRTC{client: lkClient}
	svc := NewService(Options{
		RTC:      recRTC,
		EventHub: events.NewHub(hubRDB),
	})

	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "owner_1",
		Name:           "Voice Auth Guild",
		TemplateKey:    "free",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	var vc1ID, voiceAdminRoleID, memberRoleID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindVoice {
			vc1ID = ch.ChannelID
		}
	}
	for _, r := range created.Guild.Roles {
		if r.Key == model.RoleKeyVoiceAdmin {
			voiceAdminRoleID = r.RoleID
		}
		if r.Key == model.RoleKeyMember {
			memberRoleID = r.RoleID
		}
	}
	for _, uid := range []string{"voice_admin", "member_a", "member_b"} {
		if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
			OperatorUserID: uid,
			CodeOrGuildID:  created.Guild.InviteCode,
		}); err != nil {
			t.Fatalf("join %s: %v", uid, err)
		}
	}
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		TargetUserID:   "voice_admin",
		RoleIDs:        []string{voiceAdminRoleID},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Password set/change evicts ordinary members but retains owner and PermManageVoiceChannels managers.
	for _, uid := range []string{"owner_1", "voice_admin", "member_a"} {
		if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
			OperatorUserID: uid,
			GuildID:        gid,
			ChannelID:      vc1ID,
		}); err != nil {
			t.Fatalf("JoinVoice %s: %v", uid, err)
		}
	}
	pwd := "secret-vc-2026"
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		ChannelID:      vc1ID,
		Password:       &pwd,
	}); err != nil {
		t.Fatal(err)
	}
	if st, _ := svc.voice.GetVoiceState(ctx, gid, "member_a"); st != nil {
		t.Fatalf("expected member_a evicted on voice password change, got %+v", st)
	}
	if st, _ := svc.voice.GetVoiceState(ctx, gid, "owner_1"); st == nil {
		t.Fatal("expected owner_1 retained on voice password change")
	}
	if st, _ := svc.voice.GetVoiceState(ctx, gid, "voice_admin"); st == nil {
		t.Fatal("expected voice_admin retained on voice password change")
	}
	recRTC.mu.Lock()
	evictedRoom := [2]string{model.FormatGuildVoiceRoomName(gid, vc1ID), "member_a"}
	removedMemberA := slices.Contains(recRTC.removed, evictedRoom)
	recRTC.mu.Unlock()
	if !removedMemberA {
		t.Fatalf("expected LiveKit RemoveParticipant called for member_a in %s", evictedRoom[0])
	}

	// 2. Tightening channel Overwrites evicts member losing PermConnectVoice and revokes screen share for member losing PermShareScreen.
	clearPwd := ""
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		ChannelID:      vc1ID,
		Password:       &clearPwd,
	}); err != nil {
		t.Fatal(err)
	}
	for _, uid := range []string{"member_a", "member_b"} {
		if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
			OperatorUserID: uid,
			GuildID:        gid,
			ChannelID:      vc1ID,
		}); err != nil {
			t.Fatalf("re-join %s: %v", uid, err)
		}
	}
	if _, err := svc.UpdateVoiceState(ctx, &dto.UpdateVoiceStateReq{
		OperatorUserID: "member_b",
		GuildID:        gid,
		ChannelID:      vc1ID,
		ScreenSharing:  true,
		ShareTitle:     "Live Demo",
	}); err != nil {
		t.Fatal(err)
	}
	tightOv := []dto.ChannelPermOverwriteDto{
		{TargetType: model.ChannelOverwriteTargetMember, TargetID: "member_a", Deny: model.PermConnectVoice},
		{TargetType: model.ChannelOverwriteTargetMember, TargetID: "member_b", Deny: model.PermShareScreen},
	}
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		ChannelID:      vc1ID,
		Overwrites:     &tightOv,
	}); err != nil {
		t.Fatal(err)
	}
	if st, _ := svc.voice.GetVoiceState(ctx, gid, "member_a"); st != nil {
		t.Fatalf("expected member_a evicted when PermConnectVoice denied via overwrites, got %+v", st)
	}
	stB, _ := svc.voice.GetVoiceState(ctx, gid, "member_b")
	if stB == nil || stB.ScreenSharing || stB.ShareTitle != "" {
		t.Fatalf("expected member_b retained with ScreenSharing cleared, got %+v", stB)
	}

	// 3. Tightening parent category Overwrites evicts active members in child voice channels.
	catResp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		Kind:           model.ChannelKindCategory,
		Name:           "Private Zone",
	})
	if err != nil {
		t.Fatal(err)
	}
	vc2Resp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		Kind:           model.ChannelKindVoice,
		ParentID:       catResp.Channel.ChannelID,
		Name:           "Sub Voice",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_a",
		GuildID:        gid,
		ChannelID:      vc2Resp.Channel.ChannelID,
	}); err != nil {
		t.Fatal(err)
	}
	catDenyOv := []dto.ChannelPermOverwriteDto{
		{TargetType: model.ChannelOverwriteTargetEveryone, TargetID: model.ChannelOverwriteTargetEveryone, Deny: model.PermViewChannel},
	}
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		ChannelID:      catResp.Channel.ChannelID,
		Overwrites:     &catDenyOv,
	}); err != nil {
		t.Fatal(err)
	}
	if st, _ := svc.voice.GetVoiceState(ctx, gid, "member_a"); st != nil {
		t.Fatalf("expected member_a evicted when category denied PermViewChannel, got %+v", st)
	}

	// 4. Role removal (UpdateMemberRoles), permission strip (UpsertRole), and role deletion (DeleteRole) evict active voice members.
	vipResp, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		Name:           "VIP Speaker",
		ColorHex:       "#22C55E",
		Permissions:    model.PermViewChannel | model.PermConnectVoice | model.PermSpeakVoice,
	})
	if err != nil {
		t.Fatal(err)
	}
	vipRoleID := vipResp.Role.RoleID
	vc3Resp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		Kind:           model.ChannelKindVoice,
		Name:           "VIP Only Voice",
		Overwrites: []dto.ChannelPermOverwriteDto{
			{TargetType: model.ChannelOverwriteTargetEveryone, TargetID: model.ChannelOverwriteTargetEveryone, Deny: model.PermConnectVoice},
			{TargetType: model.ChannelOverwriteTargetRole, TargetID: vipRoleID, Allow: model.PermConnectVoice},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		TargetUserID:   "member_a",
		RoleIDs:        []string{vipRoleID},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_a",
		GuildID:        gid,
		ChannelID:      vc3Resp.Channel.ChannelID,
	}); err != nil {
		t.Fatal(err)
	}
	// Strip VIP role via UpdateMemberRoles -> immediate eviction!
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		TargetUserID:   "member_a",
		RoleIDs:        []string{memberRoleID},
	}); err != nil {
		t.Fatal(err)
	}
	if st, _ := svc.voice.GetVoiceState(ctx, gid, "member_a"); st != nil {
		t.Fatalf("expected member_a evicted after VIP role stripped, got %+v", st)
	}

	// Re-grant ONLY VIP role, join a public voice channel, then strip PermConnectVoice via UpsertRole -> immediate eviction!
	vc4Resp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		Kind:           model.ChannelKindVoice,
		Name:           "Public Voice",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpdateMemberRoles(ctx, &dto.UpdateGuildMemberRolesReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		TargetUserID:   "member_a",
		RoleIDs:        []string{vipRoleID},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_a",
		GuildID:        gid,
		ChannelID:      vc4Resp.Channel.ChannelID,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		RoleID:         vipRoleID,
		Name:           "VIP ReadOnly",
		ColorHex:       "#22C55E",
		Permissions:    model.PermViewChannel,
	}); err != nil {
		t.Fatal(err)
	}
	if st, _ := svc.voice.GetVoiceState(ctx, gid, "member_a"); st != nil {
		t.Fatalf("expected member_a evicted after UpsertRole removed PermConnectVoice, got %+v", st)
	}

	// Restore VIP role perms, join VIP-only vc3, then DeleteRole -> immediate eviction!
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		RoleID:         vipRoleID,
		Name:           "VIP Speaker",
		ColorHex:       "#22C55E",
		Permissions:    model.PermViewChannel | model.PermConnectVoice,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "member_a",
		GuildID:        gid,
		ChannelID:      vc3Resp.Channel.ChannelID,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.DeleteRole(ctx, &dto.DeleteGuildRoleReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		RoleID:         vipRoleID,
	}); err != nil {
		t.Fatal(err)
	}
	if st, _ := svc.voice.GetVoiceState(ctx, gid, "member_a"); st != nil {
		t.Fatalf("expected member_a evicted after DeleteRole detached VIP role, got %+v", st)
	}
}

func TestGuildVoicePatrolEvictsStaleAndRespectsGraceWindow(t *testing.T) {
	ctx := context.Background()
	hubRDB := &recordingHubRedis{}
	lkClient := livekit.NewClient(config.LiveKitConfig{
		URL:       []string{"wss://rtc.cohavora.test"},
		InnerURL:  "http://127.0.0.1:7880",
		APIKey:    "APIGuildTestKey",
		APISecret: "GuildLiveKitTestSecret0123456789abcdef",
	}, nil)
	recRTC := &recordingGuildRTC{client: lkClient}
	pRTC := &patrolGuildRTC{
		recordingGuildRTC: recRTC,
		participants:      make(map[string][]string),
		partErr:           make(map[string]error),
	}
	voiceStore := redisrepo.NewGuildVoiceStore(nil)
	svc := NewService(Options{
		VoiceStore: voiceStore,
		RTC:        pRTC,
		EventHub:   events.NewHub(hubRDB),
	})

	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "owner_1",
		Name:           "Patrol Guild",
		TemplateKey:    "free",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	var vc1ID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindVoice {
			vc1ID = ch.ChannelID
		}
	}
	vc2Resp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "owner_1", GuildID: gid, Kind: model.ChannelKindVoice, Name: "VC 2",
	})
	if err != nil {
		t.Fatal(err)
	}
	vc3Resp, err := svc.CreateChannel(ctx, &dto.CreateChannelReq{
		OperatorUserID: "owner_1", GuildID: gid, Kind: model.ChannelKindVoice, Name: "VC 3",
	})
	if err != nil {
		t.Fatal(err)
	}
	vc2ID, vc3ID := vc2Resp.Channel.ChannelID, vc3Resp.Channel.ChannelID

	nowMs := time.Now().UnixMilli()
	seedStates := []model.VoiceMemberState{
		{GuildID: gid, ChannelID: vc1ID, UserID: "u_zombie_no_room", JoinedAtMs: nowMs - 60_000},
		{GuildID: gid, ChannelID: vc1ID, UserID: "u_fresh_no_room", JoinedAtMs: nowMs - 5_000},
		{GuildID: gid, ChannelID: vc2ID, UserID: "u_zombie_missing_part", JoinedAtMs: nowMs - 60_000},
		{GuildID: gid, ChannelID: vc2ID, UserID: "u_active", JoinedAtMs: nowMs - 60_000},
		{GuildID: gid, ChannelID: vc3ID, UserID: "u_rpc_err", JoinedAtMs: nowMs - 60_000},
	}
	for _, st := range seedStates {
		if _, _, err := voiceStore.JoinVoice(ctx, st); err != nil {
			t.Fatalf("seed JoinVoice %s: %v", st.UserID, err)
		}
	}

	room2 := model.FormatGuildVoiceRoomName(gid, vc2ID)
	room3 := model.FormatGuildVoiceRoomName(gid, vc3ID)
	pRTC.rooms = []*lklivekit.Room{
		{Name: room2},
		{Name: room3},
		{Name: "900123456"}, // non-guild meeting room ignored
	}
	pRTC.participants[room2] = []string{"u_active"}
	pRTC.partErr[room3] = errors.New("temporary network timeout")

	if err := svc.PatrolVoiceOnce(ctx); err != nil {
		t.Fatalf("PatrolVoiceOnce failed: %v", err)
	}

	if st, _ := voiceStore.GetVoiceState(ctx, gid, "u_zombie_no_room"); st != nil {
		t.Fatalf("expected u_zombie_no_room evicted, got %+v", st)
	}
	if st, _ := voiceStore.GetVoiceState(ctx, gid, "u_zombie_missing_part"); st != nil {
		t.Fatalf("expected u_zombie_missing_part evicted, got %+v", st)
	}
	if st, _ := voiceStore.GetVoiceState(ctx, gid, "u_fresh_no_room"); st == nil {
		t.Fatal("expected u_fresh_no_room preserved within 30s join grace window")
	}
	if st, _ := voiceStore.GetVoiceState(ctx, gid, "u_active"); st == nil {
		t.Fatal("expected u_active preserved because present in LiveKit")
	}
	if st, _ := voiceStore.GetVoiceState(ctx, gid, "u_rpc_err"); st == nil {
		t.Fatal("expected u_rpc_err preserved on transient LiveKit RPC error")
	}
}

func TestGuildVoiceCrossRoomMeetingMutexAndEvictActiveVoice(t *testing.T) {
	ctx := context.Background()
	hubRDB := &recordingHubRedis{kv: make(map[string]string)}
	lkClient := livekit.NewClient(config.LiveKitConfig{
		URL:       []string{"wss://rtc.cohavora.test"},
		InnerURL:  "http://127.0.0.1:7880",
		APIKey:    "APIGuildTestKey",
		APISecret: "GuildLiveKitTestSecret0123456789abcdef",
	}, nil)

	// 1. Plain GuildRTC (no patrol verification): user active in meeting is immediately rejected with ErrCallBusy.
	plainRTC := &recordingGuildRTC{client: lkClient}
	plainSvc := NewService(Options{
		RTC:      plainRTC,
		EventHub: events.NewHub(hubRDB),
	})
	created, err := plainSvc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "owner_1",
		Name:           "Mutex Guild",
		TemplateKey:    "free",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	var vcID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindVoice {
			vcID = ch.ChannelID
		}
	}
	if _, err := plainSvc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "u_busy",
		CodeOrGuildID:  created.Guild.InviteCode,
	}); err != nil {
		t.Fatal(err)
	}

	hubRDB.mu.Lock()
	hubRDB.kv["om:presence:meeting:u_busy"] = "900100001"
	hubRDB.mu.Unlock()

	if _, err := plainSvc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "u_busy",
		GuildID:        gid,
		ChannelID:      vcID,
	}); !errs.IsCode(err, errs.CallBusyError) {
		t.Fatalf("expected ErrCallBusy when user is in meeting (plain RTC), got %v", err)
	}

	// 2. Patrol-capable RTC verifies LiveKit room participation: active -> ErrCallBusy; stale -> ClearUserInMeeting & allow JoinVoice!
	pRTC := &patrolGuildRTC{
		recordingGuildRTC: &recordingGuildRTC{client: lkClient},
		participants:      map[string][]string{"900100001": {"u_busy"}},
		partErr:           make(map[string]error),
	}
	patrolSvc := NewService(Options{
		Guilds:   plainSvc.guilds,
		RTC:      pRTC,
		EventHub: events.NewHub(hubRDB),
	})
	if _, err := patrolSvc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "u_busy",
		GuildID:        gid,
		ChannelID:      vcID,
	}); !errs.IsCode(err, errs.CallBusyError) {
		t.Fatalf("expected ErrCallBusy when LiveKit confirms u_busy in meeting 900100001, got %v", err)
	}

	// Simulate stale meeting presence (room gone in LiveKit).
	pRTC.pmu.Lock()
	delete(pRTC.participants, "900100001")
	pRTC.pmu.Unlock()
	if _, err := patrolSvc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "u_busy",
		GuildID:        gid,
		ChannelID:      vcID,
	}); err != nil {
		t.Fatalf("expected JoinVoice to clear stale meeting presence and succeed, got %v", err)
	}
	hubRDB.mu.Lock()
	_, staleKeyStillPresent := hubRDB.kv["om:presence:meeting:u_busy"]
	hubRDB.mu.Unlock()
	if staleKeyStillPresent {
		t.Fatal("expected stale om:presence:meeting:u_busy key to be cleared")
	}

	// 3. EvictUserActiveVoice clears active voice session, removes from LiveKit, and broadcasts left:true.
	if ref, err := patrolSvc.voice.GetUserActiveVoice(ctx, "u_busy"); err != nil || ref == nil || ref.ChannelID != vcID {
		t.Fatalf("expected u_busy active in %s, got %+v err=%v", vcID, ref, err)
	}
	patrolSvc.EvictUserActiveVoice(ctx, "u_busy")
	if ref, err := patrolSvc.voice.GetUserActiveVoice(ctx, "u_busy"); err != nil || ref != nil {
		t.Fatalf("expected u_busy active voice cleared after EvictUserActiveVoice, got %+v err=%v", ref, err)
	}
	if states, err := patrolSvc.voice.ListChannelVoiceStates(ctx, gid, vcID); err != nil || len(states) != 0 {
		t.Fatalf("expected empty voice channel after EvictUserActiveVoice, got %+v err=%v", states, err)
	}
	pRTC.recordingGuildRTC.mu.Lock()
	wantRemoved := [2]string{model.FormatGuildVoiceRoomName(gid, vcID), "u_busy"}
	removedOK := slices.Contains(pRTC.recordingGuildRTC.removed, wantRemoved)
	pRTC.recordingGuildRTC.mu.Unlock()
	if !removedOK {
		t.Fatalf("expected RemoveParticipant called for %+v", wantRemoved)
	}

	// 4. publishDurableToAllGuildMembers fan-out pool (>16 members) delivers to every guild member.
	for i := 0; i < 18; i++ {
		uid := fmt.Sprintf("bulk_u_%02d", i)
		if _, err := patrolSvc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
			OperatorUserID: uid,
			CodeOrGuildID:  created.Guild.InviteCode,
		}); err != nil {
			t.Fatalf("join %s: %v", uid, err)
		}
	}
	hubRDB.mu.Lock()
	beforeDurable := len(hubRDB.durableEvents)
	hubRDB.mu.Unlock()
	patrolSvc.publishDurableToAllGuildMembers(ctx, gid, events.TypeGuildStructureUpdated, map[string]any{"guildId": gid})
	hubRDB.mu.Lock()
	gotBulk := len(hubRDB.durableEvents) - beforeDurable
	hubRDB.mu.Unlock()
	if gotBulk != 20 { // owner_1 + u_busy + 18 bulk members
		t.Fatalf("expected 20 durable events published via worker pool, got %d", gotBulk)
	}
}

func TestGuildVoiceGhostSfuEvictionAndLockedChannelRedaction(t *testing.T) {
	ctx := context.Background()
	hubRDB := &recordingHubRedis{}
	lkClient := livekit.NewClient(config.LiveKitConfig{
		URL:       []string{"wss://rtc.cohavora.test"},
		InnerURL:  "http://127.0.0.1:7880",
		APIKey:    "APIGuildTestKey",
		APISecret: "GuildLiveKitTestSecret0123456789abcdef",
	}, nil)
	pRTC := &patrolGuildRTC{
		recordingGuildRTC: &recordingGuildRTC{client: lkClient},
		participants:      make(map[string][]string),
		partErr:           make(map[string]error),
	}
	svc := NewService(Options{
		RTC:      pRTC,
		EventHub: events.NewHub(hubRDB),
	})

	created, err := svc.CreateGuild(ctx, &dto.CreateGuildReq{
		OperatorUserID: "owner_1",
		Name:           "Ghost Eviction Guild",
		TemplateKey:    "free",
	})
	if err != nil {
		t.Fatal(err)
	}
	gid := created.Guild.GuildID
	var vcID, textID, memberRoleID string
	for _, ch := range created.Guild.Channels {
		if ch.Kind == model.ChannelKindVoice && vcID == "" {
			vcID = ch.ChannelID
		}
		if ch.Kind == model.ChannelKindText && textID == "" {
			textID = ch.ChannelID
		}
	}
	for _, r := range created.Guild.Roles {
		if r.Key == model.RoleKeyMember {
			memberRoleID = r.RoleID
		}
	}
	if _, err := svc.JoinByInvite(ctx, &dto.JoinGuildByInviteReq{
		OperatorUserID: "u_member",
		CodeOrGuildID:  created.Guild.InviteCode,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. LeaveVoice must immediately evict participant from LiveKit SFU room.
	if _, err := svc.JoinVoice(ctx, &dto.JoinVoiceReq{
		OperatorUserID: "u_member",
		GuildID:        gid,
		ChannelID:      vcID,
	}); err != nil {
		t.Fatal(err)
	}
	roomName := model.FormatGuildVoiceRoomName(gid, vcID)
	if _, err := svc.LeaveVoice(ctx, &dto.LeaveVoiceReq{
		OperatorUserID: "u_member",
		GuildID:        gid,
		ChannelID:      vcID,
	}); err != nil {
		t.Fatal(err)
	}
	pRTC.recordingGuildRTC.mu.Lock()
	leaveEvicted := slices.Contains(pRTC.recordingGuildRTC.removed, [2]string{roomName, "u_member"})
	pRTC.recordingGuildRTC.removed = nil
	pRTC.recordingGuildRTC.mu.Unlock()
	if !leaveEvicted {
		t.Fatalf("expected LeaveVoice to evict u_member from LiveKit room %s", roomName)
	}

	// 2. Reverse PatrolVoiceOnce evicts ghost SFU occupants even when Redis has zero active voice guilds.
	pRTC.pmu.Lock()
	pRTC.rooms = []*lklivekit.Room{{Name: roomName}}
	pRTC.participants[roomName] = []string{"u_ghost", "lk-agent-transcriber"}
	pRTC.pmu.Unlock()
	if err := svc.PatrolVoiceOnce(ctx); err != nil {
		t.Fatalf("PatrolVoiceOnce failed: %v", err)
	}
	pRTC.recordingGuildRTC.mu.Lock()
	ghostEvicted := slices.Contains(pRTC.recordingGuildRTC.removed, [2]string{roomName, "u_ghost"})
	agentEvicted := slices.Contains(pRTC.recordingGuildRTC.removed, [2]string{roomName, "lk-agent-transcriber"})
	pRTC.recordingGuildRTC.removed = nil
	pRTC.recordingGuildRTC.mu.Unlock()
	if !ghostEvicted || agentEvicted {
		t.Fatalf("expected u_ghost evicted (%v) and agent preserved (%v)", ghostEvicted, !agentEvicted)
	}

	// 3. Unauthorized participant_joined webhook immediately evicts ghost from LiveKit SFU.
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt_ghost_join_1",
		Event:               "participant_joined",
		RoomName:            roomName,
		RoomSID:             "RM_1",
		ParticipantIdentity: "u_webhook_ghost",
		ParticipantSID:      "PA_GHOST",
		CreatedAt:           time.Now().Unix(),
	}); err != nil {
		t.Fatalf("HandleLiveKitWebhookEvent failed: %v", err)
	}
	pRTC.recordingGuildRTC.mu.Lock()
	webhookGhostEvicted := slices.Contains(pRTC.recordingGuildRTC.removed, [2]string{roomName, "u_webhook_ghost"})
	pRTC.recordingGuildRTC.mu.Unlock()
	if !webhookGhostEvicted {
		t.Fatal("expected unauthorized participant_joined webhook to evict u_webhook_ghost")
	}

	// 4. Locked channel LastMsgPreview redaction, InviteOnly code redaction, and Pin/Delete password lock check.
	sent, err := svc.ChannelMsgSend(ctx, &dto.ChannelMsgSendReq{
		OperatorUserID: "u_member",
		GuildID:        gid,
		ChannelID:      textID,
		Content:        "Top secret locked message preview",
	})
	if err != nil {
		t.Fatal(err)
	}
	pwd := "vault9988"
	if _, err := svc.UpdateChannel(ctx, &dto.UpdateChannelReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		ChannelID:      textID,
		Password:       &pwd,
	}); err != nil {
		t.Fatal(err)
	}
	// Strip PermCreateInvite from default member role and set InviteOnly=true.
	if _, err := svc.UpsertRole(ctx, &dto.UpsertGuildRoleReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		RoleID:         memberRoleID,
		Name:           "Members NoInvite",
		ColorHex:       "#94A3B8",
		Permissions:    model.PermViewChannel | model.PermSendMessages | model.PermManageMessages,
	}); err != nil {
		t.Fatal(err)
	}
	invOnly := true
	if _, err := svc.UpdateGuild(ctx, &dto.UpdateGuildReq{
		OperatorUserID: "owner_1",
		GuildID:        gid,
		InviteOnly:     &invOnly,
	}); err != nil {
		t.Fatal(err)
	}

	joinedResp, err := svc.ListJoinedGuilds(ctx, &dto.ListJoinedGuildsReq{
		OperatorUserID: "u_member",
	})
	if err != nil || len(joinedResp.Guilds) != 1 {
		t.Fatalf("ListJoinedGuilds failed: resp=%+v err=%v", joinedResp, err)
	}
	memberGuild := joinedResp.Guilds[0]
	if memberGuild.InviteCode != "" {
		t.Fatalf("expected InviteOnly guild InviteCode redacted for member without PermCreateInvite, got %q", memberGuild.InviteCode)
	}
	for _, ch := range memberGuild.Channels {
		if ch.ChannelID == textID && (ch.LastMsgPreview != "" || ch.UnreadCount != 0) {
			t.Fatalf("expected locked channel preview & unread redacted before unlock, got preview=%q unread=%d", ch.LastMsgPreview, ch.UnreadCount)
		}
	}
	if _, err := svc.ChannelMsgPin(ctx, &dto.ChannelMsgPinReq{
		OperatorUserID: "u_member",
		GuildID:        gid,
		ChannelID:      textID,
		MessageID:      sent.Message.MessageID,
		Pinned:         true,
	}); !errs.IsCode(err, errs.ChannelPasswordError) {
		t.Fatalf("expected ChannelMsgPin on locked channel without unlock rejected with 320008, got %v", err)
	}
	if _, err := svc.ChannelMsgDelete(ctx, &dto.ChannelMsgDeleteReq{
		OperatorUserID: "u_member",
		GuildID:        gid,
		ChannelID:      textID,
		MessageID:      sent.Message.MessageID,
	}); !errs.IsCode(err, errs.ChannelPasswordError) {
		t.Fatalf("expected ChannelMsgDelete on locked channel without unlock rejected with 320008, got %v", err)
	}
}
