// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package model

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func collectBSONFieldNames(t *testing.T, v any) []string {
	t.Helper()
	rt := reflect.TypeOf(v)
	names := make([]string, 0, rt.NumField())
	for i := 0; i < rt.NumField(); i++ {
		tag := rt.Field(i).Tag.Get("bson")
		if tag == "" {
			t.Fatalf("%s.%s missing bson tag", rt.Name(), rt.Field(i).Name)
		}
		name := tag
		for idx := 0; idx < len(tag); idx++ {
			if tag[idx] == ',' {
				name = tag[:idx]
				break
			}
		}
		names = append(names, name)
	}
	return names
}

func TestBSONTagsMatchStorageContract(t *testing.T) {
	wantUser := []string{
		"user_id", "account", "nickname", "password", "salt_value",
		"employee_no", "email", "phone", "job_title", "signature",
		"avatar_url", "primary_dept_ids", "search_tokens", "status",
		"auth_epoch", "updated_at",
	}
	if got := collectBSONFieldNames(t, User{}); !slices.Equal(got, wantUser) {
		t.Fatalf("User BSON fields mismatch:\ngot:  %v\nwant: %v", got, wantUser)
	}

	wantMeeting := []string{
		"invite_key_confirmation_required", "e2ee_required", "meeting_id",
		"meeting_type", "direct_call_id", "direct_caller_user_id", "direct_callee_user_id",
		"title", "scheduled_time", "meeting_duration",
		"password", "creator_user_id", "creator_nickname", "status", "start_time", "time_zone",
		"end_date", "repeat_times", "repeat_type", "uint_type", "interval",
		"repeat_day_of_week", "setting", "invitee_user_ids",
	}
	if got := collectBSONFieldNames(t, MeetingInfo{}); !slices.Equal(got, wantMeeting) {
		t.Fatalf("MeetingInfo BSON fields mismatch:\ngot:  %v\nwant: %v", got, wantMeeting)
	}

	wantSession := []string{
		"session_id", "user_id", "device_id", "device_name", "app_version",
		"platform", "platform_group", "is_guest", "guest_nickname",
		"legacy_single_token", "refresh_token_hash",
		"prev_refresh_token_hash", "prev_rotated_at_ms", "grace_until_ms",
		"token_version", "current_ver_acked", "unacked_rotations",
		"user_auth_epoch", "access_jti", "status", "revoked_reason",
		"revoked_at_ms", "created_at_ms", "last_active_at_ms", "last_ip",
		"max_expires_at_ms", "expires_at_ms", "expire_at",
	}
	if got := collectBSONFieldNames(t, UserSession{ExpireAt: time.Now()}); !slices.Equal(got, wantSession) {
		t.Fatalf("UserSession BSON fields mismatch:\ngot:  %v\nwant: %v", got, wantSession)
	}
}

func TestTokensForFieldAndBuildSearchTokens(t *testing.T) {
	toks := TokensForField("  Alice.Zhang@Example.COM ")
	for _, want := range []string{"alice.zhang@example.com", "alice", "zhang", "example", "com"} {
		if !slices.Contains(toks, want) {
			t.Fatalf("TokensForField missing %q in %v", want, toks)
		}
	}

	u := &User{
		UserID:     "00000042",
		Account:    "Alice.Zhang",
		Nickname:   "张三丰",
		EmployeeNo: "E00042",
		Email:      "alice@corp.local",
		Phone:      "13800138000",
		JobTitle:   "Staff Engineer",
	}
	search := BuildSearchTokens(u, "研发部", "平台架构组")

	// Never indexes user_id or phone.
	if slices.Contains(search, "00000042") {
		t.Fatalf("BuildSearchTokens must never index user_id: %v", search)
	}
	if slices.Contains(search, "13800138000") {
		t.Fatalf("BuildSearchTokens must not index phone: %v", search)
	}

	// Includes account, nickname + CJK suffixes, employeeNo, email, jobTitle, deptNames.
	for _, want := range []string{
		"alice.zhang", "alice", "zhang",
		"张三丰", "三丰", "丰",
		"e00042",
		"alice@corp.local", "corp", "local",
		"staff engineer", "staff", "engineer",
		"研发部", "平台架构组",
	} {
		if !slices.Contains(search, want) {
			t.Fatalf("BuildSearchTokens missing %q in %v", want, search)
		}
	}

	// 9-rune Han nickname must not expand CJK suffixes, while 2-rune Han nickname does.
	longNick := &User{UserID: "00000043", Account: "long", Nickname: "一二三四五六七八九"}
	longToks := BuildSearchTokens(longNick)
	if !slices.Contains(longToks, "一二三四五六七八九") {
		t.Fatalf("expected full 9-rune nickname token in %v", longToks)
	}
	if slices.Contains(longToks, "二三四五六七八九") {
		t.Fatalf("9-rune Han string must not expand CJK suffixes: %v", longToks)
	}

	shortNick := &User{UserID: "00000044", Account: "short", Nickname: "李白"}
	shortToks := BuildSearchTokens(shortNick)
	if !slices.Contains(shortToks, "白") {
		t.Fatalf("2-rune Han nickname should include suffix '白': %v", shortToks)
	}

	// Deterministic across repeated calls.
	if !slices.Equal(search, BuildSearchTokens(u, "研发部", "平台架构组")) {
		t.Fatal("BuildSearchTokens output is not deterministic")
	}
}

func TestLegacyUserIDTokensToStrip(t *testing.T) {
	legacyUser := &User{
		UserID:       "00000042",
		Account:      "alice",
		SearchTokens: []string{"alice", "00000042"},
	}
	if got := LegacyUserIDTokensToStrip(legacyUser); !slices.Equal(got, []string{"00000042"}) {
		t.Fatalf("LegacyUserIDTokensToStrip got %v, want [00000042]", got)
	}

	// Account equals user_id (e.g., seeded test accounts 10000..10005) must NOT strip account token.
	sameAccountUser := &User{
		UserID:       "10000",
		Account:      "10000",
		SearchTokens: []string{"10000"},
	}
	if got := LegacyUserIDTokensToStrip(sameAccountUser); len(got) != 0 {
		t.Fatalf("LegacyUserIDTokensToStrip stripped legitimate account token: %v", got)
	}
}

func TestNormalizePlatformAndIsRetiredLegacySession(t *testing.T) {
	plat, grp := NormalizePlatformAndGroup("win64")
	if plat != PlatformWindows || grp != PlatformGroupDesktop {
		t.Fatalf("win64 -> (%q, %q)", plat, grp)
	}
	plat, grp = NormalizePlatformAndGroup("ohos")
	if plat != PlatformHarmonyOS || grp != PlatformGroupMobile {
		t.Fatalf("ohos -> (%q, %q)", plat, grp)
	}

	if !IsRetiredLegacySession("dev-1", PlatformWindows, PlatformGroupDesktop, true) {
		t.Fatal("legacy_single_token=true must be retired")
	}
	if !IsRetiredLegacySession("", PlatformWindows, PlatformGroupDesktop, false) {
		t.Fatal("empty deviceID must be retired")
	}
	if !IsRetiredLegacySession("legacy_abc", PlatformWindows, PlatformGroupDesktop, false) {
		t.Fatal("legacy_ prefix deviceID must be retired")
	}
	if !IsRetiredLegacySession("dev-1", "legacy", PlatformGroupDesktop, false) {
		t.Fatal("legacy platform must be retired")
	}
	if !IsRetiredLegacySession("dev-1", PlatformWindows, "legacy", false) {
		t.Fatal("legacy platformGroup must be retired")
	}
	if IsRetiredLegacySession("dev-1", PlatformWindows, PlatformGroupDesktop, false) {
		t.Fatal("valid modern session should not be marked retired")
	}
}

func TestBSONMarshalRoundTrip(t *testing.T) {
	f := false
	meeting := MeetingInfo{
		E2EERequired:    &f,
		MeetingID:       "000000001",
		Title:           "Arch Review",
		ScheduledTime:   1760000000,
		MeetingDuration: 3600,
		CreatorUserID:   "00000001",
		Status:          MeetingStatusScheduled,
		TimeZone:        "Asia/Shanghai",
		RepeatType:      "None",
		RepeatDayOfWeek: []int32{1, 3},
		Setting:         `{"lockMeeting":false}`,
		InviteeUserIDs:  []string{"00000002"},
	}
	raw, err := bson.Marshal(meeting)
	if err != nil {
		t.Fatalf("bson.Marshal MeetingInfo: %v", err)
	}
	var doc bson.M
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("bson.Unmarshal into bson.M: %v", err)
	}
	if v, ok := doc["e2ee_required"].(bool); !ok || v {
		t.Fatalf("expected e2ee_required=false in BSON doc, got %#v", doc["e2ee_required"])
	}
	if doc["meeting_id"] != "000000001" || doc["creator_user_id"] != "00000001" {
		t.Fatalf("unexpected meeting BSON keys: %+v", doc)
	}
	var decoded MeetingInfo
	if err := bson.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("bson.Unmarshal MeetingInfo: %v", err)
	}
	if decoded.E2EERequired == nil || *decoded.E2EERequired != false || !slices.Equal(decoded.InviteeUserIDs, []string{"00000002"}) {
		t.Fatalf("unexpected decoded MeetingInfo: %+v", decoded)
	}
}

func TestGuildVoiceRoomNameAndCanonicalDmThreadHelpers(t *testing.T) {
	room := FormatGuildVoiceRoomName("32677365", "ch_vc_01")
	if room != "guild_32677365_vc_ch_vc_01" {
		t.Fatalf("FormatGuildVoiceRoomName = %q", room)
	}
	gid, cid, ok := ParseGuildVoiceRoomName(room)
	if !ok || gid != "32677365" || cid != "ch_vc_01" {
		t.Fatalf("ParseGuildVoiceRoomName(%q) = (%q, %q, %v)", room, gid, cid, ok)
	}
	if !IsGuildVoiceRoomName(room) {
		t.Fatalf("expected IsGuildVoiceRoomName(%q) to return true", room)
	}
	for _, bad := range []string{"", "900000001", "guild__vc_ch1", "guild_123_vc_", "guild_123_ch1"} {
		if _, _, ok := ParseGuildVoiceRoomName(bad); ok {
			t.Fatalf("expected ParseGuildVoiceRoomName(%q) to return ok=false", bad)
		}
		if IsGuildVoiceRoomName(bad) {
			t.Fatalf("expected IsGuildVoiceRoomName(%q) to return false", bad)
		}
	}

	tid1, low1, high1 := CanonicalDmThreadID("10002", "10001")
	tid2, low2, high2 := CanonicalDmThreadID("10001", "10002")
	if tid1 != "dm_10001_10002" || tid1 != tid2 || low1 != "10001" || high1 != "10002" || low1 != low2 || high1 != high2 {
		t.Fatalf("CanonicalDmThreadID mismatch: (%s,%s,%s) vs (%s,%s,%s)", tid1, low1, high1, tid2, low2, high2)
	}

	// Verify BSON tags on all Guild & DM persistence models.
	for _, sample := range []any{
		Guild{},
		GuildRole{},
		GuildBan{},
		GuildChannel{},
		GuildMember{},
		GuildInvite{},
		GuildMemberPref{},
		GuildChannelPref{},
		ChannelMessage{},
		DmThread{},
		DmThreadMemberState{},
		DmMessage{},
	} {
		_ = collectBSONFieldNames(t, sample)
	}
}
