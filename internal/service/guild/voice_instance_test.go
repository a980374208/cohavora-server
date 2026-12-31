// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package guild

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

type currentParticipantRTC struct{ *recordingGuildRTC }

func (*currentParticipantRTC) GetParticipantSID(context.Context, string, string) (string, error) {
	return "p2", nil
}

func TestVoiceRejoinRejectsStaleCleanup(t *testing.T) {
	ctx := context.Background()
	svc, rtc := newTestGuildEnv()
	svc.rtc = &currentParticipantRTC{rtc}
	now := time.Now().UnixMilli()
	old := model.VoiceMemberState{GuildID: "g", ChannelID: "c", UserID: "u", JoinID: "first", JoinedAtMs: now - 60000}
	join := func(st model.VoiceMemberState) {
		t.Helper()
		if _, _, err := svc.voice.JoinVoice(ctx, st); err != nil {
			t.Fatal(err)
		}
	}
	event := func(name, joinID, roomSID, participantSID string) {
		t.Helper()
		if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
			RoomName: model.FormatGuildVoiceRoomName("g", "c"), Event: name, CreatedAt: now / 1000,
			ParticipantIdentity: "u", GuildVoiceJoinID: joinID, RoomSID: roomSID,
			ParticipantSID: participantSID, TrackSource: "SCREEN_SHARE",
		}); err != nil {
			t.Fatal(err)
		}
	}
	join(old)
	current := old
	current.JoinID = "second"
	current.JoinedAtMs = now
	join(current)
	event("participant_left", "", "", "")
	event("room_finished", "", "", "")
	event("room_finished", "", "room1", "")
	event("participant_joined", "second", "room2", "p1")
	event("participant_left", "second", "room2", "p1")
	event("participant_joined", "second", "room2", "p2")
	event("participant_joined", "second", "room2", "p1")
	event("participant_joined", "first", "room1", "p1")
	event("participant_left", "first", "room1", "p1")
	event("track_published", "first", "room1", "p1")
	event("participant_left", "second", "room2", "p1")
	event("room_finished", "", "room1", "")
	if err := svc.removeVoiceMember(ctx, "g", "c", "u", &old, true); err != nil {
		t.Fatal(err)
	}
	got, err := svc.voice.GetVoiceState(ctx, "g", "u")
	if err != nil || got == nil || got.JoinedAtMs != now || got.JoinID != "second" ||
		got.RoomSID != "room2" || got.ParticipantSID != "p2" || got.ScreenSharing || len(rtc.removed) != 0 {
		t.Fatalf("new join affected by obsolete event: %+v err=%v removed=%v", got, err, rtc.removed)
	}
	// A replacement room and an unbound join may coexist with a closing room.
	join(model.VoiceMemberState{GuildID: "g", ChannelID: "c", UserID: "v", JoinID: "third", JoinedAtMs: now})
	event("room_finished", "", "room2", "")
	for _, uid := range []string{"u", "v"} {
		active, err := svc.voice.GetUserActiveVoice(ctx, uid)
		if err != nil || (active != nil) != (uid == "v") {
			t.Fatalf("unexpected active voice after room end for %s: %+v %v", uid, active, err)
		}
	}
}

type failFirstLeaveStore struct {
	repo.GuildVoiceStateStore
	failed bool
}

func (s *failFirstLeaveStore) LeaveVoice(ctx context.Context, g, c, u string) (*model.VoiceMemberState, bool, error) {
	if !s.failed {
		s.failed = true
		return nil, false, errors.New("transient leave error")
	}
	return s.GuildVoiceStateStore.LeaveVoice(ctx, g, c, u)
}

func TestVoiceLeftRetriesAfterStoreFailure(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestGuildEnv()
	svc.voice = &failFirstLeaveStore{GuildVoiceStateStore: svc.voice}
	if _, _, err := svc.voice.JoinVoice(ctx, model.VoiceMemberState{
		GuildID: "g", ChannelID: "c", UserID: "u", JoinID: "join", JoinedAtMs: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	req := &dto.LiveKitWebhookEventReq{
		RoomName: model.FormatGuildVoiceRoomName("g", "c"), EventID: "leave", Event: "participant_left",
		ParticipantIdentity: "u", GuildVoiceJoinID: "join", CreatedAt: time.Now().Unix(),
	}
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, req); err == nil {
		t.Fatal("expected a transient leave failure")
	}
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, req); err != nil {
		t.Fatal(err)
	}
	if st, err := svc.voice.GetVoiceState(ctx, "g", "u"); err != nil || st != nil {
		t.Fatalf("leave was not retried: %+v %v", st, err)
	}
}
