// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package meeting

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	lklivekit "github.com/livekit/protocol/livekit"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

type fakeCatalogRooms struct {
	rooms []*lklivekit.Room
	err   error
}

func (f *fakeCatalogRooms) GetAllRooms(_ context.Context) ([]*lklivekit.Room, error) {
	return f.rooms, f.err
}

type fakeCatalogMeetings struct {
	items map[string]*model.MeetingInfo
	err   error
}

func (f *fakeCatalogMeetings) TakeCatalog(_ context.Context, meetingID string) (*model.MeetingInfo, error) {
	if f.err != nil {
		return nil, f.err
	}
	m, ok := f.items[meetingID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("not found")
	}
	return m, nil
}

type fakeCatalogUsers struct {
	users map[string]*model.User
}

func (f *fakeCatalogUsers) FindByUserIDs(_ context.Context, userIDs []string) ([]*model.User, error) {
	out := make([]*model.User, 0, len(userIDs))
	for _, id := range userIDs {
		if u, ok := f.users[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

func boolPtr(v bool) *bool { return &v }

func TestCatalogSkipsNonBusinessAndEndedRoomsAndProjectsE2EEAndDefaults(t *testing.T) {
	e2eeTrue := true
	e2eeFalse := false

	store := &fakeCatalogMeetings{
		items: map[string]*model.MeetingInfo{
			"healthy_true": {
				MeetingID:      "healthy_true",
				Title:          "Encrypted Sync",
				CreatorUserID:  "creator_1",
				Status:         model.MeetingStatusInProgress,
				E2EERequired:   &e2eeTrue,
				Setting:        `{"canParticipantsEnableCamera":true,"lockMeeting":false,"unknownFuture":{"v":1}}`,
				InviteeUserIDs: []string{"inv_1"},
			},
			"healthy_false": {
				MeetingID:     "healthy_false",
				Title:         "Open Sync",
				CreatorUserID: "host_1",
				Status:        model.MeetingStatusInProgress,
				E2EERequired:  &e2eeFalse,
			},
			"completed_room": {
				MeetingID:     "completed_room",
				Title:         "Done",
				CreatorUserID: "host_1",
				Status:        model.MeetingStatusCompleted,
			},
		},
	}

	users := &fakeCatalogUsers{
		users: map[string]*model.User{
			"creator_1": {UserID: "creator_1", Nickname: "Original Creator"},
			"host_1":    {UserID: "host_1", Nickname: "Host One"},
		},
	}

	metaTrue, _ := json.Marshal(&dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			E2EERequired: boolPtr(false), // live metadata must NEVER downgrade persisted DB E2EE policy
			Info: &dto.MeetingInfo{
				SystemGenerated: &dto.SystemGeneratedMeetingInfo{MeetingID: "healthy_true"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{
					HostUserID:   "host_1",
					CoHostUserID: []string{"co_1"},
				},
			},
		},
	})
	metaFalse, _ := json.Marshal(&dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: "healthy_false"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host_1"},
			},
		},
	})
	metaCompleted, _ := json.Marshal(&dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: "completed_room"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host_1"},
			},
		},
	})
	metaMismatch, _ := json.Marshal(&dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: "wrong_id"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "host_1"},
			},
		},
	})

	rooms := &fakeCatalogRooms{
		rooms: []*lklivekit.Room{
			{Name: "foreign_nonbusiness", Metadata: "not business metadata"},
			{Name: "mismatch_id", Metadata: string(metaMismatch)},
			{Name: "missing_in_db", Metadata: `{"detail":{"info":{"systemGenerated":{"meetingID":"missing_in_db"},"creatorDefinedMeeting":{"hostUserID":"host_1"}}}}`},
			{Name: "completed_room", Metadata: string(metaCompleted)},
			{Name: "healthy_true", Metadata: string(metaTrue)},
			{Name: "healthy_false", Metadata: string(metaFalse)},
		},
	}

	svc := NewCatalogService(store, users, rooms, nil)
	got, err := svc.GetHostedInProgressMeetings(context.Background(), "host_1")
	if err != nil {
		t.Fatalf("GetHostedInProgressMeetings failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d meetings, want 2: %+v", len(got), got)
	}

	// First: healthy_true transferred host from creator_1 -> host_1, preserves E2EE=true and unknown-field-tolerant settings.
	d0 := got[0]
	if d0.Info.SystemGenerated.MeetingID != "healthy_true" || d0.Info.SystemGenerated.CreatorNickname != "Original Creator" {
		t.Fatalf("unexpected first detail system info: %+v", d0.Info.SystemGenerated)
	}
	if d0.Info.CreatorDefinedMeeting.HostUserID != "host_1" || len(d0.Info.CreatorDefinedMeeting.CoHostUserID) != 1 || d0.Info.CreatorDefinedMeeting.CoHostUserID[0] != "co_1" {
		t.Fatalf("unexpected host/cohost projection: %+v", d0.Info.CreatorDefinedMeeting)
	}
	if d0.E2EERequired == nil || !*d0.E2EERequired {
		t.Fatalf("expected DB E2EERequired=true preserved without metadata downgrade, got %v", d0.E2EERequired)
	}
	if d0.Setting == nil || !d0.Setting.CanParticipantsEnableCamera || d0.Setting.LockMeeting {
		t.Fatalf("unexpected parsed setting: %+v", d0.Setting)
	}
	if len(d0.InviteeUserIDs) != 1 || d0.InviteeUserIDs[0] != "inv_1" {
		t.Fatalf("expected inviteeUserIDs preserved, got %v", d0.InviteeUserIDs)
	}

	// Second: healthy_false preserves explicit false (non-nil) and nil Setting when empty.
	d1 := got[1]
	if d1.E2EERequired == nil || *d1.E2EERequired {
		t.Fatalf("expected explicit E2EERequired=false pointer, got %v", d1.E2EERequired)
	}
	if d1.Setting != nil {
		t.Fatalf("expected nil Setting when DB setting empty, got %+v", d1.Setting)
	}
}

func TestCatalogFailsClosedOnCorruptInProgressOwnership(t *testing.T) {
	store := &fakeCatalogMeetings{
		items: map[string]*model.MeetingInfo{
			"ongoing": {
				MeetingID:     "ongoing",
				CreatorUserID: "host_1",
				Status:        model.MeetingStatusInProgress,
			},
		},
	}
	rooms := &fakeCatalogRooms{
		rooms: []*lklivekit.Room{
			{Name: "ongoing", Metadata: "{corrupt-secret-token"},
		},
	}
	svc := NewCatalogService(store, &fakeCatalogUsers{}, rooms, nil)
	if _, err := svc.GetHostedInProgressMeetings(context.Background(), "host_1"); err == nil {
		t.Fatal("expected fail-closed error for active room with corrupt metadata")
	} else if strings.Contains(err.Error(), "corrupt-secret-token") {
		t.Fatalf("error leaked raw metadata: %v", err)
	}
}

func TestBuildMeetingDetail_TriStateE2EEAndInvalidSettings(t *testing.T) {
	svc := NewCatalogService(nil, nil, nil, nil)
	ctx := context.Background()

	// nil E2EERequired remains nil (unknown/legacy policy) and serializes omitted.
	legacyDetail, err := svc.BuildMeetingDetailWithMetadata(ctx, &model.MeetingInfo{
		MeetingID:     "legacy_1",
		CreatorUserID: "u1",
		Status:        model.MeetingStatusScheduled,
		E2EERequired:  nil,
		Setting:       `{}`,
	}, nil, map[string]*model.User{"u1": {UserID: "u1", Nickname: "U1"}})
	if err != nil {
		t.Fatalf("legacy detail failed: %v", err)
	}
	if legacyDetail.E2EERequired != nil {
		t.Fatalf("expected nil E2EERequired for legacy record, got %v", *legacyDetail.E2EERequired)
	}
	if legacyDetail.Setting == nil || legacyDetail.Setting.LockMeeting || legacyDetail.Setting.CanParticipantsEnableCamera {
		t.Fatalf("expected zeroed MeetingSetting defaults from {}, got %+v", legacyDetail.Setting)
	}
	raw, err := json.Marshal(legacyDetail)
	if err != nil {
		t.Fatal(err)
	}
	if json.Valid(raw) && string(raw) != "" {
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		if _, exists := m["e2eeRequired"]; exists {
			t.Fatalf("expected nil e2eeRequired omitted from JSON, got %s", raw)
		}
	}

	// Corrupt stored settings JSON must fail cleanly.
	for _, bad := range []string{"null", "[]", `{"lockMeeting":"wrong"}`} {
		if _, err := svc.BuildMeetingDetailWithMetadata(ctx, &model.MeetingInfo{
			MeetingID: "bad",
			Setting:   bad,
		}, nil, nil); err == nil {
			t.Fatalf("expected error for invalid settings %q", bad)
		}
	}
}
