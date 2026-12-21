// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestMeetingWireQuirksCoHostAndUintType(t *testing.T) {
	detail := MeetingInfoSetting{
		Info: &MeetingInfo{
			SystemGenerated: &SystemGeneratedMeetingInfo{
				CreatorUserID:   "00000001",
				CreatorNickname: "Alice",
				Status:          MeetingStatusScheduled,
				MeetingID:       "000000001",
			},
			CreatorDefinedMeeting: &CreatorDefinedMeetingInfo{
				Title:           "Weekly Sync",
				ScheduledTime:   1760000000,
				MeetingDuration: 3600,
				TimeZone:        "Asia/Shanghai",
				HostUserID:      "00000001",
				CoHostUserID:    []string{"00000002", "00000003"},
			},
		},
		Setting: &MeetingSetting{
			CanParticipantsEnableCamera:     false,
			CanParticipantsUnmuteMicrophone: true,
			CanParticipantsShareScreen:      false,
		},
		RepeatInfo: &MeetingRepeatInfo{
			EndDate:          1762000000,
			RepeatTimes:      4,
			RepeatType:       "Custom",
			UintType:         "Week",
			Interval:         2,
			RepeatDaysOfWeek: []int32{1, 3, 5},
		},
		InviteeUserIDs: []string{"00000002"},
	}

	raw, err := json.Marshal(detail)
	if err != nil {
		t.Fatalf("marshal MeetingInfoSetting: %v", err)
	}
	jsonText := string(raw)

	if !strings.Contains(jsonText, `"coHostUSerID":["00000002","00000003"]`) {
		t.Fatalf("expected exact coHostUSerID JSON key, got: %s", jsonText)
	}
	if !strings.Contains(jsonText, `"uintType":"Week"`) {
		t.Fatalf("expected exact uintType JSON key, got: %s", jsonText)
	}
	if strings.Contains(jsonText, `"e2eeRequired"`) {
		t.Fatalf("expected nil e2eeRequired to be omitted, got: %s", jsonText)
	}
	if strings.Contains(jsonText, `"hasPassword"`) {
		t.Fatalf("expected false hasPassword to be omitted, got: %s", jsonText)
	}
	if !strings.Contains(jsonText, `"canParticipantsEnableCamera":false`) {
		t.Fatalf("expected explicit false for MeetingSetting bools, got: %s", jsonText)
	}

	var decoded MeetingInfoSetting
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal MeetingInfoSetting: %v", err)
	}
	if decoded.E2EERequired != nil {
		t.Fatalf("expected nil E2EERequired, got %v", *decoded.E2EERequired)
	}
	if decoded.Info == nil || decoded.Info.CreatorDefinedMeeting == nil || len(decoded.Info.CreatorDefinedMeeting.CoHostUserID) != 2 {
		t.Fatalf("unexpected CoHostUserID decode: %+v", decoded.Info)
	}
	if decoded.Info.CreatorDefinedMeeting.HasPassword {
		t.Fatalf("expected HasPassword=false, got true")
	}
	if decoded.RepeatInfo == nil || decoded.RepeatInfo.UintType != "Week" {
		t.Fatalf("unexpected UintType decode: %+v", decoded.RepeatInfo)
	}

	// Explicit HasPassword=true must serialize on creatorDefinedMeeting even when Password is redacted.
	detail.Info.CreatorDefinedMeeting.HasPassword = true
	rawWithPwdFlag, err := json.Marshal(detail)
	if err != nil {
		t.Fatalf("marshal MeetingInfoSetting with HasPassword: %v", err)
	}
	if !strings.Contains(string(rawWithPwdFlag), `"hasPassword":true`) {
		t.Fatalf("expected hasPassword:true in JSON, got: %s", rawWithPwdFlag)
	}
	var decodedWithPwdFlag MeetingInfoSetting
	if err := json.Unmarshal(rawWithPwdFlag, &decodedWithPwdFlag); err != nil {
		t.Fatalf("unmarshal MeetingInfoSetting with HasPassword: %v", err)
	}
	if !decodedWithPwdFlag.Info.CreatorDefinedMeeting.HasPassword {
		t.Fatalf("expected decoded HasPassword=true")
	}
}

func TestE2EERequiredTriStateSerialization(t *testing.T) {
	f := false
	tr := true

	omitted, err := json.Marshal(BookMeetingResp{Detail: &MeetingInfoSetting{}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(omitted), `"e2eeRequired"`) {
		t.Fatalf("expected omitted e2eeRequired when nil, got %s", omitted)
	}

	explicitFalse, err := json.Marshal(JoinMeetingResp{LiveKit: &LiveKit{Token: "t", URL: "ws://lk"}, E2EERequired: &f})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(explicitFalse), `"e2eeRequired":false`) {
		t.Fatalf("expected explicit false e2eeRequired, got %s", explicitFalse)
	}

	explicitTrue, err := json.Marshal(GetMeetingTokenResp{MeetingID: "000000001", E2EERequired: &tr})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(explicitTrue), `"e2eeRequired":true`) {
		t.Fatalf("expected explicit true e2eeRequired, got %s", explicitTrue)
	}
}

func TestUpdateMeetingReqBareAndWrapperPayloads(t *testing.T) {
	barePayload := `{
		"meetingID": "000000001",
		"updatingUserID": "00000001",
		"title": "Bare Title",
		"scheduledTime": 1760000100,
		"meetingDuration": 1800,
		"password": "",
		"lockMeeting": false,
		"disableCameraOnJoin": true,
		"inviteeUserIDs": []
	}`
	var bare UpdateMeetingReq
	if err := json.Unmarshal([]byte(barePayload), &bare); err != nil {
		t.Fatalf("unmarshal bare UpdateMeetingReq: %v", err)
	}
	if bare.Title == nil || bare.Title.Value != "Bare Title" {
		t.Fatalf("bare Title = %+v", bare.Title)
	}
	if bare.ScheduledTime == nil || bare.ScheduledTime.Value != 1760000100 {
		t.Fatalf("bare ScheduledTime = %+v", bare.ScheduledTime)
	}
	if bare.Password == nil || bare.Password.Value != "" {
		t.Fatalf("bare Password = %+v", bare.Password)
	}
	if bare.LockMeeting == nil || bare.LockMeeting.Value != false {
		t.Fatalf("bare LockMeeting = %+v", bare.LockMeeting)
	}
	if bare.DisableCameraOnJoin == nil || !bare.DisableCameraOnJoin.Value {
		t.Fatalf("bare DisableCameraOnJoin = %+v", bare.DisableCameraOnJoin)
	}
	if bare.AudioEncouragement != nil {
		t.Fatalf("expected omitted AudioEncouragement to stay nil, got %+v", bare.AudioEncouragement)
	}
	if bare.InviteeUserIDs == nil || len(bare.InviteeUserIDs) != 0 {
		t.Fatalf("expected explicit empty inviteeUserIDs slice, got %#v", bare.InviteeUserIDs)
	}

	wrapperPayload := `{
		"meetingID": "000000001",
		"updatingUserID": "00000001",
		"title": {"value": "Wrapper Title"},
		"scheduledTime": {"value": "1760000200"},
		"password": {"value": ""},
		"lockMeeting": {"value": false},
		"videoMirroring": {}
	}`
	var wrapped UpdateMeetingReq
	if err := json.Unmarshal([]byte(wrapperPayload), &wrapped); err != nil {
		t.Fatalf("unmarshal wrapper UpdateMeetingReq: %v", err)
	}
	if wrapped.Title == nil || wrapped.Title.Value != "Wrapper Title" {
		t.Fatalf("wrapped Title = %+v", wrapped.Title)
	}
	if wrapped.ScheduledTime == nil || wrapped.ScheduledTime.Value != 1760000200 {
		t.Fatalf("wrapped ScheduledTime = %+v", wrapped.ScheduledTime)
	}
	if wrapped.Password == nil || wrapped.Password.Value != "" {
		t.Fatalf("wrapped Password = %+v", wrapped.Password)
	}
	if wrapped.LockMeeting == nil || wrapped.LockMeeting.Value != false {
		t.Fatalf("wrapped LockMeeting = %+v", wrapped.LockMeeting)
	}
	if wrapped.VideoMirroring == nil || wrapped.VideoMirroring.Value != false {
		t.Fatalf("wrapped empty VideoMirroring = %+v", wrapped.VideoMirroring)
	}
	if wrapped.InviteeUserIDs != nil {
		t.Fatalf("expected omitted inviteeUserIDs to be nil, got %#v", wrapped.InviteeUserIDs)
	}
}

func TestSetPersonalMeetingSettingsAndHostAndEndReq(t *testing.T) {
	// Bare and wrapper false on SetPersonalMeetingSettingsReq.
	var pBare SetPersonalMeetingSettingsReq
	if err := json.Unmarshal([]byte(`{"meetingID":"000000001","userID":"00000002","cameraOnEntry":false}`), &pBare); err != nil {
		t.Fatal(err)
	}
	if pBare.CameraOnEntry == nil || pBare.CameraOnEntry.Value != false || pBare.MicrophoneOnEntry != nil {
		t.Fatalf("unexpected bare personal settings: %+v", pBare)
	}

	var pWrap SetPersonalMeetingSettingsReq
	if err := json.Unmarshal([]byte(`{"meetingID":"000000001","userID":"00000002","cameraOnEntry":{"value":false},"microphoneOnEntry":{"value":true}}`), &pWrap); err != nil {
		t.Fatal(err)
	}
	if pWrap.CameraOnEntry == nil || pWrap.CameraOnEntry.Value != false || pWrap.MicrophoneOnEntry == nil || !pWrap.MicrophoneOnEntry.Value {
		t.Fatalf("unexpected wrapper personal settings: %+v", pWrap)
	}

	// EndMeetingReq distinguishes omitted vs explicit 0.
	var endOmitted EndMeetingReq
	if err := json.Unmarshal([]byte(`{"meetingID":"000000001","userID":"00000001"}`), &endOmitted); err != nil {
		t.Fatal(err)
	}
	if endOmitted.EndType != nil {
		t.Fatalf("expected nil EndType when omitted, got %+v", endOmitted.EndType)
	}
	var endCancel EndMeetingReq
	if err := json.Unmarshal([]byte(`{"meetingID":"000000001","userID":"00000001","endType":0}`), &endCancel); err != nil {
		t.Fatal(err)
	}
	if endCancel.EndType == nil || endCancel.EndType.Value != MeetingEndCancel {
		t.Fatalf("expected EndType=0, got %+v", endCancel.EndType)
	}

	// SetMeetingHostInfoReq supports bare and wrapper HostUserID.
	var hostReq SetMeetingHostInfoReq
	if err := json.Unmarshal([]byte(`{"meetingID":"000000001","userID":"00000001","hostUserID":{"value":"00000002"},"coHostUserIDs":["00000003"]}`), &hostReq); err != nil {
		t.Fatal(err)
	}
	if hostReq.HostUserID == nil || hostReq.HostUserID.Value != "00000002" || len(hostReq.CoHostUserIDs) != 1 {
		t.Fatalf("unexpected SetMeetingHostInfoReq: %+v", hostReq)
	}

	// Verify Auth, Contact, Call, Agent DTO constants and JSON round-trip.
	if CallModeDirect != "direct" || CallModeMeetingInvite != "meeting_invite" {
		t.Fatalf("unexpected call mode constants")
	}
	agentRaw, err := json.Marshal(RequestAgentTokenResp{
		MeetingID: "000000001",
		Conflict:  true,
		ExistingAgent: &ExistingAgentInfo{
			Identity:       "agent-1",
			OwnerUserID:    "00000001",
			Role:           "translator",
			State:          "online",
			TargetLanguage: "en",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(agentRaw), `"existingAgent"`) {
		t.Fatalf("expected existingAgent in agent resp: %s", agentRaw)
	}
}
