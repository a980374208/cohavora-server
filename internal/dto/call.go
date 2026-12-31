// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

// Call modes, media types, and call lifecycle states.
const (
	CallModeDirect        = "direct"
	CallModeMeetingInvite = "meeting_invite"

	CallMediaAudio = "audio"
	CallMediaVideo = "video"

	CallStateRinging   = "ringing"
	CallStateAccepted  = "accepted"
	CallStateRejected  = "rejected"
	CallStateBusy      = "busy"
	CallStateCancelled = "cancelled"
	CallStateTimeout   = "timeout"
)

// LiveKitCredentials holds LiveKit join details for an accepted call or invite.
type LiveKitCredentials struct {
	URL       string `json:"url"`
	Token     string `json:"token"`
	MeetingID string `json:"meetingID"`
}

// CallSessionDTO describes a 1v1 call or in-meeting invitation signaling session.
type CallSessionDTO struct {
	AdmissionVersion  string `json:"admissionVersion,omitempty"`
	CallerSessionID   string `json:"callerSessionID,omitempty"`
	AcceptedSessionID string `json:"acceptedSessionID,omitempty"`
	KeyOffer          string `json:"keyOffer,omitempty"`
	KeyRoomSID        string `json:"keyRoomSID,omitempty"`
	CallID            string `json:"callID"`
	Mode              string `json:"mode"`      // "direct" | "meeting_invite"
	MediaType         string `json:"mediaType"` // "audio" | "video"
	CallerUserID      string `json:"callerUserID"`
	CallerNickname    string `json:"callerNickname"`
	CalleeUserID      string `json:"calleeUserID"`
	CalleeNickname    string `json:"calleeNickname,omitempty"`
	MeetingID         string `json:"meetingID,omitempty"`
	MeetingTitle      string `json:"meetingTitle,omitempty"`
	ParticipantCount  int    `json:"participantCount,omitempty"`
	E2EERequired      bool   `json:"e2eeRequired"`
	State             string `json:"state"`
	CreatedAtMs       int64  `json:"createdAtMs"`
	ExpiresAtMs       int64  `json:"expiresAtMs"`
}

// Public returns a shallow copy with internal session-binding and admission fields stripped for wire responses.
func (c CallSessionDTO) Public() CallSessionDTO {
	out := c
	out.CallerSessionID = ""
	out.AcceptedSessionID = ""
	out.AdmissionVersion = ""
	return out
}

// StartCallReq represents POST /call/start input.
type StartCallReq struct {
	KeyOffer     string `json:"keyOffer,omitempty"`
	KeyRoomSID   string `json:"keyRoomSID,omitempty"`
	CallerUserID string `json:"callerUserID"`
	CalleeUserID string `json:"calleeUserID"`
	Mode         string `json:"mode,omitempty"`      // default "direct"
	MediaType    string `json:"mediaType,omitempty"` // default "video"
	MeetingID    string `json:"meetingID,omitempty"` // required when mode == "meeting_invite"
	E2EERequired bool   `json:"e2eeRequired,omitempty"`
}

// StartCallResp represents POST /call/start output.
type StartCallResp struct {
	Session CallSessionDTO `json:"session"`
}

// AcceptCallReq represents POST /call/accept input.
type AcceptCallReq struct {
	CallID       string `json:"callID"`
	CalleeUserID string `json:"calleeUserID"`
	KeyStep      string `json:"keyStep,omitempty"`
	KeyMessage   string `json:"keyMessage,omitempty"`
	KeyProof     string `json:"keyProof,omitempty"`
}

// AcceptCallResp represents POST /call/accept output.
type AcceptCallResp struct {
	Session  CallSessionDTO      `json:"session"`
	LiveKit  *LiveKitCredentials `json:"liveKit,omitempty"`
	KeyState *InviteKeyState     `json:"keyState,omitempty"`
}

// InviteKeyState reports E2EE invitation key-confirmation handshake progress.
type InviteKeyState struct {
	Step    string `json:"step"`
	Message string `json:"message,omitempty"`
	Proof   string `json:"proof,omitempty"`
}

// RejectCallReq represents POST /call/reject input.
type RejectCallReq struct {
	CallID       string `json:"callID"`
	CalleeUserID string `json:"calleeUserID"`
	Reason       string `json:"reason,omitempty"` // "rejected" | "busy" | "timeout"
}

// RejectCallResp represents POST /call/reject output.
type RejectCallResp struct {
	CallID string `json:"callID"`
	State  string `json:"state"`
}

// CancelCallReq represents POST /call/cancel input.
type CancelCallReq struct {
	CallID       string `json:"callID"`
	CallerUserID string `json:"callerUserID"`
	Reason       string `json:"reason,omitempty"` // "cancelled" | "timeout"
}

// CancelCallResp represents POST /call/cancel output.
type CancelCallResp struct {
	CallID string `json:"callID"`
	State  string `json:"state"`
}

// GetActiveIncomingCallReq represents POST /call/active input.
type GetActiveIncomingCallReq struct {
	UserID string `json:"userID"`
}

// GetActiveIncomingCallResp represents POST /call/active output.
type GetActiveIncomingCallResp struct {
	Session *CallSessionDTO `json:"session,omitempty"`
}

// SetMeetingInviteesReq updates booked meeting invitees and emits notifications.
type SetMeetingInviteesReq struct {
	MeetingID      string   `json:"meetingID"`
	OperatorUserID string   `json:"operatorUserID"`
	InviteeUserIDs []string `json:"inviteeUserIDs"`
	MeetingTitle   string   `json:"meetingTitle,omitempty"`
	ScheduledTime  int64    `json:"scheduledTime,omitempty"`
}

// SetMeetingInviteesResp confirms updated invitees for a meeting.
type SetMeetingInviteesResp struct {
	MeetingID      string   `json:"meetingID"`
	InviteeUserIDs []string `json:"inviteeUserIDs"`
}

// GetMeetingInviteesBatchReq fetches invitee lists for multiple meetings.
type GetMeetingInviteesBatchReq struct {
	MeetingIDs []string `json:"meetingIDs"`
}

// GetMeetingInviteesBatchResp maps meeting IDs to their invitee user IDs.
type GetMeetingInviteesBatchResp struct {
	Invitees map[string][]string `json:"invitees"`
}

// LiveKitWebhookEventReq carries normalized LiveKit webhook event fields.
type LiveKitWebhookEventReq struct {
	EventID             string `json:"eventID,omitempty"`
	CreatedAt           int64  `json:"createdAt,omitempty"`
	Event               string `json:"event"` // participant_joined | participant_left | room_finished | track_published | track_unpublished
	RoomName            string `json:"roomName"`
	RoomSID             string `json:"roomSID,omitempty"`
	ParticipantSID      string `json:"participantSID,omitempty"`
	GuildVoiceJoinID    string `json:"guildVoiceJoinID,omitempty"`
	ParticipantIdentity string `json:"participantIdentity,omitempty"`
	ParticipantKind     string `json:"participantKind,omitempty"`
	TrackSource         string `json:"trackSource,omitempty"`
}

// LiveKitWebhookEventResp reports whether the webhook event was handled.
type LiveKitWebhookEventResp struct {
	Handled bool `json:"handled"`
}

// RegisterPushTokenReq represents POST /user/register_push_token input.
type RegisterPushTokenReq struct {
	UserID   string `json:"userID,omitempty"`
	DeviceID string `json:"deviceID"`
	Platform string `json:"platform"` // android | ios | ohos
	Provider string `json:"provider"` // mipush | fcm | hms | oppo | vivo | honor | apns_voip | ohos_push | webhook
	Token    string `json:"token"`
	AppID    string `json:"appID,omitempty"`
	Sandbox  bool   `json:"sandbox,omitempty"`
}

// RegisterPushTokenResp represents POST /user/register_push_token output.
type RegisterPushTokenResp struct {
	Registered bool `json:"registered"`
}

// UnregisterPushTokenReq represents POST /user/unregister_push_token input.
type UnregisterPushTokenReq struct {
	UserID   string `json:"userID,omitempty"`
	DeviceID string `json:"deviceID"`
	Provider string `json:"provider,omitempty"`
}

// UnregisterPushTokenResp represents POST /user/unregister_push_token output.
type UnregisterPushTokenResp struct {
	Unregistered bool `json:"unregistered"`
}
