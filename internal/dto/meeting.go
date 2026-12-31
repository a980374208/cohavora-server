// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package dto defines HTTP, WebSocket, and internal service data transfer objects.
package dto

// Meeting end actions, kick-off reason codes, and meeting lifecycle statuses.
const (
	MeetingEndCancel int32 = 0
	MeetingEndNormal int32 = 1

	KickOffDuplicatedLogin int32 = 0
	KickOffOffline         int32 = 1
	KickOffLogout          int32 = 2

	MeetingStatusScheduled  = "Scheduled"
	MeetingStatusInProgress = "In-Progress"
	MeetingStatusCompleted  = "Completed"
)

// LiveKit carries client signaling credentials for joining a room.
type LiveKit struct {
	Token string `json:"token,omitempty"`
	URL   string `json:"url,omitempty"`
}

// SystemGeneratedMeetingInfo holds server-managed meeting metadata.
type SystemGeneratedMeetingInfo struct {
	CreatorUserID   string `json:"creatorUserID,omitempty"`
	CreatorNickname string `json:"creatorNickname,omitempty"`
	Status          string `json:"status,omitempty"`
	StartTime       int64  `json:"startTime,omitempty"`
	MeetingID       string `json:"meetingID,omitempty"`
}

// CreatorDefinedMeetingInfo holds user-configurable meeting attributes.
// CoHostUserID preserves the wire key "coHostUSerID" expected by all clients.
type CreatorDefinedMeetingInfo struct {
	Title           string   `json:"title,omitempty"`
	ScheduledTime   int64    `json:"scheduledTime,omitempty"`
	MeetingDuration int64    `json:"meetingDuration,omitempty"`
	Password        string   `json:"password,omitempty"`
	HasPassword     bool     `json:"hasPassword,omitempty"`
	TimeZone        string   `json:"timeZone,omitempty"`
	HostUserID      string   `json:"hostUserID,omitempty"`
	CoHostUserID    []string `json:"coHostUSerID,omitempty"`
}

// MeetingInfo combines system-generated and creator-defined meeting details.
type MeetingInfo struct {
	SystemGenerated       *SystemGeneratedMeetingInfo `json:"systemGenerated,omitempty"`
	CreatorDefinedMeeting *CreatorDefinedMeetingInfo  `json:"creatorDefinedMeeting,omitempty"`
}

// MeetingRepeatInfo defines recurrence settings for scheduled meetings.
// UintType preserves the wire key "uintType" expected by all clients.
type MeetingRepeatInfo struct {
	EndDate          int64   `json:"endDate,omitempty"`
	RepeatTimes      int32   `json:"repeatTimes,omitempty"`
	RepeatType       string  `json:"repeatType,omitempty"`
	UintType         string  `json:"uintType,omitempty"`
	Interval         int32   `json:"interval,omitempty"`
	RepeatDaysOfWeek []int32 `json:"repeatDaysOfWeek,omitempty"`
}

// MeetingSetting controls room-level participant permissions and entry defaults.
// Boolean fields omit `omitempty` so explicit false values are preserved on the wire.
type MeetingSetting struct {
	CanParticipantsEnableCamera     bool `json:"canParticipantsEnableCamera"`
	CanParticipantsUnmuteMicrophone bool `json:"canParticipantsUnmuteMicrophone"`
	CanParticipantsShareScreen      bool `json:"canParticipantsShareScreen"`
	DisableCameraOnJoin             bool `json:"disableCameraOnJoin"`
	DisableMicrophoneOnJoin         bool `json:"disableMicrophoneOnJoin"`
	CanParticipantJoinMeetingEarly  bool `json:"canParticipantJoinMeetingEarly"`
	LockMeeting                     bool `json:"lockMeeting"`
	AudioEncouragement              bool `json:"audioEncouragement"`
	VideoMirroring                  bool `json:"videoMirroring"`
}

// MeetingInfoSetting aggregates meeting metadata, settings, recurrence, E2EE policy, and invitees.
type MeetingInfoSetting struct {
	Info           *MeetingInfo       `json:"info,omitempty"`
	Setting        *MeetingSetting    `json:"setting,omitempty"`
	RepeatInfo     *MeetingRepeatInfo `json:"repeatInfo,omitempty"`
	E2EERequired   *bool              `json:"e2eeRequired,omitempty"`
	InviteeUserIDs []string           `json:"inviteeUserIDs,omitempty"`
}

// UserInfo carries basic participant identity attributes inside room metadata.
type UserInfo struct {
	UserID   string `json:"userID,omitempty"`
	Nickname string `json:"nickname,omitempty"`
	Account  string `json:"account,omitempty"`
	FaceURL  string `json:"faceURL,omitempty"`
}

// ParticipantMetaData wraps UserInfo for LiveKit participant metadata payloads.
type ParticipantMetaData struct {
	UserInfo         *UserInfo `json:"userInfo,omitempty"`
	GuildVoiceJoinID string    `json:"guildVoiceJoinID,omitempty"`
}

// PersonalMeetingSetting stores per-participant media entry and moderation flags.
type PersonalMeetingSetting struct {
	CameraOnEntry     bool `json:"cameraOnEntry"`
	MicrophoneOnEntry bool `json:"microphoneOnEntry"`
}

// PersonalData pairs a participant user ID with personal and host-imposed settings.
type PersonalData struct {
	UserID          string                  `json:"userID,omitempty"`
	PersonalSetting *PersonalMeetingSetting `json:"personalSetting,omitempty"`
	LimitSetting    *PersonalMeetingSetting `json:"limitSetting,omitempty"`
}

// MeetingMetadata is serialized as LiveKit room metadata.
type MeetingMetadata struct {
	Detail       *MeetingInfoSetting `json:"detail,omitempty"`
	PersonalData []*PersonalData     `json:"personalData,omitempty"`
}

// BookMeetingReq represents POST /meeting/book_meeting input.
type BookMeetingReq struct {
	CreatorUserID             string                     `json:"creatorUserID"`
	CreatorDefinedMeetingInfo *CreatorDefinedMeetingInfo `json:"creatorDefinedMeetingInfo"`
	Setting                   *MeetingSetting            `json:"setting"`
	RepeatInfo                *MeetingRepeatInfo         `json:"repeatInfo"`
	E2EERequired              *bool                      `json:"e2eeRequired,omitempty"`
	InviteeUserIDs            []string                   `json:"inviteeUserIDs,omitempty"`
}

// BookMeetingResp represents POST /meeting/book_meeting output.
type BookMeetingResp struct {
	Detail       *MeetingInfoSetting `json:"detail,omitempty"`
	E2EERequired *bool               `json:"e2eeRequired,omitempty"`
}

// CreateImmediateMeetingReq represents POST /meeting/create_immediate_meeting input.
type CreateImmediateMeetingReq struct {
	CreatorUserID             string                     `json:"creatorUserID"`
	CreatorDefinedMeetingInfo *CreatorDefinedMeetingInfo `json:"creatorDefinedMeetingInfo"`
	Setting                   *MeetingSetting            `json:"setting"`
	E2EERequired              *bool                      `json:"e2eeRequired,omitempty"`
}

// CreateImmediateMeetingResp represents POST /meeting/create_immediate_meeting output.
type CreateImmediateMeetingResp struct {
	Detail       *MeetingInfoSetting `json:"detail,omitempty"`
	LiveKit      *LiveKit            `json:"liveKit,omitempty"`
	E2EERequired *bool               `json:"e2eeRequired,omitempty"`
}

// CreateDirectCallMeetingReq describes an internal atomic 1v1 direct-call room creation request.
type CreateDirectCallMeetingReq struct {
	CallID          string
	CallerUserID    string
	CallerSessionID string
	CalleeUserID    string
	CalleeSessionID string
	Title           string
	ScheduledTime   int64
	MeetingDuration int64
	Setting         *MeetingSetting
	E2EERequired    *bool
}

// CreateDirectCallMeetingResp returns dual caller/callee LiveKit credentials for an initialized direct call.
type CreateDirectCallMeetingResp struct {
	MeetingID     string
	Detail        *MeetingInfoSetting
	CallerLiveKit *LiveKit
	CalleeLiveKit *LiveKit
	E2EERequired  *bool
}

// JoinMeetingReq represents POST /meeting/join_meeting input.
type JoinMeetingReq struct {
	MeetingID string `json:"meetingID"`
	UserID    string `json:"userID"`
	Password  string `json:"password,omitempty"`
}

// JoinMeetingResp represents POST /meeting/join_meeting output.
type JoinMeetingResp struct {
	LiveKit      *LiveKit `json:"liveKit,omitempty"`
	E2EERequired *bool    `json:"e2eeRequired,omitempty"`
}

// GetMeetingTokenReq represents POST /meeting/get_meeting_token input.
type GetMeetingTokenReq struct {
	MeetingID string `json:"meetingID"`
	UserID    string `json:"userID"`
}

// GetMeetingTokenResp represents POST /meeting/get_meeting_token output.
type GetMeetingTokenResp struct {
	MeetingID    string   `json:"meetingID,omitempty"`
	LiveKit      *LiveKit `json:"liveKit,omitempty"`
	E2EERequired *bool    `json:"e2eeRequired,omitempty"`
}

// LeaveMeetingReq represents POST /meeting/leave_meeting input.
type LeaveMeetingReq struct {
	MeetingID string `json:"meetingID"`
	UserID    string `json:"userID"`
}

// LeaveMeetingResp represents POST /meeting/leave_meeting output.
type LeaveMeetingResp struct{}

// EndMeetingReq represents POST /meeting/end_meeting input.
type EndMeetingReq struct {
	MeetingID string     `json:"meetingID"`
	UserID    string     `json:"userID"`
	EndType   *FlexInt32 `json:"endType,omitempty"`
}

// EndMeetingResp represents POST /meeting/end_meeting output.
type EndMeetingResp struct{}

// GetMeetingsReq represents POST /meeting/get_meetings input.
type GetMeetingsReq struct {
	UserID string   `json:"userID"`
	Status []string `json:"status,omitempty"`
}

// GetMeetingsResp represents POST /meeting/get_meetings output.
type GetMeetingsResp struct {
	MeetingDetails []*MeetingInfoSetting `json:"meetingDetails"`
}

// GetMeetingReq represents POST /meeting/get_meeting input.
type GetMeetingReq struct {
	UserID    string `json:"userID"`
	MeetingID string `json:"meetingID"`
}

// GetMeetingResp represents POST /meeting/get_meeting output.
type GetMeetingResp struct {
	MeetingDetail *MeetingInfoSetting `json:"meetingDetail,omitempty"`
}

// ModifyMeetingParticipantNickNameReq represents POST /meeting/modify_meeting_participant_name input.
type ModifyMeetingParticipantNickNameReq struct {
	MeetingID         string `json:"meetingID"`
	UserID            string `json:"userID"`
	ParticipantUserID string `json:"participantUserID"`
	Nickname          string `json:"nickname"`
}

// ModifyMeetingParticipantNickNameResp represents POST /meeting/modify_meeting_participant_name output.
type ModifyMeetingParticipantNickNameResp struct{}

// UpdateMeetingReq represents POST /meeting/update_meeting input with wrapper-compatible optional fields.
type UpdateMeetingReq struct {
	MeetingID                       string             `json:"meetingID"`
	UpdatingUserID                  string             `json:"updatingUserID"`
	Title                           *FlexString        `json:"title,omitempty"`
	ScheduledTime                   *FlexInt64         `json:"scheduledTime,omitempty"`
	MeetingDuration                 *FlexInt64         `json:"meetingDuration,omitempty"`
	Password                        *FlexString        `json:"password,omitempty"`
	TimeZone                        *FlexString        `json:"timeZone,omitempty"`
	RepeatInfo                      *MeetingRepeatInfo `json:"repeatInfo,omitempty"`
	CanParticipantsEnableCamera     *FlexBool          `json:"canParticipantsEnableCamera,omitempty"`
	CanParticipantsUnmuteMicrophone *FlexBool          `json:"canParticipantsUnmuteMicrophone,omitempty"`
	CanParticipantsShareScreen      *FlexBool          `json:"canParticipantsShareScreen,omitempty"`
	DisableCameraOnJoin             *FlexBool          `json:"disableCameraOnJoin,omitempty"`
	DisableMicrophoneOnJoin         *FlexBool          `json:"disableMicrophoneOnJoin,omitempty"`
	CanParticipantJoinMeetingEarly  *FlexBool          `json:"canParticipantJoinMeetingEarly,omitempty"`
	LockMeeting                     *FlexBool          `json:"lockMeeting,omitempty"`
	AudioEncouragement              *FlexBool          `json:"audioEncouragement,omitempty"`
	VideoMirroring                  *FlexBool          `json:"videoMirroring,omitempty"`
	InviteeUserIDs                  []string           `json:"inviteeUserIDs,omitempty"`
}

// UpdateMeetingResp represents POST /meeting/update_meeting output.
type UpdateMeetingResp struct{}

// GetPersonalMeetingSettingsReq represents POST /meeting/get_personal_setting input.
type GetPersonalMeetingSettingsReq struct {
	MeetingID string `json:"meetingID"`
	UserID    string `json:"userID"`
}

// GetPersonalMeetingSettingsResp represents POST /meeting/get_personal_setting output.
type GetPersonalMeetingSettingsResp struct {
	Setting *PersonalMeetingSetting `json:"setting,omitempty"`
}

// SetPersonalMeetingSettingsReq represents POST /meeting/set_personal_setting input.
type SetPersonalMeetingSettingsReq struct {
	MeetingID         string    `json:"meetingID"`
	UserID            string    `json:"userID"`
	CameraOnEntry     *FlexBool `json:"cameraOnEntry,omitempty"`
	MicrophoneOnEntry *FlexBool `json:"microphoneOnEntry,omitempty"`
}

// SetPersonalMeetingSettingsResp represents POST /meeting/set_personal_setting output.
type SetPersonalMeetingSettingsResp struct{}

// OperateRoomAllStreamReq represents POST /meeting/operate_meeting_all_stream input.
type OperateRoomAllStreamReq struct {
	MeetingID         string    `json:"meetingID"`
	OperatorUserID    string    `json:"operatorUserID"`
	CameraOnEntry     *FlexBool `json:"cameraOnEntry,omitempty"`
	MicrophoneOnEntry *FlexBool `json:"microphoneOnEntry,omitempty"`
}

// OperateRoomAllStreamResp represents POST /meeting/operate_meeting_all_stream output.
type OperateRoomAllStreamResp struct {
	StreamNotExistUserIDList []string `json:"streamNotExistUserIDList,omitempty"`
	FailedUserIDList         []string `json:"failedUserIDList,omitempty"`
}

// RemoveMeetingParticipantsReq represents POST /meeting/remove_participants input.
type RemoveMeetingParticipantsReq struct {
	MeetingID          string   `json:"meetingID"`
	UserID             string   `json:"userID"`
	ParticipantUserIDs []string `json:"participantUserIDs"`
}

// RemoveMeetingParticipantsResp represents POST /meeting/remove_participants output.
type RemoveMeetingParticipantsResp struct {
	SuccessUserIDList []string `json:"successUserIDList,omitempty"`
	FailedUserIDList  []string `json:"failedUserIDList,omitempty"`
}

// SetMeetingHostInfoReq represents POST /meeting/set_meeting_host_info input.
type SetMeetingHostInfoReq struct {
	MeetingID     string      `json:"meetingID"`
	UserID        string      `json:"userID"`
	HostUserID    *FlexString `json:"hostUserID,omitempty"`
	CoHostUserIDs []string    `json:"coHostUserIDs,omitempty"`
}

// SetMeetingHostInfoResp represents POST /meeting/set_meeting_host_info output.
type SetMeetingHostInfoResp struct{}

// CleanPreviousMeetingsReq represents internal room cleanup triggered on session eviction/logout.
type CleanPreviousMeetingsReq struct {
	UserID     string `json:"userID"`
	ReasonCode int32  `json:"reasonCode"`
	Reason     string `json:"reason,omitempty"`
}

// CleanPreviousMeetingsResp represents the result of CleanPreviousMeetings.
type CleanPreviousMeetingsResp struct{}
