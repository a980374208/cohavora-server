// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package model

// Meeting type and status constants stored in the `meeting` collection.
const (
	MeetingTypeDirectCall = "direct_call"

	MeetingStatusScheduled  = "Scheduled"
	MeetingStatusInProgress = "In-Progress"
	MeetingStatusCompleted  = "Completed"
)

// MeetingInfo represents a persistent meeting document in the `meeting` collection.
type MeetingInfo struct {
	InviteKeyConfirmationRequired bool     `bson:"invite_key_confirmation_required,omitempty" json:"inviteKeyConfirmationRequired,omitempty"`
	E2EERequired                    *bool    `bson:"e2ee_required,omitempty" json:"e2eeRequired,omitempty"`
	MeetingID                       string   `bson:"meeting_id" json:"meetingID"`
	MeetingType                     string   `bson:"meeting_type,omitempty" json:"meetingType,omitempty"`
	DirectCallID                    string   `bson:"direct_call_id,omitempty" json:"directCallID,omitempty"`
	DirectCallerUserID              string   `bson:"direct_caller_user_id,omitempty" json:"directCallerUserID,omitempty"`
	DirectCalleeUserID              string   `bson:"direct_callee_user_id,omitempty" json:"directCalleeUserID,omitempty"`
	Title                           string   `bson:"title" json:"title"`
	ScheduledTime                   int64    `bson:"scheduled_time" json:"scheduledTime"`
	MeetingDuration                 int64    `bson:"meeting_duration" json:"meetingDuration"`
	Password                        string   `bson:"password" json:"password"`
	CreatorUserID                   string   `bson:"creator_user_id" json:"creatorUserID"`
	CreatorNickname                 string   `bson:"creator_nickname,omitempty" json:"creatorNickname,omitempty"`
	Status                          string   `bson:"status" json:"status"`
	StartTime                       int64    `bson:"start_time" json:"startTime"`
	TimeZone                        string   `bson:"time_zone" json:"timeZone"`
	EndDate                         int64    `bson:"end_date" json:"endDate"`
	RepeatTimes                     int32    `bson:"repeat_times" json:"repeatTimes"`
	RepeatType                      string   `bson:"repeat_type" json:"repeatType"`
	UintType                        string   `bson:"uint_type" json:"uintType"`
	Interval                        int32    `bson:"interval" json:"interval"`
	RepeatDayOfWeek                 []int32  `bson:"repeat_day_of_week" json:"repeatDayOfWeek"`
	Setting                         string   `bson:"setting" json:"setting"`
	InviteeUserIDs                  []string `bson:"invitee_user_ids,omitempty" json:"inviteeUserIDs,omitempty"`
}
