// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package meeting

import (
	"context"
	"slices"
	"strings"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func resolveAuthenticatedUserID(ctx context.Context, requested string) (string, error) {
	reqID := strings.TrimSpace(requested)
	if opUserID := strings.TrimSpace(reqctx.FromContext(ctx).UserID); opUserID != "" {
		if reqID != "" && reqID != opUserID {
			return "", errs.ErrMeetingAuthCheck.WrapMsg("userID does not match authenticated token user")
		}
		return opUserID, nil
	}
	return reqID, nil
}

func resolveOperatorAndTargetUserID(ctx context.Context, requestedTarget string) (operatorID, targetID string, err error) {
	targetID = strings.TrimSpace(requestedTarget)
	opUserID := strings.TrimSpace(reqctx.FromContext(ctx).UserID)
	if targetID == "" {
		targetID = opUserID
	}
	if targetID == "" {
		return "", "", errs.ErrArgs.WrapMsg("userID is required")
	}
	if opUserID == "" {
		opUserID = targetID
	}
	return opUserID, targetID, nil
}

func resolveHostIDs(meta *dto.MeetingMetadata, info *model.MeetingInfo) (creatorID, hostID string, coHostIDs []string) {
	if info != nil {
		creatorID = info.CreatorUserID
		hostID = info.CreatorUserID
	}
	if meta != nil && meta.Detail != nil && meta.Detail.Info != nil {
		if meta.Detail.Info.SystemGenerated != nil && meta.Detail.Info.SystemGenerated.CreatorUserID != "" {
			if creatorID == "" {
				creatorID = meta.Detail.Info.SystemGenerated.CreatorUserID
			}
		}
		if meta.Detail.Info.CreatorDefinedMeeting != nil {
			if meta.Detail.Info.CreatorDefinedMeeting.HostUserID != "" {
				hostID = meta.Detail.Info.CreatorDefinedMeeting.HostUserID
			}
			coHostIDs = meta.Detail.Info.CreatorDefinedMeeting.CoHostUserID
		}
	}
	return creatorID, hostID, coHostIDs
}

// ParticipantRole represents a participant's operational role in an active meeting.
type ParticipantRole int

const (
	// RoleAttendee is a regular participant (including an ex-host creator after host transfer).
	RoleAttendee ParticipantRole = iota
	// RoleCoHost is an appointed co-host who may moderate regular attendees.
	RoleCoHost
	// RoleHost is the single active host of the meeting.
	RoleHost
)

func resolveParticipantRole(meta *dto.MeetingMetadata, info *model.MeetingInfo, userID string) ParticipantRole {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return RoleAttendee
	}
	_, hostID, coHosts := resolveHostIDs(meta, info)
	if hostID != "" && userID == hostID {
		return RoleHost
	}
	if slices.Contains(coHosts, userID) {
		return RoleCoHost
	}
	return RoleAttendee
}

func canModerateParticipant(meta *dto.MeetingMetadata, info *model.MeetingInfo, operatorID, targetID string) bool {
	operatorID = strings.TrimSpace(operatorID)
	targetID = strings.TrimSpace(targetID)
	if operatorID == "" || targetID == "" || operatorID == targetID {
		return false
	}
	if strings.HasPrefix(targetID, livekit.AgentIdentityPrefix) {
		return false
	}
	opRole := resolveParticipantRole(meta, info, operatorID)
	targetRole := resolveParticipantRole(meta, info, targetID)
	if targetRole == RoleHost {
		return false
	}
	switch opRole {
	case RoleHost:
		return true
	case RoleCoHost:
		return targetRole == RoleAttendee
	default:
		return false
	}
}

func canOperateRoomStreams(meta *dto.MeetingMetadata, info *model.MeetingInfo, operatorID string) (ParticipantRole, bool) {
	role := resolveParticipantRole(meta, info, operatorID)
	return role, role == RoleHost || role == RoleCoHost
}

func shouldOperateStreamTarget(meta *dto.MeetingMetadata, info *model.MeetingInfo, operatorID string, opRole ParticipantRole, targetID string) bool {
	targetID = strings.TrimSpace(targetID)
	if targetID == "" || targetID == operatorID || strings.HasPrefix(targetID, livekit.AgentIdentityPrefix) {
		return false
	}
	targetRole := resolveParticipantRole(meta, info, targetID)
	if targetRole == RoleHost {
		return false
	}
	if opRole == RoleCoHost && targetRole == RoleCoHost {
		return false
	}
	return true
}

func canEndOrCancelMeeting(meta *dto.MeetingMetadata, info *model.MeetingInfo, operatorID string) bool {
	operatorID = strings.TrimSpace(operatorID)
	if operatorID == "" {
		return false
	}
	if resolveParticipantRole(meta, info, operatorID) == RoleHost {
		return true
	}
	creatorID, _, _ := resolveHostIDs(meta, info)
	return creatorID != "" && operatorID == creatorID
}

func isDirectCallRoom(_ *dto.MeetingMetadata, info *model.MeetingInfo) bool {
	return isDirectCallMeeting(info)
}

func buildParticipantMediaGrant(meta *dto.MeetingMetadata, info *model.MeetingInfo, userID string) livekit.MediaPublishGrant {
	if isDirectCallRoom(meta, info) && isDirectCallParticipant(info, userID) {
		return livekit.FullMediaPublishGrant()
	}
	role := resolveParticipantRole(meta, info, userID)
	if role == RoleHost || role == RoleCoHost {
		return livekit.FullMediaPublishGrant()
	}
	setting := resolveMeetingSetting(meta, info)
	if setting == nil {
		return livekit.FullMediaPublishGrant()
	}
	return livekit.ComputeAttendeeMediaPublishGrant(
		setting.CanParticipantsEnableCamera,
		setting.CanParticipantsUnmuteMicrophone,
		setting.CanParticipantsShareScreen,
	)
}

func isCreatorHostOrCoHost(meta *dto.MeetingMetadata, info *model.MeetingInfo, userID string) bool {
	if userID == "" {
		return false
	}
	creatorID, hostID, coHosts := resolveHostIDs(meta, info)
	if userID == creatorID || userID == hostID {
		return true
	}
	return slices.Contains(coHosts, userID)
}

func isCurrentHost(meta *dto.MeetingMetadata, info *model.MeetingInfo, userID string) bool {
	if userID == "" {
		return false
	}
	_, hostID, _ := resolveHostIDs(meta, info)
	return hostID != "" && userID == hostID
}

func isInvitee(info *model.MeetingInfo, userID string) bool {
	if info == nil || userID == "" {
		return false
	}
	return slices.Contains(info.InviteeUserIDs, userID)
}

func isDirectCallMeeting(info *model.MeetingInfo) bool {
	return info != nil && info.MeetingType == model.MeetingTypeDirectCall
}

func directCallPeers(info *model.MeetingInfo) (callerID, calleeID string) {
	if !isDirectCallMeeting(info) {
		return "", ""
	}
	if info.DirectCallerUserID != "" || info.DirectCalleeUserID != "" {
		return strings.TrimSpace(info.DirectCallerUserID), strings.TrimSpace(info.DirectCalleeUserID)
	}
	callerID = strings.TrimSpace(info.CreatorUserID)
	if len(info.InviteeUserIDs) > 0 {
		calleeID = strings.TrimSpace(info.InviteeUserIDs[0])
	}
	return callerID, calleeID
}

func isDirectCallParticipant(info *model.MeetingInfo, userID string) bool {
	userID = strings.TrimSpace(userID)
	if !isDirectCallMeeting(info) || userID == "" {
		return false
	}
	if info.DirectCallerUserID != "" || info.DirectCalleeUserID != "" {
		return userID == strings.TrimSpace(info.DirectCallerUserID) ||
			userID == strings.TrimSpace(info.DirectCalleeUserID)
	}
	return userID == strings.TrimSpace(info.CreatorUserID) || slices.Contains(info.InviteeUserIDs, userID)
}

func isParticipantInRoom(ctx context.Context, rtc livekit.MeetingRTC, meetingID, userID string) (bool, error) {
	if rtc == nil || meetingID == "" || userID == "" {
		return false, nil
	}
	pIDs, err := rtc.GetParticipantUserIDs(ctx, meetingID)
	if err != nil {
		if isNotFoundError(err) {
			return false, nil
		}
		return false, err
	}
	return slices.Contains(filterNonAgentIdentities(pIDs), userID), nil
}

func (s *Service) loadRoomMetadataIfExists(ctx context.Context, meetingID string) (*dto.MeetingMetadata, bool, error) {
	if s == nil || s.rtc == nil || meetingID == "" {
		return nil, false, nil
	}
	meta, err := s.rtc.GetRoomData(ctx, meetingID)
	if err != nil {
		if isNotFoundError(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return meta, true, nil
}

func redactPasswordIfUnauthorized(detail *dto.MeetingInfoSetting, userID string) {
	if detail == nil || detail.Info == nil || detail.Info.CreatorDefinedMeeting == nil {
		return
	}
	cd := detail.Info.CreatorDefinedMeeting
	if cd.Password != "" {
		cd.HasPassword = true
	}
	creatorID := ""
	if detail.Info.SystemGenerated != nil {
		creatorID = detail.Info.SystemGenerated.CreatorUserID
	}
	hostID := cd.HostUserID
	if userID != hostID && userID != creatorID {
		cd.Password = ""
	}
}
