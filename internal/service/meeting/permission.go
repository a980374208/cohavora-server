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
	creatorID := ""
	if detail.Info.SystemGenerated != nil {
		creatorID = detail.Info.SystemGenerated.CreatorUserID
	}
	hostID := detail.Info.CreatorDefinedMeeting.HostUserID
	if userID != hostID && userID != creatorID {
		detail.Info.CreatorDefinedMeeting.Password = ""
	}
}
