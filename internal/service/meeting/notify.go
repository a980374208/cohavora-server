// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package meeting

import (
	"context"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/wire/meetingnotify"
)

func buildUserOperationData(userID string, cam, mic *dto.FlexBool) *meetingnotify.UserOperationData {
	op := &meetingnotify.UserOperationData{
		UserID: userID,
	}
	if cam != nil {
		op.CameraOnEntry = &meetingnotify.BoolValue{Value: cam.Value}
	}
	if mic != nil {
		op.MicrophoneOnEntry = &meetingnotify.BoolValue{Value: mic.Value}
	}
	return op
}

func (s *Service) sendPersonalStreamOperateNotify(ctx context.Context, meetingID, operatorID, targetUserID string, cam, mic *dto.FlexBool) {
	if s == nil || s.rtc == nil || meetingID == "" || targetUserID == "" || operatorID == targetUserID {
		return
	}
	if cam == nil && mic == nil {
		return
	}
	targets := []string{targetUserID}
	notify := &meetingnotify.NotifyMeetingData{
		OperatorUserID: operatorID,
		MessageType: &meetingnotify.NotifyMeetingData_StreamOperateData{
			StreamOperateData: &meetingnotify.StreamOperateData{
				Operation: []*meetingnotify.UserOperationData{
					buildUserOperationData(targetUserID, cam, mic),
				},
			},
		},
	}
	if err := s.rtc.SendRoomData(ctx, meetingID, &targets, notify); err != nil {
		logger.FromContext(ctx, s.log).Warn("send personal stream operate notify failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("targetUserID", targetUserID),
		)
	}
}

func (s *Service) sendBatchStreamOperateNotify(ctx context.Context, meetingID, operatorID string, targetUserIDs []string, cam, mic *dto.FlexBool) {
	if s == nil || s.rtc == nil || meetingID == "" || len(targetUserIDs) == 0 {
		return
	}
	if cam == nil && mic == nil {
		return
	}
	ops := make([]*meetingnotify.UserOperationData, 0, len(targetUserIDs))
	for _, uid := range targetUserIDs {
		ops = append(ops, buildUserOperationData(uid, cam, mic))
	}
	targets := append([]string(nil), targetUserIDs...)
	notify := &meetingnotify.NotifyMeetingData{
		OperatorUserID: operatorID,
		MessageType: &meetingnotify.NotifyMeetingData_StreamOperateData{
			StreamOperateData: &meetingnotify.StreamOperateData{
				Operation: ops,
			},
		},
	}
	if err := s.rtc.SendRoomData(ctx, meetingID, &targets, notify); err != nil {
		logger.FromContext(ctx, s.log).Warn("send batch stream operate notify failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.Int("targetCount", len(targets)),
		)
	}
}

func (s *Service) sendMeetingHostNotify(ctx context.Context, meetingID, operatorID, operatorNickname, targetUserID, hostType string) {
	if s == nil || s.rtc == nil || meetingID == "" || targetUserID == "" || hostType == "" {
		return
	}
	notify := &meetingnotify.NotifyMeetingData{
		OperatorUserID: operatorID,
		MessageType: &meetingnotify.NotifyMeetingData_MeetingHostData{
			MeetingHostData: &meetingnotify.MeetingHostData{
				OperatorNickname: operatorNickname,
				UserID:           targetUserID,
				HostType:         hostType,
			},
		},
	}
	if err := s.rtc.SendRoomData(ctx, meetingID, nil, notify); err != nil {
		logger.FromContext(ctx, s.log).Warn("send meeting host notify failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("targetUserID", targetUserID),
			zap.String("hostType", hostType),
		)
	}
}

func (s *Service) sendKickOffNotify(ctx context.Context, meetingID, operatorID, targetUserID, nickname string, reasonCode *meetingnotify.KickOffReason, reason string) {
	if s == nil || s.rtc == nil || meetingID == "" || targetUserID == "" {
		return
	}
	targets := []string{targetUserID}
	notify := &meetingnotify.NotifyMeetingData{
		OperatorUserID: operatorID,
		MessageType: &meetingnotify.NotifyMeetingData_KickOffMeetingData{
			KickOffMeetingData: &meetingnotify.KickOffMeetingData{
				UserID:     targetUserID,
				Nickname:   nickname,
				ReasonCode: reasonCode,
				Reason:     reason,
			},
		},
	}
	if err := s.rtc.SendRoomData(ctx, meetingID, &targets, notify); err != nil {
		logger.FromContext(ctx, s.log).Debug("send kickoff room notify failed",
			zap.Error(err),
			zap.String("meetingID", meetingID),
			zap.String("targetUserID", targetUserID),
		)
	}
}
