// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package meeting

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
	"github.com/a980374208/cohavora-server/internal/wire/meetingnotify"
)

// BookMeeting schedules a future (optionally recurring) meeting and notifies invitees.
func (s *Service) BookMeeting(ctx context.Context, req *dto.BookMeetingReq) (*dto.BookMeetingResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if req == nil || req.CreatorDefinedMeetingInfo == nil {
		return nil, errs.ErrArgs.WrapMsg("creatorDefinedMeetingInfo is required")
	}
	creatorUserID, err := resolveAuthenticatedUserID(ctx, req.CreatorUserID)
	if err != nil {
		return nil, err
	}
	if creatorUserID == "" {
		return nil, errs.ErrArgs.WrapMsg("creatorUserID is required")
	}

	var userMap map[string]*model.User
	if s.users != nil {
		u, uErr := s.lookupSingleUser(ctx, creatorUserID)
		if uErr != nil {
			return nil, uErr
		}
		userMap = map[string]*model.User{creatorUserID: u}
	}

	settingJSON, err := marshalSettingOrDefault(req.Setting)
	if err != nil {
		return nil, err
	}

	meetingID, err := s.meetings.NextMeetingID(ctx)
	if err != nil {
		return nil, errs.WrapMsg(err, "allocate meetingID failed")
	}

	invitees := cleanInvitees(req.InviteeUserIDs, creatorUserID)

	info := &model.MeetingInfo{
		MeetingID:       meetingID,
		Title:           req.CreatorDefinedMeetingInfo.Title,
		ScheduledTime:   req.CreatorDefinedMeetingInfo.ScheduledTime,
		MeetingDuration: req.CreatorDefinedMeetingInfo.MeetingDuration,
		Password:        req.CreatorDefinedMeetingInfo.Password,
		CreatorUserID:   creatorUserID,
		Status:          model.MeetingStatusScheduled,
		TimeZone:        req.CreatorDefinedMeetingInfo.TimeZone,
		Setting:         settingJSON,
		E2EERequired:    cloneBoolPtr(req.E2EERequired),
	}
	if req.RepeatInfo != nil {
		info.EndDate = req.RepeatInfo.EndDate
		info.RepeatTimes = req.RepeatInfo.RepeatTimes
		info.RepeatType = req.RepeatInfo.RepeatType
		info.UintType = req.RepeatInfo.UintType
		info.Interval = req.RepeatInfo.Interval
		if len(req.RepeatInfo.RepeatDaysOfWeek) > 0 {
			days := append([]int32(nil), req.RepeatInfo.RepeatDaysOfWeek...)
			slices.Sort(days)
			info.RepeatDayOfWeek = days
		}
	}
	if len(invitees) > 0 && s.invites == nil {
		info.InviteeUserIDs = invitees
	}

	if err := s.meetings.Create(ctx, []*model.MeetingInfo{info}); err != nil {
		return nil, err
	}

	if len(invitees) > 0 {
		if s.invites != nil {
			invResp, invErr := s.invites.SetMeetingInvitees(ctx, &dto.SetMeetingInviteesReq{
				MeetingID:      meetingID,
				OperatorUserID: creatorUserID,
				InviteeUserIDs: invitees,
				MeetingTitle:   info.Title,
				ScheduledTime:  info.ScheduledTime,
			})
			if invErr != nil {
				return nil, invErr
			}
			savedInvitees := invitees
			if invResp != nil && invResp.InviteeUserIDs != nil {
				savedInvitees = invResp.InviteeUserIDs
			}
			// Ensure persisted record holds invitees even if an injected coordinator stub omits DB writes.
			if refreshed, rErr := s.meetings.TakeWithError(ctx, meetingID); rErr == nil && refreshed != nil && len(refreshed.InviteeUserIDs) == 0 && len(savedInvitees) > 0 {
				_ = s.meetings.Update(ctx, meetingID, map[string]any{"invitee_user_ids": savedInvitees})
			}
			info.InviteeUserIDs = append([]string(nil), savedInvitees...)
		} else if s.eventHub != nil {
			for _, uid := range invitees {
				_, _ = s.eventHub.PublishDurableEvent(ctx, uid, events.TypeMeetingInvited, map[string]any{
					"meetingID":     meetingID,
					"title":         info.Title,
					"creatorUserID": creatorUserID,
					"scheduledTime": info.ScheduledTime,
				})
			}
		}
	}

	s.metrics.IncMeetingCreated()

	detail, err := s.catalog.BuildMeetingDetailWithMetadata(ctx, info, nil, userMap)
	if err != nil {
		return nil, err
	}
	return &dto.BookMeetingResp{
		Detail:       detail,
		E2EERequired: cloneBoolPtr(info.E2EERequired),
	}, nil
}

// CreateImmediateMeeting provisions a LiveKit room immediately and persists an In-Progress meeting.
func (s *Service) CreateImmediateMeeting(ctx context.Context, req *dto.CreateImmediateMeetingReq) (*dto.CreateImmediateMeetingResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	creatorUserID, err := resolveAuthenticatedUserID(ctx, req.CreatorUserID)
	if err != nil {
		return nil, err
	}
	if creatorUserID == "" {
		return nil, errs.ErrArgs.WrapMsg("creatorUserID is required")
	}

	if err := s.checkUserNotInOtherRoom(ctx, creatorUserID, ""); err != nil {
		return nil, err
	}

	var creatorUser *model.User
	var userMap map[string]*model.User
	if s.users != nil {
		creatorUser, err = s.lookupSingleUser(ctx, creatorUserID)
		if err != nil {
			return nil, err
		}
		userMap = map[string]*model.User{creatorUserID: creatorUser}
	}

	settingJSON, err := marshalSettingOrDefault(req.Setting)
	if err != nil {
		return nil, err
	}

	meetingID, err := s.meetings.NextMeetingID(ctx)
	if err != nil {
		return nil, errs.WrapMsg(err, "allocate meetingID failed")
	}

	nowSec := time.Now().Unix()
	info := &model.MeetingInfo{
		MeetingID:     meetingID,
		CreatorUserID: creatorUserID,
		Status:        model.MeetingStatusInProgress,
		StartTime:     nowSec,
		Setting:       settingJSON,
		E2EERequired:  cloneBoolPtr(req.E2EERequired),
	}
	if req.CreatorDefinedMeetingInfo != nil {
		info.Title = req.CreatorDefinedMeetingInfo.Title
		info.ScheduledTime = req.CreatorDefinedMeetingInfo.ScheduledTime
		info.MeetingDuration = req.CreatorDefinedMeetingInfo.MeetingDuration
		info.Password = req.CreatorDefinedMeetingInfo.Password
		info.TimeZone = req.CreatorDefinedMeetingInfo.TimeZone
	}

	detail, err := s.catalog.BuildMeetingDetailWithMetadata(ctx, info, nil, userMap)
	if err != nil {
		return nil, err
	}

	camEntry, micEntry := roomEntryDefaults(nil, info)
	roomMeta := &dto.MeetingMetadata{
		Detail: sanitizeDetailForRoomMetadata(detail),
		PersonalData: []*dto.PersonalData{
			{
				UserID: creatorUserID,
				PersonalSetting: &dto.PersonalMeetingSetting{
					CameraOnEntry:     camEntry,
					MicrophoneOnEntry: micEntry,
				},
			},
		},
	}

	var token, liveURL string
	if err := s.withRoomLock(ctx, meetingID, func() error {
		if cErr := s.meetings.Create(ctx, []*model.MeetingInfo{info}); cErr != nil {
			return cErr
		}
		var rErr error
		s.clearUserInMeetingIdle(ctx, creatorUserID)
		_, token, liveURL, rErr = s.rtc.CreateRoom(ctx, meetingID, creatorUserID, roomMeta, buildParticipantMetaData(creatorUser))
		if rErr != nil {
			_ = s.meetings.Delete(context.WithoutCancel(ctx), meetingID)
			return rErr
		}
		return nil
	}); err != nil {
		return nil, err
	}

	s.setUserInMeeting(ctx, creatorUserID, meetingID)
	s.bindParticipantSession(ctx, meetingID, creatorUserID, reqctx.FromContext(ctx).SessionID)
	s.metrics.IncMeetingCreated()

	return &dto.CreateImmediateMeetingResp{
		Detail: detail,
		LiveKit: &dto.LiveKit{
			Token: token,
			URL:   liveURL,
		},
		E2EERequired: cloneBoolPtr(info.E2EERequired),
	}, nil
}

// JoinMeeting validates password, lock/early-join rules, and room conflicts before issuing join credentials.
func (s *Service) JoinMeeting(ctx context.Context, req *dto.JoinMeetingReq) (*dto.JoinMeetingResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}

	info, err := s.meetings.TakeWithError(ctx, meetingID)
	if err != nil {
		return nil, err
	}
	initialStatus := info.Status
	initialScheduledTime := info.ScheduledTime
	initialRepeatTimes := info.RepeatTimes
	if info.Status == model.MeetingStatusCompleted {
		return nil, errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting has already completed")
	}
	if info.Password != "" && req.Password != info.Password {
		return nil, errs.ErrMeetingPasswordNotMatch.WrapMsg("incorrect meeting password")
	}

	if err := s.checkUserNotInOtherRoom(ctx, userID, meetingID); err != nil {
		return nil, err
	}

	var joinUser *model.User
	if s.users != nil {
		joinUser, err = s.lookupSingleUser(ctx, userID)
		if err != nil {
			return nil, err
		}
	}
	participantMeta := buildParticipantMetaData(joinUser)

	var token, liveURL string
	if err := s.withRoomLock(ctx, meetingID, func() error {
		curInfo, tErr := s.meetings.TakeWithError(ctx, meetingID)
		if tErr != nil {
			return tErr
		}
		info = curInfo
		if info.Status == model.MeetingStatusCompleted {
			return errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting has already completed")
		}
		if isRecurringMeeting(info) && (info.ScheduledTime != initialScheduledTime ||
			info.RepeatTimes != initialRepeatTimes ||
			(initialStatus == model.MeetingStatusInProgress && info.Status == model.MeetingStatusScheduled)) {
			return errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting occurrence has already ended")
		}
		if info.Password != "" && req.Password != info.Password {
			return errs.ErrMeetingPasswordNotMatch.WrapMsg("incorrect meeting password")
		}

		_, roomErr := s.rtc.RoomExists(ctx, meetingID)
		if roomErr == nil {
			metaData, err := s.rtc.GetRoomData(ctx, meetingID)
			if err != nil {
				return err
			}
			var setting *dto.MeetingSetting
			if metaData != nil && metaData.Detail != nil && metaData.Detail.Setting != nil {
				setting = metaData.Detail.Setting
			} else {
				setting, _ = parseStoredSetting(info.Setting)
			}
			if setting != nil && setting.LockMeeting {
				allowed := isCreatorHostOrCoHost(metaData, info, userID)
				if !allowed {
					inRoom, pErr := isParticipantInRoom(ctx, s.rtc, meetingID, userID)
					if pErr != nil {
						return pErr
					}
					allowed = inRoom
				}
				if !allowed {
					return errs.ErrMeetingAuthCheck.WrapMsg("meeting is locked")
				}
			}

			if metaData != nil && findPersonalData(metaData, userID) == nil {
				camEntry, micEntry := roomEntryDefaults(metaData, info)
				if upsertPersonalSetting(metaData, userID, nil, nil, camEntry, micEntry) && metaData.Detail != nil {
					metaData.Detail = sanitizeDetailForRoomMetadata(metaData.Detail)
					if uErr := s.updateRoomMetadataWithRetry(ctx, metaData); uErr != nil && !isNotFoundError(uErr) {
						return errs.WrapMsg(uErr, "sync participant room metadata failed")
					}
				}
			}

			s.clearUserInMeetingIdle(ctx, userID)
			token, liveURL, err = s.rtc.GetJoinToken(ctx, meetingID, userID, participantMeta, false)
			if err != nil {
				return err
			}
			s.bindParticipantSession(ctx, meetingID, userID, reqctx.FromContext(ctx).SessionID)
			s.setUserInMeeting(ctx, userID, meetingID)
			return nil
		}
		if !isNotFoundError(roomErr) {
			return roomErr
		}

		expectedStatus := info.Status
		if expectedStatus != model.MeetingStatusScheduled && expectedStatus != model.MeetingStatusInProgress {
			return errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting is not joinable")
		}

		setting, err := parseStoredSetting(info.Setting)
		if err != nil {
			return err
		}
		earlyAllowed := setting != nil && setting.CanParticipantJoinMeetingEarly
		if userID != info.CreatorUserID && !earlyAllowed {
			return errs.ErrMeetingAuthCheck.WrapMsg("meeting has not started yet")
		}

		nowSec := time.Now().Unix()
		startTime := info.StartTime
		if startTime <= 0 {
			startTime = nowSec
		}
		infoCopy := *info
		infoCopy.Status = model.MeetingStatusInProgress
		infoCopy.StartTime = startTime

		detail, err := s.catalog.BuildMeetingDetailWithMetadata(ctx, &infoCopy, nil, nil)
		if err != nil {
			return err
		}
		camEntry, micEntry := roomEntryDefaults(nil, &infoCopy)
		roomMeta := &dto.MeetingMetadata{
			Detail: sanitizeDetailForRoomMetadata(detail),
			PersonalData: []*dto.PersonalData{
				{
					UserID: userID,
					PersonalSetting: &dto.PersonalMeetingSetting{
						CameraOnEntry:     camEntry,
						MicrophoneOnEntry: micEntry,
					},
				},
			},
		}

		s.clearUserInMeetingIdle(ctx, userID)
		_, token, liveURL, err = s.rtc.CreateRoom(ctx, meetingID, userID, roomMeta, participantMeta)
		if err != nil {
			return err
		}

		updated, err := s.updateMeetingIfStatus(ctx, meetingID, expectedStatus, map[string]any{
			"status":     model.MeetingStatusInProgress,
			"start_time": startTime,
		})
		if err != nil {
			_ = s.rtc.CloseRoom(context.WithoutCancel(ctx), meetingID)
			return err
		}
		if !updated {
			_ = s.rtc.CloseRoom(context.WithoutCancel(ctx), meetingID)
			return errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting has already completed")
		}
		s.bindParticipantSession(ctx, meetingID, userID, reqctx.FromContext(ctx).SessionID)
		s.setUserInMeeting(ctx, userID, meetingID)
		return nil
	}); err != nil {
		return nil, err
	}

	return &dto.JoinMeetingResp{
		LiveKit: &dto.LiveKit{
			Token: token,
			URL:   liveURL,
		},
		E2EERequired: cloneBoolPtr(info.E2EERequired),
	}, nil
}

// GetMeetingToken re-issues a LiveKit join token for an already authorized or admitted participant.
func (s *Service) GetMeetingToken(ctx context.Context, req *dto.GetMeetingTokenReq) (*dto.GetMeetingTokenResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}

	info, err := s.meetings.TakeWithError(ctx, meetingID)
	if err != nil {
		return nil, err
	}
	if info.Status != model.MeetingStatusInProgress {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("meeting is not in progress")
	}
	if _, err := s.rtc.RoomExists(ctx, meetingID); err != nil {
		if isNotFoundError(err) {
			return nil, errs.ErrMeetingAuthCheck.WrapMsg("active meeting room does not exist")
		}
		return nil, err
	}

	metaData, _, metaErr := s.loadRoomMetadataIfExists(ctx, meetingID)
	if metaErr != nil {
		return nil, metaErr
	}

	authorized := isCreatorHostOrCoHost(metaData, info, userID) || isInvitee(info, userID)
	if !authorized {
		inRoom, pErr := isParticipantInRoom(ctx, s.rtc, meetingID, userID)
		if pErr != nil {
			return nil, pErr
		}
		authorized = inRoom
	}
	if !authorized {
		boundSID, sErr := s.getParticipantSession(ctx, meetingID, userID)
		if sErr == nil && boundSID != "" {
			ctxSID := strings.TrimSpace(reqctx.FromContext(ctx).SessionID)
			if ctxSID == "" || ctxSID == boundSID {
				authorized = true
			}
		}
	}
	if !authorized {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("not authorized to obtain meeting token")
	}

	var user *model.User
	if s.users != nil {
		user, err = s.lookupSingleUser(ctx, userID)
		if err != nil {
			return nil, err
		}
	}
	token, liveURL, err := s.rtc.GetJoinToken(ctx, meetingID, userID, buildParticipantMetaData(user), false)
	if err != nil {
		return nil, err
	}

	return &dto.GetMeetingTokenResp{
		MeetingID: meetingID,
		LiveKit: &dto.LiveKit{
			Token: token,
			URL:   liveURL,
		},
		E2EERequired: cloneBoolPtr(info.E2EERequired),
	}, nil
}

func meetingDetailsEqual(a, b *dto.MeetingInfoSetting) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	ab, errA := json.Marshal(sanitizeDetailForRoomMetadata(a))
	bb, errB := json.Marshal(sanitizeDetailForRoomMetadata(b))
	if errA != nil || errB != nil {
		return false
	}
	return string(ab) == string(bb)
}

func (s *Service) syncUpdatedRoomMetadata(ctx context.Context, meetingID string, target *dto.MeetingMetadata) (bool, error) {
	if target == nil || s.rtc == nil {
		return false, nil
	}
	var lastErr error
	var lastReadBackErr error
	for attempt := 0; attempt < 2; attempt++ {
		lastErr = s.rtc.UpdateMetadata(ctx, target)
		if lastErr == nil || isNotFoundError(lastErr) {
			return false, nil
		}
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		remote, rbErr := s.rtc.GetRoomData(rbCtx, meetingID)
		cancel()
		if rbErr == nil && remote != nil && meetingDetailsEqual(remote.Detail, target.Detail) {
			return false, nil
		}
		if isNotFoundError(rbErr) {
			return false, nil
		}
		lastReadBackErr = rbErr
		if attempt == 0 {
			timer := time.NewTimer(50 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				if lastReadBackErr != nil {
					logger.FromContext(ctx, s.log).Warn("meeting metadata sync failed and read-back could not confirm remote state",
						zap.Error(ctx.Err()),
						zap.NamedError("readBackErr", lastReadBackErr),
						zap.String("meetingID", meetingID),
						zap.Bool("sync_uncertain", true),
					)
					return true, ctx.Err()
				}
				return false, ctx.Err()
			case <-timer.C:
			}
		}
	}
	if lastReadBackErr != nil {
		logger.FromContext(ctx, s.log).Warn("meeting metadata sync failed and read-back could not confirm remote state",
			zap.Error(lastErr),
			zap.NamedError("readBackErr", lastReadBackErr),
			zap.String("meetingID", meetingID),
			zap.Bool("sync_uncertain", true),
		)
		return true, lastErr
	}
	return false, lastErr
}

func (s *Service) updateRoomMetadataWithRetry(ctx context.Context, meta *dto.MeetingMetadata) error {
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		err = s.rtc.UpdateMetadata(ctx, meta)
		if err == nil || isNotFoundError(err) {
			return err
		}
		if attempt == 0 {
			timer := time.NewTimer(50 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return err
}

// UpdateMeeting partially updates meeting metadata and settings while preserving unknown setting keys.
func (s *Service) UpdateMeeting(ctx context.Context, req *dto.UpdateMeetingReq) (*dto.UpdateMeetingResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	operatorID, err := resolveAuthenticatedUserID(ctx, req.UpdatingUserID)
	if err != nil {
		return nil, err
	}
	if operatorID == "" {
		return nil, errs.ErrArgs.WrapMsg("updatingUserID is required")
	}

	var (
		newlyInvited []string
		notifyTitle  string
		notifySched  int64
		notifyOwner  string
	)
	if err := s.withRoomLock(ctx, meetingID, func() error {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			return err
		}
		if info.Status == model.MeetingStatusCompleted {
			return errs.ErrMeetingAlreadyCompleted.WrapMsg("cannot update completed meeting")
		}

		metaData, roomActive, metaErr := s.loadRoomMetadataIfExists(ctx, meetingID)
		if metaErr != nil {
			return metaErr
		}
		if !isCreatorHostOrCoHost(metaData, info, operatorID) {
			return errs.ErrMeetingAuthCheck.WrapMsg("only creator, host, or co-host can update meeting")
		}
		if req.InviteeUserIDs != nil && operatorID != info.CreatorUserID {
			return errs.ErrMeetingAuthCheck.WrapMsg("only creator can manage meeting invitees")
		}

		updateFields := make(map[string]any)
		rollbackFields := make(map[string]any)
		infoCopy := *info

		if req.Title != nil {
			updateFields["title"] = req.Title.Value
			rollbackFields["title"] = info.Title
			infoCopy.Title = req.Title.Value
		}
		if req.ScheduledTime != nil {
			updateFields["scheduled_time"] = req.ScheduledTime.Value
			rollbackFields["scheduled_time"] = info.ScheduledTime
			infoCopy.ScheduledTime = req.ScheduledTime.Value
		}
		if req.MeetingDuration != nil {
			updateFields["meeting_duration"] = req.MeetingDuration.Value
			rollbackFields["meeting_duration"] = info.MeetingDuration
			infoCopy.MeetingDuration = req.MeetingDuration.Value
		}
		if req.Password != nil {
			updateFields["password"] = req.Password.Value
			rollbackFields["password"] = info.Password
			infoCopy.Password = req.Password.Value
		}
		if req.TimeZone != nil {
			updateFields["time_zone"] = req.TimeZone.Value
			rollbackFields["time_zone"] = info.TimeZone
			infoCopy.TimeZone = req.TimeZone.Value
		}
		if req.RepeatInfo != nil {
			days := append([]int32(nil), req.RepeatInfo.RepeatDaysOfWeek...)
			slices.Sort(days)
			updateFields["end_date"] = req.RepeatInfo.EndDate
			updateFields["repeat_times"] = req.RepeatInfo.RepeatTimes
			updateFields["repeat_type"] = req.RepeatInfo.RepeatType
			updateFields["uint_type"] = req.RepeatInfo.UintType
			updateFields["interval"] = req.RepeatInfo.Interval
			updateFields["repeat_day_of_week"] = days

			rollbackFields["end_date"] = info.EndDate
			rollbackFields["repeat_times"] = info.RepeatTimes
			rollbackFields["repeat_type"] = info.RepeatType
			rollbackFields["uint_type"] = info.UintType
			rollbackFields["interval"] = info.Interval
			rollbackFields["repeat_day_of_week"] = append([]int32(nil), info.RepeatDayOfWeek...)

			infoCopy.EndDate = req.RepeatInfo.EndDate
			infoCopy.RepeatTimes = req.RepeatInfo.RepeatTimes
			infoCopy.RepeatType = req.RepeatInfo.RepeatType
			infoCopy.UintType = req.RepeatInfo.UintType
			infoCopy.Interval = req.RepeatInfo.Interval
			infoCopy.RepeatDayOfWeek = days
		}

		settingPatch := []struct {
			key string
			val *dto.FlexBool
		}{
			{"canParticipantsEnableCamera", req.CanParticipantsEnableCamera},
			{"canParticipantsUnmuteMicrophone", req.CanParticipantsUnmuteMicrophone},
			{"canParticipantsShareScreen", req.CanParticipantsShareScreen},
			{"disableCameraOnJoin", req.DisableCameraOnJoin},
			{"disableMicrophoneOnJoin", req.DisableMicrophoneOnJoin},
			{"canParticipantJoinMeetingEarly", req.CanParticipantJoinMeetingEarly},
			{"lockMeeting", req.LockMeeting},
			{"audioEncouragement", req.AudioEncouragement},
			{"videoMirroring", req.VideoMirroring},
		}
		hasSettingPatch := false
		for _, p := range settingPatch {
			if p.val != nil {
				hasSettingPatch = true
				break
			}
		}
		if hasSettingPatch {
			settingMap := make(map[string]any)
			if trimmed := strings.TrimSpace(info.Setting); trimmed != "" {
				if !strings.HasPrefix(trimmed, "{") {
					return errs.WrapMsg(errs.ErrArgs, "invalid stored meeting settings JSON")
				}
				if err := json.Unmarshal([]byte(trimmed), &settingMap); err != nil {
					return errs.WrapMsg(err, "unmarshal stored meeting settings")
				}
				if settingMap == nil {
					settingMap = make(map[string]any)
				}
			}
			for _, p := range settingPatch {
				if p.val != nil {
					settingMap[p.key] = p.val.Value
				}
			}
			rawSetting, err := json.Marshal(settingMap)
			if err != nil {
				return errs.WrapMsg(err, "marshal updated meeting settings")
			}
			updateFields["setting"] = string(rawSetting)
			rollbackFields["setting"] = info.Setting
			infoCopy.Setting = string(rawSetting)
		}

		if req.InviteeUserIDs != nil {
			cleaned := cleanInvitees(req.InviteeUserIDs, infoCopy.CreatorUserID)
			updateFields["invitee_user_ids"] = cleaned
			rollbackFields["invitee_user_ids"] = append([]string(nil), info.InviteeUserIDs...)
			prevSet := make(map[string]struct{}, len(info.InviteeUserIDs))
			for _, id := range info.InviteeUserIDs {
				prevSet[id] = struct{}{}
			}
			for _, uid := range cleaned {
				if _, existed := prevSet[uid]; !existed {
					newlyInvited = append(newlyInvited, uid)
				}
			}
			infoCopy.InviteeUserIDs = cleaned
			notifyTitle = infoCopy.Title
			notifySched = infoCopy.ScheduledTime
			notifyOwner = infoCopy.CreatorUserID
		}

		var updatedMeta *dto.MeetingMetadata
		if roomActive && s.rtc != nil {
			detail, dErr := s.catalog.BuildMeetingDetailWithMetadata(ctx, &infoCopy, metaData, nil)
			if dErr != nil {
				return errs.WrapMsg(dErr, "build meeting room metadata failed")
			}
			var personal []*dto.PersonalData
			if metaData != nil {
				personal = metaData.PersonalData
			}
			updatedMeta = &dto.MeetingMetadata{
				Detail:       sanitizeDetailForRoomMetadata(detail),
				PersonalData: personal,
			}
		}

		if len(updateFields) > 0 {
			if err := s.meetings.Update(ctx, meetingID, updateFields); err != nil {
				return err
			}
		}

		if updatedMeta != nil {
			if uncertain, uErr := s.syncUpdatedRoomMetadata(ctx, meetingID, updatedMeta); uErr != nil {
				if uncertain {
					s.markMeetingMetaDirty(ctx, meetingID)
					logger.FromContext(ctx, s.log).Warn("meeting metadata sync uncertain; keeping DB update and queuing patrol reconciliation",
						zap.Error(uErr),
						zap.String("meetingID", meetingID),
					)
					return errs.WrapMsg(uErr, "sync meeting room metadata uncertain")
				}
				if len(rollbackFields) > 0 {
					if rbErr := s.meetings.Update(context.WithoutCancel(ctx), meetingID, rollbackFields); rbErr != nil {
						logger.FromContext(ctx, s.log).Error("rollback meeting DB fields after metadata sync failure failed",
							zap.Error(rbErr),
							zap.String("meetingID", meetingID),
						)
					}
				}
				return errs.WrapMsg(uErr, "sync meeting room metadata failed")
			}
			s.clearMeetingMetaDirty(ctx, meetingID)
		}
		return nil
	}); err != nil {
		return nil, err
	}

	if s.eventHub != nil && len(newlyInvited) > 0 {
		for _, uid := range newlyInvited {
			_, _ = s.eventHub.PublishDurableEvent(ctx, uid, events.TypeMeetingInvited, map[string]any{
				"meetingID":     meetingID,
				"title":         notifyTitle,
				"creatorUserID": notifyOwner,
				"scheduledTime": notifySched,
			})
		}
	}

	return &dto.UpdateMeetingResp{}, nil
}

// GetMeeting retrieves details for a single meeting while hiding unauthorized records and redacting passwords.
func (s *Service) GetMeeting(ctx context.Context, req *dto.GetMeetingReq) (*dto.GetMeetingResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}

	info, err := s.meetings.TakeCatalog(ctx, meetingID)
	if err != nil {
		return nil, err
	}

	var metaData *dto.MeetingMetadata
	if info.Status == model.MeetingStatusInProgress {
		if s.rtc == nil {
			return nil, errs.ErrInternalServer.WrapMsg("current meeting ownership is unavailable")
		}
		var roomExists bool
		var metaErr error
		metaData, roomExists, metaErr = s.loadRoomMetadataIfExists(ctx, meetingID)
		if metaErr != nil {
			return nil, errs.WrapMsg(metaErr, "current meeting ownership is unavailable")
		}
		if !roomExists || ValidateCatalogMetadata(meetingID, metaData) != nil {
			return nil, errs.ErrInternalServer.WrapMsg("current meeting ownership is unavailable")
		}
	}

	visible := isCreatorHostOrCoHost(metaData, info, userID) || isInvitee(info, userID)
	if !visible && info.Status == model.MeetingStatusInProgress && s.rtc != nil {
		inRoom, pErr := isParticipantInRoom(ctx, s.rtc, meetingID, userID)
		if pErr != nil {
			return nil, pErr
		}
		visible = inRoom
	}
	if !visible {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}

	detail, err := s.catalog.BuildMeetingDetailWithMetadata(ctx, info, metaData, nil)
	if err != nil {
		return nil, err
	}
	redactPasswordIfUnauthorized(detail, userID)

	return &dto.GetMeetingResp{MeetingDetail: detail}, nil
}

// GetMeetings lists visible meetings for userID, merging hosted live rooms, persisted records, and batch invitees.
func (s *Service) GetMeetings(ctx context.Context, req *dto.GetMeetingsReq) (*dto.GetMeetingsResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}

	statuses := cleanNonEmpty(req.Status)
	wantInProgress := len(statuses) == 0 || slices.Contains(statuses, model.MeetingStatusInProgress)
	var nonInProgressStatuses []string
	if len(statuses) == 0 {
		nonInProgressStatuses = []string{model.MeetingStatusScheduled, model.MeetingStatusCompleted}
	} else {
		for _, st := range statuses {
			if st != model.MeetingStatusInProgress {
				nonInProgressStatuses = append(nonInProgressStatuses, st)
			}
		}
	}

	byID := make(map[string]*dto.MeetingInfoSetting)
	orderedIDs := make([]string, 0)

	if wantInProgress {
		if s.catalog == nil {
			return nil, errs.ErrInternalServer.WrapMsg("meeting catalog dependencies unavailable")
		}
		hosted, err := s.catalog.GetHostedInProgressMeetings(ctx, userID)
		if err != nil {
			return nil, err
		}
		for _, d := range hosted {
			if d == nil || d.Info == nil || d.Info.SystemGenerated == nil || d.Info.SystemGenerated.MeetingID == "" {
				continue
			}
			mID := d.Info.SystemGenerated.MeetingID
			if _, exists := byID[mID]; !exists {
				orderedIDs = append(orderedIDs, mID)
			}
			byID[mID] = d
		}
	}

	if len(nonInProgressStatuses) > 0 {
		visible, err := s.meetings.FindVisibleMeetings(ctx, userID, nonInProgressStatuses)
		if err != nil {
			return nil, err
		}

		creatorIDs := make([]string, 0, len(visible))
		for _, info := range visible {
			if info != nil && info.CreatorUserID != "" {
				creatorIDs = append(creatorIDs, info.CreatorUserID)
			}
		}
		userMap, err := s.lookupUsersMap(ctx, creatorIDs)
		if err != nil {
			return nil, err
		}

		for _, info := range visible {
			if info == nil || info.MeetingID == "" || info.Status == model.MeetingStatusInProgress {
				continue
			}
			detail, err := s.catalog.BuildMeetingDetailWithMetadata(ctx, info, nil, userMap)
			if err != nil {
				return nil, err
			}
			if _, exists := byID[info.MeetingID]; !exists {
				orderedIDs = append(orderedIDs, info.MeetingID)
			}
			byID[info.MeetingID] = detail
		}
	}

	if s.invites != nil && len(orderedIDs) > 0 {
		invCtx := ctx
		if strings.TrimSpace(reqctx.FromContext(invCtx).UserID) == "" {
			rc := reqctx.FromContext(invCtx)
			rc.UserID = userID
			invCtx = reqctx.WithContext(invCtx, rc)
		}
		if batchResp, bErr := s.invites.GetMeetingInviteesBatch(invCtx, &dto.GetMeetingInviteesBatchReq{
			MeetingIDs: orderedIDs,
		}); bErr == nil && batchResp != nil && len(batchResp.Invitees) > 0 {
			for mID, invs := range batchResp.Invitees {
				if d, ok := byID[mID]; ok && d != nil && len(invs) > 0 {
					d.InviteeUserIDs = append([]string(nil), invs...)
				}
			}
		}
	}

	out := make([]*dto.MeetingInfoSetting, 0, len(orderedIDs))
	for _, mID := range orderedIDs {
		d := byID[mID]
		if d == nil {
			continue
		}
		redactPasswordIfUnauthorized(d, userID)
		out = append(out, d)
	}
	return &dto.GetMeetingsResp{MeetingDetails: out}, nil
}

// LeaveMeeting clears participant session, pending invites, presence, and removes the user from LiveKit.
func (s *Service) LeaveMeeting(ctx context.Context, req *dto.LeaveMeetingReq) (*dto.LeaveMeetingResp, error) {
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}

	s.clearParticipantSession(ctx, meetingID, userID)
	if s.invites != nil {
		_ = s.invites.CancelPendingMeetingInvite(ctx, meetingID, userID)
	}
	s.clearUserInMeeting(ctx, userID, meetingID)

	if s.rtc != nil {
		if err := s.rtc.RemoveParticipant(ctx, meetingID, userID); err != nil && !isNotFoundError(err) {
			return nil, err
		}
	}
	return &dto.LeaveMeetingResp{}, nil
}

// EndMeeting cancels or ends a meeting, requiring an explicit EndType (0=cancel, 1=end).
func (s *Service) EndMeeting(ctx context.Context, req *dto.EndMeetingReq) (*dto.EndMeetingResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	if req.EndType == nil || (req.EndType.Value != dto.MeetingEndCancel && req.EndType.Value != dto.MeetingEndNormal) {
		return nil, errs.ErrArgs.WrapMsg("endType must be 0 or 1")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}

	if err := s.withRoomLock(ctx, meetingID, func() error {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			return err
		}
		metaData, roomExists, metaErr := s.loadRoomMetadataIfExists(ctx, meetingID)
		if metaErr != nil {
			return metaErr
		}
		if !isCreatorHostOrCoHost(metaData, info, userID) {
			return errs.ErrMeetingAuthCheck.WrapMsg("only creator, host, or co-host can end meeting")
		}
		if req.EndType.Value == dto.MeetingEndNormal {
			if info.Status == model.MeetingStatusCompleted {
				if roomExists && s.rtc != nil {
					if err := s.rtc.CloseRoom(ctx, meetingID); err != nil && !isNotFoundError(err) {
						return err
					}
				}
				if s.rdb != nil {
					_ = s.rdb.Del(ctx, rediskeys.MeetingSoloSinceKey(meetingID)).Err()
				}
				s.clearMeetingMetaDirty(ctx, meetingID)
				return nil
			}
			if isRecurringMeeting(info) && info.Status == model.MeetingStatusScheduled && !roomExists {
				if s.rdb != nil {
					_ = s.rdb.Del(ctx, rediskeys.MeetingSoloSinceKey(meetingID)).Err()
				}
				s.clearMeetingMetaDirty(ctx, meetingID)
				return nil
			}
		}

		usersToClear := make(map[string]struct{})
		if info.CreatorUserID != "" {
			usersToClear[info.CreatorUserID] = struct{}{}
		}
		usersToClear[userID] = struct{}{}
		for _, inv := range info.InviteeUserIDs {
			if inv != "" {
				usersToClear[inv] = struct{}{}
			}
		}
		if metaData != nil {
			for _, pd := range metaData.PersonalData {
				if pd != nil && pd.UserID != "" {
					usersToClear[pd.UserID] = struct{}{}
				}
			}
		}
		if s.rtc != nil {
			if pIDs, pErr := s.rtc.GetParticipantUserIDs(ctx, meetingID); pErr == nil {
				for _, pid := range filterNonAgentIdentities(pIDs) {
					usersToClear[pid] = struct{}{}
				}
			}
			if err := s.rtc.CloseRoom(ctx, meetingID); err != nil && !isNotFoundError(err) {
				return err
			}
		}
		for uid := range usersToClear {
			s.clearUserInMeetingAndMarkIdle(ctx, uid, meetingID)
			s.clearParticipantSession(ctx, meetingID, uid)
		}
		if s.rdb != nil {
			_ = s.rdb.Del(ctx, rediskeys.MeetingSoloSinceKey(meetingID)).Err()
		}
		s.clearMeetingMetaDirty(ctx, meetingID)

		if req.EndType.Value == dto.MeetingEndCancel {
			return s.meetings.Delete(ctx, meetingID)
		}

		if nextScheduled, nextRepeatTimes, hasNext := nextRecurringScheduledTime(info, time.Now()); hasNext {
			fields := map[string]any{
				"status":         model.MeetingStatusScheduled,
				"scheduled_time": nextScheduled,
				"start_time":     int64(0),
			}
			if info.RepeatTimes > 0 {
				fields["repeat_times"] = nextRepeatTimes
			}
			return s.meetings.Update(ctx, meetingID, fields)
		}

		return s.meetings.Update(ctx, meetingID, map[string]any{
			"status": model.MeetingStatusCompleted,
		})
	}); err != nil {
		return nil, err
	}
	return &dto.EndMeetingResp{}, nil
}

// GetPersonalMeetingSettings retrieves a participant's personal media entry settings.
func (s *Service) GetPersonalMeetingSettings(ctx context.Context, req *dto.GetPersonalMeetingSettingsReq) (*dto.GetPersonalMeetingSettingsResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	operatorID, targetUserID, err := resolveOperatorAndTargetUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}

	info, err := s.meetings.TakeWithError(ctx, meetingID)
	if err != nil {
		return nil, err
	}
	metaData, _, metaErr := s.loadRoomMetadataIfExists(ctx, meetingID)
	if metaErr != nil {
		return nil, metaErr
	}
	if operatorID != targetUserID && !isCreatorHostOrCoHost(metaData, info, operatorID) {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("only self, host, or co-host can read personal meeting settings")
	}

	camEntry, micEntry := roomEntryDefaults(metaData, info)
	if pd := findPersonalData(metaData, targetUserID); pd != nil && pd.PersonalSetting != nil {
		camEntry = pd.PersonalSetting.CameraOnEntry
		micEntry = pd.PersonalSetting.MicrophoneOnEntry
	}
	return &dto.GetPersonalMeetingSettingsResp{
		Setting: &dto.PersonalMeetingSetting{
			CameraOnEntry:     camEntry,
			MicrophoneOnEntry: micEntry,
		},
	}, nil
}

// SetPersonalMeetingSettings updates only the specified camera and/or microphone tracks for target user.
func (s *Service) SetPersonalMeetingSettings(ctx context.Context, req *dto.SetPersonalMeetingSettingsReq) (*dto.SetPersonalMeetingSettingsResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	operatorID, targetUserID, err := resolveOperatorAndTargetUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}

	notify := false
	if err := s.withRoomLock(ctx, meetingID, func() error {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			return err
		}
		metaData, err := s.rtc.GetRoomData(ctx, meetingID)
		if err != nil {
			return err
		}
		if operatorID != targetUserID && !isCreatorHostOrCoHost(metaData, info, operatorID) {
			return errs.ErrMeetingAuthCheck.WrapMsg("only self, host, or co-host can modify personal meeting settings")
		}

		if req.CameraOnEntry == nil && req.MicrophoneOnEntry == nil {
			return nil
		}

		// Only enforce explicit mute restrictions or room policy on specified tracks; never call remote unmute
		// (enable_remote_unmute is disabled by default on LiveKit, so unmute requests rely on room notification + local consent).
		canEnableCam, canUnmuteMic := roomParticipantMediaPermissions(metaData, info)
		if req.CameraOnEntry != nil && (!req.CameraOnEntry.Value || !canEnableCam) {
			if tErr := s.rtc.ToggleMediaStream(ctx, meetingID, targetUserID, livekit.VideoTrack, true); tErr != nil && !isNotFoundError(tErr) {
				return tErr
			}
		}
		if req.MicrophoneOnEntry != nil && (!req.MicrophoneOnEntry.Value || !canUnmuteMic) {
			if tErr := s.rtc.ToggleMediaStream(ctx, meetingID, targetUserID, livekit.AudioTrack, true); tErr != nil && !isNotFoundError(tErr) {
				return tErr
			}
		}

		defaultCam, defaultMic := roomEntryDefaults(metaData, info)
		if upsertPersonalSetting(metaData, targetUserID, req.CameraOnEntry, req.MicrophoneOnEntry, defaultCam, defaultMic) {
			metaData.Detail = sanitizeDetailForRoomMetadata(metaData.Detail)
			if uErr := s.rtc.UpdateMetadata(ctx, metaData); uErr != nil {
				return uErr
			}
		}
		notify = operatorID != targetUserID
		return nil
	}); err != nil {
		return nil, err
	}

	if notify {
		s.sendPersonalStreamOperateNotify(ctx, meetingID, operatorID, targetUserID, req.CameraOnEntry, req.MicrophoneOnEntry)
	}

	return &dto.SetPersonalMeetingSettingsResp{}, nil
}

// OperateRoomAllStream toggles only the explicitly specified camera/microphone tracks across room participants.
func (s *Service) OperateRoomAllStream(ctx context.Context, req *dto.OperateRoomAllStreamReq) (*dto.OperateRoomAllStreamResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	operatorID, err := resolveAuthenticatedUserID(ctx, req.OperatorUserID)
	if err != nil {
		return nil, err
	}
	if operatorID == "" {
		return nil, errs.ErrArgs.WrapMsg("operatorUserID is required")
	}

	resp := &dto.OperateRoomAllStreamResp{}
	var targetIDs []string
	if err := s.withRoomLock(ctx, meetingID, func() error {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			return err
		}
		metaData, err := s.rtc.GetRoomData(ctx, meetingID)
		if err != nil {
			return err
		}
		if !isCreatorHostOrCoHost(metaData, info, operatorID) {
			return errs.ErrMeetingAuthCheck.WrapMsg("only host or co-host can operate all room streams")
		}

		if req.CameraOnEntry == nil && req.MicrophoneOnEntry == nil {
			return nil
		}

		allParticipantIDs, err := s.rtc.GetParticipantUserIDs(ctx, meetingID)
		if err != nil {
			return err
		}

		targetIDs = make([]string, 0, len(allParticipantIDs))
		for _, uid := range filterNonAgentIdentities(allParticipantIDs) {
			if uid == operatorID {
				continue
			}
			targetIDs = append(targetIDs, uid)
		}

		defaultCam, defaultMic := roomEntryDefaults(metaData, info)
		canEnableCam, canUnmuteMic := roomParticipantMediaPermissions(metaData, info)
		metaChanged := false
		for _, uid := range targetIDs {
			var notExist, failed bool
			if req.CameraOnEntry != nil && (!req.CameraOnEntry.Value || !canEnableCam) {
				if tErr := s.rtc.ToggleMediaStream(ctx, meetingID, uid, livekit.VideoTrack, true); tErr != nil {
					if isNotFoundError(tErr) {
						notExist = true
					} else {
						failed = true
					}
				}
			}
			if req.MicrophoneOnEntry != nil && (!req.MicrophoneOnEntry.Value || !canUnmuteMic) {
				if tErr := s.rtc.ToggleMediaStream(ctx, meetingID, uid, livekit.AudioTrack, true); tErr != nil {
					if isNotFoundError(tErr) {
						notExist = true
					} else {
						failed = true
					}
				}
			}
			if failed {
				resp.FailedUserIDList = append(resp.FailedUserIDList, uid)
			} else if notExist {
				resp.StreamNotExistUserIDList = append(resp.StreamNotExistUserIDList, uid)
			}

			if upsertPersonalSetting(metaData, uid, req.CameraOnEntry, req.MicrophoneOnEntry, defaultCam, defaultMic) {
				metaChanged = true
			}
		}

		if metaChanged {
			metaData.Detail = sanitizeDetailForRoomMetadata(metaData.Detail)
			if uErr := s.rtc.UpdateMetadata(ctx, metaData); uErr != nil {
				return uErr
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	if len(targetIDs) > 0 {
		s.sendBatchStreamOperateNotify(ctx, meetingID, operatorID, targetIDs, req.CameraOnEntry, req.MicrophoneOnEntry)
	}

	return resp, nil
}

// ModifyMeetingParticipantNickName updates a participant's nickname in LiveKit participant metadata.
func (s *Service) ModifyMeetingParticipantNickName(ctx context.Context, req *dto.ModifyMeetingParticipantNickNameReq) (*dto.ModifyMeetingParticipantNickNameResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	operatorID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	targetID := strings.TrimSpace(req.ParticipantUserID)
	nickname := strings.TrimSpace(req.Nickname)
	if operatorID == "" || targetID == "" || nickname == "" {
		return nil, errs.ErrArgs.WrapMsg("userID, participantUserID, and non-empty nickname are required")
	}

	info, err := s.meetings.TakeWithError(ctx, meetingID)
	if err != nil {
		return nil, err
	}
	metaData, err := s.rtc.GetRoomData(ctx, meetingID)
	if err != nil {
		return nil, err
	}
	if operatorID != targetID && !isCreatorHostOrCoHost(metaData, info, operatorID) {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("only self, host, or co-host can modify participant nickname")
	}

	pMeta, err := s.rtc.GetParticipantMetaData(ctx, meetingID, targetID)
	if err != nil {
		return nil, err
	}
	if pMeta == nil {
		pMeta = &dto.ParticipantMetaData{}
	}
	if pMeta.UserInfo == nil {
		pMeta.UserInfo = &dto.UserInfo{UserID: targetID}
	}
	if pMeta.UserInfo.UserID == "" {
		pMeta.UserInfo.UserID = targetID
	}
	pMeta.UserInfo.Nickname = nickname

	if err := s.rtc.UpdateParticipantData(ctx, pMeta, meetingID, targetID); err != nil {
		return nil, err
	}
	return &dto.ModifyMeetingParticipantNickNameResp{}, nil
}

// RemoveMeetingParticipants revokes signaling admission, notifies, and removes participants from a room.
func (s *Service) RemoveMeetingParticipants(ctx context.Context, req *dto.RemoveMeetingParticipantsReq) (*dto.RemoveMeetingParticipantsResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	operatorID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if operatorID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	targets := cleanNonEmpty(req.ParticipantUserIDs)
	if len(targets) == 0 {
		return nil, errs.ErrArgs.WrapMsg("participantUserIDs is required")
	}

	resp := &dto.RemoveMeetingParticipantsResp{}
	if err := s.withRoomLock(ctx, meetingID, func() error {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			return err
		}
		metaData, err := s.rtc.GetRoomData(ctx, meetingID)
		if err != nil {
			return err
		}
		if !isCreatorHostOrCoHost(metaData, info, operatorID) {
			return errs.ErrMeetingAuthCheck.WrapMsg("only host or co-host can remove participants")
		}

		creatorID, hostID, _ := resolveHostIDs(metaData, info)
		userMap, _ := s.lookupUsersMap(ctx, targets)

		removedSet := make(map[string]struct{})
		for _, uid := range targets {
			if uid == operatorID || ((uid == hostID || uid == creatorID) && operatorID != hostID && operatorID != creatorID) {
				resp.FailedUserIDList = append(resp.FailedUserIDList, uid)
				continue
			}

			nick := uid
			if u := userMap[uid]; u != nil && u.Nickname != "" {
				nick = u.Nickname
			} else if pMeta, pErr := s.rtc.GetParticipantMetaData(ctx, meetingID, uid); pErr == nil && pMeta != nil && pMeta.UserInfo != nil && pMeta.UserInfo.Nickname != "" {
				nick = pMeta.UserInfo.Nickname
			}

			s.sendKickOffNotify(ctx, meetingID, operatorID, uid, nick, nil, "Removed by host")

			var kickErr error
			if s.admission != nil {
				kickErr = s.admission.KickParticipant(ctx, meetingID, uid)
			} else {
				kickErr = s.rtc.RemoveParticipant(ctx, meetingID, uid)
			}
			if kickErr != nil {
				resp.FailedUserIDList = append(resp.FailedUserIDList, uid)
				continue
			}

			resp.SuccessUserIDList = append(resp.SuccessUserIDList, uid)
			removedSet[uid] = struct{}{}
			s.clearParticipantSession(ctx, meetingID, uid)
			if s.invites != nil {
				_ = s.invites.CancelPendingMeetingInvite(ctx, meetingID, uid)
			}
			s.clearUserInMeeting(ctx, uid, meetingID)
		}

		if len(removedSet) > 0 && metaData != nil && metaData.Detail != nil && metaData.Detail.Info != nil &&
			metaData.Detail.Info.CreatorDefinedMeeting != nil && len(metaData.Detail.Info.CreatorDefinedMeeting.CoHostUserID) > 0 {
			orig := metaData.Detail.Info.CreatorDefinedMeeting.CoHostUserID
			kept := make([]string, 0, len(orig))
			for _, id := range orig {
				if _, removed := removedSet[id]; !removed {
					kept = append(kept, id)
				}
			}
			if len(kept) != len(orig) {
				metaData.Detail.Info.CreatorDefinedMeeting.CoHostUserID = kept
				metaData.Detail = sanitizeDetailForRoomMetadata(metaData.Detail)
				if uErr := s.updateRoomMetadataWithRetry(ctx, metaData); uErr != nil && !isNotFoundError(uErr) {
					logger.FromContext(ctx, s.log).Error("sync co-host removal to room metadata failed",
						zap.Error(uErr),
						zap.String("meetingID", meetingID),
					)
				}
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	return resp, nil
}

// SetMeetingHostInfo transfers host ownership and/or updates co-hosts, emitting MeetingHostData events.
func (s *Service) SetMeetingHostInfo(ctx context.Context, req *dto.SetMeetingHostInfoReq) (*dto.SetMeetingHostInfoResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.MeetingID) == "" {
		return nil, errs.ErrArgs.WrapMsg("meetingID is required")
	}
	meetingID := strings.TrimSpace(req.MeetingID)
	operatorID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if operatorID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}

	var (
		operatorNickname string
		transferredHost  string
		prevCoHosts      []string
		newCoHosts       []string
		coHostsUpdated   bool
	)
	if err := s.withRoomLock(ctx, meetingID, func() error {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			return err
		}
		metaData, err := s.rtc.GetRoomData(ctx, meetingID)
		if err != nil {
			return err
		}
		if !isCurrentHost(metaData, info, operatorID) {
			return errs.ErrMeetingAuthCheck.WrapMsg("only current host can transfer host or manage co-hosts")
		}

		if metaData == nil {
			metaData = &dto.MeetingMetadata{}
		}
		if metaData.Detail == nil {
			metaData.Detail = &dto.MeetingInfoSetting{}
		}
		if metaData.Detail.Info == nil {
			metaData.Detail.Info = &dto.MeetingInfo{}
		}
		if metaData.Detail.Info.SystemGenerated == nil {
			metaData.Detail.Info.SystemGenerated = &dto.SystemGeneratedMeetingInfo{
				MeetingID:     meetingID,
				CreatorUserID: info.CreatorUserID,
				Status:        info.Status,
				StartTime:     info.StartTime,
			}
		}
		if metaData.Detail.Info.CreatorDefinedMeeting == nil {
			metaData.Detail.Info.CreatorDefinedMeeting = &dto.CreatorDefinedMeetingInfo{
				Title:           info.Title,
				ScheduledTime:   info.ScheduledTime,
				MeetingDuration: info.MeetingDuration,
				TimeZone:        info.TimeZone,
				HostUserID:      info.CreatorUserID,
			}
		}

		cd := metaData.Detail.Info.CreatorDefinedMeeting
		var prevHost string
		_, prevHost, prevCoHosts = resolveHostIDs(metaData, info)

		operatorNickname = operatorID
		if uMap, uErr := s.lookupUsersMap(ctx, []string{operatorID}); uErr == nil {
			if u := uMap[operatorID]; u != nil && u.Nickname != "" {
				operatorNickname = u.Nickname
			}
		}
		if operatorNickname == operatorID {
			if pMeta, pErr := s.rtc.GetParticipantMetaData(ctx, meetingID, operatorID); pErr == nil && pMeta != nil && pMeta.UserInfo != nil && pMeta.UserInfo.Nickname != "" {
				operatorNickname = pMeta.UserInfo.Nickname
			}
		}

		if req.HostUserID != nil {
			candidate := strings.TrimSpace(req.HostUserID.Value)
			if candidate != "" && candidate != prevHost {
				transferredHost = candidate
				cd.HostUserID = candidate
			}
		}

		effectiveHost := cd.HostUserID
		if effectiveHost == "" {
			effectiveHost = prevHost
			cd.HostUserID = effectiveHost
		}

		coHostsUpdated = req.CoHostUserIDs != nil
		if coHostsUpdated {
			for _, id := range cleanNonEmpty(req.CoHostUserIDs) {
				if id == effectiveHost {
					continue
				}
				newCoHosts = append(newCoHosts, id)
			}
			cd.CoHostUserID = newCoHosts
		} else if transferredHost != "" && len(cd.CoHostUserID) > 0 {
			filtered := make([]string, 0, len(cd.CoHostUserID))
			for _, id := range cd.CoHostUserID {
				if id != transferredHost {
					filtered = append(filtered, id)
				}
			}
			cd.CoHostUserID = filtered
			newCoHosts = filtered
		} else {
			newCoHosts = append([]string(nil), cd.CoHostUserID...)
		}

		metaData.Detail = sanitizeDetailForRoomMetadata(metaData.Detail)
		return s.rtc.UpdateMetadata(ctx, metaData)
	}); err != nil {
		return nil, err
	}

	if transferredHost != "" {
		s.sendMeetingHostNotify(ctx, meetingID, operatorID, operatorNickname, transferredHost, "host")
	}
	if coHostsUpdated {
		prevSet := make(map[string]struct{}, len(prevCoHosts))
		for _, id := range prevCoHosts {
			prevSet[id] = struct{}{}
		}
		newSet := make(map[string]struct{}, len(newCoHosts))
		for _, id := range newCoHosts {
			newSet[id] = struct{}{}
			if _, existed := prevSet[id]; !existed {
				s.sendMeetingHostNotify(ctx, meetingID, operatorID, operatorNickname, id, "coHost")
			}
		}
		for _, id := range prevCoHosts {
			if _, kept := newSet[id]; !kept && id != transferredHost {
				s.sendMeetingHostNotify(ctx, meetingID, operatorID, operatorNickname, id, "cancelCoHost")
			}
		}
	}

	return &dto.SetMeetingHostInfoResp{}, nil
}

// CleanPreviousMeetings evicts a user from active rooms (session-scoped when provided) and clears push tokens.
func (s *Service) CleanPreviousMeetings(ctx context.Context, req *dto.CleanPreviousMeetingsReq) error {
	if s == nil {
		return nil
	}
	if req == nil || strings.TrimSpace(req.UserID) == "" {
		return errs.ErrArgs.WrapMsg("userID is required")
	}
	userID := strings.TrimSpace(req.UserID)

	var targetSessionIDs []string
	if s.targetSessionIDsFn != nil {
		targetSessionIDs = cleanNonEmpty(s.targetSessionIDsFn(ctx))
	}
	var targetDeviceIDs []string
	if s.targetDeviceIDsFn != nil {
		targetDeviceIDs = cleanNonEmpty(s.targetDeviceIDsFn(ctx))
	}

	sessionScoped := len(targetSessionIDs) > 0
	unbounded := len(targetSessionIDs) == 0 && len(targetDeviceIDs) == 0
	targetSessionSet := make(map[string]struct{}, len(targetSessionIDs))
	for _, sid := range targetSessionIDs {
		targetSessionSet[sid] = struct{}{}
	}

	if s.invites != nil {
		if len(targetDeviceIDs) > 0 {
			s.invites.ClearUserDevicePushTokens(ctx, userID, targetDeviceIDs)
		} else if unbounded {
			s.invites.ClearUserPushTokens(ctx, userID)
		}
	}

	nickname := userID
	if uMap, err := s.lookupUsersMap(ctx, []string{userID}); err == nil {
		if u := uMap[userID]; u != nil && u.Nickname != "" {
			nickname = u.Nickname
		}
	}

	if s.rtc != nil {
		rooms, err := s.rtc.GetAllRooms(ctx)
		if err != nil {
			logger.FromContext(ctx, s.log).Warn("list rooms during CleanPreviousMeetings failed", zap.Error(err), zap.String("userID", userID))
			return err
		}
		for _, room := range rooms {
			if room == nil || room.GetName() == "" {
				continue
			}
			meetingID := room.GetName()
			pIDs, pErr := s.rtc.GetParticipantUserIDs(ctx, meetingID)
			if pErr != nil {
				if isNotFoundError(pErr) {
					continue
				}
				return pErr
			}
			if !slices.Contains(filterNonAgentIdentities(pIDs), userID) {
				continue
			}

			if sessionScoped {
				boundSID, sErr := s.getParticipantSession(ctx, meetingID, userID)
				if sErr != nil || boundSID == "" {
					continue
				}
				if _, matched := targetSessionSet[boundSID]; !matched {
					continue
				}
			}

			reasonCode := meetingnotify.KickOffReason(req.ReasonCode)
			s.sendKickOffNotify(ctx, meetingID, userID, userID, nickname, &reasonCode, req.Reason)

			if s.admission != nil {
				_ = s.admission.KickParticipant(ctx, meetingID, userID)
			} else {
				_ = s.rtc.RemoveParticipant(ctx, meetingID, userID)
			}

			s.clearParticipantSession(ctx, meetingID, userID)
			s.clearUserInMeeting(ctx, userID, meetingID)
			if s.invites != nil {
				_ = s.invites.CancelPendingMeetingInvite(ctx, meetingID, userID)
			}
		}
	}

	if unbounded {
		s.clearUserInMeeting(ctx, userID, "")
	}

	return nil
}

func isRecurringMeeting(info *model.MeetingInfo) bool {
	if info == nil {
		return false
	}
	rt := strings.TrimSpace(info.RepeatType)
	return rt != "" && !strings.EqualFold(rt, "None")
}

func nextRecurringScheduledTime(info *model.MeetingInfo, now time.Time) (nextUnix int64, nextRepeatTimes int32, hasNext bool) {
	if !isRecurringMeeting(info) {
		return 0, 0, false
	}
	repeatType := strings.TrimSpace(info.RepeatType)
	if info.EndDate <= 0 && info.RepeatTimes <= 0 {
		return 0, 0, false
	}
	if info.RepeatTimes == 1 && info.EndDate <= 0 {
		return 0, 0, false
	}

	loc := time.UTC
	if tz := strings.TrimSpace(info.TimeZone); tz != "" {
		if loaded, err := time.LoadLocation(tz); err == nil {
			loc = loaded
		}
	}

	baseUnix := info.ScheduledTime
	if baseUnix <= 0 {
		baseUnix = info.StartTime
	}
	if baseUnix <= 0 {
		baseUnix = now.Unix()
	}
	cur := time.Unix(baseUnix, 0).In(loc)

	var next time.Time
	switch repeatType {
	case "Daily":
		next = cur.AddDate(0, 0, 1)
	case "Weekly":
		next = cur.AddDate(0, 0, 7)
	case "WeekDay":
		next = cur.AddDate(0, 0, 1)
		for next.Weekday() == time.Saturday || next.Weekday() == time.Sunday {
			next = next.AddDate(0, 0, 1)
		}
	case "Monthly":
		next = addMonthsClamped(cur, 1)
	case "Custom":
		iv := int(info.Interval)
		if iv <= 0 {
			iv = 1
		}
		switch info.UintType {
		case "Day":
			next = cur.AddDate(0, 0, iv)
		case "Week":
			next = nextCustomWeekly(cur, iv, info.RepeatDayOfWeek)
		case "Month":
			next = addMonthsClamped(cur, iv)
		default:
			return 0, 0, false
		}
	default:
		return 0, 0, false
	}

	nextSec := next.Unix()
	if info.EndDate > 0 && nextSec > info.EndDate {
		return 0, 0, false
	}
	if info.RepeatTimes > 0 {
		rem := info.RepeatTimes - 1
		if rem <= 0 {
			return 0, 0, false
		}
		return nextSec, rem, true
	}
	return nextSec, 0, true
}

func addMonthsClamped(t time.Time, months int) time.Time {
	year, month, day := t.Date()
	hour, min, sec := t.Clock()
	targetMonthFirst := time.Date(year, month+time.Month(months), 1, hour, min, sec, t.Nanosecond(), t.Location())
	lastDay := time.Date(targetMonthFirst.Year(), targetMonthFirst.Month()+1, 0, 0, 0, 0, 0, t.Location()).Day()
	if day > lastDay {
		day = lastDay
	}
	return time.Date(targetMonthFirst.Year(), targetMonthFirst.Month(), day, hour, min, sec, t.Nanosecond(), t.Location())
}

func nextCustomWeekly(cur time.Time, intervalWeeks int, daysOfWeek []int32) time.Time {
	if len(daysOfWeek) == 0 {
		return cur.AddDate(0, 0, 7*intervalWeeks)
	}
	sorted := make([]int, 0, len(daysOfWeek))
	for _, d := range daysOfWeek {
		if d >= 0 && d <= 6 {
			sorted = append(sorted, int(d))
		}
	}
	if len(sorted) == 0 {
		return cur.AddDate(0, 0, 7*intervalWeeks)
	}
	slices.Sort(sorted)

	curDay := int(cur.Weekday())
	for _, d := range sorted {
		if d > curDay {
			return cur.AddDate(0, 0, d-curDay)
		}
	}
	firstDay := sorted[0]
	daysUntilNextWeek := 7*intervalWeeks - curDay + firstDay
	return cur.AddDate(0, 0, daysUntilNextWeek)
}
