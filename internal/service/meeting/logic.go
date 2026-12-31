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
	if reqctx.FromContext(ctx).IsGuest || model.IsGuestUserID(creatorUserID) {
		return nil, errs.ErrNoPermission.WrapMsg("guest session cannot schedule meetings")
	}

	var userMap map[string]*model.User
	if s.users != nil {
		u, uErr := s.lookupSingleUser(ctx, creatorUserID)
		if uErr != nil {
			return nil, uErr
		}
		userMap = map[string]*model.User{creatorUserID: u}
	}

	if err := validateMeetingPassword(req.CreatorDefinedMeetingInfo.Password); err != nil {
		return nil, err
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
	rollbackBookedMeeting := func() {
		compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if delErr := s.meetings.Delete(compCtx, meetingID); delErr != nil && !isNotFoundError(delErr) {
			logger.FromContext(ctx, s.log).Error("compensate delete booked meeting after setup failure failed",
				zap.Error(delErr),
				zap.String("meetingID", meetingID),
			)
		}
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
				rollbackBookedMeeting()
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

	detail, err := s.catalog.BuildMeetingDetailWithMetadata(ctx, info, nil, userMap)
	if err != nil {
		rollbackBookedMeeting()
		return nil, err
	}
	s.metrics.IncMeetingCreated()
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
	creatorNickname := ""
	if creatorUser != nil {
		creatorNickname = strings.TrimSpace(creatorUser.Nickname)
	}
	info := &model.MeetingInfo{
		MeetingID:       meetingID,
		CreatorUserID:   creatorUserID,
		CreatorNickname: creatorNickname,
		Status:          model.MeetingStatusInProgress,
		StartTime:       nowSec,
		Setting:         settingJSON,
		E2EERequired:    cloneBoolPtr(req.E2EERequired),
	}
	if req.CreatorDefinedMeetingInfo != nil {
		if err := validateMeetingPassword(req.CreatorDefinedMeetingInfo.Password); err != nil {
			return nil, err
		}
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
	if err := s.withUserJoinLocks(ctx, []string{creatorUserID}, func(lockCtx context.Context) error {
		if err := s.checkUserNotInOtherRoom(lockCtx, creatorUserID, ""); err != nil {
			return err
		}
		if err := s.withRoomLock(lockCtx, meetingID, func() error {
			if cErr := s.meetings.Create(lockCtx, []*model.MeetingInfo{info}); cErr != nil {
				return cErr
			}
			var rErr error
			s.clearUserInMeetingIdle(lockCtx, creatorUserID)
			_, token, liveURL, rErr = s.rtc.CreateRoomWithGrant(
				lockCtx,
				meetingID,
				creatorUserID,
				roomMeta,
				buildParticipantMetaData(creatorUser),
				livekit.FullMediaPublishGrant(),
			)
			if rErr != nil {
				_ = s.meetings.Delete(context.WithoutCancel(lockCtx), meetingID)
				return rErr
			}
			if bErr := s.bindParticipantSessionRequired(lockCtx, meetingID, creatorUserID, reqctx.FromContext(lockCtx).SessionID); bErr != nil {
				compCtx := context.WithoutCancel(lockCtx)
				s.clearParticipantSession(compCtx, meetingID, creatorUserID)
				_ = s.rtc.CloseRoom(compCtx, meetingID)
				_ = s.meetings.Delete(compCtx, meetingID)
				return bErr
			}
			return nil
		}); err != nil {
			return err
		}
		s.setUserInMeeting(lockCtx, creatorUserID, meetingID)
		return nil
	}); err != nil {
		return nil, err
	}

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

// CreateDirectCallMeeting atomically persists a 1v1 direct_call room with immutable peer identities,
// creates the LiveKit room, issues both caller and callee join tokens, reliably binds both sessions,
// and only publishes in-meeting presence after all steps succeed (compensating on any failure).
func (s *Service) CreateDirectCallMeeting(ctx context.Context, req *dto.CreateDirectCallMeetingReq) (*dto.CreateDirectCallMeetingResp, error) {
	if err := s.ensureMeetings(); err != nil {
		return nil, err
	}
	if err := s.ensureRTC(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	callerID := strings.TrimSpace(req.CallerUserID)
	calleeID := strings.TrimSpace(req.CalleeUserID)
	if callerID == "" || calleeID == "" || callerID == calleeID {
		return nil, errs.ErrArgs.WrapMsg("valid distinct callerUserID and calleeUserID are required")
	}

	var callerUser, calleeUser *model.User
	var userMap map[string]*model.User
	if s.users != nil {
		loaded, err := s.lookupUsersMap(ctx, []string{callerID, calleeID})
		if err != nil {
			return nil, err
		}
		callerUser = loaded[callerID]
		calleeUser = loaded[calleeID]
		if callerUser == nil || calleeUser == nil {
			return nil, errs.ErrUserIDNotFound.WrapMsg("direct call participant user not found")
		}
		userMap = loaded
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
	schedSec := req.ScheduledTime
	if schedSec <= 0 {
		schedSec = nowSec
	}
	durSec := req.MeetingDuration
	if durSec <= 0 {
		durSec = 3600
	}
	info := &model.MeetingInfo{
		MeetingID:          meetingID,
		MeetingType:        model.MeetingTypeDirectCall,
		DirectCallID:       strings.TrimSpace(req.CallID),
		DirectCallerUserID: callerID,
		DirectCalleeUserID: calleeID,
		CreatorUserID:      callerID,
		InviteeUserIDs:     []string{calleeID},
		Title:              req.Title,
		ScheduledTime:      schedSec,
		MeetingDuration:    durSec,
		Status:             model.MeetingStatusInProgress,
		StartTime:          nowSec,
		Setting:            settingJSON,
		E2EERequired:       cloneBoolPtr(req.E2EERequired),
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
				UserID: callerID,
				PersonalSetting: &dto.PersonalMeetingSetting{
					CameraOnEntry:     camEntry,
					MicrophoneOnEntry: micEntry,
				},
			},
			{
				UserID: calleeID,
				PersonalSetting: &dto.PersonalMeetingSetting{
					CameraOnEntry:     camEntry,
					MicrophoneOnEntry: micEntry,
				},
			},
		},
	}

	callerSID := strings.TrimSpace(req.CallerSessionID)
	calleeSID := strings.TrimSpace(req.CalleeSessionID)
	var callerToken, callerURL, calleeToken, calleeURL string

	compensate := func(closeRoom bool) {
		compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if closeRoom {
			_ = s.rtc.CloseRoom(compCtx, meetingID)
		}
		s.clearParticipantSession(compCtx, meetingID, callerID)
		s.clearParticipantSession(compCtx, meetingID, calleeID)
		_ = s.meetings.Delete(compCtx, meetingID)
	}

	if err := s.withUserJoinLocks(ctx, []string{callerID, calleeID}, func(lockCtx context.Context) error {
		if err := s.checkUsersNotInOtherRoom(lockCtx, []string{callerID, calleeID}, ""); err != nil {
			return err
		}
		if err := s.withRoomLock(lockCtx, meetingID, func() error {
			if cErr := s.meetings.Create(lockCtx, []*model.MeetingInfo{info}); cErr != nil {
				return cErr
			}
			var rErr error
			_, callerToken, callerURL, rErr = s.rtc.CreateRoomWithGrant(
				lockCtx,
				meetingID,
				callerID,
				roomMeta,
				buildParticipantMetaData(callerUser),
				livekit.FullMediaPublishGrant(),
			)
			if rErr != nil {
				compensate(false)
				return rErr
			}
			var tErr error
			calleeToken, calleeURL, tErr = s.rtc.GetJoinTokenWithGrant(
				lockCtx,
				meetingID,
				calleeID,
				buildParticipantMetaData(calleeUser),
				livekit.FullMediaPublishGrant(),
			)
			if tErr != nil {
				compensate(true)
				return tErr
			}
			if callerSID != "" {
				if bErr := s.bindParticipantSessionRequired(lockCtx, meetingID, callerID, callerSID); bErr != nil {
					compensate(true)
					return bErr
				}
			}
			if calleeSID != "" {
				if bErr := s.bindParticipantSessionRequired(lockCtx, meetingID, calleeID, calleeSID); bErr != nil {
					compensate(true)
					return bErr
				}
			}
			return nil
		}); err != nil {
			return err
		}
		s.clearUserInMeetingIdle(lockCtx, callerID)
		s.clearUserInMeetingIdle(lockCtx, calleeID)
		s.setUserInMeeting(lockCtx, callerID, meetingID)
		s.setUserInMeeting(lockCtx, calleeID, meetingID)
		return nil
	}); err != nil {
		return nil, err
	}

	s.metrics.IncMeetingCreated()

	return &dto.CreateDirectCallMeetingResp{
		MeetingID: meetingID,
		Detail:    detail,
		CallerLiveKit: &dto.LiveKit{
			Token: callerToken,
			URL:   callerURL,
		},
		CalleeLiveKit: &dto.LiveKit{
			Token: calleeToken,
			URL:   calleeURL,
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
	if isDirectCallMeeting(info) && !isDirectCallParticipant(info, userID) {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("not authorized to join direct call")
	}
	if info.Password != "" && req.Password != info.Password {
		return nil, errs.ErrMeetingPasswordNotMatch.WrapMsg("incorrect meeting password")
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
	if err := s.withUserJoinLocks(ctx, []string{userID}, func(lockCtx context.Context) error {
		if err := s.checkUserNotInOtherRoom(lockCtx, userID, meetingID); err != nil {
			return err
		}
		return s.withRoomLock(lockCtx, meetingID, func() error {
			curInfo, tErr := s.meetings.TakeWithError(lockCtx, meetingID)
			if tErr != nil {
				return tErr
			}
			info = curInfo
			if info.Status == model.MeetingStatusCompleted {
				return errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting has already completed")
			}
			if isDirectCallMeeting(info) && !isDirectCallParticipant(info, userID) {
				return errs.ErrMeetingAuthCheck.WrapMsg("not authorized to join direct call")
			}
			if isRecurringMeeting(info) && (info.ScheduledTime != initialScheduledTime ||
				info.RepeatTimes != initialRepeatTimes ||
				(initialStatus == model.MeetingStatusInProgress && info.Status == model.MeetingStatusScheduled)) {
				return errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting occurrence has already ended")
			}
			if info.Password != "" && req.Password != info.Password {
				return errs.ErrMeetingPasswordNotMatch.WrapMsg("incorrect meeting password")
			}

			_, roomErr := s.rtc.RoomExists(lockCtx, meetingID)
			if roomErr == nil {
				metaData, err := s.rtc.GetRoomData(lockCtx, meetingID)
				if err != nil {
					return err
				}
				privileged := isHostOrCoHost(metaData, info, userID)
				if !isDirectCallMeeting(info) && !privileged {
					kicked, kErr := s.isParticipantKicked(lockCtx, meetingID, userID)
					if kErr != nil {
						return kErr
					}
					if kicked {
						return errs.ErrMeetingAuthCheck.WrapMsg("participant requires a new invitation")
					}
				}
				boundSID, bReadErr := s.getParticipantSession(lockCtx, meetingID, userID)
				if bReadErr != nil {
					return errs.WrapMsg(bReadErr, "verify meeting session binding failed")
				}
				ctxSID := strings.TrimSpace(reqctx.FromContext(lockCtx).SessionID)
				setting := resolveMeetingSetting(metaData, info)
				if setting != nil && setting.LockMeeting {
					allowed := privileged
					if !allowed && boundSID != "" && (ctxSID == "" || ctxSID == boundSID) {
						allowed = true
					}
					if !allowed && (boundSID == "" || ctxSID == "" || ctxSID == boundSID) {
						inRoom, pErr := isParticipantInRoom(lockCtx, s.rtc, meetingID, userID)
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
						if uErr := s.updateRoomMetadataWithRetry(lockCtx, metaData); uErr != nil && !isNotFoundError(uErr) {
							return errs.WrapMsg(uErr, "sync participant room metadata failed")
						}
					}
				}

				if isDirectCallMeeting(info) {
					if err := s.authorizeDirectCallSession(lockCtx, meetingID, userID, true); err != nil {
						return err
					}
				}

				s.clearUserInMeetingIdle(lockCtx, userID)
				grant := buildParticipantMediaGrant(metaData, info, userID)
				token, liveURL, err = s.rtc.GetJoinTokenWithGrant(lockCtx, meetingID, userID, participantMeta, grant)
				if err != nil {
					return err
				}
				if bErr := s.bindParticipantSessionRequired(lockCtx, meetingID, userID, ctxSID); bErr != nil {
					return bErr
				}
				s.setUserInMeeting(lockCtx, userID, meetingID)
				return nil
			}
			if !isNotFoundError(roomErr) {
				return roomErr
			}
			if isDirectCallMeeting(info) {
				return errs.ErrMeetingAlreadyCompleted.WrapMsg("direct call has already ended")
			}
			if !isHostOrCoHost(nil, info, userID) {
				kicked, kErr := s.isParticipantKicked(lockCtx, meetingID, userID)
				if kErr != nil {
					return kErr
				}
				if kicked {
					return errs.ErrMeetingAuthCheck.WrapMsg("participant requires a new invitation")
				}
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

			detail, err := s.catalog.BuildMeetingDetailWithMetadata(lockCtx, &infoCopy, nil, nil)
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

			s.clearUserInMeetingIdle(lockCtx, userID)
			grant := buildParticipantMediaGrant(roomMeta, &infoCopy, userID)
			_, token, liveURL, err = s.rtc.CreateRoomWithGrant(lockCtx, meetingID, userID, roomMeta, participantMeta, grant)
			if err != nil {
				return err
			}
			if bErr := s.bindParticipantSessionRequired(lockCtx, meetingID, userID, reqctx.FromContext(lockCtx).SessionID); bErr != nil {
				compCtx := context.WithoutCancel(lockCtx)
				s.clearParticipantSession(compCtx, meetingID, userID)
				_ = s.rtc.CloseRoom(compCtx, meetingID)
				return bErr
			}

			updated, err := s.updateMeetingIfStatus(lockCtx, meetingID, expectedStatus, map[string]any{
				"status":     model.MeetingStatusInProgress,
				"start_time": startTime,
			})
			if err != nil {
				compCtx := context.WithoutCancel(lockCtx)
				s.clearParticipantSession(compCtx, meetingID, userID)
				_ = s.rtc.CloseRoom(compCtx, meetingID)
				return err
			}
			if !updated {
				compCtx := context.WithoutCancel(lockCtx)
				s.clearParticipantSession(compCtx, meetingID, userID)
				_ = s.rtc.CloseRoom(compCtx, meetingID)
				return errs.ErrMeetingAlreadyCompleted.WrapMsg("meeting has already completed")
			}
			s.setUserInMeeting(lockCtx, userID, meetingID)
			return nil
		})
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

	var user *model.User
	if s.users != nil {
		user, err = s.lookupSingleUser(ctx, userID)
		if err != nil {
			return nil, err
		}
	}
	var (
		metaData *dto.MeetingMetadata
		token    string
		liveURL  string
	)
	// Even an in-room refresh can establish a new session binding. Serialize
	// the membership check and token issuance with join and leave.
	issueToken := func(runCtx context.Context) error {
		inRoom, pErr := isParticipantInRoom(runCtx, s.rtc, meetingID, userID)
		if pErr != nil {
			return pErr
		}
		var prevBoundSID string
		boundChanged := false
		if isDirectCallMeeting(info) {
			if !isDirectCallParticipant(info, userID) {
				return errs.ErrMeetingAuthCheck.WrapMsg("not authorized to obtain direct call token")
			}
			prevBoundSID, _ = s.getParticipantSession(runCtx, meetingID, userID)
			ctxSID := strings.TrimSpace(reqctx.FromContext(runCtx).SessionID)
			if err := s.authorizeDirectCallSession(runCtx, meetingID, userID, true); err != nil {
				return err
			}
			if ctxSID != "" && prevBoundSID != ctxSID {
				boundChanged = true
			}
		} else {
			kicked, kErr := s.isParticipantKicked(runCtx, meetingID, userID)
			if kErr != nil {
				return kErr
			}
			if kicked {
				return errs.ErrMeetingAuthCheck.WrapMsg("participant requires a new invitation")
			}
			var metaErr error
			metaData, _, metaErr = s.loadRoomMetadataIfExists(runCtx, meetingID)
			if metaErr != nil {
				return metaErr
			}
			boundSID, sErr := s.getParticipantSession(runCtx, meetingID, userID)
			if sErr != nil {
				return errs.WrapMsg(sErr, "verify meeting session binding failed")
			}
			prevBoundSID = boundSID
			ctxSID := strings.TrimSpace(reqctx.FromContext(runCtx).SessionID)
			privileged := isHostOrCoHost(metaData, info, userID)
			// A previously issued token can connect to LiveKit independently
			// of the join lock while we are reading metadata and the binding.
			if !inRoom {
				inRoom, pErr = isParticipantInRoom(runCtx, s.rtc, meetingID, userID)
				if pErr != nil {
					return pErr
				}
			}

			if boundSID != "" && ctxSID != "" && ctxSID != boundSID {
				if !privileged || inRoom {
					return errs.ErrMeetingAuthCheck.WrapMsg("meeting participant is bound to another session")
				}
			}

			authorized := false
			if boundSID != "" && (ctxSID == "" || ctxSID == boundSID) {
				authorized = true
			} else if boundSID == "" && inRoom {
				authorized = true
			} else if privileged && !inRoom {
				authorized = true
			}
			if !authorized {
				return errs.ErrMeetingAuthCheck.WrapMsg("not authorized to obtain meeting token")
			}
			if ctxSID != "" && boundSID != ctxSID {
				if bErr := s.bindParticipantSessionRequired(runCtx, meetingID, userID, ctxSID); bErr != nil {
					return bErr
				}
				boundChanged = true
			}
		}

		if !inRoom {
			if err := s.checkUserNotInOtherRoom(runCtx, userID, meetingID); err != nil {
				return err
			}
			s.clearUserInMeetingIdle(runCtx, userID)
		}
		grant := buildParticipantMediaGrant(metaData, info, userID)
		var tErr error
		token, liveURL, tErr = s.rtc.GetJoinTokenWithGrant(runCtx, meetingID, userID, buildParticipantMetaData(user), grant)
		if tErr != nil {
			if boundChanged {
				compCtx := context.WithoutCancel(runCtx)
				if prevBoundSID == "" {
					s.clearParticipantSession(compCtx, meetingID, userID)
				} else {
					s.bindParticipantSession(compCtx, meetingID, userID, prevBoundSID)
				}
			}
			return tErr
		}
		if !inRoom {
			s.setUserInMeeting(runCtx, userID, meetingID)
		}
		return nil
	}

	if err := s.withUserJoinLocks(ctx, []string{userID}, issueToken); err != nil {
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
		newlyInvited    []string
		cleanedInvitees []string
		notifyTitle     string
		notifySched     int64
		notifyOwner     string
		needPermSync    bool
	)
	if err := s.withRoomLock(ctx, meetingID, func() error {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			return err
		}
		if info.Status == model.MeetingStatusCompleted {
			return errs.ErrMeetingAlreadyCompleted.WrapMsg("cannot update completed meeting")
		}
		if isDirectCallMeeting(info) {
			return errs.ErrMeetingAuthCheck.WrapMsg("direct call cannot be modified")
		}

		metaData, roomActive, metaErr := s.loadRoomMetadataIfExists(ctx, meetingID)
		if metaErr != nil {
			return metaErr
		}
		opRole := resolveParticipantRole(metaData, info, operatorID)
		if opRole != RoleHost && opRole != RoleCoHost {
			return errs.ErrMeetingAuthCheck.WrapMsg("only current host or co-host can update meeting")
		}
		if req.InviteeUserIDs != nil && opRole != RoleHost {
			return errs.ErrMeetingAuthCheck.WrapMsg("only current host can manage meeting invitees")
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
			if err := validateMeetingPassword(req.Password.Value); err != nil {
				return err
			}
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
			cleaned := cleanInvitees(req.InviteeUserIDs, operatorID)
			updateFields["invitee_user_ids"] = cleaned
			rollbackFields["invitee_user_ids"] = append([]string(nil), info.InviteeUserIDs...)
			prevSet := make(map[string]struct{}, len(info.InviteeUserIDs))
			for _, id := range info.InviteeUserIDs {
				prevSet[id] = struct{}{}
			}
			for _, uid := range cleaned {
				_, existed := prevSet[uid]
				kicked, _ := s.isParticipantKicked(ctx, meetingID, uid)
				if !existed || kicked {
					newlyInvited = append(newlyInvited, uid)
				}
			}
			cleanedInvitees = append([]string(nil), cleaned...)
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
					dirtyCtx, cancel := s.dirtyContext(ctx)
					s.markMeetingMetaDirty(dirtyCtx, meetingID)
					s.markMeetingPermDirty(dirtyCtx, meetingID)
					cancel()
					logger.FromContext(ctx, s.log).Warn("meeting metadata sync uncertain; keeping DB update and queuing patrol reconciliation",
						zap.Error(uErr),
						zap.String("meetingID", meetingID),
					)
					return errs.WrapMsg(uErr, "sync meeting room metadata uncertain")
				}
				if len(rollbackFields) > 0 {
					compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
					if rbErr := s.meetings.Update(compCtx, meetingID, rollbackFields); rbErr != nil {
						s.markMeetingMetaDirty(compCtx, meetingID)
						s.markMeetingPermDirty(compCtx, meetingID)
						logger.FromContext(ctx, s.log).Error("rollback meeting DB fields after metadata sync failure failed",
							zap.Error(rbErr),
							zap.String("meetingID", meetingID),
						)
					}
					cancel()
				}
				return errs.WrapMsg(uErr, "sync meeting room metadata failed")
			}
			s.clearMeetingMetaDirty(ctx, meetingID)
			needPermSync = true
		}
		return nil
	}); err != nil {
		return nil, err
	}

	if needPermSync {
		s.syncRoomParticipantsMediaPermissions(ctx, meetingID, nil, nil, nil)
	}

	for _, uid := range cleanedInvitees {
		s.clearParticipantKickedAndAdmissionBlock(ctx, meetingID, uid)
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

	kicked := false
	if info.Status == model.MeetingStatusInProgress {
		kicked, _ = s.isParticipantKicked(ctx, meetingID, userID)
	}
	visible := isHostOrCoHost(metaData, info, userID) ||
		(!kicked && isInvitee(info, userID)) ||
		(info.Status != model.MeetingStatusInProgress && userID == info.CreatorUserID)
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

// GetMeetings lists visible meetings for userID, merging live in-progress rooms (host, co-host,
// non-kicked invitees, and active in-room participants), persisted records, and batch invitees.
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
		if s.catalog == nil || s.rtc == nil {
			return nil, errs.ErrInternalServer.WrapMsg("meeting catalog dependencies unavailable")
		}
		dbVisibleInProg, err := s.meetings.FindVisibleMeetings(ctx, userID, []string{model.MeetingStatusInProgress})
		if err != nil {
			return nil, err
		}
		dbInProgByID := make(map[string]*model.MeetingInfo, len(dbVisibleInProg))
		for _, m := range dbVisibleInProg {
			if m != nil && m.MeetingID != "" && !isDirectCallMeeting(m) {
				dbInProgByID[m.MeetingID] = m
			}
		}

		presenceState := events.MeetingPresenceUnknown
		var activeRoomID string
		if s.eventHub != nil {
			if state, roomID, stateErr := s.eventHub.GetUserMeetingState(ctx, userID); stateErr == nil {
				presenceState = state
				activeRoomID = roomID
			}
		}

		rooms, err := s.rtc.GetAllRooms(ctx)
		if err != nil {
			return nil, errs.WrapMsg(err, "current meeting ownership is unavailable")
		}
		for _, room := range rooms {
			if room == nil || room.Name == "" || model.IsGuildVoiceRoomName(room.Name) {
				continue
			}
			mID := room.Name
			metadata := &dto.MeetingMetadata{}
			metadataErr := json.Unmarshal([]byte(room.Metadata), metadata)
			if metadataErr == nil {
				metadataErr = ValidateCatalogMetadata(mID, metadata)
			}

			roleMatch := false
			if metadataErr == nil {
				cd := metadata.Detail.Info.CreatorDefinedMeeting
				roleMatch = cd.HostUserID == userID || slices.Contains(cd.CoHostUserID, userID)
			}
			_, inDBVisible := dbInProgByID[mID]

			var inRoomChecked bool
			var inRoom bool
			if !roleMatch && !inDBVisible && metadataErr == nil {
				switch presenceState {
				case events.MeetingPresenceConfirmedIdle:
					continue
				case events.MeetingPresenceInMeeting:
					if mID != activeRoomID {
						continue
					}
				default:
					if room.GetNumParticipants() == 0 {
						continue
					}
					pInRoom, pErr := isParticipantInRoom(ctx, s.rtc, mID, userID)
					if pErr != nil {
						logger.FromContext(ctx, s.log).Warn("probe unrelated room participant during GetMeetings failed; skipping room",
							zap.Error(pErr),
							zap.String("meetingID", mID),
							zap.String("userID", userID),
						)
						continue
					}
					inRoomChecked = true
					inRoom = pInRoom
					if !inRoom {
						continue
					}
				}
			}

			info, tErr := s.meetings.TakeCatalog(ctx, mID)
			if tErr != nil {
				if errs.ErrRecordNotFound.Is(tErr) {
					continue
				}
				return nil, errs.WrapMsg(tErr, "get in-progress meeting data failed")
			}
			if info == nil || info.MeetingID != mID {
				return nil, errs.ErrInternalServer.WrapMsg("invalid meeting catalog record")
			}
			if info.Status != model.MeetingStatusInProgress {
				continue
			}
			if metadataErr != nil {
				return nil, errs.ErrInternalServer.WrapMsg("current meeting ownership is unavailable")
			}

			visible := roleMatch
			if !visible {
				kicked, kErr := s.isParticipantKicked(ctx, mID, userID)
				if kErr != nil {
					return nil, kErr
				}
				if !kicked {
					if isInvitee(info, userID) {
						visible = true
					} else {
						if !inRoomChecked {
							if presenceState == events.MeetingPresenceConfirmedIdle ||
								(presenceState == events.MeetingPresenceInMeeting && mID != activeRoomID) {
								inRoom = false
							} else {
								var pErr error
								inRoom, pErr = isParticipantInRoom(ctx, s.rtc, mID, userID)
								if pErr != nil {
									return nil, pErr
								}
							}
							inRoomChecked = true
						}
						visible = inRoom
					}
				}
			}
			if !visible {
				continue
			}

			detail, dErr := s.catalog.BuildMeetingDetailWithMetadata(ctx, info, metadata, nil)
			if dErr != nil {
				return nil, dErr
			}
			if _, exists := byID[mID]; !exists {
				orderedIDs = append(orderedIDs, mID)
			}
			byID[mID] = detail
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

	// Keep the binding check and user-scoped LiveKit eviction in the same
	// critical section so a new join cannot be removed by an older leave.
	err = s.withUserJoinLocks(ctx, []string{userID}, func(ctx context.Context) error {
		if s.meetings != nil {
			info, mErr := s.meetings.TakeWithError(ctx, meetingID)
			if mErr != nil && !isNotFoundError(mErr) {
				return mErr
			}
			if isDirectCallMeeting(info) && !isDirectCallParticipant(info, userID) {
				return errs.ErrMeetingAuthCheck.WrapMsg("not authorized to leave direct call")
			}
		}
		boundSID, err := s.getParticipantSession(ctx, meetingID, userID)
		if err != nil {
			return errs.WrapMsg(err, "verify meeting session binding failed")
		}
		ctxSID := strings.TrimSpace(reqctx.FromContext(ctx).SessionID)
		if boundSID != "" && boundSID != ctxSID {
			return errs.ErrMeetingAuthCheck.WrapMsg("meeting participant is bound to another session")
		}
		s.clearPendingAcceptedCall(ctx, userID, ctxSID, meetingID)
		s.clearParticipantSession(ctx, meetingID, userID)
		if s.invites != nil {
			_ = s.invites.CancelPendingMeetingInvite(ctx, meetingID, userID)
		}
		s.clearUserInMeetingAndMarkIdle(ctx, userID, meetingID)

		if s.admission != nil {
			if err := s.admission.EvictParticipantSession(ctx, meetingID, userID); err != nil && !isNotFoundError(err) {
				return err
			}
		} else if s.rtc != nil {
			if err := s.rtc.RemoveParticipant(ctx, meetingID, userID); err != nil && !isNotFoundError(err) {
				return err
			}
		}
		s.revokeUserAgentsInRoom(ctx, meetingID, userID)
		return nil
	})
	if err != nil {
		return nil, err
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
		if isDirectCallMeeting(info) {
			if !isDirectCallParticipant(info, userID) {
				return errs.ErrMeetingAuthCheck.WrapMsg("only direct call participants can end direct call")
			}
			if req.EndType.Value == dto.MeetingEndCancel {
				return errs.ErrMeetingAuthCheck.WrapMsg("direct call cannot be canceled")
			}
			if err := s.requireMatchingDirectCallSession(ctx, meetingID, userID); err != nil {
				return err
			}
		} else if !canEndOrCancelMeeting(metaData, info, userID) {
			return errs.ErrMeetingAuthCheck.WrapMsg("only creator or current host can end meeting")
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
				s.clearMeetingPermDirty(ctx, meetingID)
				return nil
			}
			if isRecurringMeeting(info) && info.Status == model.MeetingStatusScheduled && !roomExists {
				if s.rdb != nil {
					_ = s.rdb.Del(ctx, rediskeys.MeetingSoloSinceKey(meetingID)).Err()
				}
				s.clearMeetingMetaDirty(ctx, meetingID)
				s.clearMeetingPermDirty(ctx, meetingID)
				return nil
			}
		}

		usersToClear := make(map[string]struct{})
		if info.CreatorUserID != "" {
			usersToClear[info.CreatorUserID] = struct{}{}
		}
		if callerPeer, calleePeer := directCallPeers(info); callerPeer != "" || calleePeer != "" {
			if callerPeer != "" {
				usersToClear[callerPeer] = struct{}{}
			}
			if calleePeer != "" {
				usersToClear[calleePeer] = struct{}{}
			}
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
		if s.eventHub != nil {
			if trackedUsers, tErr := s.eventHub.ListTrackedUsersForMeeting(ctx, meetingID); tErr == nil {
				for _, uid := range trackedUsers {
					if uid != "" {
						usersToClear[uid] = struct{}{}
					}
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
		ctxSID := strings.TrimSpace(reqctx.FromContext(ctx).SessionID)
		for uid := range usersToClear {
			boundSID, _ := s.getParticipantSession(ctx, meetingID, uid)
			if boundSID != "" {
				s.clearPendingAcceptedCall(ctx, uid, boundSID, meetingID)
			}
			if uid == userID && ctxSID != "" && ctxSID != boundSID {
				s.clearPendingAcceptedCall(ctx, uid, ctxSID, meetingID)
			}
			s.clearUserInMeetingAndMarkIdle(ctx, uid, meetingID)
			s.clearParticipantSession(ctx, meetingID, uid)
			if s.admission != nil {
				if evErr := s.admission.EvictParticipantSession(ctx, meetingID, uid); evErr != nil && !isNotFoundError(evErr) {
					logger.FromContext(ctx, s.log).Warn("evict participant session on end meeting failed",
						zap.Error(evErr),
						zap.String("meetingID", meetingID),
						zap.String("userID", uid),
					)
				}
			}
		}
		s.revokeRoomAgents(ctx, meetingID)
		if s.rdb != nil {
			_ = s.rdb.Del(ctx, rediskeys.MeetingSoloSinceKey(meetingID)).Err()
		}
		s.clearMeetingMetaDirty(ctx, meetingID)
		s.clearMeetingPermDirty(ctx, meetingID)

		if req.EndType.Value == dto.MeetingEndCancel {
			return s.meetings.Delete(ctx, meetingID)
		}

		fields := advanceOrCompleteMeetingFields(info, time.Now())
		if err := s.meetings.Update(ctx, meetingID, fields); err != nil {
			return err
		}
		if fields["status"] == model.MeetingStatusScheduled {
			s.clearAllMeetingKickBlocks(ctx, meetingID, usersToClear)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return &dto.EndMeetingResp{}, nil
}

func (s *Service) authorizeSelfPersonalMeetingSettings(ctx context.Context, meetingID string, info *model.MeetingInfo, metaData *dto.MeetingMetadata, targetUserID string) error {
	inRoom, pErr := isParticipantInRoom(ctx, s.rtc, meetingID, targetUserID)
	if pErr != nil {
		return pErr
	}
	if inRoom {
		return nil
	}
	kicked, kErr := s.isParticipantKicked(ctx, meetingID, targetUserID)
	if kErr != nil {
		return kErr
	}
	if kicked {
		return errs.ErrMeetingAuthCheck.WrapMsg("participant has been removed from this meeting")
	}
	creatorID, hostID, coHostIDs := resolveHostIDs(metaData, info)
	if (info != nil && strings.TrimSpace(info.CreatorUserID) == targetUserID) ||
		(creatorID != "" && creatorID == targetUserID) ||
		(hostID != "" && hostID == targetUserID) ||
		slices.Contains(coHostIDs, targetUserID) ||
		isInvitee(info, targetUserID) {
		return nil
	}
	boundSID, sErr := s.getParticipantSession(ctx, meetingID, targetUserID)
	if sErr != nil {
		return errs.WrapMsg(sErr, "verify participant session failed")
	}
	if boundSID != "" {
		return nil
	}
	return errs.ErrMeetingAuthCheck.WrapMsg("not a participant of this meeting")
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
	if isDirectCallMeeting(info) {
		if !isDirectCallParticipant(info, operatorID) || operatorID != targetUserID {
			return nil, errs.ErrMeetingAuthCheck.WrapMsg("direct call only permits self personal settings")
		}
		if err := s.requireMatchingDirectCallSession(ctx, meetingID, operatorID); err != nil {
			return nil, err
		}
	}
	metaData, _, metaErr := s.loadRoomMetadataIfExists(ctx, meetingID)
	if metaErr != nil {
		return nil, metaErr
	}
	if !isDirectCallMeeting(info) {
		if operatorID == targetUserID {
			if err := s.authorizeSelfPersonalMeetingSettings(ctx, meetingID, info, metaData, targetUserID); err != nil {
				return nil, err
			}
		} else if !isHostOrCoHost(metaData, info, operatorID) {
			return nil, errs.ErrMeetingAuthCheck.WrapMsg("only self, host, or co-host can read personal meeting settings")
		}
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
		if isDirectCallMeeting(info) {
			if !isDirectCallParticipant(info, operatorID) || operatorID != targetUserID {
				return errs.ErrMeetingAuthCheck.WrapMsg("direct call only permits self personal settings")
			}
			if err := s.requireMatchingDirectCallSession(ctx, meetingID, operatorID); err != nil {
				return err
			}
		}
		metaData, err := s.rtc.GetRoomData(ctx, meetingID)
		if err != nil {
			return err
		}
		if !isDirectCallMeeting(info) {
			if operatorID == targetUserID {
				if err := s.authorizeSelfPersonalMeetingSettings(ctx, meetingID, info, metaData, targetUserID); err != nil {
					return err
				}
			} else if !canModerateParticipant(metaData, info, operatorID, targetUserID) {
				return errs.ErrMeetingAuthCheck.WrapMsg("not authorized to modify target participant personal meeting settings")
			}
		}

		if req.CameraOnEntry == nil && req.MicrophoneOnEntry == nil {
			return nil
		}

		// Only enforce explicit mute restrictions or room policy on specified tracks; never call remote unmute
		// (enable_remote_unmute is disabled by default on LiveKit, so unmute requests rely on room notification + local consent).
		canEnableCam, canUnmuteMic := roomParticipantMediaPermissions(metaData, info)
		targetIsAttendee := !isDirectCallMeeting(info) && resolveParticipantRole(metaData, info, targetUserID) == RoleAttendee
		if operatorID == targetUserID && targetIsAttendee {
			if req.CameraOnEntry != nil && req.CameraOnEntry.Value && !canEnableCam {
				return errs.ErrMeetingAuthCheck.WrapMsg("participants are not allowed to enable camera")
			}
			if req.MicrophoneOnEntry != nil && req.MicrophoneOnEntry.Value && !canUnmuteMic {
				return errs.ErrMeetingAuthCheck.WrapMsg("participants are not allowed to unmute microphone")
			}
		}
		if req.CameraOnEntry != nil && (!req.CameraOnEntry.Value || (targetIsAttendee && !canEnableCam)) {
			if tErr := s.rtc.ToggleMediaStream(ctx, meetingID, targetUserID, livekit.VideoTrack, true); tErr != nil && !isNotFoundError(tErr) {
				return tErr
			}
		}
		if req.MicrophoneOnEntry != nil && (!req.MicrophoneOnEntry.Value || (targetIsAttendee && !canUnmuteMic)) {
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
		if isDirectCallMeeting(info) {
			return errs.ErrMeetingAuthCheck.WrapMsg("direct call does not support room-wide stream moderation")
		}
		metaData, err := s.rtc.GetRoomData(ctx, meetingID)
		if err != nil {
			return err
		}
		opRole, canOp := canOperateRoomStreams(metaData, info, operatorID)
		if !canOp {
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
			if !shouldOperateStreamTarget(metaData, info, operatorID, opRole, uid) {
				continue
			}
			targetIDs = append(targetIDs, uid)
		}

		defaultCam, defaultMic := roomEntryDefaults(metaData, info)
		canEnableCam, canUnmuteMic := roomParticipantMediaPermissions(metaData, info)
		metaChanged := false
		for _, uid := range targetIDs {
			var notExist, failed bool
			targetIsAttendee := resolveParticipantRole(metaData, info, uid) == RoleAttendee
			if req.CameraOnEntry != nil && (!req.CameraOnEntry.Value || (targetIsAttendee && !canEnableCam)) {
				if tErr := s.rtc.ToggleMediaStream(ctx, meetingID, uid, livekit.VideoTrack, true); tErr != nil {
					if isNotFoundError(tErr) {
						notExist = true
					} else {
						failed = true
					}
				}
			}
			if req.MicrophoneOnEntry != nil && (!req.MicrophoneOnEntry.Value || (targetIsAttendee && !canUnmuteMic)) {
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
	if isDirectCallMeeting(info) {
		if !isDirectCallParticipant(info, operatorID) || operatorID != targetID {
			return nil, errs.ErrMeetingAuthCheck.WrapMsg("direct call only permits modifying own display name")
		}
		if err := s.requireMatchingDirectCallSession(ctx, meetingID, operatorID); err != nil {
			return nil, err
		}
	}
	metaData, err := s.rtc.GetRoomData(ctx, meetingID)
	if err != nil {
		return nil, err
	}
	if !isDirectCallMeeting(info) && operatorID != targetID && !canModerateParticipant(metaData, info, operatorID, targetID) {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("not authorized to modify target participant nickname")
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
		if isDirectCallMeeting(info) {
			return errs.ErrMeetingAuthCheck.WrapMsg("direct call does not support removing participants")
		}
		metaData, err := s.rtc.GetRoomData(ctx, meetingID)
		if err != nil {
			return err
		}
		if _, canRemove := canOperateRoomStreams(metaData, info, operatorID); !canRemove {
			return errs.ErrMeetingAuthCheck.WrapMsg("only host or co-host can remove participants")
		}

		userMap, _ := s.lookupUsersMap(ctx, targets)

		removedSet := make(map[string]struct{})
		for _, uid := range targets {
			if !canModerateParticipant(metaData, info, operatorID, uid) {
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
			if mErr := s.markParticipantKicked(ctx, meetingID, uid); mErr != nil {
				logger.FromContext(ctx, s.log).Warn("mark kicked participant failed",
					zap.Error(mErr),
					zap.String("meetingID", meetingID),
					zap.String("userID", uid),
				)
			}
			s.clearParticipantSession(ctx, meetingID, uid)
			if s.invites != nil {
				_ = s.invites.CancelPendingMeetingInvite(ctx, meetingID, uid)
			}
			s.clearUserInMeetingAndMarkIdle(ctx, uid, meetingID)
			s.revokeUserAgentsInRoom(ctx, meetingID, uid)
		}

		if len(removedSet) > 0 && metaData != nil {
			metaChanged := false
			if metaData.Detail != nil && metaData.Detail.Info != nil &&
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
					metaChanged = true
				}
			}
			if len(metaData.PersonalData) > 0 {
				keptPersonal := make([]*dto.PersonalData, 0, len(metaData.PersonalData))
				for _, pd := range metaData.PersonalData {
					if pd != nil {
						if _, removed := removedSet[pd.UserID]; removed {
							continue
						}
					}
					keptPersonal = append(keptPersonal, pd)
				}
				if len(keptPersonal) != len(metaData.PersonalData) {
					metaData.PersonalData = keptPersonal
					metaChanged = true
				}
			}
			if metaChanged {
				if metaData.Detail != nil {
					metaData.Detail = sanitizeDetailForRoomMetadata(metaData.Detail)
				}
				if uErr := s.updateRoomMetadataWithRetry(ctx, metaData); uErr != nil && !isNotFoundError(uErr) {
					logger.FromContext(ctx, s.log).Error("sync participant removal to room metadata failed",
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
		affectedPerms    []string
	)
	if err := s.withRoomLock(ctx, meetingID, func() error {
		info, err := s.meetings.TakeWithError(ctx, meetingID)
		if err != nil {
			return err
		}
		if isDirectCallMeeting(info) {
			return errs.ErrMeetingAuthCheck.WrapMsg("direct call does not support host transfer or co-hosts")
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
			if candidate == "" {
				return errs.ErrArgs.WrapMsg("hostUserID cannot be empty")
			}
			if candidate != prevHost {
				if strings.HasPrefix(candidate, livekit.AgentIdentityPrefix) {
					return errs.ErrMeetingAuthCheck.WrapMsg("cannot transfer host to AI agent")
				}
				kicked, kErr := s.isParticipantKicked(ctx, meetingID, candidate)
				if kErr != nil {
					return kErr
				}
				if kicked {
					return errs.ErrMeetingAuthCheck.WrapMsg("cannot transfer host to removed participant")
				}
				inRoom, pErr := s.isActiveHumanParticipantInRoom(ctx, meetingID, candidate)
				if pErr != nil {
					return pErr
				}
				if !inRoom {
					return errs.ErrMeetingAuthCheck.WrapMsg("host transfer target must be an active participant in the meeting")
				}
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
			prevCoHostSet := make(map[string]struct{}, len(prevCoHosts))
			for _, id := range prevCoHosts {
				prevCoHostSet[id] = struct{}{}
			}
			seen := make(map[string]struct{}, len(req.CoHostUserIDs))
			for _, id := range cleanNonEmpty(req.CoHostUserIDs) {
				if id == effectiveHost {
					continue
				}
				if _, dup := seen[id]; dup {
					continue
				}
				if strings.HasPrefix(id, livekit.AgentIdentityPrefix) {
					return errs.ErrMeetingAuthCheck.WrapMsg("cannot assign AI agent as co-host")
				}
				kicked, kErr := s.isParticipantKicked(ctx, meetingID, id)
				if kErr != nil {
					return kErr
				}
				if kicked {
					return errs.ErrMeetingAuthCheck.WrapMsg("cannot assign removed participant as co-host")
				}
				if _, already := prevCoHostSet[id]; !already {
					inRoom, pErr := s.isActiveHumanParticipantInRoom(ctx, meetingID, id)
					if pErr != nil {
						return pErr
					}
					if !inRoom {
						return errs.ErrMeetingAuthCheck.WrapMsg("new co-host must be an active participant in the meeting")
					}
				}
				seen[id] = struct{}{}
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
		if uErr := s.rtc.UpdateMetadata(ctx, metaData); uErr != nil {
			// SetMeetingHostInfo does not persist host/co-host roles to MongoDB; mark only permDirty (never metaDirty).
			dirtyCtx, cancel := s.dirtyContext(ctx)
			s.markMeetingPermDirty(dirtyCtx, meetingID)
			cancel()
			return uErr
		}

		affectedPerms = make([]string, 0, 2+len(prevCoHosts)+len(newCoHosts))
		if prevHost != "" {
			affectedPerms = append(affectedPerms, prevHost)
		}
		if effectiveHost != "" {
			affectedPerms = append(affectedPerms, effectiveHost)
		}
		affectedPerms = append(affectedPerms, prevCoHosts...)
		affectedPerms = append(affectedPerms, newCoHosts...)
		return nil
	}); err != nil {
		return nil, err
	}

	if len(affectedPerms) > 0 {
		s.syncRoomParticipantsMediaPermissions(ctx, meetingID, nil, nil, affectedPerms)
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

type userAgentRoomIndexer interface {
	ListUserAgentRooms(ctx context.Context, ownerUserID string) ([]string, error)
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

	if unbounded && s.onUserEnteredMeeting != nil {
		s.onUserEnteredMeeting(ctx, userID)
	}

	var (
		userAgentRooms      []string
		userAgentRoomsKnown bool
	)
	if unbounded && s.agentRevoker != nil {
		if indexer, ok := s.agentRevoker.(userAgentRoomIndexer); ok {
			if rooms, idxErr := indexer.ListUserAgentRooms(ctx, userID); idxErr == nil {
				userAgentRooms = rooms
				userAgentRoomsKnown = true
			} else {
				logger.FromContext(ctx, s.log).Warn("list user agent rooms during CleanPreviousMeetings failed; falling back to room scan",
					zap.Error(idxErr),
					zap.String("userID", userID),
				)
			}
		}
	}

	if s.eventHub != nil {
		if state, _, stateErr := s.eventHub.GetUserMeetingState(ctx, userID); stateErr == nil && state == events.MeetingPresenceConfirmedIdle {
			if !unbounded || s.agentRevoker == nil {
				if unbounded {
					s.clearUserInMeeting(ctx, userID, "")
				}
				return nil
			}
			if userAgentRoomsKnown {
				for _, mID := range userAgentRooms {
					s.revokeUserAgentsInRoom(ctx, mID, userID)
				}
				s.clearUserInMeeting(ctx, userID, "")
				return nil
			}
		}
	}

	var userAgentRoomSet map[string]struct{}
	if userAgentRoomsKnown && len(userAgentRooms) > 0 {
		userAgentRoomSet = make(map[string]struct{}, len(userAgentRooms))
		for _, mID := range userAgentRooms {
			userAgentRoomSet[mID] = struct{}{}
		}
	}

	if s.rtc != nil {
		rooms, err := s.rtc.GetAllRooms(ctx)
		if err != nil {
			logger.FromContext(ctx, s.log).Warn("list rooms during CleanPreviousMeetings failed", zap.Error(err), zap.String("userID", userID))
			return err
		}
		for _, room := range rooms {
			if room == nil || room.GetName() == "" || model.IsGuildVoiceRoomName(room.GetName()) {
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
			inRoom := slices.Contains(filterNonAgentIdentities(pIDs), userID)
			boundSID, sErr := s.getParticipantSession(ctx, meetingID, userID)
			hasBound := sErr == nil && boundSID != ""
			if !inRoom && !hasBound {
				if unbounded && s.agentRevoker != nil {
					if !userAgentRoomsKnown {
						s.revokeUserAgentsInRoom(ctx, meetingID, userID)
					} else if _, hasAgent := userAgentRoomSet[meetingID]; hasAgent {
						s.revokeUserAgentsInRoom(ctx, meetingID, userID)
						delete(userAgentRoomSet, meetingID)
					}
				}
				continue
			}

			if sessionScoped {
				if !hasBound {
					continue
				}
				if _, matched := targetSessionSet[boundSID]; !matched {
					continue
				}
			}

			if inRoom {
				reasonCode := meetingnotify.KickOffReason(req.ReasonCode)
				s.sendKickOffNotify(ctx, meetingID, userID, userID, nickname, &reasonCode, req.Reason)
			}

			if s.admission != nil {
				_ = s.admission.EvictParticipantSession(ctx, meetingID, userID)
			} else if inRoom {
				_ = s.rtc.RemoveParticipant(ctx, meetingID, userID)
			}

			s.clearParticipantSession(ctx, meetingID, userID)
			s.clearUserInMeetingAndMarkIdle(ctx, userID, meetingID)
			if s.invites != nil {
				_ = s.invites.CancelPendingMeetingInvite(ctx, meetingID, userID)
			}
			s.revokeUserAgentsInRoom(ctx, meetingID, userID)
			delete(userAgentRoomSet, meetingID)
		}
	}

	if unbounded && s.agentRevoker != nil {
		for mID := range userAgentRoomSet {
			s.revokeUserAgentsInRoom(ctx, mID, userID)
		}
	}

	if unbounded {
		s.clearUserInMeeting(ctx, userID, "")
	}

	return nil
}

func validateMeetingPassword(pw string) error {
	if pw == "" {
		return nil
	}
	if strings.TrimSpace(pw) != pw {
		return errs.ErrArgs.WrapMsg("meeting password must be 4..64 printable characters without leading/trailing spaces")
	}
	if len(pw) < 4 || len(pw) > 64 {
		return errs.ErrArgs.WrapMsg("meeting password must be 4..64 printable characters without leading/trailing spaces")
	}
	for i := 0; i < len(pw); i++ {
		if pw[i] < 0x20 || pw[i] == 0x7f {
			return errs.ErrArgs.WrapMsg("meeting password must be 4..64 printable characters without leading/trailing spaces")
		}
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

func scheduledOccurrenceFields(nextUnix int64, remaining int32) map[string]any {
	fields := map[string]any{
		"status":         model.MeetingStatusScheduled,
		"scheduled_time": nextUnix,
		"start_time":     int64(0),
	}
	if remaining > 0 {
		fields["repeat_times"] = remaining
	}
	return fields
}

// Manual close and patrol must choose the same first non-expired occurrence.
// Resolve the time zone only once, even after a long outage. Every valid
// rule advances by at least one calendar day from a positive Unix timestamp.
func advanceOrCompleteMeetingFields(info *model.MeetingInfo, now time.Time) map[string]any {
	if isRecurringMeeting(info) {
		loc := time.UTC
		if tz := strings.TrimSpace(info.TimeZone); tz != "" {
			if loaded, err := time.LoadLocation(tz); err == nil {
				loc = loaded
			}
		}
		const maxRecurringCatchupSteps = 4096
		candidate := *info
		for step := 0; step < maxRecurringCatchupSteps; step++ {
			next, remaining, ok := nextRecurringScheduledTime(&candidate, now, loc)
			if !ok || next <= candidate.ScheduledTime {
				break
			}
			if next >= now.Unix()-max(int64(0), candidate.MeetingDuration) {
				return scheduledOccurrenceFields(next, remaining)
			}
			candidate.ScheduledTime, candidate.RepeatTimes = next, remaining
		}
	}
	return map[string]any{"status": model.MeetingStatusCompleted}
}

func nextRecurringScheduledTime(info *model.MeetingInfo, now time.Time, loc *time.Location) (nextUnix int64, nextRepeatTimes int32, hasNext bool) {
	if !isRecurringMeeting(info) {
		return 0, 0, false
	}
	repeatType := strings.TrimSpace(info.RepeatType)
	// A positive count includes the current occurrence. Two zero limits
	// mean open-ended only for a recognized rule.
	if info.EndDate < 0 || info.RepeatTimes < 0 || info.RepeatTimes == 1 {
		return 0, 0, false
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
			if info.EndDate == 0 && info.RepeatTimes == 0 {
				return 0, 0, false
			}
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
		return nextSec, info.RepeatTimes - 1, true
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
