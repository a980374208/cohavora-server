// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package meeting provides meeting catalog validation and projection helpers.
package meeting

import (
	"context"
	"encoding/json"
	"strings"

	lklivekit "github.com/livekit/protocol/livekit"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// CatalogRoomSource provides live LiveKit room snapshots for hosted meeting catalog lookups.
type CatalogRoomSource interface {
	GetAllRooms(ctx context.Context) ([]*lklivekit.Room, error)
}

// CatalogMeetingStore provides read access to persisted meeting catalog records.
type CatalogMeetingStore interface {
	TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error)
}

// CatalogUserStore resolves creator profile attributes for projected meeting details.
type CatalogUserStore interface {
	FindByUserIDs(ctx context.Context, userIDs []string) ([]*model.User, error)
}

// CatalogService projects hosted in-progress meetings and validates room ownership metadata.
type CatalogService struct {
	meetings CatalogMeetingStore
	users    CatalogUserStore
	rooms    CatalogRoomSource
	log      *zap.Logger
}

// NewCatalogService constructs a CatalogService for hosted meeting queries.
func NewCatalogService(meetings CatalogMeetingStore, users CatalogUserStore, rooms CatalogRoomSource, log *zap.Logger) *CatalogService {
	if log == nil {
		log = zap.NewNop()
	}
	return &CatalogService{
		meetings: meetings,
		users:    users,
		rooms:    rooms,
		log:      log,
	}
}

// ValidateCatalogMetadata rejects unknown ownership instead of treating the creator as host.
// Do not include raw metadata in errors: it may contain room attributes or secrets.
func ValidateCatalogMetadata(meetingID string, metadata *dto.MeetingMetadata) error {
	if meetingID == "" || metadata == nil || metadata.Detail == nil ||
		metadata.Detail.Info == nil || metadata.Detail.Info.SystemGenerated == nil ||
		metadata.Detail.Info.CreatorDefinedMeeting == nil ||
		metadata.Detail.Info.SystemGenerated.MeetingID != meetingID ||
		metadata.Detail.Info.CreatorDefinedMeeting.HostUserID == "" {
		return errs.ErrInternalServer.WrapMsg("current meeting ownership is unavailable")
	}
	return nil
}

// GetHostedInProgressMeetings lists in-progress meetings currently hosted by userID.
func (s *CatalogService) GetHostedInProgressMeetings(ctx context.Context, userID string) ([]*dto.MeetingInfoSetting, error) {
	if s == nil || s.rooms == nil || s.meetings == nil {
		return nil, errs.ErrInternalServer.WrapMsg("meeting catalog dependencies unavailable")
	}
	rooms, err := s.rooms.GetAllRooms(ctx)
	if err != nil {
		return nil, errs.WrapMsg(err, "current meeting ownership is unavailable")
	}
	var details []*dto.MeetingInfoSetting
	for _, room := range rooms {
		if room == nil || room.Name == "" || model.IsGuildVoiceRoomName(room.Name) {
			continue
		}
		metadata := &dto.MeetingMetadata{}
		metadataErr := json.Unmarshal([]byte(room.Metadata), metadata)
		if metadataErr == nil {
			metadataErr = ValidateCatalogMetadata(room.Name, metadata)
		}
		// Skip unrelated rooms with valid host assignments before querying the database.
		if metadataErr == nil && metadata.Detail.Info.CreatorDefinedMeeting.HostUserID != userID {
			continue
		}

		// Fetch only foreign/unclassified or this user's hosted rooms; creator_user_id remains audit data.
		info, err := s.meetings.TakeCatalog(ctx, room.Name)
		if err != nil {
			if errs.ErrRecordNotFound.Is(err) {
				// Non-business room, room deleted after the LiveKit snapshot, or uncommitted creation.
				continue
			}
			return nil, errs.WrapMsg(err, "get hosted meeting data failed")
		}
		if info == nil || info.MeetingID != room.Name {
			return nil, errs.ErrInternalServer.WrapMsg("invalid meeting catalog record")
		}
		if info.Status != model.MeetingStatusInProgress {
			continue
		}
		if metadataErr != nil {
			// Active in-progress business room with unknown/corrupt ownership must fail closed
			// without exposing raw room.Metadata.
			return nil, errs.ErrInternalServer.WrapMsg("current meeting ownership is unavailable")
		}
		detail, err := s.BuildMeetingDetailWithMetadata(ctx, info, metadata, nil)
		if err != nil {
			return nil, err
		}
		details = append(details, detail)
	}
	return details, nil
}

// BuildMeetingDetailWithMetadata projects a stored meeting record and optional live metadata
// into a wire-compatible MeetingInfoSetting while preserving tri-state E2EE policy.
func (s *CatalogService) BuildMeetingDetailWithMetadata(
	ctx context.Context,
	info *model.MeetingInfo,
	metaData *dto.MeetingMetadata,
	userMap map[string]*model.User,
) (*dto.MeetingInfoSetting, error) {
	if info == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	var creator *model.User
	if userMap != nil {
		creator = userMap[info.CreatorUserID]
	}
	if creator == nil && s != nil && s.users != nil && info.CreatorUserID != "" && !model.IsGuestUserID(info.CreatorUserID) {
		users, err := s.users.FindByUserIDs(ctx, []string{info.CreatorUserID})
		if err != nil {
			logger.FromContext(ctx, s.log).Error("get user info failed", zap.Error(err), zap.String("userID", info.CreatorUserID))
			return nil, errs.WrapMsg(err, "get user info failed")
		}
		if len(users) == 0 || users[0] == nil {
			return nil, errs.ErrRecordNotFound.WrapMsg("creator user not found")
		}
		creator = users[0]
	}
	creatorNickname := strings.TrimSpace(info.CreatorNickname)
	if creator != nil && strings.TrimSpace(creator.Nickname) != "" {
		creatorNickname = creator.Nickname
	}
	if creatorNickname == "" && metaData != nil && metaData.Detail != nil &&
		metaData.Detail.Info != nil && metaData.Detail.Info.SystemGenerated != nil {
		creatorNickname = strings.TrimSpace(metaData.Detail.Info.SystemGenerated.CreatorNickname)
	}
	if creatorNickname == "" && model.IsGuestUserID(info.CreatorUserID) {
		creatorNickname = "Guest"
	}

	systemInfo := &dto.SystemGeneratedMeetingInfo{
		CreatorUserID:   info.CreatorUserID,
		CreatorNickname: creatorNickname,
		Status:          info.Status,
		StartTime:       info.StartTime,
		MeetingID:       info.MeetingID,
	}
	creatorInfo := &dto.CreatorDefinedMeetingInfo{
		Title:           info.Title,
		ScheduledTime:   info.ScheduledTime,
		MeetingDuration: info.MeetingDuration,
		Password:        info.Password,
		HasPassword:     info.Password != "",
		TimeZone:        info.TimeZone,
		HostUserID:      info.CreatorUserID,
	}
	repeatDays := append([]int32(nil), info.RepeatDayOfWeek...)
	repeatInfo := &dto.MeetingRepeatInfo{
		EndDate:          info.EndDate,
		RepeatTimes:      info.RepeatTimes,
		RepeatType:       info.RepeatType,
		UintType:         info.UintType,
		Interval:         info.Interval,
		RepeatDaysOfWeek: repeatDays,
	}

	detail := &dto.MeetingInfoSetting{
		Info: &dto.MeetingInfo{
			SystemGenerated:       systemInfo,
			CreatorDefinedMeeting: creatorInfo,
		},
		RepeatInfo:   repeatInfo,
		E2EERequired: cloneBoolPtr(info.E2EERequired),
	}
	if len(info.InviteeUserIDs) > 0 {
		detail.InviteeUserIDs = append([]string(nil), info.InviteeUserIDs...)
	}

	if trimmed := strings.TrimSpace(info.Setting); trimmed != "" {
		if !strings.HasPrefix(trimmed, "{") {
			return nil, errs.WrapMsg(errs.ErrArgs, "invalid stored meeting settings JSON")
		}
		setting := &dto.MeetingSetting{}
		if err := json.Unmarshal([]byte(trimmed), setting); err != nil {
			return nil, errs.WrapMsg(err, "unmarshal db data failed")
		}
		detail.Setting = setting
	}

	// Live metadata is authoritative for current host and co-host assignments when valid.
	if metaData != nil && metaData.Detail != nil && metaData.Detail.Info != nil && metaData.Detail.Info.CreatorDefinedMeeting != nil {
		detail.Info.CreatorDefinedMeeting.HostUserID = metaData.Detail.Info.CreatorDefinedMeeting.HostUserID
		detail.Info.CreatorDefinedMeeting.CoHostUserID = append([]string(nil), metaData.Detail.Info.CreatorDefinedMeeting.CoHostUserID...)
	}

	return detail, nil
}

func cloneBoolPtr(v *bool) *bool {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}
