// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package user implements public user directory lookups, account registration, and password delegation.
package user

import (
	"context"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/password"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	maxGetUsersInfoBatch    = 100
	maxGetUsersInfoRawInput = 200
)

// PasswordUpdater updates a user's password after current-password verification and session revocation.
// Implemented by internal/service/auth.Service.
type PasswordUpdater interface {
	ChangePassword(ctx context.Context, req *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error)
}

// PublicProfileProjector projects batch user public info under the viewer's directory/contact visibility.
// Implemented by internal/service/contact.Service.
type PublicProfileProjector interface {
	ProjectPublicUsersInfo(ctx context.Context, viewerUserID string, users []*model.User) (map[string]*dto.UserPublicInfo, error)
}

// Options configures a user Service.
type Options struct {
	Users           repo.UserStore
	PasswordUpdater PasswordUpdater
	Projector       PublicProfileProjector
	Metrics         *metrics.Registry
	Logger          *zap.Logger
}

// Service implements public user info lookup, registration, and password change delegation.
type Service struct {
	Users           repo.UserStore
	PasswordUpdater PasswordUpdater
	Projector       PublicProfileProjector
	Metrics         *metrics.Registry
	Logger          *zap.Logger
}

// NewService constructs a user Service from opts.
func NewService(opts Options) *Service {
	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}
	return &Service{
		Users:           opts.Users,
		PasswordUpdater: opts.PasswordUpdater,
		Projector:       opts.Projector,
		Metrics:         opts.Metrics,
		Logger:          log,
	}
}

// GetUsersPublicInfo returns visibility-scoped, minimized public profiles for the requested user IDs.
func (s *Service) GetUsersPublicInfo(ctx context.Context, req *dto.GetUsersInfoReq) (*dto.GetUsersInfoResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if len(req.UserIDs) > maxGetUsersInfoRawInput {
		return nil, errs.ErrArgs.WrapMsg("too many userIDs in request; maximum is 100")
	}
	cleanIDs := cleanUniqueNonEmpty(req.UserIDs)
	if len(cleanIDs) == 0 {
		return &dto.GetUsersInfoResp{UsersInfo: []*dto.UserPublicInfo{}}, nil
	}
	if len(cleanIDs) > maxGetUsersInfoBatch {
		return nil, errs.ErrArgs.WrapMsg("too many unique userIDs in request; maximum is 100")
	}
	if s == nil || s.Users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}

	rc := reqctx.FromContext(ctx)
	viewerID := strings.TrimSpace(rc.UserID)
	users, err := s.Users.FindByUserIDs(ctx, cleanIDs)
	if err != nil {
		return nil, err
	}
	foundIDs := make(map[string]struct{}, len(users))
	for _, u := range users {
		if u != nil && u.UserID != "" {
			foundIDs[u.UserID] = struct{}{}
		}
	}
	appendSelfGuestIfRequested := func(dst []*dto.UserPublicInfo) []*dto.UserPublicInfo {
		if viewerID == "" || !model.IsGuestUserID(viewerID) {
			return dst
		}
		if _, ok := foundIDs[viewerID]; ok {
			return dst
		}
		for _, id := range cleanIDs {
			if id == viewerID {
				nick := strings.TrimSpace(rc.Nickname)
				if nick == "" {
					nick = "Guest"
				}
				dst = append(dst, &dto.UserPublicInfo{
					UserID:   viewerID,
					Nickname: nick,
				})
				break
			}
		}
		return dst
	}
	out := make([]*dto.UserPublicInfo, 0, len(users)+1)
	if s.Projector != nil {
		projected, err := s.Projector.ProjectPublicUsersInfo(ctx, viewerID, users)
		if err != nil {
			return nil, err
		}
		for _, u := range users {
			if u == nil {
				continue
			}
			if info := projected[u.UserID]; info != nil {
				out = append(out, info)
			}
		}
		return &dto.GetUsersInfoResp{UsersInfo: appendSelfGuestIfRequested(out)}, nil
	}
	for _, u := range users {
		if u == nil {
			continue
		}
		safeAvatar := urlguard.SanitizeAvatarURL(u.AvatarURL)
		if viewerID != "" && u.UserID == viewerID {
			out = append(out, &dto.UserPublicInfo{
				UserID:     u.UserID,
				Nickname:   u.Nickname,
				Account:    u.Account,
				FaceURL:    safeAvatar,
				AvatarURL:  safeAvatar,
				EmployeeNo: u.EmployeeNo,
				JobTitle:   u.JobTitle,
				Signature:  u.Signature,
				Status:     u.Status,
			})
			continue
		}
		if u.Status == model.UserStatusDisabled {
			continue
		}
		out = append(out, &dto.UserPublicInfo{
			UserID:    u.UserID,
			Nickname:  u.Nickname,
			FaceURL:   safeAvatar,
			AvatarURL: safeAvatar,
		})
	}
	return &dto.GetUsersInfoResp{UsersInfo: appendSelfGuestIfRequested(out)}, nil
}

// RegisterUser creates a new active user account with an allocated 8-digit userID and bcrypt password hash.
func (s *Service) RegisterUser(ctx context.Context, req *dto.RegisterUserReq) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil {
		return errs.ErrArgs.WrapMsg("request is nil")
	}
	if s == nil || s.Users == nil {
		return errs.ErrInternalServer.WrapMsg("user store unavailable")
	}

	account := strings.TrimSpace(req.Account)
	nickname := strings.TrimSpace(req.Nickname)
	if account == "" || nickname == "" {
		return errs.ErrArgs.WrapMsg("account and nickname are required")
	}
	if strings.HasPrefix(strings.ToLower(account), model.GuestUserIDPrefix) {
		return errs.ErrArgs.WrapMsg("account prefix guest_ is reserved")
	}

	hashed, err := password.Hash(req.Password)
	if err != nil {
		return err
	}

	existing, err := s.Users.GetByAccount(ctx, account)
	if err == nil && existing != nil {
		return errs.ErrRegisteredAlready.WrapMsg("account already registered")
	}
	if err != nil && !errs.IsCode(err, errs.RecordNotFoundError) && !errs.IsCode(err, errs.NotFoundAccountErr) {
		return err
	}

	userID, err := s.Users.NextUserID(ctx)
	if err != nil {
		return err
	}
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return errs.ErrInternalServer.WrapMsg("allocated userID is empty")
	}

	u := &model.User{
		UserID:    userID,
		Account:   account,
		Nickname:  nickname,
		Password:  hashed,
		SaltValue: "",
		Email:     strings.TrimSpace(req.Email),
		Phone:     strings.TrimSpace(req.Phone),
		Status:    model.UserStatusActive,
		AuthEpoch: 1,
		UpdatedAt: time.Now().UnixMilli(),
	}
	u.SearchTokens = model.BuildSearchTokens(u)

	for attempt := 0; attempt < 2; attempt++ {
		err := s.Users.Create(ctx, []*model.User{u})
		if err == nil {
			break
		}
		if errs.IsCode(err, errs.DuplicateKeyError) {
			if isAccountDuplicateError(ctx, s.Users, account, err) {
				return errs.ErrRegisteredAlready.WrapMsg("account already registered")
			}
			if attempt == 0 {
				nextID, idErr := s.Users.NextUserID(ctx)
				if idErr == nil {
					if trimmed := strings.TrimSpace(nextID); trimmed != "" && trimmed != u.UserID {
						u.UserID = trimmed
						continue
					}
				}
			}
		}
		return err
	}

	s.Metrics.IncUserRegistered()
	return nil
}

func isAccountDuplicateError(ctx context.Context, users repo.UserStore, account string, dupErr error) bool {
	lower := strings.ToLower(dupErr.Error())
	hasAcct := strings.Contains(lower, "account")
	hasUID := strings.Contains(lower, "user_id") || strings.Contains(lower, "userid")
	if hasAcct && !hasUID {
		return true
	}
	if hasUID && !hasAcct {
		return false
	}
	if users != nil {
		if existing, err := users.GetByAccount(ctx, account); err == nil && existing != nil {
			return true
		}
	}
	return false
}

// UpdateUserPassword delegates password updates to PasswordUpdater.
func (s *Service) UpdateUserPassword(ctx context.Context, req *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil || s.PasswordUpdater == nil {
		return nil, errs.ErrInternalServer.WrapMsg("password updater unavailable")
	}
	return s.PasswordUpdater.ChangePassword(ctx, req)
}

func cleanUniqueNonEmpty(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}
