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
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// PasswordUpdater updates a user's password after current-password verification and session revocation.
// Implemented by internal/service/auth.Service.
type PasswordUpdater interface {
	ChangePassword(ctx context.Context, req *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error)
}

// Options configures a user Service.
type Options struct {
	Users           repo.UserStore
	PasswordUpdater PasswordUpdater
	Metrics         *metrics.Registry
	Logger          *zap.Logger
}

// Service implements public user info lookup, registration, and password change delegation.
type Service struct {
	Users           repo.UserStore
	PasswordUpdater PasswordUpdater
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
		Metrics:         opts.Metrics,
		Logger:          log,
	}
}

// GetUsersPublicInfo returns sanitized public profiles for the requested user IDs.
func (s *Service) GetUsersPublicInfo(ctx context.Context, req *dto.GetUsersInfoReq) (*dto.GetUsersInfoResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	cleanIDs := cleanNonEmpty(req.UserIDs)
	if len(cleanIDs) == 0 {
		return &dto.GetUsersInfoResp{UsersInfo: []*dto.UserPublicInfo{}}, nil
	}
	if s == nil || s.Users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}

	users, err := s.Users.FindByUserIDs(ctx, cleanIDs)
	if err != nil {
		return nil, err
	}
	out := make([]*dto.UserPublicInfo, 0, len(users))
	for _, u := range users {
		if u == nil {
			continue
		}
		out = append(out, &dto.UserPublicInfo{
			UserID:     u.UserID,
			Nickname:   u.Nickname,
			Account:    u.Account,
			FaceURL:    u.AvatarURL,
			AvatarURL:  u.AvatarURL,
			Email:      u.Email,
			Phone:      u.Phone,
			EmployeeNo: u.EmployeeNo,
			JobTitle:   u.JobTitle,
			Signature:  u.Signature,
			Status:     u.Status,
		})
	}
	return &dto.GetUsersInfoResp{UsersInfo: out}, nil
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

func cleanNonEmpty(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, raw := range items {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
