// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package auth implements session-backed authentication, refresh token rotation,
// multi-device platform-group quota enforcement, and credential lifecycle management.
package auth

import (
	"context"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	kickOffReasonDuplicatedLogin = "Duplicated Login"
	kickOffReasonLogout          = "Logout"

	asyncNotifyTimeout = 10 * time.Second
)

type targetSessionIDsKey struct{}
type targetDeviceIDsKey struct{}

// WithTargetSessionIDs attaches evicted or logged-out target session IDs to ctx
// for downstream MeetingCleaner handlers.
func WithTargetSessionIDs(ctx context.Context, sessionIDs []string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(sessionIDs) == 0 {
		return ctx
	}
	cp := append([]string(nil), sessionIDs...)
	return context.WithValue(ctx, targetSessionIDsKey{}, cp)
}

// TargetSessionIDsFromContext extracts target session IDs previously attached via WithTargetSessionIDs.
func TargetSessionIDsFromContext(ctx context.Context) []string {
	if ctx == nil {
		return nil
	}
	ids, ok := ctx.Value(targetSessionIDsKey{}).([]string)
	if !ok || len(ids) == 0 {
		return nil
	}
	return append([]string(nil), ids...)
}

// WithTargetDeviceIDs attaches evicted or logged-out target device IDs to ctx
// for downstream MeetingCleaner handlers.
func WithTargetDeviceIDs(ctx context.Context, deviceIDs []string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(deviceIDs) == 0 {
		return ctx
	}
	cp := append([]string(nil), deviceIDs...)
	return context.WithValue(ctx, targetDeviceIDsKey{}, cp)
}

// TargetDeviceIDsFromContext extracts target device IDs previously attached via WithTargetDeviceIDs.
func TargetDeviceIDsFromContext(ctx context.Context) []string {
	if ctx == nil {
		return nil
	}
	ids, ok := ctx.Value(targetDeviceIDsKey{}).([]string)
	if !ok || len(ids) == 0 {
		return nil
	}
	return append([]string(nil), ids...)
}

// MeetingCleaner removes evicted or logged-out user sessions from active LiveKit meetings
// and clears device push tokens where applicable.
type MeetingCleaner interface {
	CleanPreviousMeetings(ctx context.Context, req *dto.CleanPreviousMeetingsReq) error
}

// Service defines the session authentication and credential lifecycle API.
type Service interface {
	LoginWithSession(ctx context.Context, req *dto.LoginWithSessionReq) (*dto.LoginWithSessionResp, error)
	GuestLoginWithSession(ctx context.Context, req *dto.GuestLoginReq) (*dto.LoginWithSessionResp, error)
	RefreshToken(ctx context.Context, req *dto.RefreshTokenReq) (*dto.RefreshTokenResp, error)
	ListUserSessions(ctx context.Context, req *dto.ListUserSessionsReq) (*dto.ListUserSessionsResp, error)
	RevokeSession(ctx context.Context, req *dto.RevokeSessionReq) (*dto.RevokeSessionResp, error)
	LogoutSession(ctx context.Context, req *dto.LogoutSessionReq) (*dto.LogoutSessionResp, error)
	ValidateAccessToken(ctx context.Context, req *dto.ValidateAccessTokenReq) (*dto.ValidateAccessTokenResp, error)
	ValidateSessionLiveness(ctx context.Context, userID, sessionID string) error
	AckSessionVersion(ctx context.Context, req *dto.AckSessionVersionReq) (*dto.AckSessionVersionResp, error)
	RevokeAllUserSessions(ctx context.Context, req *dto.RevokeAllUserSessionsReq) (*dto.RevokeAllUserSessionsResp, error)
	SetUserAccountStatus(ctx context.Context, req *dto.SetUserAccountStatusReq) (*dto.SetUserAccountStatusResp, error)
	ChangePassword(ctx context.Context, req *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error)
}

// Dependencies configures an auth Service instance.
type Dependencies struct {
	Users          repo.UserStore
	Sessions       repo.SessionStore
	JWT            *jwt.Manager
	EventHub       *events.Hub
	MeetingCleaner MeetingCleaner
	TokenConfig    config.TokenConfig
	Logger         *zap.Logger
}

type service struct {
	users          repo.UserStore
	sessions       repo.SessionStore
	jwt            *jwt.Manager
	eventHub       *events.Hub
	meetingCleaner MeetingCleaner
	tokenConfig    config.TokenConfig
	logger         *zap.Logger

	// notifyWG tracks background kick/devices-changed notifications launched via safe.Go
	// so tests can wait deterministically without polling.
	notifyWG sync.WaitGroup
}

// New constructs a session authentication Service from deps.
func New(deps Dependencies) (Service, error) {
	if deps.Users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store is required")
	}
	if deps.JWT == nil {
		return nil, errs.ErrInternalServer.WrapMsg("jwt manager is required")
	}
	log := deps.Logger
	if log == nil {
		log = zap.NewNop()
	}
	return &service{
		users:          deps.Users,
		sessions:       deps.Sessions,
		jwt:            deps.JWT,
		eventHub:       deps.EventHub,
		meetingCleaner: deps.MeetingCleaner,
		tokenConfig:    deps.TokenConfig.Normalized(1),
		logger:         log,
	}, nil
}

// MapRevokeReasonErr maps a persisted session revocation reason to the client-facing error code.
func MapRevokeReasonErr(reason string) error {
	switch strings.TrimSpace(reason) {
	case model.RevokeReasonDuplicatedLogin:
		return errs.ErrKickOffMeeting.WrapMsg("kick off meeting for login duplicated, please login again")
	case model.RevokeReasonAccountDisabled:
		return errs.ErrAccountDisabled.WrapMsg("account is disabled")
	case model.RevokeReasonPasswordChanged:
		return errs.ErrPasswordChanged.WrapMsg("password changed, please login again")
	case model.RevokeReasonReuseDetected:
		return errs.ErrRefreshTokenReuse.WrapMsg("session revoked for token reuse")
	case model.RevokeReasonLogout, model.RevokeReasonTokenRevoked, model.RevokeReasonAdminKick:
		return errs.ErrSessionRevoked.WrapMsg("session revoked, please login again")
	default:
		return errs.ErrTokenInvalid.WrapMsg("session invalid")
	}
}
