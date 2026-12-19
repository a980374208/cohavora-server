// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

// AuthService defines session authentication and credential lifecycle operations consumed by UserHandler.
type AuthService interface {
	LoginWithSession(ctx context.Context, req *dto.LoginWithSessionReq) (*dto.LoginWithSessionResp, error)
	RefreshToken(ctx context.Context, req *dto.RefreshTokenReq) (*dto.RefreshTokenResp, error)
	ListUserSessions(ctx context.Context, req *dto.ListUserSessionsReq) (*dto.ListUserSessionsResp, error)
	RevokeSession(ctx context.Context, req *dto.RevokeSessionReq) (*dto.RevokeSessionResp, error)
	LogoutSession(ctx context.Context, req *dto.LogoutSessionReq) (*dto.LogoutSessionResp, error)
	ChangePassword(ctx context.Context, req *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error)
}

// UserAccountService defines user public-info lookup operations consumed by UserHandler.
type UserAccountService interface {
	GetUsersInfo(ctx context.Context, req *dto.GetUsersInfoReq) (*dto.GetUsersInfoResp, error)
}

// UserHandler exposes HTTP handlers for /user/login, session lifecycle, password update, and user info queries.
type UserHandler struct {
	auth           AuthService
	users          UserAccountService
	refreshLimiter *mw.DualBucketLimiter
}

// NewUserHandler constructs a UserHandler delegating to auth and users.
func NewUserHandler(auth AuthService, users UserAccountService, refreshLimiter *mw.DualBucketLimiter) *UserHandler {
	return &UserHandler{
		auth:           auth,
		users:          users,
		refreshLimiter: refreshLimiter,
	}
}

func readLimitedJSON(c *gin.Context, maxBytes int64, dst any) error {
	if c == nil || c.Request == nil || c.Request.Body == nil {
		return errs.ErrArgs.WrapMsg("request body is empty")
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBytes)
	rawBody, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return errs.ErrArgs.WrapMsg("read body failed")
	}
	if err := json.Unmarshal(rawBody, dst); err != nil {
		return errs.ErrArgs.WrapMsg(err.Error())
	}
	return nil
}

// Login handles POST /user/login with a 64 KiB body cap and client IP attribution.
func (h *UserHandler) Login(c *gin.Context) {
	if h == nil || h.auth == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("session service unavailable"))
		return
	}
	var req dto.LoginWithSessionReq
	if err := readLimitedJSON(c, maxAuthRequestBodyBytes, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	if strings.TrimSpace(req.DeviceID) == "" {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("deviceID required"))
		return
	}
	req.ClientIP = c.ClientIP()
	resp, err := h.auth.LoginWithSession(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// RefreshToken handles POST /user/refresh_token with a 64 KiB body cap and dual-bucket rate limiting.
func (h *UserHandler) RefreshToken(c *gin.Context) {
	if h == nil || h.auth == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("session service unavailable"))
		return
	}
	var req dto.RefreshTokenReq
	if err := readLimitedJSON(c, maxAuthRequestBodyBytes, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	if h.refreshLimiter != nil {
		var fineKey string
		if trimmedRT := strings.TrimSpace(req.RefreshToken); trimmedRT != "" {
			hashHex := jwt.HashRefreshToken(trimmedRT)
			if len(hashHex) >= 16 {
				fineKey = hashHex[:16]
			}
		}
		if fineKey == "" {
			fineKey = strings.TrimSpace(req.DeviceID)
		}
		if !h.refreshLimiter.Allow(RequestContext(c), fineKey, c.ClientIP()) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"errCode": http.StatusTooManyRequests,
				"errMsg":  "too many refresh requests, please try again later",
			})
			return
		}
	}
	if strings.TrimSpace(req.DeviceID) == "" {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("deviceID required"))
		return
	}
	req.ClientIP = c.ClientIP()
	resp, err := h.auth.RefreshToken(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ListSessions handles POST /user/sessions.
func (h *UserHandler) ListSessions(c *gin.Context) {
	if h == nil || h.auth == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("session service unavailable"))
		return
	}
	rc := CallerContext(c)
	resp, err := h.auth.ListUserSessions(RequestContext(c), &dto.ListUserSessionsReq{
		UserID:           rc.UserID,
		CurrentSessionID: rc.SessionID,
	})
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// RevokeSession handles POST /user/revoke_session.
func (h *UserHandler) RevokeSession(c *gin.Context) {
	if h == nil || h.auth == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("session service unavailable"))
		return
	}
	var body struct {
		SessionID string `json:"sessionID"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	rc := CallerContext(c)
	resp, err := h.auth.RevokeSession(RequestContext(c), &dto.RevokeSessionReq{
		UserID:           rc.UserID,
		TargetSessionID:  body.SessionID,
		CurrentSessionID: rc.SessionID,
	})
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// GetUsersInfo handles POST /user/get_users_info.
func (h *UserHandler) GetUsersInfo(c *gin.Context) {
	if h == nil || h.users == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("user service unavailable"))
		return
	}
	var req dto.GetUsersInfoReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	resp, err := h.users.GetUsersInfo(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpdateUserPassword handles POST /user/update_user_password with a 64 KiB body cap.
func (h *UserHandler) UpdateUserPassword(c *gin.Context) {
	if h == nil || h.auth == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("session service unavailable"))
		return
	}
	var req dto.ChangePasswordReq
	if err := readLimitedJSON(c, maxAuthRequestBodyBytes, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	if strings.TrimSpace(req.UserID) == "" {
		req.UserID = OpUserID(c)
	}
	resp, err := h.auth.ChangePassword(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// Logout handles POST /user/logout, revoking the current authenticated session.
func (h *UserHandler) Logout(c *gin.Context) {
	if h == nil || h.auth == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("session service unavailable"))
		return
	}
	var body struct {
		UserID string `json:"userID"`
	}
	if err := bindOptionalJSON(c, &body); err != nil {
		apiresp.GinError(c, err)
		return
	}
	rc := CallerContext(c)
	userID := strings.TrimSpace(body.UserID)
	if userID == "" {
		userID = rc.UserID
	}
	resp, err := h.auth.LogoutSession(RequestContext(c), &dto.LogoutSessionReq{
		UserID:    userID,
		SessionID: rc.SessionID,
	})
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}
