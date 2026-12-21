// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"context"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

// CallService defines the call signaling and push registration operations consumed by CallHandler.
type CallService interface {
	StartCall(ctx context.Context, req *dto.StartCallReq) (*dto.StartCallResp, error)
	AcceptCall(ctx context.Context, req *dto.AcceptCallReq) (*dto.AcceptCallResp, error)
	RejectCall(ctx context.Context, req *dto.RejectCallReq) (*dto.RejectCallResp, error)
	CancelCall(ctx context.Context, req *dto.CancelCallReq) (*dto.CancelCallResp, error)
	GetActiveIncomingCall(ctx context.Context, req *dto.GetActiveIncomingCallReq) (*dto.GetActiveIncomingCallResp, error)
	RegisterPushToken(ctx context.Context, req *dto.RegisterPushTokenReq) (*dto.RegisterPushTokenResp, error)
	UnregisterPushToken(ctx context.Context, req *dto.UnregisterPushTokenReq) (*dto.UnregisterPushTokenResp, error)
}

// CallHandler exposes HTTP handlers for /call/* and push token registration routes.
type CallHandler struct {
	svc          CallService
	startLimiter *mw.DualBucketLimiter
}

// NewCallHandler constructs a CallHandler delegating to svc.
func NewCallHandler(svc CallService) *CallHandler {
	return &CallHandler{svc: svc}
}

// WithStartRateLimiter attaches an optional per-user/per-IP limiter for POST /call/start.
func (h *CallHandler) WithStartRateLimiter(limiter *mw.DualBucketLimiter) *CallHandler {
	if h == nil {
		return nil
	}
	h.startLimiter = limiter
	return h
}

// StartCall handles POST /call/start.
func (h *CallHandler) StartCall(c *gin.Context) {
	if h != nil && h.startLimiter != nil {
		if !h.startLimiter.Allow(RequestContext(c), strings.TrimSpace(OpUserID(c)), c.ClientIP()) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"errCode": http.StatusTooManyRequests,
				"errMsg":  "too many call start requests, please try again later",
			})
			return
		}
	}
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("call service unavailable"))
		return
	}
	var req dto.StartCallReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.CallerUserID = OpUserID(c)
	resp, err := h.svc.StartCall(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// AcceptCall handles POST /call/accept.
func (h *CallHandler) AcceptCall(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("call service unavailable"))
		return
	}
	var req dto.AcceptCallReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.CalleeUserID = OpUserID(c)
	resp, err := h.svc.AcceptCall(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// RejectCall handles POST /call/reject.
func (h *CallHandler) RejectCall(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("call service unavailable"))
		return
	}
	var req dto.RejectCallReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.CalleeUserID = OpUserID(c)
	resp, err := h.svc.RejectCall(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// CancelCall handles POST /call/cancel.
func (h *CallHandler) CancelCall(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("call service unavailable"))
		return
	}
	var req dto.CancelCallReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.CallerUserID = OpUserID(c)
	resp, err := h.svc.CancelCall(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// GetActiveIncomingCall handles POST /call/active.
func (h *CallHandler) GetActiveIncomingCall(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("call service unavailable"))
		return
	}
	var req dto.GetActiveIncomingCallReq
	if err := bindOptionalJSON(c, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	req.UserID = OpUserID(c)
	resp, err := h.svc.GetActiveIncomingCall(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// RegisterPushToken handles POST /user/register_push_token.
func (h *CallHandler) RegisterPushToken(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("call service unavailable"))
		return
	}
	var req dto.RegisterPushTokenReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.UserID = OpUserID(c)
	resp, err := h.svc.RegisterPushToken(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UnregisterPushToken handles POST /user/unregister_push_token.
func (h *CallHandler) UnregisterPushToken(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("call service unavailable"))
		return
	}
	var req dto.UnregisterPushTokenReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.UserID = OpUserID(c)
	resp, err := h.svc.UnregisterPushToken(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}
