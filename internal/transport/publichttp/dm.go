// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"context"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

// DirectMessageService defines the 1v1 DM operations consumed by DirectMessageHandler.
type DirectMessageService interface {
	ListThreads(ctx context.Context, req *dto.ListDmThreadsReq) (*dto.ListDmThreadsResp, error)
	OpenThread(ctx context.Context, req *dto.OpenDmThreadReq) (*dto.OpenDmThreadResp, error)
	History(ctx context.Context, req *dto.DmHistoryReq) (*dto.DmHistoryResp, error)
	Send(ctx context.Context, req *dto.DmSendReq) (*dto.DmSendResp, error)
}

// DirectMessageHandler exposes HTTP handlers for /dm/* routes.
type DirectMessageHandler struct {
	svc         DirectMessageService
	sendLimiter *mw.DualBucketLimiter
}

// NewDirectMessageHandler constructs a DirectMessageHandler delegating to svc.
func NewDirectMessageHandler(svc DirectMessageService) *DirectMessageHandler {
	return &DirectMessageHandler{svc: svc}
}

// WithSendRateLimiter attaches an optional per-user/per-IP DualBucketLimiter for POST /dm/send.
func (h *DirectMessageHandler) WithSendRateLimiter(limiter *mw.DualBucketLimiter) *DirectMessageHandler {
	if h == nil {
		return nil
	}
	h.sendLimiter = limiter
	return h
}

func (h *DirectMessageHandler) ensureSvc(c *gin.Context) bool {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("direct message service unavailable"))
		return false
	}
	return true
}

// ListThreads handles POST /dm/list_threads.
func (h *DirectMessageHandler) ListThreads(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ListDmThreadsReq
	if err := bindOptionalJSON(c, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ListThreads(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// OpenThread handles POST /dm/open_thread.
func (h *DirectMessageHandler) OpenThread(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.OpenDmThreadReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.OpenThread(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// History handles POST /dm/history.
func (h *DirectMessageHandler) History(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.DmHistoryReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.History(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// Send handles POST /dm/send.
func (h *DirectMessageHandler) Send(c *gin.Context) {
	if h != nil && !checkDualBucket(c, h.sendLimiter, "too many direct message requests, please try again later") {
		return
	}
	if !h.ensureSvc(c) {
		return
	}
	var req dto.DmSendReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.Send(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}
