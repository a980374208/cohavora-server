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

// ContactService defines the directory, profile, and contact operations consumed by ContactHandler.
type ContactService interface {
	GetUserProfile(ctx context.Context, req *dto.GetUserProfileReq) (*dto.GetUserProfileResp, error)
	UpdateUserProfile(ctx context.Context, req *dto.UpdateUserProfileReq) (*dto.UpdateUserProfileResp, error)
	SearchDirectory(ctx context.Context, req *dto.SearchDirectoryReq) (*dto.SearchDirectoryResp, error)
	GetOrgTree(ctx context.Context, req *dto.GetOrgTreeReq) (*dto.GetOrgTreeResp, error)
	GetDeptMembers(ctx context.Context, req *dto.GetDeptMembersReq) (*dto.GetDeptMembersResp, error)
	SyncContactSnapshot(ctx context.Context, req *dto.SyncContactSnapshotReq) (*dto.SyncContactSnapshotResp, error)
	UpsertContactRelation(ctx context.Context, req *dto.UpsertContactRelationReq) (*dto.UpsertContactRelationResp, error)
	RemoveContactRelation(ctx context.Context, req *dto.RemoveContactRelationReq) (*dto.RemoveContactRelationResp, error)
	ManageContactGroup(ctx context.Context, req *dto.ManageContactGroupReq) (*dto.ManageContactGroupResp, error)
	SendContactRequest(ctx context.Context, req *dto.SendContactRequestReq) (*dto.SendContactRequestResp, error)
	HandleContactRequest(ctx context.Context, req *dto.HandleContactRequestReq) (*dto.HandleContactRequestResp, error)
	ListContactRequests(ctx context.Context, req *dto.ListContactRequestsReq) (*dto.ListContactRequestsResp, error)
}

// ContactHandler exposes HTTP handlers for /user/*_profile, /directory/*, and /contact/* routes.
type ContactHandler struct {
	svc            ContactService
	searchLimiter  *mw.DualBucketLimiter
	requestLimiter *mw.DualBucketLimiter
}

// NewContactHandler constructs a ContactHandler delegating to svc.
func NewContactHandler(svc ContactService) *ContactHandler {
	return &ContactHandler{svc: svc}
}

// WithRateLimiters attaches optional per-user/per-IP limiters for directory search and contact requests.
func (h *ContactHandler) WithRateLimiters(searchLimiter, requestLimiter *mw.DualBucketLimiter) *ContactHandler {
	if h == nil {
		return nil
	}
	h.searchLimiter = searchLimiter
	h.requestLimiter = requestLimiter
	return h
}

// GetUserProfile handles POST /user/get_profile.
func (h *ContactHandler) GetUserProfile(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.GetUserProfileReq
	if err := bindOptionalJSON(c, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.GetUserProfile(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpdateUserProfile handles POST /user/update_profile.
func (h *ContactHandler) UpdateUserProfile(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.UpdateUserProfileReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.UserID = OpUserID(c)
	resp, err := h.svc.UpdateUserProfile(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// SearchDirectory handles POST /directory/search.
func (h *ContactHandler) SearchDirectory(c *gin.Context) {
	if h != nil && h.searchLimiter != nil {
		if !h.searchLimiter.Allow(RequestContext(c), strings.TrimSpace(OpUserID(c)), c.ClientIP()) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"errCode": http.StatusTooManyRequests,
				"errMsg":  "too many directory search requests, please try again later",
			})
			return
		}
	}
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.SearchDirectoryReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.SearchDirectory(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// GetOrgTree handles POST /directory/get_org_tree.
func (h *ContactHandler) GetOrgTree(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.GetOrgTreeReq
	if err := bindOptionalJSON(c, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.GetOrgTree(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// GetDeptMembers handles POST /directory/get_dept_members.
func (h *ContactHandler) GetDeptMembers(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.GetDeptMembersReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.GetDeptMembers(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// SyncContactSnapshot handles POST /contact/sync_snapshot.
func (h *ContactHandler) SyncContactSnapshot(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.SyncContactSnapshotReq
	if err := bindOptionalJSON(c, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	req.UserID = OpUserID(c)
	resp, err := h.svc.SyncContactSnapshot(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpsertContactRelation handles POST /contact/upsert_relation.
func (h *ContactHandler) UpsertContactRelation(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.UpsertContactRelationReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OwnerUserID = OpUserID(c)
	resp, err := h.svc.UpsertContactRelation(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// RemoveContactRelation handles POST /contact/remove_relation.
func (h *ContactHandler) RemoveContactRelation(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.RemoveContactRelationReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OwnerUserID = OpUserID(c)
	resp, err := h.svc.RemoveContactRelation(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ManageContactGroup handles POST /contact/manage_group.
func (h *ContactHandler) ManageContactGroup(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.ManageContactGroupReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OwnerUserID = OpUserID(c)
	resp, err := h.svc.ManageContactGroup(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// SendContactRequest handles POST /contact/send_request.
func (h *ContactHandler) SendContactRequest(c *gin.Context) {
	if h != nil && h.requestLimiter != nil {
		if !h.requestLimiter.Allow(RequestContext(c), strings.TrimSpace(OpUserID(c)), c.ClientIP()) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"errCode": http.StatusTooManyRequests,
				"errMsg":  "too many contact requests, please try again later",
			})
			return
		}
	}
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.SendContactRequestReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.FromUserID = OpUserID(c)
	resp, err := h.svc.SendContactRequest(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// HandleContactRequest handles POST /contact/handle_request.
func (h *ContactHandler) HandleContactRequest(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.HandleContactRequestReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.HandleContactRequest(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ListContactRequests handles POST /contact/list_requests.
func (h *ContactHandler) ListContactRequests(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("contact service unavailable"))
		return
	}
	var req dto.ListContactRequestsReq
	if err := bindOptionalJSON(c, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	req.UserID = OpUserID(c)
	resp, err := h.svc.ListContactRequests(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}
