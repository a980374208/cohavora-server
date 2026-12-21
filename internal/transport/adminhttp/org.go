// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package adminhttp implements thin Gin HTTP handlers and embedded UI serving for the admin console.
package adminhttp

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/transport/adminhttp/web"
)

const (
	founderContextKey = "admin_founder_user"
	ctxUserIDKey      = "opUserID"
	ctxOperationIDKey = "operationID"

	maxOrgWriteBodyBytes int64 = 8 << 20 // 8 MiB
	maxOrgQueryBodyBytes int64 = 4 << 20 // 4 MiB

	orgConflictErrMsg = "组织架构已被其他操作更新，请刷新后重试。"
)

// OrgDeptPayload describes a department node in admin org snapshot/commit payloads.
type OrgDeptPayload struct {
	DeptID           string `json:"deptID"`
	DeptCode         string `json:"deptCode,omitempty"`
	ParentID         string `json:"parentID"`
	Name             string `json:"name"`
	AncestorPath     string `json:"ancestorPath,omitempty"`
	SortOrder        int32  `json:"sortOrder"`
	MemberVisibility string `json:"memberVisibility,omitempty"`
	Version          int64  `json:"version,omitempty"`
}

// OrgMemberPayload describes a department membership edge in admin org payloads.
type OrgMemberPayload struct {
	DeptID    string `json:"deptID"`
	UserID    string `json:"userID"`
	IsLeader  bool   `json:"isLeader"`
	SortOrder int32  `json:"sortOrder"`
}

// AdminUserUpdateInput limits founder-side profile edits strictly to jobTitle.
type AdminUserUpdateInput struct {
	UserID   string  `json:"userID"`
	JobTitle *string `json:"jobTitle,omitempty"`
}

// ApplyOrgSnapshotReq carries full or compact organization mutations and optimistic version checks.
type ApplyOrgSnapshotReq struct {
	ExpectedVersion               *int64                 `json:"expectedVersion,omitempty"`
	OrgTreeMemberCounts           *bool                  `json:"orgTreeMemberCounts,omitempty"`
	CrossDepartmentProfileDetails *bool                  `json:"crossDepartmentProfileDetails,omitempty"`
	Departments                   []OrgDeptPayload       `json:"departments"`
	Members                       []OrgMemberPayload     `json:"members"`
	UserUpdates                   []AdminUserUpdateInput `json:"userUpdates,omitempty"`
	RemovalReasons                map[string]string      `json:"removalReasons,omitempty"`
	MemberVisibility              *string                `json:"memberVisibility,omitempty"`
}

// OrgUserPageQuery specifies paginated directory filtering parameters for the admin console.
type OrgUserPageQuery struct {
	Page                int64             `json:"page"`
	Search              string            `json:"search"`
	Scope               string            `json:"scope"`
	Department          string            `json:"department"`
	Include             []string          `json:"include"`
	Exclude             []string          `json:"exclude"`
	LeaderInclude       []string          `json:"leaderInclude"`
	LeaderExclude       []string          `json:"leaderExclude"`
	SearchDepartmentIDs []string          `json:"searchDepartmentIDs"`
	SearchDeptInclude   []string          `json:"searchDeptInclude"`
	SearchDeptExclude   []string          `json:"searchDeptExclude"`
	DraftTitles         map[string]string `json:"draftTitles"`
}

// EmployeeRecordsQuery carries query filters for GET /admin/org/employee_records.
type EmployeeRecordsQuery struct {
	UserID string
	Status string
	Search string
	Page   int64
}

// UpsertDepartmentReq represents POST /admin/org/upsert_department input.
type UpsertDepartmentReq struct {
	Path      string `json:"path"`
	SortOrder int32  `json:"sortOrder"`
}

// OrgService defines organization management operations consumed by OrgHandler.
type OrgService interface {
	GetSnapshot(ctx context.Context) (any, error)
	ApplySnapshot(ctx context.Context, founderUserID, founderAccount string, req *ApplyOrgSnapshotReq) (any, error)
	CommitChanges(ctx context.Context, founderUserID, founderAccount string, req *ApplyOrgSnapshotReq) (any, error)
	GetOverview(ctx context.Context) (any, error)
	GetMemberships(ctx context.Context) (any, error)
	QueryUsers(ctx context.Context, req *OrgUserPageQuery) (any, error)
	GetEmployeeRecords(ctx context.Context, req *EmployeeRecordsQuery) (any, error)
	UpsertDepartment(ctx context.Context, req *UpsertDepartmentReq) (any, error)
}

// OrgHandler exposes HTTP handlers for /admin/org/* endpoints.
type OrgHandler struct {
	svc OrgService
}

// NewOrgHandler constructs an OrgHandler delegating to svc.
func NewOrgHandler(svc OrgService) *OrgHandler {
	return &OrgHandler{svc: svc}
}

func requestContext(c *gin.Context) context.Context {
	if c == nil {
		return context.Background()
	}
	base := context.Background()
	if c.Request != nil && c.Request.Context() != nil {
		base = c.Request.Context()
	}
	rc := reqctx.FromContext(base)
	if strings.TrimSpace(rc.UserID) == "" {
		rc.UserID = strings.TrimSpace(c.GetString(ctxUserIDKey))
	}
	if strings.TrimSpace(rc.OperationID) == "" {
		rc.OperationID = strings.TrimSpace(c.GetString(ctxOperationIDKey))
	}
	if strings.TrimSpace(rc.OperationID) == "" {
		rc.OperationID = strings.TrimSpace(c.GetHeader("operationID"))
	}
	if strings.TrimSpace(rc.ClientIP) == "" && c.Request != nil {
		rc.ClientIP = strings.TrimSpace(c.ClientIP())
	}
	return reqctx.WithContext(base, rc)
}

func currentFounder(c *gin.Context) (userID string, account string) {
	if c != nil {
		if raw, ok := c.Get(founderContextKey); ok {
			if u, ok := raw.(*model.User); ok && u != nil {
				return u.UserID, u.Account
			}
		}
		if rc := reqctx.FromContext(c.Request.Context()); strings.TrimSpace(rc.UserID) != "" {
			return strings.TrimSpace(rc.UserID), ""
		}
		return strings.TrimSpace(c.GetString(ctxUserIDKey)), ""
	}
	return "", ""
}

// GetOrgSnapshot handles GET /admin/org/snapshot.
func (h *OrgHandler) GetOrgSnapshot(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("organization service unavailable"))
		return
	}
	data, err := h.svc.GetSnapshot(requestContext(c))
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, data)
}

// ApplyOrgSnapshot handles POST /admin/org/apply with an 8 MiB body limit and 409 conflict mapping.
func (h *OrgHandler) ApplyOrgSnapshot(c *gin.Context) {
	h.applyOrgChanges(c, false)
}

// CommitOrgChanges handles POST /admin/org/commit with an 8 MiB body limit and 409 conflict mapping.
func (h *OrgHandler) CommitOrgChanges(c *gin.Context) {
	h.applyOrgChanges(c, true)
}

func (h *OrgHandler) applyOrgChanges(c *gin.Context, compact bool) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("organization service unavailable"))
		return
	}
	respCtrl := http.NewResponseController(c.Writer)
	deadline := time.Now().Add(adminBulkImportTimeout)
	_ = respCtrl.SetReadDeadline(deadline)
	_ = respCtrl.SetWriteDeadline(deadline)
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxOrgWriteBodyBytes)
	var req ApplyOrgSnapshotReq
	if err := c.ShouldBindJSON(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			apiresp.GinError(c, errs.ErrArgs.WrapMsg("org snapshot payload exceeds size limit"))
		} else {
			apiresp.GinError(c, errs.ErrArgs.WrapMsg("invalid org snapshot payload"))
		}
		return
	}
	if compact && req.ExpectedVersion == nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("expectedVersion is required"))
		return
	}
	founderUserID, founderAccount := currentFounder(c)
	ctx := requestContext(c)
	var (
		data any
		err  error
	)
	if compact {
		data, err = h.svc.CommitChanges(ctx, founderUserID, founderAccount, &req)
	} else {
		data, err = h.svc.ApplySnapshot(ctx, founderUserID, founderAccount, &req)
	}
	if err != nil {
		if errors.Is(err, repo.ErrOrgWriteSuperseded) {
			c.JSON(http.StatusConflict, gin.H{
				"errCode": http.StatusConflict,
				"errMsg":  orgConflictErrMsg,
			})
			return
		}
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, data)
}

// GetOrgOverview handles GET /admin/org/overview.
func (h *OrgHandler) GetOrgOverview(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("organization service unavailable"))
		return
	}
	data, err := h.svc.GetOverview(requestContext(c))
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, data)
}

// GetOrgMemberships handles GET /admin/org/memberships.
func (h *OrgHandler) GetOrgMemberships(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("organization service unavailable"))
		return
	}
	data, err := h.svc.GetMemberships(requestContext(c))
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, data)
}

// QueryOrgUsers handles POST /admin/org/users/query with a 4 MiB body limit.
func (h *OrgHandler) QueryOrgUsers(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("organization service unavailable"))
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxOrgQueryBodyBytes)
	var req OrgUserPageQuery
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("invalid user page query"))
		return
	}
	data, err := h.svc.QueryUsers(requestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, data)
}

// GetOrgEmployeeRecords handles GET /admin/org/employee_records.
func (h *OrgHandler) GetOrgEmployeeRecords(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("organization service unavailable"))
		return
	}
	page, _ := strconv.ParseInt(c.Query("page"), 10, 64)
	query := &EmployeeRecordsQuery{
		UserID: c.Query("userID"),
		Status: c.Query("status"),
		Search: c.Query("search"),
		Page:   page,
	}
	data, err := h.svc.GetEmployeeRecords(requestContext(c), query)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, data)
}

// UpsertDepartment handles POST /admin/org/upsert_department.
func (h *OrgHandler) UpsertDepartment(c *gin.Context) {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("organization service unavailable"))
		return
	}
	var req UpsertDepartmentReq
	if err := c.ShouldBindJSON(&req); err != nil || strings.TrimSpace(req.Path) == "" {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("department path is required"))
		return
	}
	data, err := h.svc.UpsertDepartment(requestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, data)
}

// RegisterStaticUIRoutes mounts the embedded Admin Console HTML/CSS/JS endpoints on r.
func RegisterStaticUIRoutes(r *gin.Engine) {
	if r == nil {
		return
	}
	webFS := web.StaticFS()
	serveIndex := func(c *gin.Context) {
		raw, err := fs.ReadFile(webFS, "index.html")
		if err != nil {
			c.String(http.StatusInternalServerError, "admin console unavailable")
			return
		}
		c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
		c.Data(http.StatusOK, "text/html; charset=utf-8", raw)
	}
	r.GET("/", serveIndex)
	r.GET("/admin/ui", serveIndex)
	r.GET("/admin/ui/*filepath", func(c *gin.Context) {
		rel := strings.TrimPrefix(c.Param("filepath"), "/")
		if rel == "" || rel == "index.html" {
			serveIndex(c)
			return
		}
		if strings.Contains(rel, "..") || strings.Contains(rel, "\\") || !fs.ValidPath(rel) {
			c.Status(http.StatusNotFound)
			return
		}
		raw, err := fs.ReadFile(webFS, rel)
		if err != nil {
			c.Status(http.StatusNotFound)
			return
		}
		ct := "application/octet-stream"
		switch {
		case strings.HasSuffix(rel, ".css"):
			ct = "text/css; charset=utf-8"
		case strings.HasSuffix(rel, ".js"):
			ct = "application/javascript; charset=utf-8"
		case strings.HasSuffix(rel, ".svg"):
			ct = "image/svg+xml"
		case strings.HasSuffix(rel, ".html"):
			ct = "text/html; charset=utf-8"
		}
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, ct, raw)
	})
}
