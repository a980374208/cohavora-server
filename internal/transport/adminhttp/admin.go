// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package adminhttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	maxImportBodyBytes     int64         = 16 << 20 // 16 MiB
	adminBulkImportTimeout time.Duration = 120 * time.Second
)

func sanitizeAdminBindError(err error) errs.CodeError {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		return errs.ErrArgs.WrapMsg("request body exceeds size limit")
	}
	return errs.ErrArgs.WrapMsg("invalid request payload")
}

// FounderVerifier validates admin JWTs against the server-host founder allowlist.
type FounderVerifier interface {
	VerifyFounderToken(ctx context.Context, rawToken string) (*model.User, error)
}

// AdminService defines founder session and user account moderation operations consumed by AdminHandler.
type AdminService interface {
	Login(ctx context.Context, req *dto.AdminLoginReq) (*dto.AdminLoginResp, error)
	Logout(ctx context.Context, userID string) (*dto.AdminLogoutResp, error)
	GetMe(ctx context.Context, founder *model.User) (*dto.AdminMeResp, error)
	SetUserStatus(ctx context.Context, req *dto.SetUserAccountStatusReq) (*dto.SetUserAccountStatusResp, error)
	ForceLogout(ctx context.Context, req *dto.ForceLogoutUserReq) (*dto.RevokeAllUserSessionsResp, error)
}

// UserRegistrar defines self-service account registration consumed by AdminHandler.
type UserRegistrar interface {
	RegisterUser(ctx context.Context, req *dto.RegisterUserReq) error
}

// UserImporter defines bulk user and department import operations consumed by AdminHandler.
type UserImporter interface {
	ImportUsersJSON(ctx context.Context, r io.Reader) (*dto.ImportUsersResp, error)
	ImportUsersXLSX(ctx context.Context, r io.Reader) (*dto.ImportUsersResp, error)
}

// AdminHandler exposes authentication, founder authorization, registration, import, and moderation handlers.
type AdminHandler struct {
	admin                 AdminService
	verifier              FounderVerifier
	registrar             UserRegistrar
	importer              UserImporter
	disablePublicRegister bool
}

// NewAdminHandler constructs an AdminHandler from its narrow service dependencies.
func NewAdminHandler(admin AdminService, verifier FounderVerifier, registrar UserRegistrar, importer UserImporter) *AdminHandler {
	return &AdminHandler{
		admin:     admin,
		verifier:  verifier,
		registrar: registrar,
		importer:  importer,
	}
}

// SetDisablePublicRegister controls whether POST /admin/user/register rejects public registration with HTTP 403.
func (h *AdminHandler) SetDisablePublicRegister(disable bool) {
	if h != nil {
		h.disablePublicRegister = disable
	}
}

func extractAdminToken(c *gin.Context) string {
	if c == nil {
		return ""
	}
	if tok := strings.TrimSpace(c.GetHeader("token")); tok != "" {
		return tok
	}
	auth := strings.TrimSpace(c.GetHeader("Authorization"))
	if len(auth) >= 7 && strings.EqualFold(auth[:7], "bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return ""
}

func bindFounderContext(c *gin.Context, u *model.User) {
	if c == nil || u == nil {
		return
	}
	c.Set(ctxUserIDKey, u.UserID)
	c.Set(founderContextKey, u)
	if c.Request != nil {
		rc := reqctx.FromContext(c.Request.Context())
		if strings.TrimSpace(rc.OperationID) == "" {
			rc.OperationID = strings.TrimSpace(c.GetString(ctxOperationIDKey))
		}
		if strings.TrimSpace(rc.OperationID) == "" {
			rc.OperationID = strings.TrimSpace(c.GetHeader("operationID"))
		}
		rc.UserID = u.UserID
		if strings.TrimSpace(rc.ClientIP) == "" {
			rc.ClientIP = strings.TrimSpace(c.ClientIP())
		}
		c.Request = c.Request.WithContext(reqctx.WithContext(c.Request.Context(), rc))
	}
}

func isFounderPermissionErr(err error) bool {
	return errs.IsCode(err, errs.NoPermissionError) ||
		errs.IsCode(err, errs.AccountDisabledError) ||
		errs.IsCode(err, errs.PasswordChangedError)
}

func errorDetailOrFallback(err error, fallback string) string {
	if err == nil {
		return fallback
	}
	if ce, ok := errs.Unwrap(err).(errs.CodeError); ok {
		if d := strings.TrimSpace(ce.Detail()); d != "" {
			return d
		}
	}
	return fallback
}

// RequireFounder authenticates the admin token from `token` or `Authorization: Bearer <token>`,
// enforces founder membership, and binds the verified *model.User to Gin and reqctx.
func (h *AdminHandler) RequireFounder() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || h.verifier == nil {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
				"errCode": errs.NoPermissionError,
				"errMsg":  "no organization founders configured on server host",
			})
			return
		}
		if fc, ok := h.verifier.(interface{ FoundersCount() int }); ok && fc.FoundersCount() == 0 {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
				"errCode": errs.NoPermissionError,
				"errMsg":  "no organization founders configured on server host",
			})
			return
		}

		rawTok := extractAdminToken(c)
		if rawTok == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
				"errCode": errs.TokenInvalidError,
				"errMsg":  "missing admin token",
			})
			return
		}

		user, err := h.verifier.VerifyFounderToken(requestContext(c), rawTok)
		if err != nil || user == nil {
			if isFounderPermissionErr(err) {
				c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
					"errCode": errs.NoPermissionError,
					"errMsg":  errorDetailOrFallback(err, "only server-designated organization founders can perform this action"),
				})
				return
			}
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
				"errCode": errs.TokenInvalidError,
				"errMsg":  errorDetailOrFallback(err, "invalid or expired admin token"),
			})
			return
		}

		bindFounderContext(c, user)
		c.Next()
	}
}

// Login handles POST /admin/login.
func (h *AdminHandler) Login(c *gin.Context) {
	if h == nil || h.admin == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("admin service unavailable"))
		return
	}
	var req dto.AdminLoginReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, sanitizeAdminBindError(err))
		return
	}
	resp, err := h.admin.Login(requestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// RegisterUser handles POST /admin/user/register, returning data: nil on success.
func (h *AdminHandler) RegisterUser(c *gin.Context) {
	if h != nil && h.disablePublicRegister {
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
			"errCode": errs.NoPermissionError,
			"errMsg":  "public user registration is disabled",
		})
		return
	}
	if h == nil || h.registrar == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("user registration service unavailable"))
		return
	}
	var req dto.RegisterUserReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, sanitizeAdminBindError(err))
		return
	}
	if strings.TrimSpace(req.Account) == "" {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("account is required"))
		return
	}
	if len(strings.TrimSpace(req.Password)) < 6 || len(req.Password) > 72 {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("password must contain 6-72 bytes"))
		return
	}
	if err := h.registrar.RegisterUser(requestContext(c), &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, nil)
}

// Logout handles POST /admin/logout.
func (h *AdminHandler) Logout(c *gin.Context) {
	if h == nil || h.admin == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("admin service unavailable"))
		return
	}
	userID, _ := currentFounder(c)
	resp, err := h.admin.Logout(requestContext(c), userID)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// GetMe handles GET /admin/me.
func (h *AdminHandler) GetMe(c *gin.Context) {
	if h == nil || h.admin == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("admin service unavailable"))
		return
	}
	raw, ok := c.Get(founderContextKey)
	if !ok {
		apiresp.GinError(c, errs.ErrNoPermission.WrapMsg("founder context missing"))
		return
	}
	u, ok := raw.(*model.User)
	if !ok || u == nil {
		apiresp.GinError(c, errs.ErrNoPermission.WrapMsg("founder context missing"))
		return
	}
	resp, err := h.admin.GetMe(requestContext(c), u)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ImportUsersJSON handles POST /admin/user/import/json reading multipart field "data".
func (h *AdminHandler) ImportUsersJSON(c *gin.Context) {
	h.handleImport(c, false)
}

// ImportUsersXLSX handles POST /admin/user/import/xlsx reading multipart field "data".
func (h *AdminHandler) ImportUsersXLSX(c *gin.Context) {
	h.handleImport(c, true)
}

func (h *AdminHandler) handleImport(c *gin.Context, isXLSX bool) {
	if h == nil || h.importer == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("user import service unavailable"))
		return
	}
	respCtrl := http.NewResponseController(c.Writer)
	deadline := time.Now().Add(adminBulkImportTimeout)
	_ = respCtrl.SetReadDeadline(deadline)
	_ = respCtrl.SetWriteDeadline(deadline)
	if c.Request != nil && c.Request.Body != nil {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxImportBodyBytes)
	}
	file, _, err := c.Request.FormFile("data")
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			apiresp.GinError(c, errs.ErrArgs.WrapMsg("import file exceeds size limit"))
		} else {
			apiresp.GinError(c, errs.ErrArgs.WrapMsg("missing or invalid multipart form file"))
		}
		return
	}
	defer func() {
		_ = file.Close()
	}()

	ctx := requestContext(c)
	var resp *dto.ImportUsersResp
	if isXLSX {
		resp, err = h.importer.ImportUsersXLSX(ctx, file)
	} else {
		resp, err = h.importer.ImportUsersJSON(ctx, file)
	}
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// SetUserStatus handles POST /admin/user/set_status.
func (h *AdminHandler) SetUserStatus(c *gin.Context) {
	if h == nil || h.admin == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("admin service unavailable"))
		return
	}
	var req dto.SetUserAccountStatusReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, sanitizeAdminBindError(err))
		return
	}
	req.UserID = strings.TrimSpace(req.UserID)
	req.Reason = strings.TrimSpace(req.Reason)
	req.OperatorUserID, _ = currentFounder(c)
	if req.UserID == "" || (req.Status != model.UserStatusActive && req.Status != model.UserStatusDisabled) {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("valid userID and status (0 or 1) are required"))
		return
	}
	resp, err := h.admin.SetUserStatus(requestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ForceLogout handles POST /admin/user/force_logout.
func (h *AdminHandler) ForceLogout(c *gin.Context) {
	if h == nil || h.admin == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("admin service unavailable"))
		return
	}
	var req dto.ForceLogoutUserReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, sanitizeAdminBindError(err))
		return
	}
	req.UserID = strings.TrimSpace(req.UserID)
	req.Reason = strings.TrimSpace(req.Reason)
	req.OperatorUserID, _ = currentFounder(c)
	if req.UserID == "" {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("userID is required"))
		return
	}
	resp, err := h.admin.ForceLogout(requestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}
