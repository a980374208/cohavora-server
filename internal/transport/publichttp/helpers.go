// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package publichttp implements thin Gin HTTP handlers for the public business surface.
package publichttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
)

const (
	maxDefaultRequestBodyBytes int64 = 1 << 20  // 1 MiB
	maxAuthRequestBodyBytes    int64 = 64 << 10 // 64 KiB
	maxMediaUploadBodyBytes    int64 = 8 << 20  // 8 MiB
)

const (
	// Gin context fallback keys populated by HTTP auth middleware.
	CtxUserIDKey        = "opUserID"
	CtxOperationIDKey   = "operationID"
	CtxSessionIDKey     = "cohavora_session_id"
	CtxDeviceIDKey      = "cohavora_device_id"
	CtxPlatformKey      = "cohavora_platform"
	CtxPlatformGroupKey = "cohavora_platform_group"
	CtxIsGuestKey       = "cohavora_is_guest"
	CtxNicknameKey      = "cohavora_nickname"
)

// CallerContext extracts request identity and tracing metadata from reqctx on c.Request.Context(),
// falling back to Gin context keys and headers when middleware has not wrapped the stdlib context.
func CallerContext(c *gin.Context) reqctx.RequestContext {
	if c == nil {
		return reqctx.RequestContext{}
	}
	var baseCtx context.Context
	if c.Request != nil {
		baseCtx = c.Request.Context()
	}
	rc := reqctx.FromContext(baseCtx)
	if strings.TrimSpace(rc.UserID) == "" {
		rc.UserID = strings.TrimSpace(c.GetString(CtxUserIDKey))
	}
	if strings.TrimSpace(rc.OperationID) == "" {
		rc.OperationID = strings.TrimSpace(c.GetString(CtxOperationIDKey))
	}
	if strings.TrimSpace(rc.OperationID) == "" {
		rc.OperationID = strings.TrimSpace(c.GetHeader("operationID"))
	}
	if strings.TrimSpace(rc.SessionID) == "" {
		rc.SessionID = strings.TrimSpace(c.GetString(CtxSessionIDKey))
	}
	if strings.TrimSpace(rc.DeviceID) == "" {
		rc.DeviceID = strings.TrimSpace(c.GetString(CtxDeviceIDKey))
	}
	if strings.TrimSpace(rc.Platform) == "" {
		rc.Platform = strings.TrimSpace(c.GetString(CtxPlatformKey))
	}
	if strings.TrimSpace(rc.PlatformGroup) == "" {
		rc.PlatformGroup = strings.TrimSpace(c.GetString(CtxPlatformGroupKey))
	}
	if !rc.IsGuest {
		if v, exists := c.Get(CtxIsGuestKey); exists {
			if b, ok := v.(bool); ok && b {
				rc.IsGuest = true
			}
		}
	}
	if strings.TrimSpace(rc.Nickname) == "" {
		rc.Nickname = strings.TrimSpace(c.GetString(CtxNicknameKey))
	}
	if strings.TrimSpace(rc.ClientIP) == "" && c.Request != nil {
		rc.ClientIP = strings.TrimSpace(c.ClientIP())
	}
	return rc
}

// RequestContext returns a context.Context carrying the normalized CallerContext metadata.
func RequestContext(c *gin.Context) context.Context {
	if c == nil {
		return context.Background()
	}
	base := context.Background()
	if c.Request != nil && c.Request.Context() != nil {
		base = c.Request.Context()
	}
	return reqctx.WithContext(base, CallerContext(c))
}

// OpUserID returns the authenticated caller userID from the request context or Gin context.
func OpUserID(c *gin.Context) string {
	return strings.TrimSpace(CallerContext(c).UserID)
}

func limitPublicRequestBody() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request != nil && c.Request.Body != nil {
			limit := maxDefaultRequestBodyBytes
			if c.Request.URL != nil {
				switch c.Request.URL.Path {
				case "/user/login", "/user/guest_login", "/user/refresh_token", "/user/update_user_password":
					limit = maxAuthRequestBodyBytes
				case "/media/upload":
					limit = maxMediaUploadBodyBytes
				}
			}
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
		}
		c.Next()
	}
}

func bindOptionalJSON(c *gin.Context, dst any) error {
	if c == nil || c.Request == nil || c.Request.Body == nil {
		return nil
	}
	err := c.ShouldBindJSON(dst)
	if err == nil || errors.Is(err, io.EOF) {
		return nil
	}
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		return errs.ErrArgs.WrapMsg("request body exceeds size limit")
	}
	return errs.ErrArgs.WrapMsg("invalid request body")
}
