// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mw

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
)

// Gin context keys shared between HTTP middleware, handlers, and WebSocket gateway.
const (
	CtxUserIDKey        = "opUserID"
	CtxOperationIDKey   = "operationID"
	CtxSessionIDKey     = "cohavora_session_id"
	CtxDeviceIDKey      = "cohavora_device_id"
	CtxPlatformKey      = "cohavora_platform"
	CtxPlatformGroupKey = "cohavora_platform_group"
	CtxIsGuestKey       = "cohavora_is_guest"
	CtxNicknameKey      = "cohavora_nickname"
)

// PublicCorsHandler applies permissive CORS headers for the public HTTP/WS surface (:11102)
// and short-circuits OPTIONS preflight requests with 204 No Content.
func PublicCorsHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Access-Control-Allow-Origin", "*")
		c.Header("Access-Control-Allow-Headers", "*")
		c.Header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		c.Header("Access-Control-Expose-Headers", "Content-Length, Access-Control-Allow-Origin, Access-Control-Allow-Headers, Cache-Control, Content-Language, Content-Type")
		c.Header("Access-Control-Max-Age", "172800")
		c.Header("Access-Control-Allow-Credentials", "false")
		if c.Request != nil && c.Request.Method == http.MethodOptions {
			c.AbortWithStatus(http.StatusNoContent)
			return
		}
		c.Next()
	}
}

// AdminCorsHandler applies CORS headers for the admin console HTTP surface (:11022)
// and short-circuits OPTIONS preflight requests with 204 No Content.
func AdminCorsHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Access-Control-Allow-Origin", "*")
		c.Header("Access-Control-Allow-Headers", "*")
		c.Header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		c.Header("Access-Control-Expose-Headers", "Content-Length, Content-Type")
		if c.Request != nil && c.Request.Method == http.MethodOptions {
			c.AbortWithStatus(http.StatusNoContent)
			return
		}
		c.Next()
	}
}

func bindOperationID(c *gin.Context, opID string) {
	if c == nil || opID == "" {
		return
	}
	c.Set(CtxOperationIDKey, opID)
	if c.Request != nil {
		rc := reqctx.FromContext(c.Request.Context())
		rc.OperationID = opID
		if rc.ClientIP == "" {
			rc.ClientIP = strings.TrimSpace(c.ClientIP())
		}
		c.Request = c.Request.WithContext(reqctx.WithContext(c.Request.Context(), rc))
	}
}

func newSyntheticOperationID(prefix string) string {
	hexID := strings.ReplaceAll(uuid.NewString(), "-", "")
	return prefix + hexID[:12]
}

// EnsureSyntheticOperationID guarantees a non-empty operationID on the request header,
// Gin context, and reqctx, synthesizing `<prefix><12-hex-chars>` when omitted or blank.
func EnsureSyntheticOperationID(prefix string) gin.HandlerFunc {
	return func(c *gin.Context) {
		opID := strings.TrimSpace(c.GetHeader("operationID"))
		if opID == "" {
			opID = newSyntheticOperationID(prefix)
			if c.Request != nil {
				if c.Request.Header == nil {
					c.Request.Header = make(http.Header)
				}
				c.Request.Header.Set("operationID", opID)
			}
		}
		bindOperationID(c, opID)
		c.Next()
	}
}

// ParseOperationID requires a non-empty operationID header on POST requests and propagates
// any present operationID into Gin context and reqctx.
func ParseOperationID() gin.HandlerFunc {
	return func(c *gin.Context) {
		opID := strings.TrimSpace(c.GetHeader("operationID"))
		if c.Request != nil && c.Request.Method == http.MethodPost && opID == "" {
			c.Abort()
			apiresp.GinError(c, errs.ErrArgs.WrapMsg("header must have operationID"))
			return
		}
		if opID != "" {
			bindOperationID(c, opID)
		}
		c.Next()
	}
}
