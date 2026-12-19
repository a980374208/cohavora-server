// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package adminhttp

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

const (
	maxAdminDefaultBodyBytes int64 = 1 << 20  // 1 MiB
	maxAdminAuthBodyBytes    int64 = 64 << 10 // 64 KiB
)

// RouterDeps provides services and optional rate-limiter overrides for RegisterRoutes.
type RouterDeps struct {
	Admin                 AdminService
	Verifier              FounderVerifier
	Registrar             UserRegistrar
	Importer              UserImporter
	Org                   OrgService
	Redis                 goredis.UniversalClient
	AuthLimiter           *mw.IPRateLimiter
	DisablePublicRegister bool
	ExtraMiddleware       []gin.HandlerFunc
}

func limitAdminRequestBody() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request != nil && c.Request.Body != nil {
			limit := maxAdminDefaultBodyBytes
			if c.Request.URL != nil {
				switch c.Request.URL.Path {
				case "/admin/login", "/admin/user/register":
					limit = maxAdminAuthBodyBytes
				case "/admin/user/import/json", "/admin/user/import/xlsx":
					limit = maxImportBodyBytes
				case "/admin/org/apply", "/admin/org/commit":
					limit = maxOrgWriteBodyBytes
				case "/admin/org/users/query":
					limit = maxOrgQueryBodyBytes
				}
			}
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
		}
		c.Next()
	}
}

// RegisterRoutes mounts CORS, the 3 embedded Admin Console static UI routes,
// the 2 public rate-limited auth/registration routes, and all 14 founder-only routes.
func RegisterRoutes(engine *gin.Engine, deps RouterDeps) {
	if engine == nil {
		return
	}

	engine.Use(mw.AdminCorsHandler())
	engine.Use(limitAdminRequestBody())
	for _, extra := range deps.ExtraMiddleware {
		if extra != nil {
			engine.Use(extra)
		}
	}

	// 3 static UI routes: GET /, GET /admin/ui, GET /admin/ui/*filepath
	RegisterStaticUIRoutes(engine)

	authLimiter := deps.AuthLimiter
	if authLimiter == nil {
		authLimiter = mw.NewRedisIPRateLimiter(deps.Redis, "admin_auth", 20, time.Minute)
	}

	adminHandler := NewAdminHandler(deps.Admin, deps.Verifier, deps.Registrar, deps.Importer)
	adminHandler.SetDisablePublicRegister(deps.DisablePublicRegister)
	orgHandler := NewOrgHandler(deps.Org)

	adminGroup := engine.Group("/admin", mw.EnsureSyntheticOperationID("adm-"))
	{
		// 2 public rate-limited routes
		adminGroup.POST("/login", authLimiter.Middleware(), adminHandler.Login)
		adminGroup.POST("/user/register", authLimiter.Middleware(), adminHandler.RegisterUser)

		// 14 founder-only routes
		founderGroup := adminGroup.Group("", adminHandler.RequireFounder(), func(c *gin.Context) {
			c.Header("Cache-Control", "no-store")
			c.Next()
		})
		{
			founderGroup.POST("/logout", adminHandler.Logout)
			founderGroup.GET("/me", adminHandler.GetMe)
			founderGroup.GET("/org/snapshot", orgHandler.GetOrgSnapshot)
			founderGroup.POST("/org/apply", orgHandler.ApplyOrgSnapshot)
			founderGroup.GET("/org/overview", orgHandler.GetOrgOverview)
			founderGroup.GET("/org/memberships", orgHandler.GetOrgMemberships)
			founderGroup.POST("/org/users/query", orgHandler.QueryOrgUsers)
			founderGroup.GET("/org/employee_records", orgHandler.GetOrgEmployeeRecords)
			founderGroup.POST("/org/commit", orgHandler.CommitOrgChanges)
			founderGroup.POST("/org/upsert_department", orgHandler.UpsertDepartment)
			founderGroup.POST("/user/import/json", adminHandler.ImportUsersJSON)
			founderGroup.POST("/user/import/xlsx", adminHandler.ImportUsersXLSX)
			founderGroup.POST("/user/set_status", adminHandler.SetUserStatus)
			founderGroup.POST("/user/force_logout", adminHandler.ForceLogout)
		}
	}
}
