// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mw

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/inflight"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
)

// TokenValidator validates access tokens against authoritative persistent storage
// and records version acknowledgements when Redis hot-path validation hits an unacked version.
type TokenValidator interface {
	ValidateAccessToken(ctx context.Context, req *dto.ValidateAccessTokenReq) (*dto.ValidateAccessTokenResp, error)
	AckSessionVersion(ctx context.Context, req *dto.AckSessionVersionReq) (*dto.AckSessionVersionResp, error)
}

// AuthOptions configures AuthMiddleware.
type AuthOptions struct {
	JWT         *jwt.Manager
	Redis       goredis.UniversalClient
	Validator   TokenValidator
	TokenConfig config.TokenConfig
	Logger      *zap.Logger
}

// AuthMiddleware validates session-backed access JWTs via the Redis hot path with
// authoritative fallback to TokenValidator, distinguishing auth rejections from 503 outages.
type AuthMiddleware struct {
	jwt              *jwt.Manager
	rdb              goredis.UniversalClient
	validator        TokenValidator
	accessVerGraceMs int64
	log              *zap.Logger
	ackGroup         inflight.Group[struct{}]
}

// NewAuthMiddleware constructs an AuthMiddleware from opts.
func NewAuthMiddleware(opts AuthOptions) *AuthMiddleware {
	graceSec := opts.TokenConfig.Normalized(1).AccessVersionGraceSeconds
	graceMs := int64(graceSec) * 1000
	if graceMs <= 0 {
		graceMs = 30_000
	}
	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}
	return &AuthMiddleware{
		jwt:              opts.JWT,
		rdb:              opts.Redis,
		validator:        opts.Validator,
		accessVerGraceMs: graceMs,
		log:              log,
	}
}

func (m *AuthMiddleware) parseClaims(c *gin.Context) (*jwt.AccessClaims, string, error) {
	userToken := strings.TrimSpace(c.GetHeader("token"))
	if userToken == "" {
		return nil, "", errs.ErrTokenInvalid.WrapMsg("missing token")
	}
	claims, err := m.jwt.ParseAccessToken(userToken)
	if err != nil {
		return nil, "", err
	}
	if strings.TrimSpace(claims.SessionID) == "" {
		return nil, "", errs.ErrTokenInvalid.WrapMsg("sessionID required")
	}
	return claims, userToken, nil
}

func isAuthRejectionCode(code int) bool {
	if code >= errs.TokenExpiredError && code <= errs.TokenNotExistError {
		return true
	}
	switch code {
	case errs.ArgsError,
		errs.UserIDNotFoundError,
		errs.NotFoundAccountErr,
		errs.NotFoundUserTokenErr,
		errs.KickOffMeetingError,
		errs.RefreshTokenInvalidError,
		errs.AccountDisabledError,
		errs.PasswordChangedError,
		errs.SessionRevokedError,
		errs.RefreshTokenExpiredError,
		errs.RefreshTokenReuseError:
		return true
	default:
		return false
	}
}

func wsReasonForError(code int) (statusCode string, msg string) {
	switch code {
	case errs.TokenExpiredError:
		return "token_expired", "access token expired"
	case errs.KickOffMeetingError:
		return "duplicated_login", "session replaced by another login"
	case errs.AccountDisabledError:
		return "account_disabled", "account has been disabled"
	case errs.PasswordChangedError:
		return "password_changed", "password changed, please login again"
	case errs.RefreshTokenExpiredError:
		return "refresh_expired", "session expired, please login again"
	case errs.SessionRevokedError, errs.RefreshTokenReuseError, errs.RefreshTokenInvalidError:
		return "token_revoked", "session has been revoked"
	default:
		return "token_invalid", "invalid or expired token"
	}
}

func mapRevokeReasonErr(reason string) error {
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

// CheckToken authenticates HTTP routes via the `token` header (accepting both regular account and guest sessions).
// Auth rejections return HTTP 200 JSON envelopes; transient backend outages return HTTP 503.
func (m *AuthMiddleware) CheckToken() gin.HandlerFunc {
	return m.checkTokenWithPolicy(true)
}

// CheckAccountToken authenticates HTTP routes via the `token` header and rejects guest sessions with ErrNoPermission.
func (m *AuthMiddleware) CheckAccountToken() gin.HandlerFunc {
	return m.checkTokenWithPolicy(false)
}

func (m *AuthMiddleware) checkTokenWithPolicy(allowGuest bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		if m == nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
				"errCode": errs.ServerInternalError,
				"errMsg":  "authentication service temporarily unavailable",
			})
			return
		}
		claims, userToken, err := m.parseClaims(c)
		if err != nil {
			c.Abort()
			apiresp.GinError(c, err)
			return
		}
		resolved, err := m.validateSession(c, claims, userToken)
		if err != nil {
			code := errs.ExtractCode(err)
			if !isAuthRejectionCode(code) {
				logger.FromContext(c.Request.Context(), m.log).Warn("http auth validation backend unavailable", zap.Error(err))
				c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
					"errCode": errs.ServerInternalError,
					"errMsg":  "authentication service temporarily unavailable",
				})
				return
			}
			c.Abort()
			apiresp.GinError(c, err)
			return
		}
		if !allowGuest && (resolved.IsGuest || model.IsGuestUserID(resolved.UserID)) {
			c.Abort()
			apiresp.GinError(c, errs.ErrNoPermission.WrapMsg("guest session cannot access account-only resource"))
			return
		}
		m.bindSessionContext(c, resolved)
		c.Next()
	}
}

// CheckTokenWS authenticates WebSocket upgrade requests (`GET /ws/events`),
// returning HTTP 401 with `X-Api-Status-Code` / `X-Api-Message` on auth rejections
// and HTTP 503 without those headers on transient backend outages.
func (m *AuthMiddleware) CheckTokenWS() gin.HandlerFunc {
	return func(c *gin.Context) {
		if m == nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
				"code":    "service_unavailable",
				"message": "authentication service temporarily unavailable",
			})
			return
		}
		claims, userToken, err := m.parseClaims(c)
		if err != nil {
			code := errs.ExtractCode(err)
			if code == errs.UnknownCode || code == 0 {
				code = errs.TokenInvalidError
			}
			wsCode, wsMsg := wsReasonForError(code)
			c.Header("X-Api-Status-Code", wsCode)
			c.Header("X-Api-Message", wsMsg)
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
				"code":    wsCode,
				"errCode": code,
				"message": wsMsg,
			})
			return
		}
		resolved, err := m.validateSession(c, claims, userToken)
		if err != nil {
			code := errs.ExtractCode(err)
			if isAuthRejectionCode(code) {
				wsCode, wsMsg := wsReasonForError(code)
				c.Header("X-Api-Status-Code", wsCode)
				c.Header("X-Api-Message", wsMsg)
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
					"code":    wsCode,
					"errCode": code,
					"message": wsMsg,
				})
				return
			}
			logger.FromContext(c.Request.Context(), m.log).Warn("ws token validation backend unavailable", zap.Error(err))
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
				"code":    "service_unavailable",
				"message": "authentication service temporarily unavailable",
			})
			return
		}
		if resolved.IsGuest || model.IsGuestUserID(resolved.UserID) {
			const wsCode = "no_permission"
			const wsMsg = "guest session cannot subscribe to account event stream"
			c.Header("X-Api-Status-Code", wsCode)
			c.Header("X-Api-Message", wsMsg)
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
				"code":    wsCode,
				"errCode": errs.NoPermissionError,
				"message": wsMsg,
			})
			return
		}
		m.bindSessionContext(c, resolved)
		c.Next()
	}
}

func (m *AuthMiddleware) validateSession(c *gin.Context, claims *jwt.AccessClaims, rawToken string) (*dto.ValidateAccessTokenResp, error) {
	return m.validateSessionAt(c, claims, rawToken, time.Now().UnixMilli())
}

func (m *AuthMiddleware) validateSessionAt(c *gin.Context, claims *jwt.AccessClaims, rawToken string, nowMs int64) (*dto.ValidateAccessTokenResp, error) {
	if claims == nil || strings.TrimSpace(claims.SessionID) == "" {
		return nil, errs.ErrTokenInvalid.WrapMsg("sessionID required")
	}

	var reqCtx context.Context
	if c != nil && c.Request != nil && c.Request.Context() != nil {
		reqCtx = c.Request.Context()
	} else {
		reqCtx = context.Background()
	}

	if m.rdb != nil {
		claimIsGuest := claims.IsGuest || claims.TokenType == "guest" || model.IsGuestUserID(claims.UserID)
		sessEntry, epochEntry, rErr := redisrepo.GetSessionAndUserEpochDirect(reqCtx, m.rdb, claims.SessionID, claims.UserID)
		if rErr == nil && sessEntry != nil {
			sessIsGuest := sessEntry.IsGuest || model.IsGuestUserID(sessEntry.UserID)
			if claimIsGuest {
				if !model.IsGuestUserID(claims.UserID) {
					return nil, errs.ErrTokenInvalid.WrapMsg("invalid guest token subject")
				}
				if sessEntry.UserID != claims.UserID && !(sessEntry.UserID == "" && sessEntry.Status == model.SessionStatusRevoked) {
					return nil, errs.ErrTokenInvalid.WrapMsg("session owner mismatch")
				}
				if sessEntry.Status != model.SessionStatusActive {
					return nil, mapRevokeReasonErr(sessEntry.RevokedReason)
				}
				if !sessIsGuest {
					return nil, errs.ErrTokenInvalid.WrapMsg("session guest type mismatch")
				}
				if model.IsRetiredLegacySession(sessEntry.DeviceID, sessEntry.Platform, sessEntry.PlatformGroup, sessEntry.LegacySingleToken) {
					return nil, errs.ErrSessionRevoked.WrapMsg("legacy session retired")
				}
				if sessEntry.ExpiresAtMs <= 0 || nowMs >= sessEntry.ExpiresAtMs {
					return nil, errs.ErrRefreshTokenExpired.WrapMsg("session expired")
				}
				if claims.TokenVersion == sessEntry.TokenVersion {
					if !sessEntry.CurrentVerAcked && m.validator != nil {
						m.ackSessionVersionAsync(c, reqCtx, claims.SessionID, claims.TokenVersion)
					}
					return sessionRespFromCache(claims, sessEntry), nil
				}
				if claims.TokenVersion == sessEntry.TokenVersion-1 && nowMs <= sessEntry.PrevVerGraceUntilMs {
					return sessionRespFromCache(claims, sessEntry), nil
				}
				return nil, errs.ErrSessionRevoked.WrapMsg("access token version superseded")
			}
			if epochEntry != nil {
				if epochEntry.Status == model.UserStatusDisabled {
					return nil, errs.ErrAccountDisabled.WrapMsg("account is disabled")
				}
				if sessEntry.UserID != claims.UserID && !(sessEntry.UserID == "" && sessEntry.Status == model.SessionStatusRevoked) {
					return nil, errs.ErrTokenInvalid.WrapMsg("session owner mismatch")
				}
				if sessEntry.Status != model.SessionStatusActive {
					return nil, mapRevokeReasonErr(sessEntry.RevokedReason)
				}
				if sessIsGuest {
					return nil, errs.ErrTokenInvalid.WrapMsg("session guest type mismatch")
				}
				if model.IsRetiredLegacySession(sessEntry.DeviceID, sessEntry.Platform, sessEntry.PlatformGroup, sessEntry.LegacySingleToken) {
					return nil, errs.ErrSessionRevoked.WrapMsg("legacy session retired")
				}
				if claims.AuthEpoch != epochEntry.AuthEpoch || sessEntry.AuthEpoch != epochEntry.AuthEpoch {
					return nil, errs.ErrPasswordChanged.WrapMsg("credentials expired")
				}
				if sessEntry.ExpiresAtMs <= 0 || nowMs >= sessEntry.ExpiresAtMs {
					return nil, errs.ErrRefreshTokenExpired.WrapMsg("session expired")
				}
				if claims.TokenVersion == sessEntry.TokenVersion {
					if !sessEntry.CurrentVerAcked && m.validator != nil {
						m.ackSessionVersionAsync(c, reqCtx, claims.SessionID, claims.TokenVersion)
					}
					return sessionRespFromCache(claims, sessEntry), nil
				}
				if claims.TokenVersion == sessEntry.TokenVersion-1 && nowMs <= sessEntry.PrevVerGraceUntilMs {
					return sessionRespFromCache(claims, sessEntry), nil
				}
				return nil, errs.ErrSessionRevoked.WrapMsg("access token version superseded")
			}
		}
	}

	if m.validator != nil {
		return m.validator.ValidateAccessToken(reqCtx, &dto.ValidateAccessTokenReq{Token: rawToken})
	}
	return nil, errs.ErrInternalServer.WrapMsg("session service unavailable")
}

func (m *AuthMiddleware) ackSessionVersionAsync(c *gin.Context, baseCtx context.Context, sessionID string, tokenVersion int64) {
	rc := reqctx.FromContext(baseCtx)
	if rc.OperationID == "" && c != nil {
		rc.OperationID = strings.TrimSpace(c.GetString(CtxOperationIDKey))
		if rc.OperationID == "" {
			rc.OperationID = strings.TrimSpace(c.GetHeader("operationID"))
		}
	}
	bgRoot := reqctx.WithContext(context.Background(), rc)
	ackKey := fmt.Sprintf("%s:%d", sessionID, tokenVersion)
	safe.Go(bgRoot, m.log, "mw.ack_session_version", nil, func(bgCtx context.Context) {
		_, _ = m.ackGroup.Do(ackKey, func() (struct{}, error) {
			ackCtx, cancel := context.WithTimeout(bgCtx, 2*time.Second)
			defer cancel()
			_, err := m.validator.AckSessionVersion(ackCtx, &dto.AckSessionVersionReq{
				SessionID:    sessionID,
				TokenVersion: tokenVersion,
			})
			return struct{}{}, err
		})
	})
}

func sessionRespFromCache(claims *jwt.AccessClaims, entry *repo.SessionCacheEntry) *dto.ValidateAccessTokenResp {
	isGuest := entry.IsGuest || model.IsGuestUserID(entry.UserID)
	nickname := strings.TrimSpace(entry.GuestNickname)
	if nickname == "" && claims != nil {
		nickname = strings.TrimSpace(claims.Nickname)
	}
	if isGuest && nickname == "" {
		nickname = "Guest"
	}
	return &dto.ValidateAccessTokenResp{
		UserID:        entry.UserID,
		SessionID:     claims.SessionID,
		DeviceID:      entry.DeviceID,
		Platform:      entry.Platform,
		PlatformGroup: entry.PlatformGroup,
		TokenVersion:  entry.TokenVersion,
		AuthEpoch:     entry.AuthEpoch,
		IsGuest:       isGuest,
		Nickname:      nickname,
	}
}

func (m *AuthMiddleware) bindSessionContext(c *gin.Context, sess *dto.ValidateAccessTokenResp) {
	if c == nil || sess == nil {
		return
	}
	isGuest := sess.IsGuest || model.IsGuestUserID(sess.UserID)
	c.Set(CtxUserIDKey, sess.UserID)
	c.Set(CtxSessionIDKey, sess.SessionID)
	c.Set(CtxDeviceIDKey, sess.DeviceID)
	c.Set(CtxPlatformKey, sess.Platform)
	c.Set(CtxPlatformGroupKey, sess.PlatformGroup)
	c.Set(CtxIsGuestKey, isGuest)
	if sess.Nickname != "" {
		c.Set(CtxNicknameKey, sess.Nickname)
	}

	if c.Request != nil {
		rc := reqctx.FromContext(c.Request.Context())
		if strings.TrimSpace(rc.OperationID) == "" {
			rc.OperationID = strings.TrimSpace(c.GetString(CtxOperationIDKey))
		}
		if strings.TrimSpace(rc.OperationID) == "" {
			rc.OperationID = strings.TrimSpace(c.GetHeader("operationID"))
		}
		rc.UserID = sess.UserID
		rc.SessionID = sess.SessionID
		rc.DeviceID = sess.DeviceID
		rc.Platform = sess.Platform
		rc.PlatformGroup = sess.PlatformGroup
		rc.IsGuest = isGuest
		if sess.Nickname != "" {
			rc.Nickname = sess.Nickname
		}
		if strings.TrimSpace(rc.ClientIP) == "" {
			rc.ClientIP = strings.TrimSpace(c.ClientIP())
		}
		c.Request = c.Request.WithContext(reqctx.WithContext(c.Request.Context(), rc))
	}
}
