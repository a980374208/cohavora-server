// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/password"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func (s *service) accessTTL() time.Duration {
	return time.Duration(s.tokenConfig.AccessExpireSeconds) * time.Second
}

func (s *service) refreshTTL() time.Duration {
	return time.Duration(s.tokenConfig.RefreshExpireDays) * 24 * time.Hour
}

func (s *service) maxSessionLifetime() time.Duration {
	return time.Duration(s.tokenConfig.MaxSessionLifetimeDays) * 24 * time.Hour
}

func (s *service) refreshGraceDuration() time.Duration {
	return time.Duration(s.tokenConfig.RefreshGraceSeconds) * time.Second
}

func (s *service) accessVersionGraceMs() int64 {
	return int64(s.tokenConfig.AccessVersionGraceSeconds) * 1000
}

func (s *service) sessionCacheTTL(sess *model.UserSession) time.Duration {
	minTTL := s.accessTTL() + 10*time.Minute
	if minTTL < 24*time.Hour {
		minTTL = 24 * time.Hour
	}
	if sess == nil || sess.ExpiresAtMs <= 0 {
		return minTTL
	}
	rem := time.Until(time.UnixMilli(sess.ExpiresAtMs))
	if rem <= 0 {
		return time.Minute
	}
	if rem < minTTL {
		return rem
	}
	return minTTL
}

func (s *service) tombstoneTTL() time.Duration {
	return s.accessTTL() + 10*time.Minute
}

func (s *service) maxActiveForGroup(group string) int {
	if v, ok := s.tokenConfig.MaxActiveSessions[group]; ok && v > 0 {
		return v
	}
	if group == model.PlatformGroupWeb {
		return 2
	}
	return 1
}

// SessionsToDTOsWithOnline projects persisted UserSession entries into sorted SessionDTOs.
func SessionsToDTOsWithOnline(sessions []*model.UserSession, currentSessionID string, onlineIDs map[string]struct{}, assumedOnlineSessionID string) []dto.SessionDTO {
	out := make([]dto.SessionDTO, 0, len(sessions))
	for _, sess := range sessions {
		if sess == nil {
			continue
		}
		isCurrent := currentSessionID != "" && sess.SessionID == currentSessionID
		_, wsOnline := onlineIDs[sess.SessionID]
		isOnline := isCurrent || (assumedOnlineSessionID != "" && sess.SessionID == assumedOnlineSessionID) || wsOnline
		out = append(out, dto.SessionDTO{
			SessionID:      sess.SessionID,
			DeviceID:       sess.DeviceID,
			DeviceName:     sess.DeviceName,
			AppVersion:     sess.AppVersion,
			Platform:       sess.Platform,
			PlatformGroup:  sess.PlatformGroup,
			CreatedAtMs:    sess.CreatedAtMs,
			LastActiveAtMs: sess.LastActiveAtMs,
			IsCurrent:      isCurrent,
			Online:         isOnline,
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].IsCurrent != out[j].IsCurrent {
			return out[i].IsCurrent
		}
		if out[i].Online != out[j].Online {
			return out[i].Online
		}
		return out[i].LastActiveAtMs > out[j].LastActiveAtMs
	})
	return out
}

func (s *service) buildSessionDTOs(ctx context.Context, userID string, sessions []*model.UserSession, currentSessionID, assumedOnlineSessionID string) []dto.SessionDTO {
	var onlineIDs map[string]struct{}
	if s.eventHub != nil && userID != "" {
		if ids, err := s.eventHub.GetOnlineSessionIDs(ctx, userID); err == nil {
			onlineIDs = ids
		}
	}
	return SessionsToDTOsWithOnline(sessions, currentSessionID, onlineIDs, assumedOnlineSessionID)
}

func resolveAuthenticatedUser(ctx context.Context, requested string) (string, error) {
	targetUserID := strings.TrimSpace(requested)
	if opUserID := strings.TrimSpace(reqctx.FromContext(ctx).UserID); opUserID != "" {
		if targetUserID != "" && targetUserID != opUserID {
			return "", errs.ErrNoPermission.WrapMsg("userID does not match authenticated token user")
		}
		return opUserID, nil
	}
	return targetUserID, nil
}

func (s *service) launchAsync(ctx context.Context, name string, fn func(context.Context)) {
	asyncCtx := context.WithoutCancel(ctx)
	s.notifyWG.Add(1)
	safe.Go(asyncCtx, s.logger, name, nil, func(bgCtx context.Context) {
		defer s.notifyWG.Done()
		runCtx, cancel := context.WithTimeout(bgCtx, asyncNotifyTimeout)
		defer cancel()
		fn(runCtx)
	})
}

func (s *service) cleanMeetingTargets(ctx context.Context, userID, reason string, reasonCode int32, sessionIDs, deviceIDs []string) {
	if s.meetingCleaner == nil || userID == "" {
		return
	}
	outCtx := ctx
	if len(sessionIDs) > 0 {
		outCtx = WithTargetSessionIDs(outCtx, sessionIDs)
	}
	if len(deviceIDs) > 0 {
		outCtx = WithTargetDeviceIDs(outCtx, deviceIDs)
	}
	err := s.meetingCleaner.CleanPreviousMeetings(outCtx, &dto.CleanPreviousMeetingsReq{
		UserID:     userID,
		Reason:     reason,
		ReasonCode: reasonCode,
	})
	if err != nil {
		logger.FromContext(outCtx, s.logger).Warn("clean meeting targets failed",
			zap.Error(err),
			zap.String("userID", userID),
			zap.String("reason", reason),
		)
	}
}

func (s *service) publishDevicesChanged(ctx context.Context, userID, trigger, changedPlatform, changedDeviceName string) {
	s.publishDevicesChangedWithOnline(ctx, userID, trigger, changedPlatform, changedDeviceName, "")
}

func (s *service) publishDevicesChangedWithOnline(ctx context.Context, userID, trigger, changedPlatform, changedDeviceName, assumedOnlineSessionID string) {
	if s.eventHub == nil || s.sessions == nil || userID == "" {
		return
	}
	s.launchAsync(ctx, "auth.publish_devices_changed", func(bgCtx context.Context) {
		active, err := s.sessions.ListActiveByUserID(bgCtx, userID)
		if err != nil {
			return
		}
		if err := s.eventHub.PublishSessionDevicesChanged(bgCtx, userID, map[string]any{
			"activeSessions":    s.buildSessionDTOs(bgCtx, userID, active, "", assumedOnlineSessionID),
			"trigger":           trigger,
			"changedPlatform":   changedPlatform,
			"changedDeviceName": changedDeviceName,
		}); err != nil {
			logger.FromContext(bgCtx, s.logger).Warn("publish session devices changed failed",
				zap.Error(err),
				zap.String("userID", userID),
				zap.String("trigger", trigger),
			)
		}
	})
}

func (s *service) revokeSessionSliceAndNotify(
	ctx context.Context,
	userID string,
	targets []*model.UserSession,
	reason string,
	keepSessionID string,
	meetingReason string,
	meetingReasonCode int32,
) error {
	if len(targets) == 0 {
		return nil
	}
	now := time.Now()
	nowMs := now.UnixMilli()
	sessionIDs := make([]string, 0, len(targets))
	deviceIDSet := make(map[string]struct{}, len(targets))
	deviceIDs := make([]string, 0, len(targets))
	for _, t := range targets {
		if t == nil || t.SessionID == "" {
			continue
		}
		sessionIDs = append(sessionIDs, t.SessionID)
		if t.DeviceID != "" {
			if _, ok := deviceIDSet[t.DeviceID]; !ok {
				deviceIDSet[t.DeviceID] = struct{}{}
				deviceIDs = append(deviceIDs, t.DeviceID)
			}
		}
		if t.PrevRefreshTokenHash != "" && s.sessions != nil {
			_ = s.sessions.DeleteRefreshGrace(ctx, t.PrevRefreshTokenHash)
		}
	}
	if len(sessionIDs) == 0 {
		return nil
	}
	if s.sessions != nil {
		if err := s.sessions.RevokeBySessionIDs(ctx, userID, sessionIDs, reason, nowMs, now, s.tombstoneTTL()); err != nil {
			return err
		}
	}
	if s.eventHub != nil || s.meetingCleaner != nil {
		s.launchAsync(ctx, "auth.revoke_slice_notify", func(bgCtx context.Context) {
			if s.eventHub != nil {
				if err := s.eventHub.PublishSessionKickedTargets(bgCtx, userID, reason, keepSessionID, sessionIDs); err != nil {
					logger.FromContext(bgCtx, s.logger).Warn("publish session kicked targets failed",
						zap.Error(err),
						zap.String("userID", userID),
						zap.String("reason", reason),
					)
				}
			}
			s.cleanMeetingTargets(bgCtx, userID, meetingReason, meetingReasonCode, sessionIDs, deviceIDs)
		})
	}
	return nil
}

func (s *service) revokeAllUserSessionsAndNotify(
	ctx context.Context,
	userID string,
	account string,
	reason string,
	bumpEpoch bool,
) (int, error) {
	if s.users != nil && bumpEpoch {
		epoch, err := s.users.IncrementAuthEpoch(ctx, userID, account)
		if err != nil {
			return 0, err
		}
		if s.sessions != nil {
			status := model.UserStatusActive
			if reason == model.RevokeReasonAccountDisabled {
				status = model.UserStatusDisabled
			}
			_ = s.sessions.SyncUserEpochCache(ctx, userID, epoch, status, 24*time.Hour)
		}
	}

	kicked := 0
	if s.sessions != nil {
		now := time.Now()
		revoked, err := s.sessions.RevokeAllByUserID(ctx, userID, reason, now.UnixMilli(), now, s.tombstoneTTL())
		if err != nil {
			return 0, err
		}
		kicked = len(revoked)
		for _, r := range revoked {
			if r != nil && r.PrevRefreshTokenHash != "" {
				_ = s.sessions.DeleteRefreshGrace(ctx, r.PrevRefreshTokenHash)
			}
		}
	}
	if s.eventHub != nil || s.meetingCleaner != nil {
		s.launchAsync(ctx, "auth.revoke_all_notify", func(bgCtx context.Context) {
			if s.eventHub != nil {
				if err := s.eventHub.PublishSessionKickedTargets(bgCtx, userID, reason, "", nil); err != nil {
					logger.FromContext(bgCtx, s.logger).Warn("publish revoke-all session kicked failed",
						zap.Error(err),
						zap.String("userID", userID),
						zap.String("reason", reason),
					)
				}
			}
			s.cleanMeetingTargets(bgCtx, userID, kickOffReasonLogout, dto.KickOffLogout, nil, nil)
		})
	}
	return kicked, nil
}

const (
	maxGuestNicknameRunes = 64
	maxGuestDeviceIDBytes = 128
	maxGuestSessionTTL    = 24 * time.Hour
)

func sanitizeGuestNickname(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r == utf8.RuneError || unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	trimmed := strings.TrimSpace(b.String())
	if trimmed == "" {
		return "Guest"
	}
	runes := []rune(trimmed)
	if len(runes) > maxGuestNicknameRunes {
		trimmed = strings.TrimSpace(string(runes[:maxGuestNicknameRunes]))
	}
	if trimmed == "" {
		return "Guest"
	}
	return trimmed
}

func firstNonEmptyGuestNickname(candidates ...string) string {
	for _, c := range candidates {
		if t := strings.TrimSpace(c); t != "" {
			return t
		}
	}
	return "Guest"
}

func generateGuestUserID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", errs.WrapMsg(err, "generate guest userID entropy failed")
	}
	return model.GuestUserIDPrefix + hex.EncodeToString(buf[:]), nil
}

func (s *service) GuestLoginWithSession(ctx context.Context, req *dto.GuestLoginReq) (*dto.LoginWithSessionResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	deviceID := strings.TrimSpace(req.DeviceID)
	if deviceID == "" {
		return nil, errs.ErrArgs.WrapMsg("deviceID required")
	}
	if len(deviceID) > maxGuestDeviceIDBytes {
		return nil, errs.ErrArgs.WrapMsg("deviceID exceeds maximum length")
	}
	if s.sessions == nil {
		return nil, errs.ErrInternalServer.WrapMsg("session store unavailable")
	}

	guestUserID, err := generateGuestUserID()
	if err != nil {
		return nil, err
	}
	nickname := sanitizeGuestNickname(req.Nickname)
	platform, platformGroup := model.NormalizePlatformAndGroup(req.Platform)
	clientIP := strings.TrimSpace(req.ClientIP)
	if clientIP == "" {
		clientIP = strings.TrimSpace(reqctx.FromContext(ctx).ClientIP)
	}

	now := time.Now()
	nowMs := now.UnixMilli()
	rtTTL := s.refreshTTL()
	if rtTTL <= 0 || rtTTL > maxGuestSessionTTL {
		rtTTL = maxGuestSessionTTL
	}
	maxTTL := s.maxSessionLifetime()
	if maxTTL <= 0 || maxTTL > maxGuestSessionTTL {
		maxTTL = maxGuestSessionTTL
	}
	if rtTTL > maxTTL {
		rtTTL = maxTTL
	}
	accessTTL := s.accessTTL()
	if accessTTL > rtTTL {
		accessTTL = rtTTL
	}

	sessionID := "sess_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	rawRT, rtHash, err := jwt.GenerateRefreshToken()
	if err != nil {
		return nil, err
	}
	rtExpiresAtMs := now.Add(rtTTL).UnixMilli()
	maxExpiresAtMs := now.Add(maxTTL).UnixMilli()

	claims := jwt.AccessClaims{
		UserID:        guestUserID,
		SessionID:     sessionID,
		DeviceID:      deviceID,
		Platform:      platform,
		PlatformGroup: platformGroup,
		TokenVersion:  1,
		AuthEpoch:     0,
		TokenType:     "guest",
		IsGuest:       true,
		Nickname:      nickname,
	}
	accessTok, jti, accessExpMs, err := s.jwt.CreateAccessToken(claims, accessTTL)
	if err != nil {
		return nil, err
	}

	newSess := &model.UserSession{
		SessionID:        sessionID,
		UserID:           guestUserID,
		DeviceID:         deviceID,
		DeviceName:       strings.TrimSpace(req.DeviceName),
		AppVersion:       strings.TrimSpace(req.AppVersion),
		Platform:         platform,
		PlatformGroup:    platformGroup,
		IsGuest:          true,
		GuestNickname:    nickname,
		RefreshTokenHash: rtHash,
		TokenVersion:     1,
		CurrentVerAcked:  true,
		UserAuthEpoch:    0,
		AccessJTI:        jti,
		Status:           model.SessionStatusActive,
		CreatedAtMs:      nowMs,
		LastActiveAtMs:   nowMs,
		LastIP:           clientIP,
		MaxExpiresAtMs:   maxExpiresAtMs,
		ExpiresAtMs:      rtExpiresAtMs,
		ExpireAt:         time.UnixMilli(rtExpiresAtMs),
	}
	if err := s.sessions.Create(ctx, newSess, s.sessionCacheTTL(newSess)); err != nil {
		return nil, err
	}

	activeDTOs := s.buildSessionDTOs(ctx, guestUserID, []*model.UserSession{newSess}, sessionID, sessionID)
	return &dto.LoginWithSessionResp{
		UserID:                  guestUserID,
		AccessToken:             accessTok,
		RefreshToken:            rawRT,
		SessionID:               sessionID,
		Nickname:                nickname,
		IsGuest:                 true,
		TokenVersion:            1,
		AccessTokenExpiresAtMs:  accessExpMs,
		RefreshTokenExpiresAtMs: rtExpiresAtMs,
		ServerTimeMs:            nowMs,
		ActiveSessions:          activeDTOs,
	}, nil
}

func (s *service) LoginWithSession(ctx context.Context, req *dto.LoginWithSessionReq) (*dto.LoginWithSessionResp, error) {
	if req == nil || strings.TrimSpace(req.Account) == "" || req.Password == "" {
		return nil, errs.ErrArgs.WrapMsg("account and password are required")
	}
	if strings.TrimSpace(req.DeviceID) == "" {
		return nil, errs.ErrArgs.WrapMsg("deviceID required")
	}
	if s.sessions == nil {
		return nil, errs.ErrInternalServer.WrapMsg("session store unavailable")
	}
	user, err := s.users.GetByAccount(ctx, strings.TrimSpace(req.Account))
	if err != nil || user == nil {
		return nil, errs.ErrUserPasswordError.WrapMsg("wrong password or user account")
	}
	if user.Status == model.UserStatusDisabled {
		return nil, errs.ErrAccountDisabled.WrapMsg("account is disabled")
	}
	if !password.Verify(user.Password, req.Password) {
		return nil, errs.ErrUserPasswordError.WrapMsg("wrong password or user account")
	}

	deviceID := strings.TrimSpace(req.DeviceID)
	platform, platformGroup := model.NormalizePlatformAndGroup(req.Platform)
	clientIP := strings.TrimSpace(req.ClientIP)
	if clientIP == "" {
		clientIP = strings.TrimSpace(reqctx.FromContext(ctx).ClientIP)
	}
	now := time.Now()
	nowMs := now.UnixMilli()
	accessTTL := s.accessTTL()
	sessionID := "sess_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	rawRT, rtHash, err := jwt.GenerateRefreshToken()
	if err != nil {
		return nil, err
	}
	rtExpiresAtMs := now.Add(s.refreshTTL()).UnixMilli()
	maxExpiresAtMs := now.Add(s.maxSessionLifetime()).UnixMilli()

	claims := jwt.AccessClaims{
		UserID:        user.UserID,
		SessionID:     sessionID,
		DeviceID:      deviceID,
		Platform:      platform,
		PlatformGroup: platformGroup,
		TokenVersion:  1,
		AuthEpoch:     user.AuthEpoch,
		TokenType:     "access",
	}
	accessTok, jti, accessExpMs, err := s.jwt.CreateAccessToken(claims, accessTTL)
	if err != nil {
		return nil, err
	}

	// Enforce mutual-exclusion within same platform_group and same device_id before inserting.
	var toKick []*model.UserSession
	lockCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	unlock, err := s.acquireSessionLock(lockCtx, "login:"+user.UserID+":"+platformGroup)
	if err != nil {
		return nil, err
	}
	defer unlock()

	groupSessions, err := s.sessions.ListActiveByUserAndGroup(lockCtx, user.UserID, platformGroup)
	if err != nil {
		return nil, err
	}
	remaining := make([]*model.UserSession, 0, len(groupSessions))
	for _, gs := range groupSessions {
		if gs == nil {
			continue
		}
		if gs.DeviceID == deviceID {
			toKick = append(toKick, gs)
		} else {
			remaining = append(remaining, gs)
		}
	}
	quota := s.maxActiveForGroup(platformGroup)
	if quota <= 0 {
		quota = 1
	}
	sort.SliceStable(remaining, func(i, j int) bool {
		return remaining[i].LastActiveAtMs < remaining[j].LastActiveAtMs
	})
	for len(remaining) >= quota {
		toKick = append(toKick, remaining[0])
		remaining = remaining[1:]
	}

	newSess := &model.UserSession{
		SessionID:        sessionID,
		UserID:           user.UserID,
		DeviceID:         deviceID,
		DeviceName:       strings.TrimSpace(req.DeviceName),
		AppVersion:       strings.TrimSpace(req.AppVersion),
		Platform:         platform,
		PlatformGroup:    platformGroup,
		RefreshTokenHash: rtHash,
		TokenVersion:     1,
		CurrentVerAcked:  true,
		UserAuthEpoch:    user.AuthEpoch,
		AccessJTI:        jti,
		Status:           model.SessionStatusActive,
		CreatedAtMs:      nowMs,
		LastActiveAtMs:   nowMs,
		LastIP:           clientIP,
		MaxExpiresAtMs:   maxExpiresAtMs,
		ExpiresAtMs:      rtExpiresAtMs,
		ExpireAt:         time.UnixMilli(rtExpiresAtMs),
	}

	if err := s.sessions.Create(lockCtx, newSess, s.sessionCacheTTL(newSess)); err != nil {
		return nil, err
	}
	_ = s.sessions.SyncUserEpochCache(lockCtx, user.UserID, user.AuthEpoch, user.Status, 24*time.Hour)

	// Revoke superseded same-group sessions cleanly and keep cross-platform sessions intact.
	if len(toKick) > 0 {
		if err := s.revokeSessionSliceAndNotify(
			lockCtx, user.UserID, toKick,
			model.RevokeReasonDuplicatedLogin,
			sessionID,
			kickOffReasonDuplicatedLogin,
			dto.KickOffDuplicatedLogin,
		); err != nil {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(lockCtx), 3*time.Second)
			defer cleanupCancel()
			cleanupErr := s.sessions.RevokeBySessionIDs(cleanupCtx, user.UserID, []string{sessionID}, model.RevokeReasonTokenRevoked, nowMs, time.Now(), s.tombstoneTTL())
			return nil, errors.Join(err, cleanupErr)
		}
	}

	var activeDTOs []dto.SessionDTO
	if active, aErr := s.sessions.ListActiveByUserID(lockCtx, user.UserID); aErr == nil {
		activeDTOs = s.buildSessionDTOs(lockCtx, user.UserID, active, sessionID, sessionID)
	}
	if len(activeDTOs) > 1 || len(toKick) > 0 {
		s.publishDevicesChangedWithOnline(ctx, user.UserID, "login", platform, strings.TrimSpace(req.DeviceName), sessionID)
	}

	return &dto.LoginWithSessionResp{
		UserID:                  user.UserID,
		AccessToken:             accessTok,
		RefreshToken:            rawRT,
		SessionID:               sessionID,
		Nickname:                user.Nickname,
		TokenVersion:            1,
		AccessTokenExpiresAtMs:  accessExpMs,
		RefreshTokenExpiresAtMs: rtExpiresAtMs,
		ServerTimeMs:            nowMs,
		ActiveSessions:          activeDTOs,
	}, nil
}

func (s *service) RefreshToken(ctx context.Context, req *dto.RefreshTokenReq) (*dto.RefreshTokenResp, error) {
	if req == nil || strings.TrimSpace(req.RefreshToken) == "" || strings.TrimSpace(req.DeviceID) == "" {
		return nil, errs.ErrArgs.WrapMsg("refreshToken and deviceID are required")
	}
	if s.sessions == nil {
		return nil, errs.ErrInternalServer.WrapMsg("session store unavailable")
	}

	rawRT := strings.TrimSpace(req.RefreshToken)
	rtHash := jwt.HashRefreshToken(rawRT)
	reqDeviceID := strings.TrimSpace(req.DeviceID)
	reqPlatform, _ := model.NormalizePlatformAndGroup(req.Platform)
	clientIP := strings.TrimSpace(req.ClientIP)
	if clientIP == "" {
		clientIP = strings.TrimSpace(reqctx.FromContext(ctx).ClientIP)
	}

	sess, err := s.sessions.TakeByRefreshHash(ctx, rtHash)
	if err != nil || sess == nil {
		sess, err = s.sessions.TakeByPrevRefreshHash(ctx, rtHash)
		if err != nil || sess == nil {
			return nil, errs.ErrRefreshTokenInvalid.WrapMsg("invalid refresh token")
		}
	}
	return s.rotateWithLock(ctx, sess, rtHash, reqDeviceID, reqPlatform, clientIP)
}

func (s *service) revokeReuseDetected(ctx context.Context, sess *model.UserSession) {
	if sess == nil {
		return
	}
	logger.FromContext(ctx, s.logger).Warn("refresh token reuse attack detected",
		zap.String("userID", sess.UserID),
		zap.String("sessionID", sess.SessionID),
		zap.String("deviceID", sess.DeviceID),
	)
	_ = s.revokeSessionSliceAndNotify(
		ctx, sess.UserID, []*model.UserSession{sess},
		model.RevokeReasonReuseDetected,
		"",
		kickOffReasonLogout,
		dto.KickOffLogout,
	)
}

func (s *service) acquireSessionLock(ctx context.Context, key string) (func(), error) {
	owner := uuid.NewString()
	for i := 0; i <= 10; i++ {
		ok, err := s.sessions.AcquireRefreshLock(ctx, key, owner, 30*time.Second)
		if err != nil {
			return nil, err
		}
		if ok {
			return func() { _ = s.sessions.ReleaseRefreshLock(context.WithoutCancel(ctx), key, owner) }, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil, errs.ErrNetwork.WrapMsg("concurrent session update in progress")
}

func (s *service) rotateWithLock(
	ctx context.Context,
	initial *model.UserSession,
	expectedCurHash string,
	reqDeviceID string,
	reqPlatform string,
	clientIP string,
) (*dto.RefreshTokenResp, error) {
	unlock, err := s.acquireSessionLock(ctx, initial.SessionID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	// Re-fetch authoritative session under lock.
	sess, err := s.sessions.TakeBySessionID(ctx, initial.SessionID)
	if err != nil || sess == nil {
		return nil, errs.ErrRefreshTokenInvalid.WrapMsg("session not found")
	}
	if sess.Status != model.SessionStatusActive {
		return nil, MapRevokeReasonErr(sess.RevokedReason)
	}
	if model.IsRetiredLegacySession(sess.DeviceID, sess.Platform, sess.PlatformGroup, sess.LegacySingleToken) {
		return nil, errs.ErrSessionRevoked.WrapMsg("legacy session retired")
	}
	nowMs := time.Now().UnixMilli()
	if sess.ExpiresAtMs <= 0 || nowMs >= sess.ExpiresAtMs {
		return nil, errs.ErrRefreshTokenExpired.WrapMsg("refresh token expired")
	}
	if sess.DeviceID != reqDeviceID || sess.Platform != reqPlatform {
		if sess.PrevRefreshTokenHash == expectedCurHash {
			s.revokeReuseDetected(ctx, sess)
			return nil, errs.ErrRefreshTokenReuse.WrapMsg("refresh token reuse across devices or platforms")
		}
		return nil, errs.ErrRefreshTokenInvalid.WrapMsg("device or platform mismatch")
	}

	isGuest := sess.IsGuest || model.IsGuestUserID(sess.UserID)
	targetUserID := sess.UserID
	var targetEpoch int64
	var guestNickname string
	if isGuest {
		if !model.IsGuestUserID(sess.UserID) {
			return nil, errs.ErrRefreshTokenInvalid.WrapMsg("invalid guest session identity")
		}
		guestNickname = firstNonEmptyGuestNickname(sess.GuestNickname)
	} else {
		users, err := s.users.FindByUserIDs(ctx, []string{sess.UserID})
		if err != nil || len(users) == 0 || users[0] == nil {
			return nil, errs.ErrUserAccountNotFoundErr.WrapMsg("user not found")
		}
		user := users[0]
		if user.Status == model.UserStatusDisabled {
			_ = s.sessions.SyncUserEpochCache(ctx, user.UserID, user.AuthEpoch, model.UserStatusDisabled, 24*time.Hour)
			_ = s.revokeSessionSliceAndNotify(ctx, user.UserID, []*model.UserSession{sess}, model.RevokeReasonAccountDisabled, "", kickOffReasonLogout, dto.KickOffLogout)
			return nil, errs.ErrAccountDisabled.WrapMsg("account is disabled")
		}
		if sess.UserAuthEpoch != user.AuthEpoch {
			return nil, errs.ErrPasswordChanged.WrapMsg("credentials expired due to security update")
		}
		targetUserID = user.UserID
		targetEpoch = user.AuthEpoch
	}

	// If another worker already rotated expectedCurHash while we waited for lock, serve grace payload.
	isUnackedRecovery := sess.RefreshTokenHash != expectedCurHash
	if isUnackedRecovery {
		if sess.PrevRefreshTokenHash != expectedCurHash {
			return nil, errs.ErrRefreshTokenInvalid.WrapMsg("stale refresh token")
		}
		if nowMs <= sess.GraceUntilMs {
			if grace, gErr := s.sessions.LoadRefreshGrace(ctx, expectedCurHash); gErr == nil && grace != nil && grace.SessionID == sess.SessionID && grace.TokenVersion == sess.TokenVersion {
				return &dto.RefreshTokenResp{
					AccessToken:             grace.AccessToken,
					RefreshToken:            grace.RefreshToken,
					SessionID:               grace.SessionID,
					TokenVersion:            grace.TokenVersion,
					AccessTokenExpiresAtMs:  grace.AccessTokenExpiresAtMs,
					RefreshTokenExpiresAtMs: grace.RefreshTokenExpiresAtMs,
					ServerTimeMs:            nowMs,
				}, nil
			}
		}
		if sess.CurrentVerAcked || sess.UnackedRotations >= 2 {
			s.revokeReuseDetected(ctx, sess)
			return nil, errs.ErrRefreshTokenReuse.WrapMsg("refresh token reuse detected")
		}
	}

	rawNewRT, newRTHash, err := jwt.GenerateRefreshToken()
	if err != nil {
		return nil, err
	}
	newExpiresAtMs := nowMs + s.refreshTTL().Milliseconds()
	if sess.MaxExpiresAtMs > 0 && newExpiresAtMs > sess.MaxExpiresAtMs {
		newExpiresAtMs = sess.MaxExpiresAtMs
	}
	if newExpiresAtMs <= nowMs {
		return nil, errs.ErrRefreshTokenExpired.WrapMsg("session expired")
	}
	accessTTL := s.accessTTL()
	remainingLifetime := time.Duration(newExpiresAtMs-nowMs) * time.Millisecond
	if remainingLifetime < accessTTL {
		accessTTL = remainingLifetime
	}

	newVer := sess.TokenVersion + 1
	tokType := "access"
	if isGuest {
		tokType = "guest"
	}
	accessTok, jti, accessExpMs, err := s.jwt.CreateAccessToken(jwt.AccessClaims{
		UserID:        targetUserID,
		SessionID:     sess.SessionID,
		DeviceID:      sess.DeviceID,
		Platform:      sess.Platform,
		PlatformGroup: sess.PlatformGroup,
		TokenVersion:  newVer,
		AuthEpoch:     targetEpoch,
		TokenType:     tokType,
		IsGuest:       isGuest,
		Nickname:      guestNickname,
	}, accessTTL)
	if err != nil {
		return nil, err
	}

	graceDuration := s.refreshGraceDuration()
	graceUntilMs := nowMs + graceDuration.Milliseconds()
	var nextUnacked int32
	if isUnackedRecovery {
		nextUnacked = sess.UnackedRotations + 1
	}

	prevHashForGrace := sess.RefreshTokenHash
	updated, err := s.sessions.CASRotateRefresh(
		ctx, sess.SessionID, sess.TokenVersion, sess.RefreshTokenHash, newRTHash,
		nowMs, graceUntilMs, newExpiresAtMs, time.UnixMilli(newExpiresAtMs),
		jti, nextUnacked, targetEpoch, clientIP,
		s.sessionCacheTTL(sess), s.accessVersionGraceMs(),
	)
	if err != nil {
		return nil, errs.WrapMsg(err, "rotate session refresh token failed")
	}

	_ = s.sessions.SaveRefreshGrace(ctx, prevHashForGrace, &repo.RefreshGracePayload{
		AccessToken:             accessTok,
		RefreshToken:            rawNewRT,
		SessionID:               updated.SessionID,
		TokenVersion:            updated.TokenVersion,
		AccessTokenExpiresAtMs:  accessExpMs,
		RefreshTokenExpiresAtMs: updated.ExpiresAtMs,
		ServerTimeMs:            nowMs,
	}, graceDuration)

	return &dto.RefreshTokenResp{
		AccessToken:             accessTok,
		RefreshToken:            rawNewRT,
		SessionID:               updated.SessionID,
		TokenVersion:            updated.TokenVersion,
		AccessTokenExpiresAtMs:  accessExpMs,
		RefreshTokenExpiresAtMs: updated.ExpiresAtMs,
		ServerTimeMs:            nowMs,
	}, nil
}

func (s *service) ValidateAccessToken(ctx context.Context, req *dto.ValidateAccessTokenReq) (*dto.ValidateAccessTokenResp, error) {
	return s.validateAccessTokenAt(ctx, req, time.Now().UnixMilli())
}

func (s *service) validateAccessTokenAt(ctx context.Context, req *dto.ValidateAccessTokenReq, nowMs int64) (*dto.ValidateAccessTokenResp, error) {
	if req == nil || strings.TrimSpace(req.Token) == "" {
		return nil, errs.ErrArgs.WrapMsg("token is empty")
	}
	claims, err := s.jwt.ParseAccessToken(req.Token)
	if err != nil {
		return nil, err
	}
	claimIsGuest := claims.IsGuest || claims.TokenType == "guest" || model.IsGuestUserID(claims.UserID)
	var u *model.User
	if !claimIsGuest {
		users, err := s.users.FindWithError(ctx, []string{claims.UserID})
		if err != nil {
			if errs.IsCode(err, errs.RecordNotFoundError) {
				return nil, errs.ErrUserAccountNotFoundErr.WrapMsg("user not found")
			}
			return nil, err
		}
		if len(users) == 0 || users[0] == nil {
			return nil, errs.ErrUserAccountNotFoundErr.WrapMsg("user not found")
		}
		u = users[0]
		if s.sessions != nil {
			_ = s.sessions.SyncUserEpochCache(ctx, u.UserID, u.AuthEpoch, u.Status, 24*time.Hour)
		}
		if u.Status == model.UserStatusDisabled {
			return nil, errs.ErrAccountDisabled.WrapMsg("account is disabled")
		}
	} else if !model.IsGuestUserID(claims.UserID) {
		return nil, errs.ErrTokenInvalid.WrapMsg("invalid guest token subject")
	}

	if strings.TrimSpace(claims.SessionID) == "" {
		return nil, errs.ErrTokenInvalid.WrapMsg("sessionID required")
	}
	if s.sessions == nil {
		return nil, errs.ErrInternalServer.WrapMsg("session store unavailable")
	}
	sess, err := s.sessions.TakeBySessionID(ctx, claims.SessionID)
	if err != nil {
		if errs.IsCode(err, errs.RecordNotFoundError) {
			return nil, errs.ErrTokenInvalid.WrapMsg("session not found")
		}
		return nil, err
	}
	if sess == nil {
		return nil, errs.ErrTokenInvalid.WrapMsg("session not found")
	}
	if sess.UserID != claims.UserID {
		return nil, errs.ErrTokenInvalid.WrapMsg("session owner mismatch")
	}
	sessIsGuest := sess.IsGuest || model.IsGuestUserID(sess.UserID)
	if claimIsGuest != sessIsGuest {
		return nil, errs.ErrTokenInvalid.WrapMsg("session guest type mismatch")
	}
	if sess.Status != model.SessionStatusActive {
		_ = s.sessions.SyncSessionCache(ctx, sess, s.tombstoneTTL(), 0)
		return nil, MapRevokeReasonErr(sess.RevokedReason)
	}
	if model.IsRetiredLegacySession(sess.DeviceID, sess.Platform, sess.PlatformGroup, sess.LegacySingleToken) {
		return nil, errs.ErrSessionRevoked.WrapMsg("legacy session retired")
	}
	if !sessIsGuest && (u.AuthEpoch != sess.UserAuthEpoch || claims.AuthEpoch != u.AuthEpoch) {
		return nil, errs.ErrPasswordChanged.WrapMsg("credentials expired due to password or security change")
	}
	if sess.ExpiresAtMs <= 0 || nowMs >= sess.ExpiresAtMs {
		return nil, errs.ErrRefreshTokenExpired.WrapMsg("session expired")
	}

	prevGraceUntil := sess.PrevRotatedAtMs + s.accessVersionGraceMs()
	if claims.TokenVersion == sess.TokenVersion {
		if !sess.CurrentVerAcked {
			_ = s.sessions.MarkCurrentVerAcked(ctx, sess.SessionID, sess.TokenVersion, &repo.SessionCacheEntry{
				UserID:              sess.UserID,
				DeviceID:            sess.DeviceID,
				Platform:            sess.Platform,
				PlatformGroup:       sess.PlatformGroup,
				IsGuest:             sessIsGuest,
				GuestNickname:       sess.GuestNickname,
				LegacySingleToken:   sess.LegacySingleToken,
				TokenVersion:        sess.TokenVersion,
				CurrentVerAcked:     true,
				AuthEpoch:           sess.UserAuthEpoch,
				Status:              sess.Status,
				PrevVerGraceUntilMs: prevGraceUntil,
				ExpiresAtMs:         sess.ExpiresAtMs,
			}, s.sessionCacheTTL(sess))
		} else {
			_ = s.sessions.SyncSessionCache(ctx, sess, s.sessionCacheTTL(sess), prevGraceUntil)
		}
	} else if claims.TokenVersion == sess.TokenVersion-1 && nowMs <= prevGraceUntil {
		_ = s.sessions.SyncSessionCache(ctx, sess, s.sessionCacheTTL(sess), prevGraceUntil)
	} else {
		_ = s.sessions.SyncSessionCache(ctx, sess, s.sessionCacheTTL(sess), 0)
		return nil, errs.ErrSessionRevoked.WrapMsg("access token version superseded")
	}

	resp := &dto.ValidateAccessTokenResp{
		UserID:        sess.UserID,
		SessionID:     sess.SessionID,
		DeviceID:      sess.DeviceID,
		Platform:      sess.Platform,
		PlatformGroup: sess.PlatformGroup,
		TokenVersion:  sess.TokenVersion,
		AuthEpoch:     sess.UserAuthEpoch,
		IsGuest:       sessIsGuest,
	}
	if sessIsGuest {
		resp.Nickname = firstNonEmptyGuestNickname(sess.GuestNickname, claims.Nickname)
	} else if u != nil {
		resp.Nickname = u.Nickname
	}
	return resp, nil
}

// ValidateSessionLiveness checks authoritative session liveness for long-lived WebSocket
// heartbeats when Redis cache misses, without rejecting rotated access-token versions or expired JWTs.
func (s *service) ValidateSessionLiveness(ctx context.Context, userID, sessionID string) error {
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if userID == "" || sessionID == "" {
		return errs.ErrSessionRevoked.WrapMsg("userID and sessionID are required")
	}
	isGuest := model.IsGuestUserID(userID)
	var u *model.User
	if !isGuest {
		users, err := s.users.FindWithError(ctx, []string{userID})
		if err != nil {
			if errs.IsCode(err, errs.RecordNotFoundError) {
				return errs.ErrSessionRevoked.WrapMsg("user not found")
			}
			return err
		}
		if len(users) == 0 || users[0] == nil {
			return errs.ErrSessionRevoked.WrapMsg("user not found")
		}
		u = users[0]
		if s.sessions != nil {
			_ = s.sessions.SyncUserEpochCache(ctx, u.UserID, u.AuthEpoch, u.Status, 24*time.Hour)
		}
		if u.Status == model.UserStatusDisabled {
			return errs.ErrAccountDisabled.WrapMsg("account is disabled")
		}
	}
	if s.sessions == nil {
		return errs.ErrInternalServer.WrapMsg("session store unavailable")
	}
	sess, err := s.sessions.TakeBySessionID(ctx, sessionID)
	if err != nil {
		if errs.IsCode(err, errs.RecordNotFoundError) {
			return errs.ErrSessionRevoked.WrapMsg("session not found")
		}
		return err
	}
	if sess == nil || sess.UserID != userID {
		return errs.ErrSessionRevoked.WrapMsg("session not found")
	}
	if isGuest != (sess.IsGuest || model.IsGuestUserID(sess.UserID)) {
		return errs.ErrSessionRevoked.WrapMsg("session guest type mismatch")
	}
	if sess.Status != model.SessionStatusActive {
		_ = s.sessions.SyncSessionCache(ctx, sess, s.tombstoneTTL(), 0)
		return MapRevokeReasonErr(sess.RevokedReason)
	}
	if model.IsRetiredLegacySession(sess.DeviceID, sess.Platform, sess.PlatformGroup, sess.LegacySingleToken) {
		return errs.ErrSessionRevoked.WrapMsg("legacy session retired")
	}
	if !isGuest && u.AuthEpoch != sess.UserAuthEpoch {
		return errs.ErrPasswordChanged.WrapMsg("credentials expired due to password or security change")
	}
	nowMs := time.Now().UnixMilli()
	if sess.ExpiresAtMs <= 0 || nowMs >= sess.ExpiresAtMs {
		return errs.ErrRefreshTokenExpired.WrapMsg("session expired")
	}
	prevGraceUntil := sess.PrevRotatedAtMs + s.accessVersionGraceMs()
	_ = s.sessions.SyncSessionCache(ctx, sess, s.sessionCacheTTL(sess), prevGraceUntil)
	return nil
}

func (s *service) LogoutSession(ctx context.Context, req *dto.LogoutSessionReq) (*dto.LogoutSessionResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	targetUserID, err := resolveAuthenticatedUser(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if targetUserID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	sid := strings.TrimSpace(req.SessionID)
	if sid == "" {
		sid = strings.TrimSpace(reqctx.FromContext(ctx).SessionID)
	}
	if s.sessions == nil {
		return nil, errs.ErrInternalServer.WrapMsg("session store unavailable")
	}
	if sid == "" {
		return nil, errs.ErrArgs.WrapMsg("session required")
	}
	sess, err := s.sessions.TakeBySessionID(ctx, sid)
	if err != nil && !errs.IsCode(err, errs.RecordNotFoundError) {
		return nil, err
	}
	if sess != nil && sess.UserID == targetUserID && sess.Status == model.SessionStatusActive {
		if err := s.revokeSessionSliceAndNotify(
			ctx, targetUserID, []*model.UserSession{sess},
			model.RevokeReasonLogout, "",
			kickOffReasonLogout, dto.KickOffLogout,
		); err != nil {
			return nil, err
		}
		s.publishDevicesChanged(ctx, targetUserID, "logout", sess.Platform, sess.DeviceName)
	}
	return &dto.LogoutSessionResp{Revoked: true}, nil
}

func (s *service) ListUserSessions(ctx context.Context, req *dto.ListUserSessionsReq) (*dto.ListUserSessionsResp, error) {
	if req == nil {
		return &dto.ListUserSessionsResp{Sessions: []dto.SessionDTO{}}, nil
	}
	targetUserID, err := resolveAuthenticatedUser(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if targetUserID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	if s.sessions == nil {
		return nil, errs.ErrInternalServer.WrapMsg("session store unavailable")
	}
	curSid := strings.TrimSpace(req.CurrentSessionID)
	if curSid == "" {
		curSid = strings.TrimSpace(reqctx.FromContext(ctx).SessionID)
	}
	active, err := s.sessions.ListActiveByUserID(ctx, targetUserID)
	if err != nil {
		return nil, err
	}
	return &dto.ListUserSessionsResp{
		Sessions: s.buildSessionDTOs(ctx, targetUserID, active, curSid, ""),
	}, nil
}

func (s *service) RevokeSession(ctx context.Context, req *dto.RevokeSessionReq) (*dto.RevokeSessionResp, error) {
	if req == nil || strings.TrimSpace(req.TargetSessionID) == "" {
		return nil, errs.ErrArgs.WrapMsg("sessionID is required")
	}
	if s.sessions == nil {
		return nil, errs.ErrInternalServer.WrapMsg("session store unavailable")
	}
	targetUserID, err := resolveAuthenticatedUser(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	sess, err := s.sessions.TakeBySessionID(ctx, strings.TrimSpace(req.TargetSessionID))
	if err != nil || sess == nil {
		return &dto.RevokeSessionResp{Revoked: false}, nil
	}
	if targetUserID != "" && sess.UserID != targetUserID {
		return nil, errs.ErrNoPermission.WrapMsg("cannot revoke session owned by another user")
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = model.RevokeReasonTokenRevoked
	}
	if sess.Status == model.SessionStatusActive {
		if err := s.revokeSessionSliceAndNotify(
			ctx, sess.UserID, []*model.UserSession{sess},
			reason, "",
			kickOffReasonLogout, dto.KickOffLogout,
		); err != nil {
			return nil, err
		}
		s.publishDevicesChanged(ctx, sess.UserID, "revoked", sess.Platform, sess.DeviceName)
	}
	return &dto.RevokeSessionResp{Revoked: true}, nil
}

func (s *service) RevokeAllUserSessions(ctx context.Context, req *dto.RevokeAllUserSessionsReq) (*dto.RevokeAllUserSessionsResp, error) {
	if req == nil || strings.TrimSpace(req.UserID) == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	uid := strings.TrimSpace(req.UserID)
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = model.RevokeReasonAdminKick
	}
	account := ""
	if users, err := s.users.FindByUserIDs(ctx, []string{uid}); err == nil && len(users) > 0 && users[0] != nil {
		account = users[0].Account
	}
	kicked, err := s.revokeAllUserSessionsAndNotify(ctx, uid, account, reason, req.BumpEpoch)
	if err != nil {
		return nil, err
	}
	return &dto.RevokeAllUserSessionsResp{KickedSessions: kicked}, nil
}

func (s *service) SetUserAccountStatus(ctx context.Context, req *dto.SetUserAccountStatusReq) (*dto.SetUserAccountStatusResp, error) {
	if req == nil || strings.TrimSpace(req.UserID) == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	if req.Status != model.UserStatusActive && req.Status != model.UserStatusDisabled {
		return nil, errs.ErrArgs.WrapMsg("valid status (0 or 1) is required")
	}
	uid := strings.TrimSpace(req.UserID)
	users, err := s.users.FindWithError(ctx, []string{uid})
	if err != nil || len(users) == 0 || users[0] == nil {
		return nil, errs.ErrUserAccountNotFoundErr.WrapMsg("user not found")
	}
	epoch, err := s.users.UpdateStatusAndBumpEpoch(ctx, uid, users[0].Account, req.Status)
	if err != nil {
		return nil, err
	}
	if s.sessions != nil {
		_ = s.sessions.SyncUserEpochCache(ctx, uid, epoch, req.Status, 24*time.Hour)
	}
	kicked := 0
	if req.Status == model.UserStatusDisabled {
		kicked, err = s.revokeAllUserSessionsAndNotify(ctx, uid, users[0].Account, model.RevokeReasonAccountDisabled, false)
		if err != nil {
			return nil, err
		}
	}
	return &dto.SetUserAccountStatusResp{Updated: true, KickedSessions: kicked}, nil
}

func (s *service) ChangePassword(ctx context.Context, req *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	targetUserID, err := resolveAuthenticatedUser(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if targetUserID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	trimmedNew := strings.TrimSpace(req.Password)
	if len(trimmedNew) < password.MinLengthBytes || len(req.Password) > password.MaxLengthBytes {
		return nil, errs.ErrArgs.WrapMsg("password must contain 6-72 bytes")
	}
	if req.CurrentPassword == "" {
		return nil, errs.ErrArgs.WrapMsg("currentPassword is required")
	}
	users, err := s.users.FindWithError(ctx, []string{targetUserID})
	if err != nil || len(users) == 0 || users[0] == nil {
		return nil, errs.ErrUserAccountNotFoundErr.WrapMsg("not found user")
	}
	if !password.Verify(users[0].Password, req.CurrentPassword) {
		return nil, errs.ErrUserPasswordError.WrapMsg("wrong password")
	}
	if req.Password == req.CurrentPassword {
		return nil, errs.ErrArgs.WrapMsg("new password must differ from current password")
	}
	newHash, err := password.Hash(req.Password)
	if err != nil {
		return nil, err
	}
	epoch, err := s.users.UpdatePassword(ctx, targetUserID, users[0].Account, newHash)
	if err != nil {
		return nil, err
	}
	if s.sessions != nil {
		_ = s.sessions.SyncUserEpochCache(ctx, targetUserID, epoch, users[0].Status, 24*time.Hour)
	}
	// Policy 3A: revoke all sessions across every device (including the caller) on password change.
	// AuthEpoch has already been bumped atomically inside UpdatePassword.
	if _, err := s.revokeAllUserSessionsAndNotify(ctx, targetUserID, users[0].Account, model.RevokeReasonPasswordChanged, false); err != nil {
		return nil, err
	}
	return &dto.ChangePasswordResp{}, nil
}

func (s *service) AckSessionVersion(ctx context.Context, req *dto.AckSessionVersionReq) (*dto.AckSessionVersionResp, error) {
	if req == nil || s.sessions == nil || strings.TrimSpace(req.SessionID) == "" || req.TokenVersion <= 0 {
		return &dto.AckSessionVersionResp{Ok: false}, nil
	}
	sess, err := s.sessions.TakeBySessionID(ctx, strings.TrimSpace(req.SessionID))
	if err != nil || sess == nil || sess.TokenVersion != req.TokenVersion || sess.CurrentVerAcked {
		return &dto.AckSessionVersionResp{Ok: true}, nil
	}
	err = s.sessions.MarkCurrentVerAcked(ctx, sess.SessionID, req.TokenVersion, &repo.SessionCacheEntry{
		UserID:              sess.UserID,
		DeviceID:            sess.DeviceID,
		Platform:            sess.Platform,
		PlatformGroup:       sess.PlatformGroup,
		IsGuest:             sess.IsGuest || model.IsGuestUserID(sess.UserID),
		GuestNickname:       sess.GuestNickname,
		LegacySingleToken:   sess.LegacySingleToken,
		TokenVersion:        sess.TokenVersion,
		CurrentVerAcked:     true,
		AuthEpoch:           sess.UserAuthEpoch,
		Status:              sess.Status,
		PrevVerGraceUntilMs: sess.PrevRotatedAtMs + s.accessVersionGraceMs(),
		ExpiresAtMs:         sess.ExpiresAtMs,
	}, s.sessionCacheTTL(sess))
	if err != nil {
		return nil, err
	}
	return &dto.AckSessionVersionResp{Ok: true}, nil
}
