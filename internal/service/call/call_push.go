// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package call

import (
	"context"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/infra/push"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// PushTokenAdapter bridges repo.PushTokenDB to push.TokenStore.
type PushTokenAdapter struct {
	DB repo.PushTokenDB
}

// NewPushTokenAdapter constructs a push.TokenStore backed by db.
func NewPushTokenAdapter(db repo.PushTokenDB) push.TokenStore {
	if db == nil {
		return nil
	}
	return &PushTokenAdapter{DB: db}
}

// FindByUserID retrieves registered push device tokens for userID and converts them to push.DeviceToken.
func (a *PushTokenAdapter) FindByUserID(ctx context.Context, userID string) ([]*push.DeviceToken, error) {
	if a == nil || a.DB == nil {
		return nil, nil
	}
	rows, err := a.DB.FindByUserID(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := make([]*push.DeviceToken, 0, len(rows))
	for _, r := range rows {
		if r == nil {
			continue
		}
		out = append(out, &push.DeviceToken{
			UserID:      r.UserID,
			DeviceID:    r.DeviceID,
			Platform:    r.Platform,
			Provider:    r.Provider,
			Token:       r.Token,
			AppID:       r.AppID,
			Sandbox:     r.Sandbox,
			UpdatedAtMs: r.UpdatedAtMs,
		})
	}
	return out, nil
}

// DeleteByProviderToken deletes a stale or invalid token matching (provider, token).
func (a *PushTokenAdapter) DeleteByProviderToken(ctx context.Context, provider, token string) error {
	if a == nil || a.DB == nil {
		return nil
	}
	return a.DB.DeleteByProviderToken(ctx, provider, token)
}

// memPushTokenStore is an in-memory fallback store used strictly in unit tests when PushTokens is nil.
type memPushTokenStore struct {
	mu      sync.Mutex
	records map[string]*model.PushDeviceToken // key: deviceID + "|" + provider
}

func newMemPushTokenStore() *memPushTokenStore {
	return &memPushTokenStore{
		records: make(map[string]*model.PushDeviceToken),
	}
}

func (m *memPushTokenStore) Upsert(_ context.Context, rec *model.PushDeviceToken) error {
	if rec == nil || rec.UserID == "" || rec.DeviceID == "" || rec.Provider == "" || rec.Token == "" {
		return errs.ErrArgs.WrapMsg("invalid push token record")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, existing := range m.records {
		if existing.Provider == rec.Provider && existing.Token == rec.Token &&
			(existing.DeviceID != rec.DeviceID || existing.UserID != rec.UserID) {
			delete(m.records, key)
		}
	}
	cp := *rec
	if cp.UpdatedAtMs <= 0 {
		cp.UpdatedAtMs = time.Now().UnixMilli()
	}
	m.records[cp.DeviceID+"|"+cp.Provider] = &cp
	return nil
}

func (m *memPushTokenStore) Delete(_ context.Context, userID, deviceID, provider string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, existing := range m.records {
		if existing.UserID != userID {
			continue
		}
		if deviceID != "" && existing.DeviceID != deviceID {
			continue
		}
		if provider != "" && existing.Provider != provider {
			continue
		}
		delete(m.records, key)
	}
	return nil
}

func (m *memPushTokenStore) DeleteByUserID(_ context.Context, userID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, existing := range m.records {
		if existing.UserID == userID {
			delete(m.records, key)
		}
	}
	return nil
}

func (m *memPushTokenStore) DeleteByProviderToken(_ context.Context, provider, token string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, existing := range m.records {
		if existing.Provider == provider && existing.Token == token {
			delete(m.records, key)
		}
	}
	return nil
}

func (m *memPushTokenStore) FindByUserID(_ context.Context, userID string) ([]*model.PushDeviceToken, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*model.PushDeviceToken
	for _, existing := range m.records {
		if existing.UserID == userID {
			cp := *existing
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *Service) effectivePushTokenStore() repo.PushTokenDB {
	if s.pushTokens != nil {
		return s.pushTokens
	}
	return s.memPush
}

func (s *Service) dispatchCallWakeAsync(ctx context.Context, userID string, msg push.WakePayload) {
	if s.pushDispatcher == nil || !s.pushDispatcher.Enabled() || userID == "" || msg.CallID == "" {
		return
	}
	dispatcher := s.pushDispatcher
	base := context.WithoutCancel(ctx)
	safe.Go(base, s.log, "call-push-wake", nil, func(bgCtx context.Context) {
		runCtx, cancel := context.WithTimeout(bgCtx, 5*time.Second)
		defer cancel()
		dispatcher.DispatchCallWake(runCtx, userID, msg)
	})
}

// ClearUserPushTokens removes all push registrations for userID (e.g. full logout).
func (s *Service) ClearUserPushTokens(ctx context.Context, userID string) {
	if userID == "" {
		return
	}
	if err := s.effectivePushTokenStore().DeleteByUserID(ctx, userID); err != nil {
		logger.FromContext(ctx, s.log).Warn("clear user push tokens failed", zap.Error(err), zap.String("userID", userID))
	}
}

// ClearUserDevicePushTokens removes push registrations for specific deviceIDs or all user devices if empty.
func (s *Service) ClearUserDevicePushTokens(ctx context.Context, userID string, deviceIDs []string) {
	if userID == "" {
		return
	}
	if len(deviceIDs) == 0 {
		s.ClearUserPushTokens(ctx, userID)
		return
	}
	store := s.effectivePushTokenStore()
	for _, did := range deviceIDs {
		did = strings.TrimSpace(did)
		if did == "" {
			continue
		}
		if err := store.Delete(ctx, userID, did, ""); err != nil {
			logger.FromContext(ctx, s.log).Warn("clear user device push token failed",
				zap.Error(err),
				zap.String("userID", userID),
				zap.String("deviceID", did),
			)
		}
	}
}

// RegisterPushToken upserts a mobile push wake token bound to the authenticated user.
func (s *Service) RegisterPushToken(ctx context.Context, req *dto.RegisterPushTokenReq) (*dto.RegisterPushTokenResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	deviceID := strings.TrimSpace(req.DeviceID)
	platform := strings.ToLower(strings.TrimSpace(req.Platform))
	provider := strings.ToLower(strings.TrimSpace(req.Provider))
	token := strings.TrimSpace(req.Token)
	appID := strings.TrimSpace(req.AppID)

	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	if len(deviceID) == 0 || len(deviceID) > 128 {
		return nil, errs.ErrArgs.WrapMsg("deviceID must be 1..128 chars")
	}
	if !push.IsValidPlatform(platform) {
		return nil, errs.ErrArgs.WrapMsg("unsupported push platform: " + req.Platform)
	}
	if !push.IsValidProvider(provider) {
		return nil, errs.ErrArgs.WrapMsg("unsupported push provider: " + req.Provider)
	}
	if len(token) == 0 || len(token) > 4096 {
		return nil, errs.ErrArgs.WrapMsg("token must be 1..4096 chars")
	}

	rec := &model.PushDeviceToken{
		UserID:      userID,
		DeviceID:    deviceID,
		Platform:    platform,
		Provider:    provider,
		Token:       token,
		AppID:       appID,
		Sandbox:     req.Sandbox,
		UpdatedAtMs: time.Now().UnixMilli(),
	}
	if err := s.effectivePushTokenStore().Upsert(ctx, rec); err != nil {
		return nil, err
	}
	return &dto.RegisterPushTokenResp{Registered: true}, nil
}

// UnregisterPushToken deletes push wake tokens for the authenticated user and device/provider.
func (s *Service) UnregisterPushToken(ctx context.Context, req *dto.UnregisterPushTokenReq) (*dto.UnregisterPushTokenResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is required")
	}
	userID, err := resolveAuthenticatedUserID(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	deviceID := strings.TrimSpace(req.DeviceID)
	provider := strings.ToLower(strings.TrimSpace(req.Provider))
	if provider != "" && !push.IsValidProvider(provider) {
		return nil, errs.ErrArgs.WrapMsg("unsupported push provider: " + req.Provider)
	}

	store := s.effectivePushTokenStore()
	if deviceID == "" && provider == "" {
		if err := store.DeleteByUserID(ctx, userID); err != nil {
			return nil, err
		}
	} else {
		if err := store.Delete(ctx, userID, deviceID, provider); err != nil {
			return nil, err
		}
	}
	return &dto.UnregisterPushTokenResp{Unregistered: true}, nil
}
