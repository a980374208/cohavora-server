// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
)

const defaultDispatchTimeout = 5 * time.Second

// Dispatcher fans out minimal call wake notifications across configured push providers
// and prunes invalid device tokens reported by upstream push services.
type Dispatcher struct {
	enabled   bool
	timeout   time.Duration
	store     TokenStore
	providers map[string]Provider
	logger    *zap.Logger
}

// NewDispatcher builds a Dispatcher from cfg, initializing enabled push providers.
func NewDispatcher(cfg config.PushConfig, store TokenStore, log *zap.Logger) (*Dispatcher, error) {
	if log == nil {
		log = zap.NewNop()
	}
	timeout := time.Duration(cfg.TimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = defaultDispatchTimeout
	}
	if !cfg.Enable {
		return &Dispatcher{
			enabled:   false,
			timeout:   timeout,
			store:     store,
			providers: map[string]Provider{},
			logger:    log,
		}, nil
	}

	httpClient := &http.Client{Timeout: timeout}
	providers := make(map[string]Provider)

	if cfg.MiPush.Enable {
		p, err := NewMiPushProvider(cfg.MiPush, httpClient)
		if err != nil {
			return nil, err
		}
		providers[ProviderMiPush] = p
	}
	if cfg.FCM.Enable {
		p, err := NewFCMProvider(cfg.FCM, httpClient)
		if err != nil {
			return nil, err
		}
		providers[ProviderFCM] = p
	}
	if cfg.Webhook.Enable && strings.TrimSpace(cfg.Webhook.URL) != "" {
		p, err := NewWebhookProvider(cfg.Webhook, httpClient)
		if err != nil {
			return nil, err
		}
		providers[ProviderWebhook] = p
	}

	return &Dispatcher{
		enabled:   true,
		timeout:   timeout,
		store:     store,
		providers: providers,
		logger:    log,
	}, nil
}

// NewDispatcherWithProviders constructs an enabled Dispatcher with explicit Provider instances.
func NewDispatcherWithProviders(store TokenStore, timeout time.Duration, log *zap.Logger, providers ...Provider) *Dispatcher {
	if log == nil {
		log = zap.NewNop()
	}
	if timeout <= 0 {
		timeout = defaultDispatchTimeout
	}
	reg := make(map[string]Provider, len(providers))
	for _, p := range providers {
		if p != nil && p.Name() != "" {
			reg[strings.ToLower(p.Name())] = p
		}
	}
	return &Dispatcher{
		enabled:   true,
		timeout:   timeout,
		store:     store,
		providers: reg,
		logger:    log,
	}
}

// Enabled reports whether push wake dispatching is active.
func (d *Dispatcher) Enabled() bool {
	return d != nil && d.enabled
}

// DispatchCallWake looks up registered device tokens for userID and dispatches msg concurrently.
func (d *Dispatcher) DispatchCallWake(ctx context.Context, userID string, msg WakePayload) {
	if d == nil || !d.enabled || d.store == nil || userID == "" || msg.CallID == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	log := logger.FromContext(runCtx, d.logger)

	targets, err := d.store.FindByUserID(runCtx, userID)
	if err != nil {
		log.Warn("find push targets failed",
			zap.Error(err),
			zap.String("userID", userID),
			zap.String("eventType", msg.Type),
			zap.String("callID", msg.CallID),
		)
		return
	}
	if len(targets) == 0 {
		return
	}

	var wg sync.WaitGroup
	for _, t := range targets {
		if t == nil {
			continue
		}
		providerKey := strings.ToLower(strings.TrimSpace(t.Provider))
		provider, ok := d.providers[providerKey]
		if !ok {
			// Reserved or disabled vendor providers are skipped cleanly without blocking others.
			continue
		}
		target := t
		wg.Add(1)
		safe.Go(runCtx, d.logger, "push.dispatch_call_wake", nil, func(context.Context) {
			defer wg.Done()
			res := provider.Send(runCtx, target, msg)
			if res.TokenInvalid {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 3*time.Second)
				_ = d.store.DeleteByProviderToken(cleanupCtx, target.Provider, target.Token)
				cleanupCancel()
				log.Info("pruned invalid push token",
					zap.String("userID", userID),
					zap.String("deviceID", target.DeviceID),
					zap.String("provider", target.Provider),
					zap.String("callID", msg.CallID),
				)
				return
			}
			if !res.Delivered && res.Err != nil {
				log.Warn("push wake delivery failed",
					zap.Error(res.Err),
					zap.String("userID", userID),
					zap.String("deviceID", target.DeviceID),
					zap.String("provider", target.Provider),
					zap.String("eventType", msg.Type),
					zap.String("callID", msg.CallID),
				)
				return
			}
			if res.Delivered {
				log.Debug("push wake delivered",
					zap.String("userID", userID),
					zap.String("deviceID", target.DeviceID),
					zap.String("provider", target.Provider),
					zap.String("eventType", msg.Type),
					zap.String("callID", msg.CallID),
				)
			}
		})
	}
	wg.Wait()
}
