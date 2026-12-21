// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/a980374208/cohavora-server/internal/config"
)

const (
	defaultMiPushEndpoint = "https://api.xmpush.xiaomi.com/v3/message/regid"
	defaultAndroidPackage = "com.cohavora.android"
	minMiPushTTLMs        = 5_000
	maxMiPushTTLMs        = 60_000
	defaultMiPushTTLMs    = 45_000
)

// MiPushProvider delivers pass-through wake payloads via Xiaomi MiPush.
type MiPushProvider struct {
	cfg        config.MiPushConfig
	httpClient *http.Client
}

// NewMiPushProvider validates MiPush configuration and builds a MiPushProvider.
func NewMiPushProvider(cfg config.MiPushConfig, client *http.Client) (*MiPushProvider, error) {
	cfg.AppSecret = strings.TrimSpace(cfg.AppSecret)
	cfg.PackageName = strings.TrimSpace(cfg.PackageName)
	cfg.Endpoint = strings.TrimSpace(cfg.Endpoint)
	cfg.ChannelID = strings.TrimSpace(cfg.ChannelID)
	if cfg.AppSecret == "" {
		return nil, fmt.Errorf("mipush appSecret is required")
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = defaultMiPushEndpoint
	}
	if err := validatePushEndpointURL(cfg.Endpoint); err != nil {
		return nil, fmt.Errorf("invalid mipush endpoint: %w", err)
	}
	if cfg.PackageName == "" {
		cfg.PackageName = defaultAndroidPackage
	}
	return &MiPushProvider{
		cfg:        cfg,
		httpClient: hardenPushHTTPClient(client),
	}, nil
}

// Name returns ProviderMiPush.
func (p *MiPushProvider) Name() string {
	return ProviderMiPush
}

type miPushResponse struct {
	Result      string `json:"result"`
	Code        int64  `json:"code"`
	Reason      string `json:"reason"`
	Description string `json:"description"`
}

// Send posts a pass-through wake message to MiPush and classifies invalid registration IDs.
func (p *MiPushProvider) Send(ctx context.Context, target *DeviceToken, msg WakePayload) SendResult {
	if target == nil || strings.TrimSpace(target.Token) == "" {
		return SendResult{TokenInvalid: true, Err: fmt.Errorf("mipush empty target token")}
	}
	payloadRaw, err := json.Marshal(WakePayload{
		Type:        msg.Type,
		CallID:      msg.CallID,
		ExpiresAtMs: msg.ExpiresAtMs,
	})
	if err != nil {
		return SendResult{Err: fmt.Errorf("marshal mipush wake payload: %w", err)}
	}

	ttlMs := defaultMiPushTTLMs
	if msg.TTLSeconds > 0 {
		ttlMs = msg.TTLSeconds * 1000
		if ttlMs < minMiPushTTLMs {
			ttlMs = minMiPushTTLMs
		} else if ttlMs > maxMiPushTTLMs {
			ttlMs = maxMiPushTTLMs
		}
	}

	pkgName := strings.TrimSpace(target.AppID)
	if pkgName == "" {
		pkgName = p.cfg.PackageName
	}

	form := url.Values{}
	form.Set("registration_id", strings.TrimSpace(target.Token))
	form.Set("restricted_package_name", pkgName)
	form.Set("pass_through", "1")
	form.Set("payload", string(payloadRaw))
	form.Set("time_to_live", strconv.Itoa(ttlMs))
	if p.cfg.ChannelID != "" {
		form.Set("extra.channel_id", p.cfg.ChannelID)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.cfg.Endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return SendResult{Err: fmt.Errorf("create mipush request: %w", err)}
	}
	req.Header.Set("Authorization", "key="+p.cfg.AppSecret)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return SendResult{Err: fmt.Errorf("send mipush request: %w", err)}
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxProviderResponseBytes))
	if err != nil {
		return SendResult{Err: fmt.Errorf("read mipush response: %w", err)}
	}

	var parsed miPushResponse
	if len(bodyBytes) > 0 {
		_ = json.Unmarshal(bodyBytes, &parsed)
	}
	providerCode := strconv.FormatInt(parsed.Code, 10)
	if parsed.Code == 0 && resp.StatusCode >= 200 && resp.StatusCode < 300 &&
		(strings.EqualFold(parsed.Result, "ok") || len(bodyBytes) == 0) {
		return SendResult{Delivered: true, ProviderCode: providerCode}
	}

	reasonLower := strings.ToLower(parsed.Reason + " " + parsed.Description)
	tokenInvalid := parsed.Code == 20301 || parsed.Code == 20302 ||
		strings.Contains(reasonLower, "invalid registration") ||
		strings.Contains(reasonLower, "not registered") ||
		strings.Contains(reasonLower, "unregistered")

	return SendResult{
		Delivered:    false,
		TokenInvalid: tokenInvalid,
		ProviderCode: providerCode,
		Err:          fmt.Errorf("mipush rejected status=%d code=%d reason=%s", resp.StatusCode, parsed.Code, parsed.Reason),
	}
}
