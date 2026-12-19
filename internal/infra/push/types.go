// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"context"
	"strings"
)

const (
	PlatformAndroid = "android"
	PlatformIOS     = "ios"
	PlatformOHOS    = "ohos"

	ProviderMiPush   = "mipush"
	ProviderFCM      = "fcm"
	ProviderHMS      = "hms"
	ProviderOPPO     = "oppo"
	ProviderVivo     = "vivo"
	ProviderHonor    = "honor"
	ProviderAPNsVoIP = "apns_voip"
	ProviderOHOSPush = "ohos_push"
	ProviderWebhook  = "webhook"

	EventCallIncoming  = "call.incoming"
	EventCallCancelled = "call.cancelled"
	EventCallTimeout   = "call.timeout"
	EventCallEnded     = "call.ended"

	maxProviderResponseBytes = 64 * 1024
)

// IsValidPlatform reports whether platform is a supported mobile push platform.
func IsValidPlatform(platform string) bool {
	switch strings.ToLower(strings.TrimSpace(platform)) {
	case PlatformAndroid, PlatformIOS, PlatformOHOS:
		return true
	default:
		return false
	}
}

// IsValidProvider reports whether provider is a known push delivery provider.
func IsValidProvider(provider string) bool {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case ProviderMiPush,
		ProviderFCM,
		ProviderHMS,
		ProviderOPPO,
		ProviderVivo,
		ProviderHonor,
		ProviderAPNsVoIP,
		ProviderOHOSPush,
		ProviderWebhook:
		return true
	default:
		return false
	}
}

// DeviceToken is the consumer-side push device registration DTO decoupled from storage models.
type DeviceToken struct {
	UserID      string `json:"userID"`
	DeviceID    string `json:"deviceID"`
	Platform    string `json:"platform"`
	Provider    string `json:"provider"`
	Token       string `json:"token"`
	AppID       string `json:"appID,omitempty"`
	Sandbox     bool   `json:"sandbox,omitempty"`
	UpdatedAtMs int64  `json:"updatedAtMs"`
}

// TokenStore defines the persistence operations required by Dispatcher.
type TokenStore interface {
	FindByUserID(ctx context.Context, userID string) ([]*DeviceToken, error)
	DeleteByProviderToken(ctx context.Context, provider, token string) error
}

// WakePayload strictly carries minimal wake metadata only.
// Never add caller nicknames, user IDs, meeting IDs, or titles here.
type WakePayload struct {
	Type        string `json:"type"`
	CallID      string `json:"callID"`
	ExpiresAtMs int64  `json:"expiresAtMs,omitempty"`
	TTLSeconds  int    `json:"-"`
}

// SendResult captures the outcome of delivering a wake payload to a single device token.
type SendResult struct {
	Delivered    bool
	TokenInvalid bool
	ProviderCode string
	Err          error
}

// Provider delivers minimal wake payloads through a specific push transport.
type Provider interface {
	Name() string
	Send(ctx context.Context, target *DeviceToken, msg WakePayload) SendResult
}
