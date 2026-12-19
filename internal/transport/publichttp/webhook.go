// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"context"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/webhook"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
)

// WebhookService handles verified LiveKit webhook lifecycle events.
type WebhookService interface {
	HandleLiveKitWebhookEvent(ctx context.Context, req *dto.LiveKitWebhookEventReq) (*dto.LiveKitWebhookEventResp, error)
}

// LiveKitWebhookHandler verifies LiveKit webhook JWT signatures and forwards events.
type LiveKitWebhookHandler struct {
	keyProvider auth.KeyProvider
	svc         WebhookService
	log         *zap.Logger
}

// NewLiveKitWebhookHandler constructs a LiveKitWebhookHandler for apiKey/apiSecret.
func NewLiveKitWebhookHandler(apiKey, apiSecret string, svc WebhookService, log *zap.Logger) *LiveKitWebhookHandler {
	var kp auth.KeyProvider
	if apiKey != "" && apiSecret != "" {
		kp = auth.NewSimpleKeyProvider(apiKey, apiSecret)
	}
	if log == nil {
		log = zap.NewNop()
	}
	return &LiveKitWebhookHandler{
		keyProvider: kp,
		svc:         svc,
		log:         log,
	}
}

// HandleWebhook validates the LiveKit Authorization JWT signature and forwards
// participant/room lifecycle transitions to WebhookService for presence sync.
func (h *LiveKitWebhookHandler) HandleWebhook(c *gin.Context) {
	if h == nil || h.keyProvider == nil {
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	ctx := RequestContext(c)
	log := logger.FromContext(ctx, h.log)
	event, err := webhook.ReceiveWebhookEvent(c.Request, h.keyProvider)
	if err != nil {
		log.Warn("livekit webhook signature verification failed", zap.Error(err))
		c.AbortWithStatus(http.StatusUnauthorized)
		return
	}
	req := &dto.LiveKitWebhookEventReq{
		EventID:   event.GetId(),
		CreatedAt: event.GetCreatedAt(),
		Event:     event.GetEvent(),
	}
	if event.GetRoom() != nil {
		req.RoomName = event.GetRoom().GetName()
	}
	if event.GetParticipant() != nil {
		req.ParticipantIdentity = event.GetParticipant().GetIdentity()
		req.ParticipantKind = event.GetParticipant().GetKind().String()
	}
	if h.svc != nil {
		if _, err := h.svc.HandleLiveKitWebhookEvent(ctx, req); err != nil {
			log.Error("handle livekit webhook event failed", zap.Error(err), zap.String("event", req.Event))
			c.AbortWithStatus(http.StatusInternalServerError)
			return
		}
	}
	c.Status(http.StatusOK)
}
