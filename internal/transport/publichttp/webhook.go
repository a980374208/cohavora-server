// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/webhook"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// WebhookService handles verified LiveKit webhook lifecycle events.
type WebhookService interface {
	HandleLiveKitWebhookEvent(ctx context.Context, req *dto.LiveKitWebhookEventReq) (*dto.LiveKitWebhookEventResp, error)
}

type compositeWebhookService struct {
	meetingOrCall WebhookService
	guildVoice    WebhookService
}

// NewCompositeWebhookService dispatches `guild_<guildId>_vc_<channelId>` room events to guildVoice
// and all other LiveKit room events to meetingOrCall.
func NewCompositeWebhookService(meetingOrCall, guildVoice WebhookService) WebhookService {
	if meetingOrCall == nil && guildVoice == nil {
		return nil
	}
	return &compositeWebhookService{
		meetingOrCall: meetingOrCall,
		guildVoice:    guildVoice,
	}
}

func (c *compositeWebhookService) HandleLiveKitWebhookEvent(ctx context.Context, req *dto.LiveKitWebhookEventReq) (*dto.LiveKitWebhookEventResp, error) {
	if req != nil {
		if _, _, ok := model.ParseGuildVoiceRoomName(req.RoomName); ok && c.guildVoice != nil {
			return c.guildVoice.HandleLiveKitWebhookEvent(ctx, req)
		}
	}
	if c.meetingOrCall != nil {
		return c.meetingOrCall.HandleLiveKitWebhookEvent(ctx, req)
	}
	return &dto.LiveKitWebhookEventResp{Handled: false}, nil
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
		req.RoomSID = event.GetRoom().GetSid()
	}
	if event.GetParticipant() != nil {
		req.ParticipantSID = event.GetParticipant().GetSid()
		if model.IsGuildVoiceRoomName(req.RoomName) {
			var meta dto.ParticipantMetaData
			if json.Unmarshal([]byte(event.GetParticipant().GetMetadata()), &meta) == nil {
				req.GuildVoiceJoinID = meta.GuildVoiceJoinID
			}
		}
		req.ParticipantIdentity = event.GetParticipant().GetIdentity()
		req.ParticipantKind = event.GetParticipant().GetKind().String()
	}
	if event.GetTrack() != nil {
		req.TrackSource = event.GetTrack().GetSource().String()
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
