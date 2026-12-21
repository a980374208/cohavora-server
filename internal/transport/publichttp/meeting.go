// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"context"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

const headerMeetingE2EERequired = "X-Meeting-E2EE-Required"

// MeetingService defines meeting lifecycle, room setting, and moderation operations consumed by MeetingHandler.
type MeetingService interface {
	BookMeeting(ctx context.Context, req *dto.BookMeetingReq) (*dto.BookMeetingResp, error)
	CreateImmediateMeeting(ctx context.Context, req *dto.CreateImmediateMeetingReq) (*dto.CreateImmediateMeetingResp, error)
	JoinMeeting(ctx context.Context, req *dto.JoinMeetingReq) (*dto.JoinMeetingResp, error)
	GetMeetingToken(ctx context.Context, req *dto.GetMeetingTokenReq) (*dto.GetMeetingTokenResp, error)
	UpdateMeeting(ctx context.Context, req *dto.UpdateMeetingReq) (*dto.UpdateMeetingResp, error)
	GetMeeting(ctx context.Context, req *dto.GetMeetingReq) (*dto.GetMeetingResp, error)
	GetMeetings(ctx context.Context, req *dto.GetMeetingsReq) (*dto.GetMeetingsResp, error)
	LeaveMeeting(ctx context.Context, req *dto.LeaveMeetingReq) (*dto.LeaveMeetingResp, error)
	EndMeeting(ctx context.Context, req *dto.EndMeetingReq) (*dto.EndMeetingResp, error)
	SetPersonalMeetingSettings(ctx context.Context, req *dto.SetPersonalMeetingSettingsReq) (*dto.SetPersonalMeetingSettingsResp, error)
	GetPersonalMeetingSettings(ctx context.Context, req *dto.GetPersonalMeetingSettingsReq) (*dto.GetPersonalMeetingSettingsResp, error)
	OperateRoomAllStream(ctx context.Context, req *dto.OperateRoomAllStreamReq) (*dto.OperateRoomAllStreamResp, error)
	ModifyMeetingParticipantNickName(ctx context.Context, req *dto.ModifyMeetingParticipantNickNameReq) (*dto.ModifyMeetingParticipantNickNameResp, error)
	RemoveParticipants(ctx context.Context, req *dto.RemoveMeetingParticipantsReq) (*dto.RemoveMeetingParticipantsResp, error)
	SetMeetingHostInfo(ctx context.Context, req *dto.SetMeetingHostInfoReq) (*dto.SetMeetingHostInfoResp, error)
}

// AgentService defines AI room agent token claim and status operations consumed by MeetingHandler.
type AgentService interface {
	RequestAgentToken(ctx context.Context, req *dto.RequestAgentTokenReq) (*dto.RequestAgentTokenResp, error)
	GetAgentStatus(ctx context.Context, req *dto.GetAgentStatusReq) (*dto.GetAgentStatusResp, error)
}

// MeetingHandler exposes HTTP handlers for all 17 /meeting/* endpoints.
type MeetingHandler struct {
	meeting       MeetingService
	agent         AgentService
	joinLimiter   *mw.DualBucketLimiter
	tokenLimiter  *mw.DualBucketLimiter
	createLimiter *mw.DualBucketLimiter
}

// NewMeetingHandler constructs a MeetingHandler delegating to meeting and agent services.
func NewMeetingHandler(meeting MeetingService, agent AgentService) *MeetingHandler {
	return &MeetingHandler{
		meeting: meeting,
		agent:   agent,
	}
}

// WithRateLimiters attaches optional per-user/per-IP join and token rate limiters.
func (h *MeetingHandler) WithRateLimiters(joinLimiter, tokenLimiter *mw.DualBucketLimiter) *MeetingHandler {
	if h == nil {
		return nil
	}
	h.joinLimiter = joinLimiter
	h.tokenLimiter = tokenLimiter
	return h
}

// WithCreateRateLimiter attaches an optional per-user/per-IP limiter for POST /meeting/create_immediate_meeting.
func (h *MeetingHandler) WithCreateRateLimiter(limiter *mw.DualBucketLimiter) *MeetingHandler {
	if h == nil {
		return nil
	}
	h.createLimiter = limiter
	return h
}

func parseE2EEHeader(c *gin.Context) (*bool, bool) {
	value := c.GetHeader(headerMeetingE2EERequired)
	if value == "" {
		return nil, true
	}
	if value != "true" && value != "false" {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg("invalid meeting encryption policy"))
		return nil, false
	}
	required := value == "true"
	return &required, true
}

func bindMeetingReq[T any](c *gin.Context, req *T) bool {
	if err := c.ShouldBindJSON(req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return false
	}
	return true
}

func callMeeting[Req any, Resp any](h *MeetingHandler, c *gin.Context, fn func(context.Context, *Req) (*Resp, error), before func(*Req) error) {
	if h == nil || h.meeting == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("meeting service unavailable"))
		return
	}
	var req Req
	if !bindMeetingReq(c, &req) {
		return
	}
	if before != nil {
		if err := before(&req); err != nil {
			apiresp.GinError(c, err)
			return
		}
	}
	resp, err := fn(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// BookMeeting handles POST /meeting/book_meeting, enforcing X-Meeting-E2EE-Required on creation.
func (h *MeetingHandler) BookMeeting(c *gin.Context) {
	if h == nil || h.meeting == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("meeting service unavailable"))
		return
	}
	var req dto.BookMeetingReq
	if !bindMeetingReq(c, &req) {
		return
	}
	if op := OpUserID(c); op != "" && req.CreatorUserID == "" {
		req.CreatorUserID = op
	}
	policy, ok := parseE2EEHeader(c)
	if !ok {
		return
	}
	req.E2EERequired = policy
	resp, err := h.meeting.BookMeeting(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// CreateImmediateMeeting handles POST /meeting/create_immediate_meeting, enforcing X-Meeting-E2EE-Required on creation.
func (h *MeetingHandler) CreateImmediateMeeting(c *gin.Context) {
	if h != nil && h.createLimiter != nil {
		if !h.createLimiter.Allow(RequestContext(c), strings.TrimSpace(OpUserID(c)), c.ClientIP()) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"errCode": http.StatusTooManyRequests,
				"errMsg":  "too many create meeting requests, please try again later",
			})
			return
		}
	}
	if h == nil || h.meeting == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("meeting service unavailable"))
		return
	}
	var req dto.CreateImmediateMeetingReq
	if !bindMeetingReq(c, &req) {
		return
	}
	if op := OpUserID(c); op != "" && req.CreatorUserID == "" {
		req.CreatorUserID = op
	}
	policy, ok := parseE2EEHeader(c)
	if !ok {
		return
	}
	req.E2EERequired = policy
	resp, err := h.meeting.CreateImmediateMeeting(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// JoinMeeting handles POST /meeting/join_meeting.
func (h *MeetingHandler) JoinMeeting(c *gin.Context) {
	if h != nil && h.joinLimiter != nil {
		if !h.joinLimiter.Allow(RequestContext(c), strings.TrimSpace(OpUserID(c)), c.ClientIP()) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"errCode": http.StatusTooManyRequests,
				"errMsg":  "too many join meeting requests, please try again later",
			})
			return
		}
	}
	callMeeting(h, c, func(ctx context.Context, req *dto.JoinMeetingReq) (*dto.JoinMeetingResp, error) {
		return h.meeting.JoinMeeting(ctx, req)
	}, func(req *dto.JoinMeetingReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// GetMeetingToken handles POST /meeting/get_meeting_token.
func (h *MeetingHandler) GetMeetingToken(c *gin.Context) {
	if h != nil && h.tokenLimiter != nil {
		if !h.tokenLimiter.Allow(RequestContext(c), strings.TrimSpace(OpUserID(c)), c.ClientIP()) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"errCode": http.StatusTooManyRequests,
				"errMsg":  "too many meeting token requests, please try again later",
			})
			return
		}
	}
	callMeeting(h, c, func(ctx context.Context, req *dto.GetMeetingTokenReq) (*dto.GetMeetingTokenResp, error) {
		return h.meeting.GetMeetingToken(ctx, req)
	}, func(req *dto.GetMeetingTokenReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// RequestAgentToken handles POST /meeting/request_agent_token and projects room agent conflicts as errCode 200005.
func (h *MeetingHandler) RequestAgentToken(c *gin.Context) {
	if h == nil || h.agent == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("agent service unavailable"))
		return
	}
	var req dto.RequestAgentTokenReq
	if !bindMeetingReq(c, &req) {
		return
	}
	if op := OpUserID(c); op != "" {
		if req.UserID != "" && req.UserID != op {
			apiresp.GinError(c, errs.ErrMeetingAuthCheck.WrapMsg("userID does not match authenticated token user"))
			return
		}
		req.UserID = op
	}
	resp, err := h.agent.RequestAgentToken(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	if resp != nil && resp.Conflict {
		c.JSON(http.StatusOK, gin.H{
			"errCode": errs.MeetingAgentAlreadyOnlineError,
			"errMsg":  "An online agent already exists in this meeting room.",
			"data": gin.H{
				"meetingID":     resp.MeetingID,
				"existingAgent": resp.ExistingAgent,
			},
		})
		return
	}
	apiresp.GinSuccess(c, resp)
}

// GetAgentStatus handles POST /meeting/get_agent_status.
func (h *MeetingHandler) GetAgentStatus(c *gin.Context) {
	if h == nil || h.agent == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("agent service unavailable"))
		return
	}
	var req dto.GetAgentStatusReq
	if !bindMeetingReq(c, &req) {
		return
	}
	if op := OpUserID(c); op != "" && req.UserID == "" {
		req.UserID = op
	}
	resp, err := h.agent.GetAgentStatus(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpdateMeeting handles POST /meeting/update_meeting.
func (h *MeetingHandler) UpdateMeeting(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.UpdateMeetingReq) (*dto.UpdateMeetingResp, error) {
		return h.meeting.UpdateMeeting(ctx, req)
	}, func(req *dto.UpdateMeetingReq) error {
		if op := OpUserID(c); op != "" && req.UpdatingUserID == "" {
			req.UpdatingUserID = op
		}
		return nil
	})
}

// GetMeeting handles POST /meeting/get_meeting.
func (h *MeetingHandler) GetMeeting(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.GetMeetingReq) (*dto.GetMeetingResp, error) {
		return h.meeting.GetMeeting(ctx, req)
	}, func(req *dto.GetMeetingReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// GetMeetings handles POST /meeting/get_meetings.
func (h *MeetingHandler) GetMeetings(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.GetMeetingsReq) (*dto.GetMeetingsResp, error) {
		return h.meeting.GetMeetings(ctx, req)
	}, func(req *dto.GetMeetingsReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// LeaveMeeting handles POST /meeting/leave_meeting.
func (h *MeetingHandler) LeaveMeeting(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.LeaveMeetingReq) (*dto.LeaveMeetingResp, error) {
		return h.meeting.LeaveMeeting(ctx, req)
	}, func(req *dto.LeaveMeetingReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// EndMeeting handles POST /meeting/end_meeting, rejecting nil or unsupported endType values as 1001 ArgsError.
func (h *MeetingHandler) EndMeeting(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.EndMeetingReq) (*dto.EndMeetingResp, error) {
		return h.meeting.EndMeeting(ctx, req)
	}, func(req *dto.EndMeetingReq) error {
		if req.EndType == nil || (req.EndType.Value != dto.MeetingEndCancel && req.EndType.Value != dto.MeetingEndNormal) {
			return errs.ErrArgs.WrapMsg("explicit supported endType is required")
		}
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// SetPersonalMeetingSettings handles POST /meeting/set_personal_setting.
func (h *MeetingHandler) SetPersonalMeetingSettings(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.SetPersonalMeetingSettingsReq) (*dto.SetPersonalMeetingSettingsResp, error) {
		return h.meeting.SetPersonalMeetingSettings(ctx, req)
	}, func(req *dto.SetPersonalMeetingSettingsReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// GetPersonalMeetingSettings handles POST /meeting/get_personal_setting.
func (h *MeetingHandler) GetPersonalMeetingSettings(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.GetPersonalMeetingSettingsReq) (*dto.GetPersonalMeetingSettingsResp, error) {
		return h.meeting.GetPersonalMeetingSettings(ctx, req)
	}, func(req *dto.GetPersonalMeetingSettingsReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// OperateMeetingAllStream handles POST /meeting/operate_meeting_all_stream.
func (h *MeetingHandler) OperateMeetingAllStream(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.OperateRoomAllStreamReq) (*dto.OperateRoomAllStreamResp, error) {
		return h.meeting.OperateRoomAllStream(ctx, req)
	}, func(req *dto.OperateRoomAllStreamReq) error {
		if op := OpUserID(c); op != "" && req.OperatorUserID == "" {
			req.OperatorUserID = op
		}
		return nil
	})
}

// ModifyMeetingParticipantNickName handles POST /meeting/modify_meeting_participant_name.
func (h *MeetingHandler) ModifyMeetingParticipantNickName(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.ModifyMeetingParticipantNickNameReq) (*dto.ModifyMeetingParticipantNickNameResp, error) {
		return h.meeting.ModifyMeetingParticipantNickName(ctx, req)
	}, func(req *dto.ModifyMeetingParticipantNickNameReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// RemoveMeetingParticipants handles POST /meeting/remove_participants.
func (h *MeetingHandler) RemoveMeetingParticipants(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.RemoveMeetingParticipantsReq) (*dto.RemoveMeetingParticipantsResp, error) {
		return h.meeting.RemoveParticipants(ctx, req)
	}, func(req *dto.RemoveMeetingParticipantsReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}

// SetMeetingHostInfo handles POST /meeting/set_meeting_host_info.
func (h *MeetingHandler) SetMeetingHostInfo(c *gin.Context) {
	callMeeting(h, c, func(ctx context.Context, req *dto.SetMeetingHostInfoReq) (*dto.SetMeetingHostInfoResp, error) {
		return h.meeting.SetMeetingHostInfo(ctx, req)
	}, func(req *dto.SetMeetingHostInfoReq) error {
		if op := OpUserID(c); op != "" && req.UserID == "" {
			req.UserID = op
		}
		return nil
	})
}
