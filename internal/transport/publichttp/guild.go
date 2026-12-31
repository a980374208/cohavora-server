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
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

// GuildService defines the community server, channel, voice, and channel message operations consumed by GuildHandler.
type GuildService interface {
	ListJoinedGuilds(ctx context.Context, req *dto.ListJoinedGuildsReq) (*dto.ListJoinedGuildsResp, error)
	CreateGuild(ctx context.Context, req *dto.CreateGuildReq) (*dto.CreateGuildResp, error)
	JoinByInvite(ctx context.Context, req *dto.JoinGuildByInviteReq) (*dto.JoinGuildByInviteResp, error)
	LeaveGuild(ctx context.Context, req *dto.LeaveGuildReq) (*dto.LeaveGuildResp, error)
	UpdateGuild(ctx context.Context, req *dto.UpdateGuildReq) (*dto.UpdateGuildResp, error)
	DeleteGuild(ctx context.Context, req *dto.DeleteGuildReq) (*dto.DeleteGuildResp, error)
	KickMember(ctx context.Context, req *dto.KickGuildMemberReq) (*dto.KickGuildMemberResp, error)
	CreateInvite(ctx context.Context, req *dto.CreateGuildInviteReq) (*dto.CreateGuildInviteResp, error)
	ListMembers(ctx context.Context, req *dto.ListGuildMembersReq) (*dto.ListGuildMembersResp, error)
	UpdateMemberRoles(ctx context.Context, req *dto.UpdateGuildMemberRolesReq) (*dto.UpdateGuildMemberRolesResp, error)
	UpsertRole(ctx context.Context, req *dto.UpsertGuildRoleReq) (*dto.UpsertGuildRoleResp, error)
	DeleteRole(ctx context.Context, req *dto.DeleteGuildRoleReq) (*dto.DeleteGuildRoleResp, error)
	ListBans(ctx context.Context, req *dto.ListGuildBansReq) (*dto.ListGuildBansResp, error)
	BanMember(ctx context.Context, req *dto.BanGuildMemberReq) (*dto.BanGuildMemberResp, error)
	UnbanMember(ctx context.Context, req *dto.UnbanGuildMemberReq) (*dto.UnbanGuildMemberResp, error)
	KickVoiceMember(ctx context.Context, req *dto.KickVoiceMemberReq) (*dto.KickVoiceMemberResp, error)
	CreateChannel(ctx context.Context, req *dto.CreateChannelReq) (*dto.CreateChannelResp, error)
	UpdateChannel(ctx context.Context, req *dto.UpdateChannelReq) (*dto.UpdateChannelResp, error)
	DeleteChannel(ctx context.Context, req *dto.DeleteChannelReq) (*dto.DeleteChannelResp, error)
	SetPref(ctx context.Context, req *dto.SetGuildPrefReq) (*dto.SetGuildPrefResp, error)
	JoinVoice(ctx context.Context, req *dto.JoinVoiceReq) (*dto.JoinVoiceResp, error)
	UpdateVoiceState(ctx context.Context, req *dto.UpdateVoiceStateReq) (*dto.UpdateVoiceStateResp, error)
	LeaveVoice(ctx context.Context, req *dto.LeaveVoiceReq) (*dto.LeaveVoiceResp, error)

	ChannelMsgHistory(ctx context.Context, req *dto.ChannelMsgHistoryReq) (*dto.ChannelMsgHistoryResp, error)
	ChannelMsgSend(ctx context.Context, req *dto.ChannelMsgSendReq) (*dto.ChannelMsgSendResp, error)
	ChannelMsgReact(ctx context.Context, req *dto.ChannelMsgReactReq) (*dto.ChannelMsgReactResp, error)
	ChannelMsgPin(ctx context.Context, req *dto.ChannelMsgPinReq) (*dto.ChannelMsgPinResp, error)
	ChannelMsgDelete(ctx context.Context, req *dto.ChannelMsgDeleteReq) (*dto.ChannelMsgDeleteResp, error)
	ChannelMsgSearch(ctx context.Context, req *dto.ChannelMsgSearchReq) (*dto.ChannelMsgSearchResp, error)

	UploadMedia(ctx context.Context, req *dto.UploadMediaReq) (*dto.UploadMediaResp, error)
	GetMedia(ctx context.Context, mediaID string) (*model.MediaBlob, error)
}

// GuildHandler exposes HTTP handlers for /guild/* and /channel_msg/* routes.
type GuildHandler struct {
	svc                GuildService
	createLimiter      *mw.DualBucketLimiter
	joinLimiter        *mw.DualBucketLimiter
	msgSendLimiter     *mw.DualBucketLimiter
	msgSearchLimiter   *mw.DualBucketLimiter
	mediaUploadLimiter *mw.DualBucketLimiter
}

// NewGuildHandler constructs a GuildHandler delegating to svc.
func NewGuildHandler(svc GuildService) *GuildHandler {
	return &GuildHandler{svc: svc}
}

// WithRateLimiters attaches optional per-user/per-IP DualBucketLimiters for high-frequency guild and channel message endpoints.
func (h *GuildHandler) WithRateLimiters(
	createLimiter, joinLimiter, msgSendLimiter, msgSearchLimiter *mw.DualBucketLimiter,
) *GuildHandler {
	if h == nil {
		return nil
	}
	h.createLimiter = createLimiter
	h.joinLimiter = joinLimiter
	h.msgSendLimiter = msgSendLimiter
	h.msgSearchLimiter = msgSearchLimiter
	return h
}

// WithMediaUploadLimiter attaches an optional per-user/per-IP DualBucketLimiter for POST /media/upload.
func (h *GuildHandler) WithMediaUploadLimiter(limiter *mw.DualBucketLimiter) *GuildHandler {
	if h == nil {
		return nil
	}
	h.mediaUploadLimiter = limiter
	return h
}

func checkDualBucket(c *gin.Context, lim *mw.DualBucketLimiter, msg string) bool {
	if lim == nil {
		return true
	}
	if !lim.Allow(RequestContext(c), strings.TrimSpace(OpUserID(c)), c.ClientIP()) {
		c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
			"errCode": http.StatusTooManyRequests,
			"errMsg":  msg,
		})
		return false
	}
	return true
}

func (h *GuildHandler) ensureSvc(c *gin.Context) bool {
	if h == nil || h.svc == nil {
		apiresp.GinError(c, errs.ErrInternalServer.WrapMsg("guild service unavailable"))
		return false
	}
	return true
}

// ListJoinedGuilds handles POST /guild/list_joined.
func (h *GuildHandler) ListJoinedGuilds(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ListJoinedGuildsReq
	if err := bindOptionalJSON(c, &req); err != nil {
		apiresp.GinError(c, err)
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ListJoinedGuilds(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// CreateGuild handles POST /guild/create.
func (h *GuildHandler) CreateGuild(c *gin.Context) {
	if h != nil && !checkDualBucket(c, h.createLimiter, "too many guild creation requests, please try again later") {
		return
	}
	if !h.ensureSvc(c) {
		return
	}
	var req dto.CreateGuildReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.CreateGuild(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// JoinByInvite handles POST /guild/join_by_invite.
func (h *GuildHandler) JoinByInvite(c *gin.Context) {
	if h != nil && !checkDualBucket(c, h.joinLimiter, "too many guild join requests, please try again later") {
		return
	}
	if !h.ensureSvc(c) {
		return
	}
	var req dto.JoinGuildByInviteReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.JoinByInvite(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// LeaveGuild handles POST /guild/leave.
func (h *GuildHandler) LeaveGuild(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.LeaveGuildReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.LeaveGuild(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpdateGuild handles POST /guild/update.
func (h *GuildHandler) UpdateGuild(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.UpdateGuildReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.UpdateGuild(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// DeleteGuild handles POST /guild/delete.
func (h *GuildHandler) DeleteGuild(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.DeleteGuildReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.DeleteGuild(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// KickMember handles POST /guild/kick_member.
func (h *GuildHandler) KickMember(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.KickGuildMemberReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.KickMember(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// CreateInvite handles POST /guild/create_invite.
func (h *GuildHandler) CreateInvite(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.CreateGuildInviteReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.CreateInvite(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ListMembers handles POST /guild/list_members.
func (h *GuildHandler) ListMembers(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ListGuildMembersReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ListMembers(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpdateMemberRoles handles POST /guild/update_member_roles.
func (h *GuildHandler) UpdateMemberRoles(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.UpdateGuildMemberRolesReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.UpdateMemberRoles(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpsertRole handles POST /guild/upsert_role.
func (h *GuildHandler) UpsertRole(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.UpsertGuildRoleReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.UpsertRole(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// DeleteRole handles POST /guild/delete_role.
func (h *GuildHandler) DeleteRole(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.DeleteGuildRoleReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.DeleteRole(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ListBans handles POST /guild/list_bans.
func (h *GuildHandler) ListBans(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ListGuildBansReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ListBans(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// BanMember handles POST /guild/ban_member.
func (h *GuildHandler) BanMember(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.BanGuildMemberReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.BanMember(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UnbanMember handles POST /guild/unban_member.
func (h *GuildHandler) UnbanMember(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.UnbanGuildMemberReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.UnbanMember(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// KickVoiceMember handles POST /guild/kick_voice_member.
func (h *GuildHandler) KickVoiceMember(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.KickVoiceMemberReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.KickVoiceMember(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// CreateChannel handles POST /guild/create_channel.
func (h *GuildHandler) CreateChannel(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.CreateChannelReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.CreateChannel(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpdateChannel handles POST /guild/update_channel.
func (h *GuildHandler) UpdateChannel(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.UpdateChannelReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.UpdateChannel(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// DeleteChannel handles POST /guild/delete_channel.
func (h *GuildHandler) DeleteChannel(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.DeleteChannelReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.DeleteChannel(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// SetPref handles POST /guild/set_pref.
func (h *GuildHandler) SetPref(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.SetGuildPrefReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.SetPref(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// JoinVoice handles POST /guild/join_voice.
func (h *GuildHandler) JoinVoice(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.JoinVoiceReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.JoinVoice(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UpdateVoiceState handles POST /guild/update_voice_state.
func (h *GuildHandler) UpdateVoiceState(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.UpdateVoiceStateReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.UpdateVoiceState(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// LeaveVoice handles POST /guild/leave_voice.
func (h *GuildHandler) LeaveVoice(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.LeaveVoiceReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.LeaveVoice(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ChannelMsgHistory handles POST /channel_msg/history.
func (h *GuildHandler) ChannelMsgHistory(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ChannelMsgHistoryReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ChannelMsgHistory(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ChannelMsgSend handles POST /channel_msg/send.
func (h *GuildHandler) ChannelMsgSend(c *gin.Context) {
	if h != nil && !checkDualBucket(c, h.msgSendLimiter, "too many channel message requests, please try again later") {
		return
	}
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ChannelMsgSendReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ChannelMsgSend(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ChannelMsgReact handles POST /channel_msg/react.
func (h *GuildHandler) ChannelMsgReact(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ChannelMsgReactReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ChannelMsgReact(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ChannelMsgPin handles POST /channel_msg/pin.
func (h *GuildHandler) ChannelMsgPin(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ChannelMsgPinReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ChannelMsgPin(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ChannelMsgDelete handles POST /channel_msg/delete.
func (h *GuildHandler) ChannelMsgDelete(c *gin.Context) {
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ChannelMsgDeleteReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ChannelMsgDelete(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// ChannelMsgSearch handles POST /channel_msg/search.
func (h *GuildHandler) ChannelMsgSearch(c *gin.Context) {
	if h != nil && !checkDualBucket(c, h.msgSearchLimiter, "too many channel message search requests, please try again later") {
		return
	}
	if !h.ensureSvc(c) {
		return
	}
	var req dto.ChannelMsgSearchReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.ChannelMsgSearch(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// UploadMedia handles POST /media/upload.
func (h *GuildHandler) UploadMedia(c *gin.Context) {
	if h != nil && !checkDualBucket(c, h.mediaUploadLimiter, "too many media upload requests, please try again later") {
		return
	}
	if !h.ensureSvc(c) {
		return
	}
	var req dto.UploadMediaReq
	if err := c.ShouldBindJSON(&req); err != nil {
		apiresp.GinError(c, errs.ErrArgs.WrapMsg(err.Error()))
		return
	}
	req.OperatorUserID = OpUserID(c)
	resp, err := h.svc.UploadMedia(RequestContext(c), &req)
	if err != nil {
		apiresp.GinError(c, err)
		return
	}
	apiresp.GinSuccess(c, resp)
}

// GetMedia handles GET /media/:mediaId.
func (h *GuildHandler) GetMedia(c *gin.Context) {
	if h == nil || h.svc == nil {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	mediaID := strings.TrimSpace(c.Param("mediaId"))
	if !urlguard.IsValidMediaID(mediaID) {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	blob, err := h.svc.GetMedia(RequestContext(c), mediaID)
	if err != nil {
		if errs.IsCode(err, errs.RecordNotFoundError) {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		if errs.IsCode(err, errs.ArgsError) {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		c.AbortWithStatus(http.StatusInternalServerError)
		return
	}
	if blob == nil || len(blob.Data) == 0 {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	c.Header("Content-Disposition", "inline")
	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("Cache-Control", "public, max-age=31536000, immutable")
	c.Data(http.StatusOK, blob.MimeType, blob.Data)
}
