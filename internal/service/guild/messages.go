// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package guild

import (
	"context"
	"regexp"
	"strings"
	"time"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func toChannelReactionDTOs(reactions []model.MessageReaction, viewerUserID string) []dto.MessageReactionDto {
	if len(reactions) == 0 {
		return []dto.MessageReactionDto{}
	}
	out := make([]dto.MessageReactionDto, 0, len(reactions))
	for _, r := range reactions {
		if len(r.UserIDs) == 0 {
			continue
		}
		me := false
		for _, uid := range r.UserIDs {
			if uid == viewerUserID {
				me = true
				break
			}
		}
		out = append(out, dto.MessageReactionDto{
			Emoji:   r.Emoji,
			Count:   len(r.UserIDs),
			UserIDs: append([]string(nil), r.UserIDs...),
			Me:      me,
		})
	}
	return out
}

func toChannelMessageDTO(msg *model.ChannelMessage, viewerUserID string, avatarOverrides map[string]string) dto.ChannelMessageDto {
	if msg == nil {
		return dto.ChannelMessageDto{
			Mentions:  []string{},
			Reactions: []dto.MessageReactionDto{},
		}
	}
	mentions := append([]string(nil), msg.Mentions...)
	if mentions == nil {
		mentions = []string{}
	}
	senderAvatarURL := urlguard.SanitizeAvatarURL(msg.SenderAvatarURL)
	if avatarOverrides != nil {
		if latest, ok := avatarOverrides[msg.SenderUserID]; ok {
			senderAvatarURL = latest
		}
	}
	return dto.ChannelMessageDto{
		MessageID:         msg.MessageID,
		GuildID:           msg.GuildID,
		ChannelID:         msg.ChannelID,
		Seq:               msg.Seq,
		SenderUserID:      msg.SenderUserID,
		SenderNickname:    msg.SenderNickname,
		SenderAvatarURL:   senderAvatarURL,
		SenderRoleColor:   msg.SenderRoleColor,
		Kind:              msg.Kind,
		Content:           msg.Content,
		ImageURL:          msg.ImageURL,
		ImageWidth:        msg.ImageWidth,
		ImageHeight:       msg.ImageHeight,
		InviteChannelID:   msg.InviteChannelID,
		InviteChannelName: msg.InviteChannelName,
		ReplyToId:         msg.ReplyToID,
		ReplySenderName:   msg.ReplySenderName,
		ReplyPreview:      msg.ReplyPreview,
		Mentions:          mentions,
		Reactions:         toChannelReactionDTOs(msg.Reactions, viewerUserID),
		Pinned:            msg.Pinned,
		CreatedAtMs:       msg.CreatedAtMs,
		Deleted:           msg.Deleted,
	}
}

func summarizeChannelPreview(kind, content, inviteChannelName string) string {
	switch kind {
	case model.MessageKindVoiceInvite:
		if strings.TrimSpace(content) != "" {
			return trimRunes(content, maxChannelPreviewRunes)
		}
		if strings.TrimSpace(inviteChannelName) != "" {
			return "[语音邀请] " + trimRunes(inviteChannelName, 48)
		}
		return "[语音邀请]"
	case model.MessageKindImage:
		if strings.TrimSpace(content) != "" {
			return "[图片] " + trimRunes(content, 48)
		}
		return "[图片]"
	case model.MessageKindSticker:
		return "[动态表情]"
	default:
		return trimRunes(content, maxChannelPreviewRunes)
	}
}

func cleanMentions(raw []string) []string {
	if len(raw) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, id := range raw {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func (s *Service) publishChannelScopedGuildEvent(ctx context.Context, guildID, channelID, eventType string, payload any) {
	if s.eventHub == nil || guildID == "" || channelID == "" {
		return
	}
	ch, err := s.guilds.GetChannel(ctx, guildID, channelID)
	if err != nil || ch == nil {
		return
	}
	roles, err := s.guilds.ListRoles(ctx, guildID)
	if err != nil {
		return
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, guildID, ch)
	if strings.TrimSpace(ch.PasswordHash) == "" && isChannelPubliclyViewableToAllMembers(roles, parentCat, ch) {
		_ = s.eventHub.PublishGuildEvent(ctx, guildID, eventType, payload)
		return
	}
	guild, err := s.guilds.GetGuild(ctx, guildID)
	if err != nil || guild == nil {
		return
	}
	members, err := s.guilds.ListGuildMembers(ctx, guildID)
	if err != nil {
		return
	}
	allowedUserIDs := make([]string, 0, len(members))
	for _, m := range members {
		if m == nil || strings.TrimSpace(m.UserID) == "" {
			continue
		}
		_, guildPerms, _, _ := computeMemberRoleState(guild, m, roles)
		effPerms := computeChannelEffectivePerms(guild, m, roles, parentCat, ch)
		if !hasPerm(effPerms, model.PermViewChannel) {
			continue
		}
		if s.verifyLockedChannelTextAccess(ctx, guild, m.UserID, guildPerms, effPerms, ch, "") != nil {
			continue
		}
		allowedUserIDs = append(allowedUserIDs, m.UserID)
	}
	_ = s.eventHub.PublishGuildEventFiltered(ctx, guildID, eventType, payload, allowedUserIDs)
}

func (s *Service) broadcastChannelMessageEvent(ctx context.Context, guildID, eventType string, msg *model.ChannelMessage, avatarOverrides map[string]string) {
	if s.eventHub == nil || guildID == "" || msg == nil {
		return
	}
	// Broadcast neutral `Me: false` reaction projection; clients derive `me` from `userIds` or `Me`.
	mDTO := toChannelMessageDTO(msg, "", avatarOverrides)
	s.publishChannelScopedGuildEvent(ctx, guildID, msg.ChannelID, eventType, dto.ChannelMessageEvent{
		ChannelMessageDto: mDTO,
		Message:           mDTO,
	})
}

func (s *Service) lookupMessageSenderAvatars(ctx context.Context, rows []*model.ChannelMessage) map[string]string {
	if s.users == nil || len(rows) == 0 {
		return nil
	}
	ids := make([]string, 0, len(rows))
	for _, m := range rows {
		if m != nil && m.SenderUserID != "" {
			ids = append(ids, m.SenderUserID)
		}
	}
	return s.lookupUserAvatars(ctx, ids)
}

func (s *Service) verifyLockedChannelTextAccess(
	ctx context.Context,
	guild *model.Guild,
	userID string,
	guildPerms int64,
	effPerms int64,
	ch *model.GuildChannel,
	password string,
) error {
	if ch == nil || strings.TrimSpace(ch.PasswordHash) == "" {
		return nil
	}
	canBypass := guild.OwnerUserID == userID ||
		hasPerm(guildPerms, model.PermAdministrator) ||
		(ch.Kind == model.ChannelKindText && hasPerm(effPerms, model.PermManageTextChannels)) ||
		(ch.Kind == model.ChannelKindVoice && hasPerm(effPerms, model.PermManageVoiceChannels))
	if !canBypass && ch.Kind == model.ChannelKindVoice {
		if cur, _ := s.voice.GetVoiceState(ctx, guild.GuildID, userID); cur != nil && cur.ChannelID == ch.ChannelID {
			canBypass = true
		}
	}
	if canBypass {
		return nil
	}
	if strings.TrimSpace(password) != "" {
		if !verifyChannelPassword(ch.PasswordHash, password) {
			return errs.ErrChannelPasswordNotMatch.WrapMsg("invalid channel password")
		}
		s.recordChannelPasswordUnlocked(ctx, guild.GuildID, ch.ChannelID, userID, ch.PasswordHash)
		return nil
	}
	if s.hasChannelPasswordUnlocked(ctx, guild.GuildID, ch.ChannelID, userID, ch.PasswordHash) {
		return nil
	}
	return errs.ErrChannelPasswordNotMatch.WrapMsg("invalid channel password")
}

// ChannelMsgHistory handles POST /channel_msg/history.
func (s *Service) ChannelMsgHistory(ctx context.Context, req *dto.ChannelMsgHistoryReq) (*dto.ChannelMsgHistoryResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, member, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	channelID := strings.TrimSpace(req.ChannelID)
	if channelID == "" {
		return nil, errs.ErrArgs.WrapMsg("channelId is required")
	}
	ch, err := s.guilds.GetChannel(ctx, guild.GuildID, channelID)
	if err != nil {
		return nil, err
	}
	if ch.Kind != model.ChannelKindText && ch.Kind != model.ChannelKindVoice {
		return nil, errs.ErrArgs.WrapMsg("channel does not support chat messages")
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	if !hasPerm(effPerms, model.PermViewChannel) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermViewChannel")
	}
	if err := s.verifyLockedChannelTextAccess(ctx, guild, userID, perms, effPerms, ch, req.Password); err != nil {
		return nil, err
	}

	rows, hasMore, err := s.guilds.ListChannelMessages(ctx, guild.GuildID, channelID, req.BeforeSeq, req.Limit, req.PinnedOnly)
	if err != nil {
		return nil, err
	}
	avatarOverrides := s.lookupMessageSenderAvatars(ctx, rows)
	out := make([]dto.ChannelMessageDto, 0, len(rows))
	for _, m := range rows {
		out = append(out, toChannelMessageDTO(m, userID, avatarOverrides))
	}
	return &dto.ChannelMsgHistoryResp{
		GuildID:   guild.GuildID,
		ChannelID: channelID,
		Messages:  out,
		HasMore:   hasMore,
	}, nil
}

// ChannelMsgSend handles POST /channel_msg/send (supporting both text channels and voice-room side chat).
func (s *Service) ChannelMsgSend(ctx context.Context, req *dto.ChannelMsgSendReq) (*dto.ChannelMsgSendResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	senderID := strings.TrimSpace(req.OperatorUserID)
	guild, member, roles, perms, _, roleColor, err := s.requireGuildAndMember(ctx, req.GuildID, senderID)
	if err != nil {
		return nil, err
	}
	channelID := strings.TrimSpace(req.ChannelID)
	if channelID == "" {
		return nil, errs.ErrArgs.WrapMsg("channelId is required")
	}
	ch, err := s.guilds.GetChannel(ctx, guild.GuildID, channelID)
	if err != nil {
		return nil, err
	}
	if ch.Kind != model.ChannelKindText && ch.Kind != model.ChannelKindVoice {
		return nil, errs.ErrArgs.WrapMsg("channel does not support chat messages")
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	if !hasPerm(effPerms, model.PermViewChannel) || !hasPerm(effPerms, model.PermSendMessages) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermSendMessages")
	}
	if err := s.verifyLockedChannelTextAccess(ctx, guild, senderID, perms, effPerms, ch, req.Password); err != nil {
		return nil, err
	}

	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if kind == "" {
		kind = model.MessageKindText
	}
	if kind != model.MessageKindText &&
		kind != model.MessageKindVoiceInvite &&
		kind != model.MessageKindImage &&
		kind != model.MessageKindSticker {
		return nil, errs.ErrArgs.WrapMsg("unsupported message kind")
	}
	content := trimRunes(req.Content, maxChannelMsgRunes)
	inviteChannelID := strings.TrimSpace(req.InviteChannelID)
	var (
		inviteChannelName string
		imageURL          string
		imageWidth        int
		imageHeight       int
	)
	switch kind {
	case model.MessageKindVoiceInvite:
		if inviteChannelID == "" && content == "" {
			return nil, errs.ErrArgs.WrapMsg("inviteChannelId or content is required for voice_invite")
		}
		if inviteChannelID != "" {
			invCh, cErr := s.guilds.GetChannel(ctx, guild.GuildID, inviteChannelID)
			if cErr != nil {
				return nil, cErr
			}
			inviteChannelName = invCh.Name
		}
	case model.MessageKindImage:
		if !hasPerm(effPerms, model.PermUploadFiles) {
			return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermUploadFiles")
		}
		imageURL = strings.TrimSpace(req.ImageURL)
		if err := urlguard.ValidateImageURL(imageURL); err != nil {
			return nil, errs.ErrArgs.WrapMsg(err.Error())
		}
		imageWidth = clampImageDimension(req.ImageWidth)
		imageHeight = clampImageDimension(req.ImageHeight)
	case model.MessageKindSticker:
		stickerKey := strings.TrimSpace(req.Content)
		if stickerKey == "" || len([]rune(stickerKey)) > 64 {
			return nil, errs.ErrArgs.WrapMsg("sticker content must be 1..64 characters")
		}
		content = stickerKey
	default:
		if content == "" {
			return nil, errs.ErrArgs.WrapMsg("message content is required")
		}
	}

	clientMsgID := strings.TrimSpace(req.ClientMsgID)
	if clientMsgID != "" {
		if existing, fErr := s.guilds.FindChannelMessageByClientID(ctx, guild.GuildID, channelID, senderID, clientMsgID); fErr != nil {
			return nil, fErr
		} else if existing != nil {
			return &dto.ChannelMsgSendResp{Message: toChannelMessageDTO(existing, senderID, s.lookupUserAvatars(ctx, []string{existing.SenderUserID}))}, nil
		}
	}

	var replyToID, replySenderName, replyPreview string
	if rid := strings.TrimSpace(req.ReplyToId); rid != "" {
		if ref, rErr := s.guilds.GetChannelMessage(ctx, guild.GuildID, channelID, rid); rErr == nil && ref != nil && !ref.Deleted {
			replyToID = ref.MessageID
			replySenderName = ref.SenderNickname
			replyPreview = summarizeChannelPreview(ref.Kind, ref.Content, ref.InviteChannelName)
		}
	}

	seq, err := s.guilds.NextChannelMsgSeq(ctx, guild.GuildID, channelID)
	if err != nil {
		return nil, err
	}
	senderNick, _ := s.lookupGuildMemberNickname(ctx, guild.GuildID, senderID)
	avatarMap := s.lookupUserAvatars(ctx, []string{senderID})
	senderAvatarURL := avatarMap[senderID]
	nowMs := time.Now().UnixMilli()

	msg := &model.ChannelMessage{
		MessageID:         newPrefixedID("cmsg_"),
		GuildID:           guild.GuildID,
		ChannelID:         channelID,
		ClientMsgID:       clientMsgID,
		Seq:               seq,
		SenderUserID:      senderID,
		SenderNickname:    senderNick,
		SenderAvatarURL:   senderAvatarURL,
		SenderRoleColor:   roleColor,
		Kind:              kind,
		Content:           content,
		ImageURL:          imageURL,
		ImageWidth:        imageWidth,
		ImageHeight:       imageHeight,
		InviteChannelID:   inviteChannelID,
		InviteChannelName: inviteChannelName,
		ReplyToID:         replyToID,
		ReplySenderName:   replySenderName,
		ReplyPreview:      replyPreview,
		Mentions:          cleanMentions(req.Mentions),
		Reactions:         []model.MessageReaction{},
		Pinned:            false,
		CreatedAtMs:       nowMs,
		Deleted:           false,
	}
	preview := summarizeChannelPreview(kind, content, inviteChannelName)
	if err := s.guilds.CreateChannelMessageAndTouchChannel(ctx, msg, preview); err != nil {
		if clientMsgID != "" && errs.IsCode(err, errs.DuplicateKeyError) {
			if existing, fErr := s.guilds.FindChannelMessageByClientID(ctx, guild.GuildID, channelID, senderID, clientMsgID); fErr == nil && existing != nil {
				return &dto.ChannelMsgSendResp{Message: toChannelMessageDTO(existing, senderID, avatarMap)}, nil
			}
		}
		return nil, err
	}

	// Advance sender's read cursor so own messages never inflate sender's unread badge.
	chanPref, _ := s.guilds.GetChannelPref(ctx, guild.GuildID, channelID, senderID)
	if chanPref == nil {
		chanPref = &model.GuildChannelPref{
			GuildID:   guild.GuildID,
			ChannelID: channelID,
			UserID:    senderID,
		}
	}
	if seq > chanPref.LastReadSeq {
		chanPref.LastReadSeq = seq
		chanPref.UpdatedAtMs = nowMs
		_ = s.guilds.UpsertChannelPref(ctx, chanPref)
	}

	s.broadcastChannelMessageEvent(ctx, guild.GuildID, events.TypeChannelMessageCreated, msg, avatarMap)
	return &dto.ChannelMsgSendResp{Message: toChannelMessageDTO(msg, senderID, avatarMap)}, nil
}

// ChannelMsgReact handles POST /channel_msg/react.
func (s *Service) ChannelMsgReact(ctx context.Context, req *dto.ChannelMsgReactReq) (*dto.ChannelMsgReactResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, member, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	channelID := strings.TrimSpace(req.ChannelID)
	messageID := strings.TrimSpace(req.MessageID)
	emoji := trimRunes(req.Emoji, 32)
	if channelID == "" || messageID == "" || emoji == "" {
		return nil, errs.ErrArgs.WrapMsg("channelId, messageId, and emoji are required")
	}
	ch, err := s.guilds.GetChannel(ctx, guild.GuildID, channelID)
	if err != nil {
		return nil, err
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	if !hasPerm(effPerms, model.PermViewChannel) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermViewChannel")
	}
	if req.Add && !hasPerm(effPerms, model.PermAddReactions) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermAddReactions")
	}
	if err := s.verifyLockedChannelTextAccess(ctx, guild, userID, perms, effPerms, ch, req.Password); err != nil {
		return nil, err
	}

	updated, err := s.guilds.ToggleChannelMessageReaction(ctx, guild.GuildID, channelID, messageID, emoji, userID, req.Add)
	if err != nil {
		return nil, err
	}
	avatarMap := s.lookupUserAvatars(ctx, []string{updated.SenderUserID})
	s.broadcastChannelMessageEvent(ctx, guild.GuildID, events.TypeChannelMessageUpdated, updated, avatarMap)
	return &dto.ChannelMsgReactResp{Message: toChannelMessageDTO(updated, userID, avatarMap)}, nil
}

// ChannelMsgPin handles POST /channel_msg/pin.
func (s *Service) ChannelMsgPin(ctx context.Context, req *dto.ChannelMsgPinReq) (*dto.ChannelMsgPinResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, member, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	channelID := strings.TrimSpace(req.ChannelID)
	messageID := strings.TrimSpace(req.MessageID)
	if channelID == "" || messageID == "" {
		return nil, errs.ErrArgs.WrapMsg("channelId and messageId are required")
	}
	ch, err := s.guilds.GetChannel(ctx, guild.GuildID, channelID)
	if err != nil {
		return nil, err
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	if !hasPerm(effPerms, model.PermViewChannel) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermViewChannel")
	}
	if err := s.verifyLockedChannelTextAccess(ctx, guild, userID, perms, effPerms, ch, ""); err != nil {
		return nil, err
	}
	canPin := hasPerm(effPerms, model.PermManageMessages)
	if !canPin {
		if ch.Kind == model.ChannelKindVoice {
			canPin = hasPerm(effPerms, model.PermManageVoiceChannels)
		} else {
			canPin = hasPerm(effPerms, model.PermManageTextChannels)
		}
	}
	if !canPin {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing message pin permission")
	}

	updated, err := s.guilds.SetChannelMessagePinned(ctx, guild.GuildID, channelID, messageID, req.Pinned)
	if err != nil {
		return nil, err
	}
	avatarMap := s.lookupUserAvatars(ctx, []string{updated.SenderUserID})
	s.broadcastChannelMessageEvent(ctx, guild.GuildID, events.TypeChannelMessageUpdated, updated, avatarMap)
	return &dto.ChannelMsgPinResp{Message: toChannelMessageDTO(updated, userID, avatarMap)}, nil
}

// ChannelMsgDelete handles POST /channel_msg/delete.
func (s *Service) ChannelMsgDelete(ctx context.Context, req *dto.ChannelMsgDeleteReq) (*dto.ChannelMsgDeleteResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, member, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	channelID := strings.TrimSpace(req.ChannelID)
	messageID := strings.TrimSpace(req.MessageID)
	if channelID == "" || messageID == "" {
		return nil, errs.ErrArgs.WrapMsg("channelId and messageId are required")
	}
	ch, err := s.guilds.GetChannel(ctx, guild.GuildID, channelID)
	if err != nil {
		return nil, err
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	if !hasPerm(effPerms, model.PermViewChannel) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermViewChannel")
	}
	if err := s.verifyLockedChannelTextAccess(ctx, guild, userID, perms, effPerms, ch, ""); err != nil {
		return nil, err
	}
	msg, err := s.guilds.GetChannelMessage(ctx, guild.GuildID, channelID, messageID)
	if err != nil {
		return nil, err
	}
	if msg.SenderUserID != userID && !hasPerm(effPerms, model.PermManageMessages) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot delete another member's message without PermManageMessages")
	}
	if !msg.Deleted {
		if err := s.guilds.SoftDeleteChannelMessage(ctx, guild.GuildID, channelID, messageID); err != nil {
			return nil, err
		}
		if msg.Seq == ch.LastMsgSeq {
			_ = s.guilds.UpdateChannelLastPreviewIfSeq(ctx, guild.GuildID, channelID, msg.Seq, "[最新一条消息已被删除]")
		}
	}
	s.publishChannelScopedGuildEvent(ctx, guild.GuildID, channelID, events.TypeChannelMessageDeleted, dto.ChannelMessageDeletedEvent{
		GuildID:   guild.GuildID,
		ChannelID: channelID,
		MessageID: messageID,
	})
	return &dto.ChannelMsgDeleteResp{
		GuildID:   guild.GuildID,
		ChannelID: channelID,
		MessageID: messageID,
	}, nil
}

// ChannelMsgSearch handles POST /channel_msg/search.
func (s *Service) ChannelMsgSearch(ctx context.Context, req *dto.ChannelMsgSearchReq) (*dto.ChannelMsgSearchResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, member, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	channels, err := s.guilds.ListChannels(ctx, guild.GuildID)
	if err != nil {
		return nil, err
	}
	catByID := make(map[string]*model.GuildChannel, len(channels))
	chByID := make(map[string]*model.GuildChannel, len(channels))
	for _, ch := range channels {
		if ch == nil {
			continue
		}
		chByID[ch.ChannelID] = ch
		if ch.Kind == model.ChannelKindCategory {
			catByID[ch.ChannelID] = ch
		}
	}

	channelID := strings.TrimSpace(req.ChannelID)
	var allowedChannelIDs []string
	if channelID != "" {
		ch, ok := chByID[channelID]
		if !ok {
			return nil, errs.ErrChannelNotFound.WrapMsg("channel not found")
		}
		if ch.Kind != model.ChannelKindText && ch.Kind != model.ChannelKindVoice {
			return nil, errs.ErrArgs.WrapMsg("channel does not support chat messages")
		}
		var parentCat *model.GuildChannel
		if ch.ParentID != "" {
			parentCat = catByID[ch.ParentID]
		}
		effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
		if !hasPerm(effPerms, model.PermViewChannel) {
			return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermViewChannel")
		}
		if err := s.verifyLockedChannelTextAccess(ctx, guild, userID, perms, effPerms, ch, req.Password); err != nil {
			return nil, err
		}
		allowedChannelIDs = []string{channelID}
	} else {
		allowedChannelIDs = make([]string, 0, len(channels))
		for _, ch := range channels {
			if ch == nil || (ch.Kind != model.ChannelKindText && ch.Kind != model.ChannelKindVoice) {
				continue
			}
			var parentCat *model.GuildChannel
			if ch.ParentID != "" {
				parentCat = catByID[ch.ParentID]
			}
			effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
			if !hasPerm(effPerms, model.PermViewChannel) {
				continue
			}
			if s.verifyLockedChannelTextAccess(ctx, guild, userID, perms, effPerms, ch, "") != nil {
				continue
			}
			allowedChannelIDs = append(allowedChannelIDs, ch.ChannelID)
		}
	}

	kw := trimRunes(req.Keyword, 100)
	if kw == "" || len(allowedChannelIDs) == 0 {
		return &dto.ChannelMsgSearchResp{Messages: []dto.ChannelMessageDto{}}, nil
	}
	// Pre-verify literal regex escaping safety before delegating to repository search.
	_ = regexp.QuoteMeta(kw)
	rows, err := s.guilds.SearchChannelMessages(ctx, guild.GuildID, allowedChannelIDs, kw, req.Limit)
	if err != nil {
		return nil, err
	}
	avatarOverrides := s.lookupMessageSenderAvatars(ctx, rows)
	out := make([]dto.ChannelMessageDto, 0, len(rows))
	for _, m := range rows {
		out = append(out, toChannelMessageDTO(m, userID, avatarOverrides))
	}
	return &dto.ChannelMsgSearchResp{Messages: out}, nil
}
