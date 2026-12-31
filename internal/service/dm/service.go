// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package dm implements 1v1 direct message threads, privacy/blocklist enforcement,
// paginated message history, and durable WebSocket notifications.
package dm

import (
	"context"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/repo/store"
)

const (
	maxDmContentRunes = 4000
	maxDmPreviewRunes = 80
	maxDmImageDim     = 8192
)

func clampDmImageDim(v int) int {
	if v < 0 {
		return 0
	}
	if v > maxDmImageDim {
		return maxDmImageDim
	}
	return v
}

// Options configures a Direct Message Service.
type Options struct {
	DMs      repo.DirectMessageDB
	Users    repo.UserStore
	Contacts repo.ContactDB
	Guilds   repo.GuildDB
	EventHub *events.Hub
	Logger   *zap.Logger
}

// Service implements 1v1 Direct Messaging business operations.
type Service struct {
	dms             repo.DirectMessageDB
	users           repo.UserStore
	contacts        repo.ContactDB
	guilds          repo.GuildDB
	eventHub        *events.Hub
	log             *zap.Logger
	deliveryRunning atomic.Bool
}

// NewService constructs a Direct Message Service, defaulting DMs to an in-memory store when omitted.
func NewService(opts Options) *Service {
	db := opts.DMs
	if db == nil {
		db = store.NewMemoryDirectMessageDB()
	}
	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}
	return &Service{
		dms:      db,
		users:    opts.Users,
		contacts: opts.Contacts,
		guilds:   opts.Guilds,
		eventHub: opts.EventHub,
		log:      log,
	}
}

func truncateRunes(raw string, maxRunes int) string {
	trimmed := strings.TrimSpace(raw)
	runes := []rune(trimmed)
	if maxRunes > 0 && len(runes) > maxRunes {
		return string(runes[:maxRunes])
	}
	return trimmed
}

func summarizeDmPreview(kind, content, inviteChannelName string) string {
	switch kind {
	case model.MessageKindVoiceInvite:
		if strings.TrimSpace(content) != "" {
			return truncateRunes(content, maxDmPreviewRunes)
		}
		if strings.TrimSpace(inviteChannelName) != "" {
			return "[语音邀请] " + truncateRunes(inviteChannelName, 48)
		}
		return "[语音邀请]"
	case model.MessageKindImage:
		if strings.TrimSpace(content) != "" {
			return "[图片] " + truncateRunes(content, 48)
		}
		return "[图片]"
	case model.MessageKindSticker:
		return "[动态表情]"
	default:
		return truncateRunes(content, maxDmPreviewRunes)
	}
}

func toReactionDTOs(reactions []model.MessageReaction, viewerUserID string) []dto.MessageReactionDto {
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

func toDmMessageDTO(msg *model.DmMessage, viewerUserID string, userMap map[string]*model.User) dto.DmMessageDto {
	if msg == nil {
		return dto.DmMessageDto{Reactions: []dto.MessageReactionDto{}}
	}
	senderAvatarURL := urlguard.SanitizeAvatarURL(msg.SenderAvatarURL)
	if userMap != nil {
		if u, ok := userMap[msg.SenderUserID]; ok && u != nil {
			senderAvatarURL = urlguard.SanitizeAvatarURL(u.AvatarURL)
		}
	}
	return dto.DmMessageDto{
		MessageID:         msg.MessageID,
		ThreadID:          msg.ThreadID,
		Seq:               msg.Seq,
		SenderUserID:      msg.SenderUserID,
		SenderNickname:    msg.SenderNickname,
		SenderAvatarURL:   senderAvatarURL,
		Kind:              msg.Kind,
		Content:           msg.Content,
		ImageURL:          msg.ImageURL,
		ImageWidth:        msg.ImageWidth,
		ImageHeight:       msg.ImageHeight,
		InviteGuildID:     msg.InviteGuildID,
		InviteChannelID:   msg.InviteChannelID,
		InviteChannelName: msg.InviteChannelName,
		ReplyToId:         msg.ReplyToID,
		ReplyPreview:      msg.ReplyPreview,
		Reactions:         toReactionDTOs(msg.Reactions, viewerUserID),
		CreatedAtMs:       msg.CreatedAtMs,
	}
}

func (s *Service) lookupUsersMap(ctx context.Context, userIDs []string) (map[string]*model.User, error) {
	out := make(map[string]*model.User, len(userIDs))
	if s.users == nil || len(userIDs) == 0 {
		return out, nil
	}
	rows, err := s.users.FindByUserIDs(ctx, userIDs)
	if err != nil {
		return nil, err
	}
	for _, u := range rows {
		if u != nil {
			out[u.UserID] = u
		}
	}
	return out, nil
}

func (s *Service) lookupOnlineMap(ctx context.Context, userIDs []string) map[string]bool {
	out := make(map[string]bool, len(userIDs))
	if s.eventHub == nil || len(userIDs) == 0 {
		return out
	}
	batch, err := s.eventHub.GetPresenceBatch(ctx, userIDs)
	if err != nil {
		return out
	}
	for uid, rec := range batch {
		out[uid] = rec.Status != "" && rec.Status != events.PresenceOffline
	}
	return out
}

func (s *Service) lookupBidirectionalBlockedPeers(ctx context.Context, viewerID string, peerIDs []string) (map[string]bool, error) {
	blocked := make(map[string]bool, len(peerIDs))
	if s.contacts == nil || viewerID == "" || len(peerIDs) == 0 {
		return blocked, nil
	}
	peerBlockedViewer, err := s.contacts.FindUsersBlockingViewer(ctx, peerIDs, viewerID)
	if err != nil {
		return nil, err
	}
	for pid, b := range peerBlockedViewer {
		if b {
			blocked[pid] = true
		}
	}
	for _, pid := range peerIDs {
		if blocked[pid] {
			continue
		}
		b, bErr := s.contacts.IsBlocked(ctx, viewerID, pid)
		if bErr != nil {
			return nil, bErr
		}
		if b {
			blocked[pid] = true
		}
	}
	return blocked, nil
}

func unreadRange(th *model.DmThread, state *model.DmThreadMemberState) model.DmUnreadRange {
	r := model.DmUnreadRange{ThreadID: th.ThreadID, ThroughSeq: th.LastSeq}
	if state != nil {
		r.AfterSeq = state.LastReadSeq
	}
	return r
}

// Allocations may leave holes after a duplicate insert. The sequence is a cursor,
// so count actual messages up to this snapshot rather than subtracting cursors.
func (s *Service) dmThreadDTO(ctx context.Context, th *model.DmThread, state *model.DmThreadMemberState, peerID string, peer *model.User, online bool) (dto.DmThreadDto, error) {
	r := unreadRange(th, state)
	var unread int64
	if r.ThroughSeq > r.AfterSeq {
		counts, err := s.dms.CountUnreadDmMessages(ctx, []model.DmUnreadRange{r})
		if err != nil {
			return dto.DmThreadDto{}, err
		}
		unread = counts[th.ThreadID]
	}
	return buildDmThreadDTO(th, state, peerID, peer, online, unread), nil
}

func buildDmThreadDTO(
	th *model.DmThread,
	memberState *model.DmThreadMemberState,
	peerUserID string,
	peer *model.User,
	online bool,
	unread int64,
) dto.DmThreadDto {
	var lastReadSeq int64
	if memberState != nil {
		lastReadSeq = memberState.LastReadSeq
	}
	nick := peerUserID
	sig := ""
	peerAvatar := ""
	if peer != nil {
		if strings.TrimSpace(peer.Nickname) != "" {
			nick = peer.Nickname
		}
		sig = peer.Signature
		peerAvatar = urlguard.SanitizeAvatarURL(peer.AvatarURL)
	}
	return dto.DmThreadDto{
		ThreadID:      th.ThreadID,
		PeerUserID:    peerUserID,
		PeerNickname:  nick,
		PeerSignature: sig,
		PeerAvatarURL: peerAvatar,
		IsSystem:      th.IsSystem,
		SystemBadge:   th.SystemBadge,
		Online:        online,
		LastSeq:       th.LastSeq,
		LastPreview:   th.LastPreview,
		LastMsgAtMs:   th.LastMsgAtMs,
		LastReadSeq:   lastReadSeq,
		UnreadCount:   unread,
	}
}

// ListThreads handles POST /dm/list_threads.
func (s *Service) ListThreads(ctx context.Context, req *dto.ListDmThreadsReq) (*dto.ListDmThreadsResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("operator userId is required")
	}
	threads, states, err := s.dms.ListUserOpenThreads(ctx, userID)
	if err != nil {
		return nil, err
	}
	if len(threads) == 0 {
		return &dto.ListDmThreadsResp{Threads: []dto.DmThreadDto{}}, nil
	}
	peerIDs := make([]string, 0, len(threads))
	ranges := make([]model.DmUnreadRange, 0, len(threads))
	for _, th := range threads {
		if peerID, ok := th.PeerOf(userID); ok && peerID != "" {
			peerIDs = append(peerIDs, peerID)
			if r := unreadRange(th, states[th.ThreadID]); r.ThroughSeq > r.AfterSeq {
				ranges = append(ranges, r)
			}
		}
	}
	counts, err := s.dms.CountUnreadDmMessages(ctx, ranges)
	if err != nil {
		return nil, err
	}
	userMap, err := s.lookupUsersMap(ctx, peerIDs)
	if err != nil {
		return nil, err
	}
	blockedPeers, err := s.lookupBidirectionalBlockedPeers(ctx, userID, peerIDs)
	if err != nil {
		return nil, err
	}
	unblockedPeerIDs := make([]string, 0, len(peerIDs))
	allowedPresence := make(map[string]bool, len(peerIDs))
	for _, pid := range peerIDs {
		if !blockedPeers[pid] && s.checkDmPrivacyAndBlocks(ctx, userID, pid) == nil {
			allowedPresence[pid] = true
			unblockedPeerIDs = append(unblockedPeerIDs, pid)
		}
	}
	onlineMap := s.lookupOnlineMap(ctx, unblockedPeerIDs)

	out := make([]dto.DmThreadDto, 0, len(threads))
	for _, th := range threads {
		peerID, ok := th.PeerOf(userID)
		if !ok {
			continue
		}
		peerOnline := onlineMap[peerID] && allowedPresence[peerID]
		out = append(out, buildDmThreadDTO(th, states[th.ThreadID], peerID, userMap[peerID], peerOnline, counts[th.ThreadID]))
	}
	return &dto.ListDmThreadsResp{Threads: out}, nil
}

// OpenThread handles POST /dm/open_thread.
func (s *Service) OpenThread(ctx context.Context, req *dto.OpenDmThreadReq) (*dto.OpenDmThreadResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	peerID := strings.TrimSpace(req.PeerUserID)
	if userID == "" || peerID == "" || userID == peerID {
		return nil, errs.ErrArgs.WrapMsg("valid peerUserId is required")
	}

	var peer *model.User
	if s.users != nil {
		users, err := s.users.FindByUserIDs(ctx, []string{peerID})
		if err != nil {
			return nil, err
		}
		if len(users) == 0 || users[0] == nil {
			return nil, errs.ErrUserIDNotFound.WrapMsg("peer user not found")
		}
		peer = users[0]
	}

	// Opening or creating an active thread enforces full blocklist and stranger DM privacy before creating state or exposing online presence.
	if !req.Closed {
		if err := s.checkDmPrivacyAndBlocks(ctx, userID, peerID); err != nil {
			return nil, err
		}
	}

	nowMs := time.Now().UnixMilli()
	th, err := s.dms.EnsureThread(ctx, userID, peerID, nowMs)
	if err != nil {
		return nil, err
	}
	state, err := s.dms.GetMemberState(ctx, th.ThreadID, userID)
	if err != nil {
		return nil, err
	}
	if state == nil {
		state = &model.DmThreadMemberState{
			ThreadID:   th.ThreadID,
			UserID:     userID,
			PeerUserID: peerID,
		}
	}
	state.Closed = req.Closed
	state.VisibilitySeq = th.LastSeq
	if req.MarkReadSeq != nil {
		targetSeq := *req.MarkReadSeq
		if targetSeq < 0 {
			targetSeq = 0
		}
		if targetSeq > th.LastSeq {
			targetSeq = th.LastSeq
		}
		if targetSeq > state.LastReadSeq {
			state.LastReadSeq = targetSeq
		}
	}
	state.UpdatedAtMs = nowMs
	if err := s.dms.UpsertMemberState(ctx, state); err != nil {
		return nil, err
	}

	peerOnline := false
	if !req.Closed {
		onlineMap := s.lookupOnlineMap(ctx, []string{peerID})
		peerOnline = onlineMap[peerID]
	}
	thread, err := s.dmThreadDTO(ctx, th, state, peerID, peer, peerOnline)
	if err != nil {
		return nil, err
	}
	return &dto.OpenDmThreadResp{Thread: thread}, nil
}

// History handles POST /dm/history.
func (s *Service) History(ctx context.Context, req *dto.DmHistoryReq) (*dto.DmHistoryResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	threadID := strings.TrimSpace(req.ThreadID)
	if userID == "" || threadID == "" {
		return nil, errs.ErrArgs.WrapMsg("threadId is required")
	}
	th, err := s.dms.GetThread(ctx, threadID)
	if err != nil {
		return nil, err
	}
	if _, ok := th.PeerOf(userID); !ok {
		return nil, errs.ErrNoPermission.WrapMsg("not a participant of this dm thread")
	}
	rows, hasMore, err := s.dms.ListDmMessages(ctx, threadID, req.BeforeSeq, req.Limit)
	if err != nil {
		return nil, err
	}
	senderIDs := make([]string, 0, len(rows))
	for _, m := range rows {
		if m != nil && m.SenderUserID != "" {
			senderIDs = append(senderIDs, m.SenderUserID)
		}
	}
	userMap, _ := s.lookupUsersMap(ctx, senderIDs)
	out := make([]dto.DmMessageDto, 0, len(rows))
	for _, m := range rows {
		out = append(out, toDmMessageDTO(m, userID, userMap))
	}
	return &dto.DmHistoryResp{
		ThreadID: threadID,
		Messages: out,
		HasMore:  hasMore,
	}, nil
}

func isAcceptedContactRelation(rel *model.ContactRelation) bool {
	return rel != nil && !rel.IsBlocked &&
		(rel.SourceType == model.ContactSourcePersonalAdd || rel.SourceType == model.ContactSourceOrgColleague)
}

func (s *Service) canDmAsOrgColleague(ctx context.Context, senderID, peerID string) (bool, error) {
	if s.contacts == nil {
		return false, nil
	}
	senderMembers, err := s.contacts.ListUserDepartments(ctx, senderID)
	if err != nil {
		return false, err
	}
	if len(senderMembers) == 0 {
		return false, nil
	}
	peerMembers, err := s.contacts.ListUserDepartments(ctx, peerID)
	if err != nil {
		return false, err
	}
	if len(peerMembers) == 0 {
		return false, nil
	}
	orgDefault, err := s.contacts.GetOrgMemberVisibility(ctx)
	if err != nil {
		return false, err
	}
	orgDefault = model.NormalizeOrgMemberVisibility(orgDefault)
	depts, _, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return false, err
	}
	deptByID := make(map[string]*model.OrgDepartment, len(depts))
	for _, d := range depts {
		if d != nil && strings.TrimSpace(d.DeptID) != "" {
			deptByID[d.DeptID] = d
		}
	}
	resolveMemberVisibility := func(deptID string) (valid bool, restricted bool) {
		deptID = strings.TrimSpace(deptID)
		if deptID == "" {
			return false, false
		}
		if len(deptByID) == 0 {
			return true, orgDefault == model.OrgMemberVisibilityOwnDept
		}
		d, ok := deptByID[deptID]
		if !ok {
			return false, false
		}
		visibility := orgDefault
		for current, remaining := d, len(deptByID); current != nil && remaining > 0; remaining-- {
			if override := model.NormalizeDeptMemberVisibility(current.MemberVisibility); override != model.OrgMemberVisibilityInherit {
				visibility = override
				break
			}
			current = deptByID[current.ParentID]
		}
		return true, visibility == model.OrgMemberVisibilityOwnDept
	}

	ownDeptSet := make(map[string]struct{}, len(senderMembers))
	senderRestricted := false
	for _, m := range senderMembers {
		if m == nil {
			continue
		}
		valid, restricted := resolveMemberVisibility(m.DeptID)
		if !valid {
			continue
		}
		ownDeptSet[strings.TrimSpace(m.DeptID)] = struct{}{}
		if restricted {
			senderRestricted = true
		}
	}
	if len(ownDeptSet) == 0 {
		return false, nil
	}

	hasValidPeerDept := false
	sharesDept := false
	peerRestricted := false
	for _, m := range peerMembers {
		if m == nil {
			continue
		}
		deptID := strings.TrimSpace(m.DeptID)
		valid, restricted := resolveMemberVisibility(deptID)
		if !valid {
			continue
		}
		hasValidPeerDept = true
		if restricted {
			peerRestricted = true
		}
		if _, ok := ownDeptSet[deptID]; ok {
			sharesDept = true
		}
	}
	if !hasValidPeerDept {
		return false, nil
	}
	if senderRestricted || peerRestricted {
		return sharesDept, nil
	}
	return true, nil
}

func (s *Service) checkDmPrivacyAndBlocks(ctx context.Context, senderID, peerID string) error {
	if s.contacts != nil {
		blockedByPeer, err := s.contacts.IsBlocked(ctx, peerID, senderID)
		if err != nil {
			return err
		}
		if blockedByPeer {
			return errs.ErrDmBlockedByPrivacy.WrapMsg("direct message blocked by recipient")
		}
		blockedBySelf, err := s.contacts.IsBlocked(ctx, senderID, peerID)
		if err != nil {
			return err
		}
		if blockedBySelf {
			return errs.ErrDmBlockedByPrivacy.WrapMsg("cannot message a blocked contact")
		}

		// 1. Accepted mutual or one-way personal friend / org contact relation allows DM.
		relPeer, err := s.contacts.GetRelation(ctx, peerID, senderID)
		if err != nil && !errs.IsCode(err, errs.RecordNotFoundError) {
			return err
		}
		if isAcceptedContactRelation(relPeer) {
			return nil
		}
		relSelf, err := s.contacts.GetRelation(ctx, senderID, peerID)
		if err != nil && !errs.IsCode(err, errs.RecordNotFoundError) {
			return err
		}
		if isAcceptedContactRelation(relSelf) {
			return nil
		}

		// 2. Organization directory colleagues (respecting own_dept visibility fence) allow DM.
		colleagues, cErr := s.canDmAsOrgColleague(ctx, senderID, peerID)
		if cErr != nil {
			return cErr
		}
		if colleagues {
			return nil
		}
	}

	// 3. Pure strangers (neither friends nor org colleagues): MUST share at least one guild
	// where the recipient has allowDirectMessages enabled.
	if s.guilds == nil {
		return errs.ErrDmBlockedByPrivacy.WrapMsg("direct message requires a shared server, contact relation, or organization membership")
	}
	senderMemberships, err := s.guilds.ListUserGuildMemberships(ctx, senderID)
	if err != nil {
		return err
	}
	if len(senderMemberships) == 0 {
		return errs.ErrDmBlockedByPrivacy.WrapMsg("no shared server with recipient")
	}
	peerMemberships, err := s.guilds.ListUserGuildMemberships(ctx, peerID)
	if err != nil {
		return err
	}
	if len(peerMemberships) == 0 {
		return errs.ErrDmBlockedByPrivacy.WrapMsg("no shared server with recipient")
	}
	senderSet := make(map[string]struct{}, len(senderMemberships))
	for _, m := range senderMemberships {
		if m != nil && m.GuildID != "" {
			senderSet[m.GuildID] = struct{}{}
		}
	}
	var sharedGuilds []string
	for _, m := range peerMemberships {
		if m != nil {
			if _, ok := senderSet[m.GuildID]; ok {
				sharedGuilds = append(sharedGuilds, m.GuildID)
			}
		}
	}
	if len(sharedGuilds) == 0 {
		return errs.ErrDmBlockedByPrivacy.WrapMsg("no shared server with recipient")
	}
	peerPrefs, err := s.guilds.ListUserGuildPrefs(ctx, peerID, sharedGuilds)
	if err != nil {
		return err
	}
	for _, gid := range sharedGuilds {
		pref := peerPrefs[gid]
		// Default AllowDirectMessages is true when no pref record exists yet.
		if pref == nil || pref.AllowDirectMessages {
			return nil
		}
	}
	return errs.ErrDmBlockedByPrivacy.WrapMsg("recipient has disabled direct messages from server members")
}

// Send handles POST /dm/send.
func (s *Service) Send(ctx context.Context, req *dto.DmSendReq) (*dto.DmSendResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	senderID := strings.TrimSpace(req.OperatorUserID)
	if senderID == "" {
		return nil, errs.ErrArgs.WrapMsg("operator userId is required")
	}
	peerID := strings.TrimSpace(req.PeerUserID)
	threadID := strings.TrimSpace(req.ThreadID)

	if peerID == "" && threadID != "" {
		existingThread, err := s.dms.GetThread(ctx, threadID)
		if err != nil {
			return nil, err
		}
		resolvedPeer, ok := existingThread.PeerOf(senderID)
		if !ok {
			return nil, errs.ErrNoPermission.WrapMsg("not a participant of this dm thread")
		}
		peerID = resolvedPeer
	}
	if peerID == "" || peerID == senderID {
		return nil, errs.ErrArgs.WrapMsg("valid peerUserId is required")
	}
	canonicalThreadID, _, _ := model.CanonicalDmThreadID(senderID, peerID)
	if threadID != "" && threadID != canonicalThreadID {
		return nil, errs.ErrArgs.WrapMsg("threadId does not match peerUserId")
	}

	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if kind == "" {
		kind = model.MessageKindText
	}
	if kind != model.MessageKindText &&
		kind != model.MessageKindVoiceInvite &&
		kind != model.MessageKindImage &&
		kind != model.MessageKindSticker {
		return nil, errs.ErrArgs.WrapMsg("unsupported dm kind")
	}
	content := truncateRunes(req.Content, maxDmContentRunes)
	var (
		imageURL    string
		imageWidth  int
		imageHeight int
	)
	switch kind {
	case model.MessageKindText:
		if content == "" {
			return nil, errs.ErrArgs.WrapMsg("content is required")
		}
	case model.MessageKindVoiceInvite:
		if strings.TrimSpace(req.InviteChannelID) == "" && content == "" {
			return nil, errs.ErrArgs.WrapMsg("inviteChannelId or content is required")
		}
	case model.MessageKindImage:
		imageURL = strings.TrimSpace(req.ImageURL)
		if err := urlguard.ValidateImageURL(imageURL); err != nil {
			return nil, errs.ErrArgs.WrapMsg(err.Error())
		}
		imageWidth = clampDmImageDim(req.ImageWidth)
		imageHeight = clampDmImageDim(req.ImageHeight)
	case model.MessageKindSticker:
		stickerKey := strings.TrimSpace(req.Content)
		if stickerKey == "" || len([]rune(stickerKey)) > 64 {
			return nil, errs.ErrArgs.WrapMsg("sticker content must be 1..64 characters")
		}
		content = stickerKey
	}

	var senderUser *model.User
	var userMap map[string]*model.User
	if s.users != nil {
		var uErr error
		userMap, uErr = s.lookupUsersMap(ctx, []string{senderID, peerID})
		if uErr != nil {
			return nil, uErr
		}
		if userMap[peerID] == nil {
			return nil, errs.ErrUserIDNotFound.WrapMsg("peer user not found")
		}
		senderUser = userMap[senderID]
	}

	if err := s.checkDmPrivacyAndBlocks(ctx, senderID, peerID); err != nil {
		return nil, err
	}

	nowMs := time.Now().UnixMilli()
	th, err := s.dms.EnsureThread(ctx, senderID, peerID, nowMs)
	if err != nil {
		return nil, err
	}

	clientMsgID := strings.TrimSpace(req.ClientMsgID)
	if clientMsgID != "" {
		if existing, fErr := s.dms.FindDmMessageByClientID(ctx, th.ThreadID, senderID, clientMsgID); fErr != nil {
			return nil, fErr
		} else if existing != nil {
			return s.finishSend(ctx, existing, nil, peerID, userMap)
		}
	}

	inviteGuildID := strings.TrimSpace(req.InviteGuildID)
	inviteChannelID := strings.TrimSpace(req.InviteChannelID)
	inviteChannelName := strings.TrimSpace(req.InviteChannelName)
	if inviteChannelName == "" && s.guilds != nil && inviteGuildID != "" && inviteChannelID != "" {
		// Verify sender is an authorized member of inviteGuildID before resolving channel metadata.
		if mem, mErr := s.guilds.GetMember(ctx, inviteGuildID, senderID); mErr == nil && mem != nil {
			if ch, cErr := s.guilds.GetChannel(ctx, inviteGuildID, inviteChannelID); cErr == nil && ch != nil {
				inviteChannelName = ch.Name
			}
		}
	}

	var replyToID, replyPreview string
	if rid := strings.TrimSpace(req.ReplyToId); rid != "" {
		if ref, rErr := s.dms.GetDmMessage(ctx, th.ThreadID, rid); rErr == nil && ref != nil {
			replyToID = ref.MessageID
			replyPreview = summarizeDmPreview(ref.Kind, ref.Content, ref.InviteChannelName)
		}
	}

	seq, err := s.dms.NextDmMsgSeq(ctx, th.ThreadID)
	if err != nil {
		return nil, err
	}
	senderNick := senderID
	senderAvatar := ""
	if senderUser != nil {
		if strings.TrimSpace(senderUser.Nickname) != "" {
			senderNick = senderUser.Nickname
		}
		senderAvatar = urlguard.SanitizeAvatarURL(senderUser.AvatarURL)
	}

	msg := &model.DmMessage{
		MessageID:         "dmsg_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16],
		ThreadID:          th.ThreadID,
		ClientMsgID:       clientMsgID,
		IndexPending:      s.eventHub != nil || clientMsgID != "",
		SkipDelivery:      s.eventHub == nil && clientMsgID != "",
		Seq:               seq,
		SenderUserID:      senderID,
		SenderNickname:    senderNick,
		SenderAvatarURL:   senderAvatar,
		Kind:              kind,
		Content:           content,
		ImageURL:          imageURL,
		ImageWidth:        imageWidth,
		ImageHeight:       imageHeight,
		InviteGuildID:     inviteGuildID,
		InviteChannelID:   inviteChannelID,
		InviteChannelName: inviteChannelName,
		ReplyToID:         replyToID,
		ReplyPreview:      replyPreview,
		Reactions:         []model.MessageReaction{},
		CreatedAtMs:       nowMs,
	}
	preview := summarizeDmPreview(kind, content, inviteChannelName)
	updatedThread, err := s.dms.CreateDmMessageAndTouchThread(ctx, msg, preview)
	if err != nil {
		if clientMsgID != "" && errs.IsCode(err, errs.DuplicateKeyError) {
			if existing, fErr := s.dms.FindDmMessageByClientID(ctx, th.ThreadID, senderID, clientMsgID); fErr != nil {
				return nil, fErr
			} else if existing != nil {
				return s.finishSend(ctx, existing, nil, peerID, userMap)
			}
		}
		return nil, err
	}

	return s.finishSend(ctx, msg, updatedThread, peerID, userMap)
}

// finishSend also handles both ways a retry can discover a committed message.
func (s *Service) finishSend(ctx context.Context, msg *model.DmMessage, th *model.DmThread, peerID string, userMap map[string]*model.User) (*dto.DmSendResp, error) {
	fresh := th != nil
	if th == nil {
		var err error
		th, err = s.dms.GetThread(ctx, msg.ThreadID)
		if err != nil {
			return nil, err
		}
	}
	if th.LastSeq < msg.Seq {
		return nil, errs.ErrDatabase.WrapMsg("dm thread summary not committed")
	}
	senderState, peerState, err := s.indexMessage(ctx, msg, peerID, fresh)
	if err != nil {
		return nil, err
	}
	onlineMap := s.lookupOnlineMap(ctx, []string{msg.SenderUserID, peerID})
	if msg.IndexPending && msg.SkipDelivery {
		// Offline keyed sends still need to recover either member write. Once
		// both succeed there is no notification to enqueue, now or on restart.
		if _, err := s.dms.CompleteDmIndexing(ctx, msg.ThreadID, msg.MessageID); err != nil {
			return nil, err
		}
	} else if msg.IndexPending && s.eventHub != nil {
		// The message and its indexes are committed. A failed push is retried
		// by the worker even when the client did not supply an idempotency key.
		if err := s.deliverPending(ctx, msg, th, peerState, userMap, onlineMap[msg.SenderUserID]); err != nil {
			s.log.Warn("DM delivery deferred")
		}
	}
	thread, err := s.dmThreadDTO(ctx, th, senderState, peerID, userMap[peerID], onlineMap[peerID])
	if err != nil {
		return nil, err
	}
	return &dto.DmSendResp{
		Thread:  thread,
		Message: toDmMessageDTO(msg, msg.SenderUserID, userMap),
	}, nil
}

func (s *Service) indexMessage(ctx context.Context, msg *model.DmMessage, peerID string, fresh bool) (*model.DmThreadMemberState, *model.DmThreadMemberState, error) {
	senderID := msg.SenderUserID
	indexMember := func(userID, otherID string, readSeq int64) (*model.DmThreadMemberState, error) {
		state := &model.DmThreadMemberState{
			ThreadID: msg.ThreadID, UserID: userID, PeerUserID: otherID,
			VisibilitySeq: msg.Seq, UpdatedAtMs: msg.CreatedAtMs,
		}
		if !fresh && !msg.IndexPending {
			// Legacy sends may have failed after the sender opened an empty thread.
			// Keep the original visibility sequence and timestamp so the atomic
			// merge advances only the sender's cursor, even across a concurrent close.
			prev, err := s.dms.GetMemberState(ctx, msg.ThreadID, userID)
			if err != nil || (prev != nil && (userID != senderID || prev.LastReadSeq >= readSeq)) {
				return prev, err
			}
			if prev != nil {
				state = prev
			} else {
				state.VisibilitySeq = 0
			}
		}
		state.FromMessage = true
		state.LastReadSeq = readSeq
		if err := s.dms.UpsertMemberState(ctx, state); err != nil {
			return nil, err
		}
		return state, nil
	}
	// An old retry must not mark someone else's newer messages as read.
	senderState, err := indexMember(senderID, peerID, msg.Seq)
	if err != nil {
		return nil, nil, err
	}
	peerState, err := indexMember(peerID, senderID, 0)
	return senderState, peerState, err
}
