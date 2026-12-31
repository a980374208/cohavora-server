// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"cmp"
	"context"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	mongorepo "github.com/a980374208/cohavora-server/internal/repo/mongo"
)

var _ repo.GuildDB = (*MemoryGuildDB)(nil)

// MemoryGuildDB is a concurrency-safe in-memory implementation of repo.GuildDB
// for zero-dependency unit testing and lightweight wiring harnesses.
type MemoryGuildDB struct {
	mu           sync.RWMutex
	guilds       map[string]*model.Guild
	roles        map[string][]*model.GuildRole
	channels     map[string]map[string]*model.GuildChannel
	members      map[string]map[string]*model.GuildMember
	invites      map[string]*model.GuildInvite
	bans         map[string]map[string]*model.GuildBan
	guildPrefs   map[string]map[string]*model.GuildMemberPref
	channelPrefs map[string]map[string]*model.GuildChannelPref // guildID -> channelID+"\x00"+userID -> pref
	channelSeq   map[string]int64                              // guildID+"\x00"+channelID -> seq
	messages     map[string][]*model.ChannelMessage            // guildID+"\x00"+channelID -> ordered messages
	mediaBlobs   map[string]*model.MediaBlob                   // mediaID -> blob
}

// NewMemoryGuildDB constructs an empty MemoryGuildDB.
func NewMemoryGuildDB() *MemoryGuildDB {
	return &MemoryGuildDB{
		guilds:       make(map[string]*model.Guild),
		roles:        make(map[string][]*model.GuildRole),
		channels:     make(map[string]map[string]*model.GuildChannel),
		members:      make(map[string]map[string]*model.GuildMember),
		invites:      make(map[string]*model.GuildInvite),
		bans:         make(map[string]map[string]*model.GuildBan),
		guildPrefs:   make(map[string]map[string]*model.GuildMemberPref),
		channelPrefs: make(map[string]map[string]*model.GuildChannelPref),
		channelSeq:   make(map[string]int64),
		messages:     make(map[string][]*model.ChannelMessage),
		mediaBlobs:   make(map[string]*model.MediaBlob),
	}
}

func cloneGuild(g *model.Guild) *model.Guild {
	if g == nil {
		return nil
	}
	cp := *g
	return &cp
}

func cloneGuildRole(r *model.GuildRole) *model.GuildRole {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

func cloneGuildChannel(c *model.GuildChannel) *model.GuildChannel {
	if c == nil {
		return nil
	}
	cp := *c
	if c.Overwrites != nil {
		cp.Overwrites = append([]model.ChannelPermOverwrite(nil), c.Overwrites...)
	}
	return &cp
}

func cloneGuildMember(m *model.GuildMember) *model.GuildMember {
	if m == nil {
		return nil
	}
	cp := *m
	cp.RoleIDs = append([]string(nil), m.RoleIDs...)
	return &cp
}

func cloneChannelMessage(m *model.ChannelMessage) *model.ChannelMessage {
	if m == nil {
		return nil
	}
	cp := *m
	cp.Mentions = append([]string(nil), m.Mentions...)
	if cp.Mentions == nil {
		cp.Mentions = []string{}
	}
	cp.Reactions = make([]model.MessageReaction, len(m.Reactions))
	for i, r := range m.Reactions {
		cp.Reactions[i] = model.MessageReaction{
			Emoji:   r.Emoji,
			UserIDs: append([]string(nil), r.UserIDs...),
		}
	}
	return &cp
}

func chanKey(guildID, channelID string) string {
	return guildID + "\x00" + channelID
}

func (m *MemoryGuildDB) CreateGuildBundle(
	_ context.Context,
	guild *model.Guild,
	roles []*model.GuildRole,
	channels []*model.GuildChannel,
	ownerMember *model.GuildMember,
	invite *model.GuildInvite,
) error {
	if guild == nil {
		return errs.ErrArgs.WrapMsg("guild is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, dup := m.guilds[guild.GuildID]; dup {
		return errs.ErrDuplicateKey.WrapMsg("duplicate guildId")
	}
	if invite != nil {
		if _, dup := m.invites[strings.ToUpper(invite.InviteCode)]; dup {
			return errs.ErrDuplicateKey.WrapMsg("duplicate inviteCode")
		}
	}
	m.guilds[guild.GuildID] = cloneGuild(guild)
	roleList := make([]*model.GuildRole, 0, len(roles))
	for _, r := range roles {
		roleList = append(roleList, cloneGuildRole(r))
	}
	m.roles[guild.GuildID] = roleList
	chMap := make(map[string]*model.GuildChannel, len(channels))
	for _, ch := range channels {
		chMap[ch.ChannelID] = cloneGuildChannel(ch)
	}
	m.channels[guild.GuildID] = chMap
	m.members[guild.GuildID] = make(map[string]*model.GuildMember)
	if ownerMember != nil {
		m.members[guild.GuildID][ownerMember.UserID] = cloneGuildMember(ownerMember)
	}
	if invite != nil {
		cp := *invite
		m.invites[strings.ToUpper(invite.InviteCode)] = &cp
	}
	return nil
}

func (m *MemoryGuildDB) GetGuild(_ context.Context, guildID string) (*model.Guild, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	g, ok := m.guilds[strings.TrimSpace(guildID)]
	if !ok {
		return nil, errs.ErrGuildNotFound.WrapMsg("guild not found")
	}
	return cloneGuild(g), nil
}

func (m *MemoryGuildDB) GetGuildsByIDs(_ context.Context, guildIDs []string) ([]*model.Guild, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seen := make(map[string]struct{}, len(guildIDs))
	out := make([]*model.Guild, 0, len(guildIDs))
	for _, id := range guildIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if g, ok := m.guilds[id]; ok {
			out = append(out, cloneGuild(g))
		}
	}
	return out, nil
}

func (m *MemoryGuildDB) GuildIDExists(_ context.Context, guildID string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.guilds[strings.TrimSpace(guildID)]
	return ok, nil
}

func (m *MemoryGuildDB) UpdateGuild(_ context.Context, guildID string, fields map[string]any) (*model.Guild, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.guilds[strings.TrimSpace(guildID)]
	if !ok {
		return nil, errs.ErrGuildNotFound.WrapMsg("guild not found")
	}
	if v, ok := fields["name"].(string); ok {
		g.Name = v
	}
	if v, ok := fields["icon_text"].(string); ok {
		g.IconText = v
	}
	if v, ok := fields["icon_color"].(string); ok {
		g.IconColor = v
	}
	if v, ok := fields["icon_url"].(string); ok {
		g.IconURL = v
	}
	if v, ok := fields["description"].(string); ok {
		g.Description = v
	}
	if v, ok := fields["region_tag"].(string); ok {
		g.RegionTag = v
	}
	if v, ok := fields["invite_only"].(bool); ok {
		g.InviteOnly = v
	}
	if v, ok := fields["updated_at_ms"].(int64); ok {
		g.UpdatedAtMs = v
	} else {
		g.UpdatedAtMs = time.Now().UnixMilli()
	}
	return cloneGuild(g), nil
}

func (m *MemoryGuildDB) DeleteGuildCascade(_ context.Context, guildID string) error {
	guildID = strings.TrimSpace(guildID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.guilds[guildID]; !ok {
		return errs.ErrGuildNotFound.WrapMsg("guild not found")
	}
	delete(m.guilds, guildID)
	delete(m.roles, guildID)
	delete(m.channels, guildID)
	delete(m.members, guildID)
	delete(m.bans, guildID)
	delete(m.guildPrefs, guildID)
	delete(m.channelPrefs, guildID)
	for code, inv := range m.invites {
		if inv != nil && inv.GuildID == guildID {
			delete(m.invites, code)
		}
	}
	prefix := guildID + "\x00"
	for k := range m.channelSeq {
		if strings.HasPrefix(k, prefix) {
			delete(m.channelSeq, k)
		}
	}
	for k := range m.messages {
		if strings.HasPrefix(k, prefix) {
			delete(m.messages, k)
		}
	}
	return nil
}

func (m *MemoryGuildDB) CreateInvite(_ context.Context, invite *model.GuildInvite) error {
	if invite == nil {
		return errs.ErrArgs.WrapMsg("invite is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := strings.ToUpper(strings.TrimSpace(invite.InviteCode))
	if _, dup := m.invites[key]; dup {
		return errs.ErrDuplicateKey.WrapMsg("duplicate inviteCode")
	}
	cp := *invite
	m.invites[key] = &cp
	return nil
}

func (m *MemoryGuildDB) GetInviteByCode(_ context.Context, code string) (*model.GuildInvite, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	inv, ok := m.invites[strings.ToUpper(strings.TrimSpace(code))]
	if !ok {
		return nil, errs.ErrGuildInviteInvalid.WrapMsg("invite code not found")
	}
	cp := *inv
	return &cp, nil
}

func (m *MemoryGuildDB) GetGuildByDefaultInviteCode(_ context.Context, code string) (*model.Guild, error) {
	code = strings.TrimSpace(code)
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, g := range m.guilds {
		if strings.EqualFold(g.InviteCode, code) {
			return cloneGuild(g), nil
		}
	}
	return nil, errs.ErrGuildInviteInvalid.WrapMsg("invite code not found")
}

func (m *MemoryGuildDB) ListRoles(_ context.Context, guildID string) ([]*model.GuildRole, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	src := m.roles[strings.TrimSpace(guildID)]
	out := make([]*model.GuildRole, 0, len(src))
	for _, r := range src {
		out = append(out, cloneGuildRole(r))
	}
	slices.SortFunc(out, func(a, b *model.GuildRole) int {
		if c := cmp.Compare(b.Position, a.Position); c != 0 {
			return c
		}
		return cmp.Compare(a.RoleID, b.RoleID)
	})
	return out, nil
}

func (m *MemoryGuildDB) UpsertRole(_ context.Context, role *model.GuildRole) error {
	if role == nil || strings.TrimSpace(role.GuildID) == "" || strings.TrimSpace(role.RoleID) == "" {
		return errs.ErrArgs.WrapMsg("guild role is invalid")
	}
	gid := strings.TrimSpace(role.GuildID)
	rid := strings.TrimSpace(role.RoleID)
	cp := cloneGuildRole(role)
	cp.GuildID = gid
	cp.RoleID = rid
	m.mu.Lock()
	defer m.mu.Unlock()
	list := m.roles[gid]
	for i, existing := range list {
		if existing != nil && existing.RoleID == rid {
			list[i] = cp
			return nil
		}
	}
	m.roles[gid] = append(list, cp)
	return nil
}

func (m *MemoryGuildDB) DeleteRoleAndDetach(_ context.Context, guildID, roleID string) error {
	guildID = strings.TrimSpace(guildID)
	roleID = strings.TrimSpace(roleID)
	m.mu.Lock()
	defer m.mu.Unlock()
	roles := m.roles[guildID]
	idx := -1
	for i, r := range roles {
		if r != nil && r.RoleID == roleID {
			idx = i
			break
		}
	}
	if idx < 0 {
		return errs.ErrRecordNotFound.WrapMsg("guild role not found")
	}
	m.roles[guildID] = append(roles[:idx], roles[idx+1:]...)
	nowMs := time.Now().UnixMilli()
	for _, mem := range m.members[guildID] {
		if mem == nil || len(mem.RoleIDs) == 0 {
			continue
		}
		changed := false
		filtered := make([]string, 0, len(mem.RoleIDs))
		for _, rid := range mem.RoleIDs {
			if rid == roleID {
				changed = true
				continue
			}
			filtered = append(filtered, rid)
		}
		if changed {
			mem.RoleIDs = filtered
			mem.UpdatedAtMs = nowMs
		}
	}
	for _, ch := range m.channels[guildID] {
		if ch == nil || len(ch.Overwrites) == 0 {
			continue
		}
		changed := false
		filtered := make([]model.ChannelPermOverwrite, 0, len(ch.Overwrites))
		for _, ov := range ch.Overwrites {
			if ov.TargetType == model.ChannelOverwriteTargetRole && ov.TargetID == roleID {
				changed = true
				continue
			}
			filtered = append(filtered, ov)
		}
		if changed {
			ch.Overwrites = filtered
			ch.UpdatedAtMs = nowMs
		}
	}
	return nil
}

func cloneGuildBan(b *model.GuildBan) *model.GuildBan {
	if b == nil {
		return nil
	}
	cp := *b
	return &cp
}

func (m *MemoryGuildDB) GetBan(_ context.Context, guildID, userID string) (*model.GuildBan, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	gb := m.bans[strings.TrimSpace(guildID)]
	if gb == nil {
		return nil, nil
	}
	return cloneGuildBan(gb[strings.TrimSpace(userID)]), nil
}

func (m *MemoryGuildDB) ListBans(_ context.Context, guildID string) ([]*model.GuildBan, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	gb := m.bans[strings.TrimSpace(guildID)]
	out := make([]*model.GuildBan, 0, len(gb))
	for _, b := range gb {
		if b != nil {
			out = append(out, cloneGuildBan(b))
		}
	}
	slices.SortFunc(out, func(a, b *model.GuildBan) int {
		if c := cmp.Compare(b.CreatedAtMs, a.CreatedAtMs); c != 0 {
			return c
		}
		return cmp.Compare(a.UserID, b.UserID)
	})
	return out, nil
}

func (m *MemoryGuildDB) UpsertBan(_ context.Context, ban *model.GuildBan) error {
	if ban == nil || strings.TrimSpace(ban.GuildID) == "" || strings.TrimSpace(ban.UserID) == "" {
		return errs.ErrArgs.WrapMsg("guild ban is invalid")
	}
	cp := cloneGuildBan(ban)
	cp.GuildID = strings.TrimSpace(cp.GuildID)
	cp.UserID = strings.TrimSpace(cp.UserID)
	cp.OperatorUserID = strings.TrimSpace(cp.OperatorUserID)
	if cp.CreatedAtMs <= 0 {
		cp.CreatedAtMs = time.Now().UnixMilli()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bans == nil {
		m.bans = make(map[string]map[string]*model.GuildBan)
	}
	if m.bans[cp.GuildID] == nil {
		m.bans[cp.GuildID] = make(map[string]*model.GuildBan)
	}
	m.bans[cp.GuildID][cp.UserID] = cp
	return nil
}

func (m *MemoryGuildDB) DeleteBan(_ context.Context, guildID, userID string) (bool, error) {
	guildID = strings.TrimSpace(guildID)
	userID = strings.TrimSpace(userID)
	m.mu.Lock()
	defer m.mu.Unlock()
	gb := m.bans[guildID]
	if gb == nil {
		return false, nil
	}
	if _, ok := gb[userID]; !ok {
		return false, nil
	}
	delete(gb, userID)
	return true, nil
}

func (m *MemoryGuildDB) GetMember(_ context.Context, guildID, userID string) (*model.GuildMember, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	gm := m.members[strings.TrimSpace(guildID)]
	if gm == nil {
		return nil, nil
	}
	mem := gm[strings.TrimSpace(userID)]
	return cloneGuildMember(mem), nil
}

func (m *MemoryGuildDB) ListGuildMembers(_ context.Context, guildID string) ([]*model.GuildMember, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	gm := m.members[strings.TrimSpace(guildID)]
	out := make([]*model.GuildMember, 0, len(gm))
	for _, mem := range gm {
		out = append(out, cloneGuildMember(mem))
	}
	slices.SortFunc(out, func(a, b *model.GuildMember) int {
		if c := cmp.Compare(a.JoinedAtMs, b.JoinedAtMs); c != 0 {
			return c
		}
		return cmp.Compare(a.UserID, b.UserID)
	})
	return out, nil
}

func (m *MemoryGuildDB) ListUserGuildMemberships(_ context.Context, userID string) ([]*model.GuildMember, error) {
	userID = strings.TrimSpace(userID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*model.GuildMember
	for _, gm := range m.members {
		if mem, ok := gm[userID]; ok {
			out = append(out, cloneGuildMember(mem))
		}
	}
	slices.SortFunc(out, func(a, b *model.GuildMember) int {
		if c := cmp.Compare(a.JoinedAtMs, b.JoinedAtMs); c != 0 {
			return c
		}
		return cmp.Compare(a.GuildID, b.GuildID)
	})
	return out, nil
}

func (m *MemoryGuildDB) FilterSharedGuildUserIDs(_ context.Context, guildIDs []string, candidateUserIDs []string) (map[string]struct{}, error) {
	out := make(map[string]struct{})
	if len(guildIDs) == 0 || len(candidateUserIDs) == 0 {
		return out, nil
	}
	candidates := make(map[string]struct{}, len(candidateUserIDs))
	for _, raw := range candidateUserIDs {
		if uid := strings.TrimSpace(raw); uid != "" {
			candidates[uid] = struct{}{}
		}
	}
	if len(candidates) == 0 {
		return out, nil
	}
	seenGuilds := make(map[string]struct{}, len(guildIDs))
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, rawGid := range guildIDs {
		gid := strings.TrimSpace(rawGid)
		if gid == "" {
			continue
		}
		if _, seen := seenGuilds[gid]; seen {
			continue
		}
		seenGuilds[gid] = struct{}{}
		gm := m.members[gid]
		if len(gm) == 0 {
			continue
		}
		if len(candidates) <= len(gm) {
			for uid := range candidates {
				if _, ok := gm[uid]; ok {
					out[uid] = struct{}{}
				}
			}
		} else {
			for uid := range gm {
				if _, ok := candidates[uid]; ok {
					out[uid] = struct{}{}
				}
			}
		}
		if len(out) == len(candidates) {
			break
		}
	}
	return out, nil
}

func (m *MemoryGuildDB) AddMember(_ context.Context, member *model.GuildMember) error {
	if member == nil {
		return errs.ErrArgs.WrapMsg("member is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.members[member.GuildID] == nil {
		m.members[member.GuildID] = make(map[string]*model.GuildMember)
	}
	if _, exists := m.members[member.GuildID][member.UserID]; !exists {
		m.members[member.GuildID][member.UserID] = cloneGuildMember(member)
	}
	return nil
}

func (m *MemoryGuildDB) UpdateMemberRoles(_ context.Context, guildID, userID string, roleIDs []string, updatedAtMs int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	gm := m.members[strings.TrimSpace(guildID)]
	if gm == nil || gm[strings.TrimSpace(userID)] == nil {
		return errs.ErrRecordNotFound.WrapMsg("guild member not found")
	}
	mem := gm[strings.TrimSpace(userID)]
	mem.RoleIDs = append([]string(nil), roleIDs...)
	mem.UpdatedAtMs = updatedAtMs
	return nil
}

func (m *MemoryGuildDB) RemoveMember(_ context.Context, guildID, userID string) error {
	guildID = strings.TrimSpace(guildID)
	userID = strings.TrimSpace(userID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if gm := m.members[guildID]; gm != nil {
		delete(gm, userID)
	}
	if gp := m.guildPrefs[guildID]; gp != nil {
		delete(gp, userID)
	}
	if cp := m.channelPrefs[guildID]; cp != nil {
		suffix := "\x00" + userID
		for k := range cp {
			if strings.HasSuffix(k, suffix) {
				delete(cp, k)
			}
		}
	}
	return nil
}

func (m *MemoryGuildDB) GetChannel(_ context.Context, guildID, channelID string) (*model.GuildChannel, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cm := m.channels[strings.TrimSpace(guildID)]
	if cm == nil {
		return nil, errs.ErrChannelNotFound.WrapMsg("channel not found")
	}
	ch, ok := cm[strings.TrimSpace(channelID)]
	if !ok {
		return nil, errs.ErrChannelNotFound.WrapMsg("channel not found")
	}
	return cloneGuildChannel(ch), nil
}

func (m *MemoryGuildDB) ListChannels(_ context.Context, guildID string) ([]*model.GuildChannel, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cm := m.channels[strings.TrimSpace(guildID)]
	out := make([]*model.GuildChannel, 0, len(cm))
	for _, ch := range cm {
		out = append(out, cloneGuildChannel(ch))
	}
	slices.SortFunc(out, func(a, b *model.GuildChannel) int {
		if c := cmp.Compare(a.Position, b.Position); c != 0 {
			return c
		}
		if c := cmp.Compare(a.CreatedAtMs, b.CreatedAtMs); c != 0 {
			return c
		}
		return cmp.Compare(a.ChannelID, b.ChannelID)
	})
	return out, nil
}

func (m *MemoryGuildDB) CreateChannel(_ context.Context, ch *model.GuildChannel) error {
	if ch == nil {
		return errs.ErrArgs.WrapMsg("channel is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.channels[ch.GuildID] == nil {
		m.channels[ch.GuildID] = make(map[string]*model.GuildChannel)
	}
	if _, dup := m.channels[ch.GuildID][ch.ChannelID]; dup {
		return errs.ErrDuplicateKey.WrapMsg("duplicate channelId")
	}
	m.channels[ch.GuildID][ch.ChannelID] = cloneGuildChannel(ch)
	return nil
}

func (m *MemoryGuildDB) UpdateChannel(_ context.Context, guildID, channelID string, fields map[string]any) (*model.GuildChannel, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cm := m.channels[strings.TrimSpace(guildID)]
	if cm == nil {
		return nil, errs.ErrChannelNotFound.WrapMsg("channel not found")
	}
	ch, ok := cm[strings.TrimSpace(channelID)]
	if !ok {
		return nil, errs.ErrChannelNotFound.WrapMsg("channel not found")
	}
	if v, ok := fields["parent_id"].(string); ok {
		ch.ParentID = v
	}
	if v, ok := fields["name"].(string); ok {
		ch.Name = v
	}
	if v, ok := fields["topic"].(string); ok {
		ch.Topic = v
	}
	if v, ok := fields["user_limit"].(int32); ok {
		ch.UserLimit = v
	}
	if v, ok := fields["bitrate_kbps"].(int32); ok {
		ch.BitrateKbps = v
	}
	if v, ok := fields["position"].(int32); ok {
		ch.Position = v
	}
	if v, ok := fields["default_collapsed"].(bool); ok {
		ch.DefaultCollapsed = v
	}
	if v, ok := fields["expose_voice_presence"].(bool); ok {
		ch.ExposeVoicePresence = v
	}
	if v, ok := fields["password_hash"].(string); ok {
		ch.PasswordHash = v
	}
	if v, ok := fields["overwrites"].([]model.ChannelPermOverwrite); ok {
		ch.Overwrites = append([]model.ChannelPermOverwrite(nil), v...)
	}
	if v, ok := fields["updated_at_ms"].(int64); ok {
		ch.UpdatedAtMs = v
	} else {
		ch.UpdatedAtMs = time.Now().UnixMilli()
	}
	return cloneGuildChannel(ch), nil
}

func (m *MemoryGuildDB) UpdateChannelLastPreviewIfSeq(_ context.Context, guildID, channelID string, expectedSeq int64, preview string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cm := m.channels[strings.TrimSpace(guildID)]; cm != nil {
		if ch := cm[strings.TrimSpace(channelID)]; ch != nil && ch.LastMsgSeq == expectedSeq {
			ch.LastMsgPreview = preview
			ch.UpdatedAtMs = time.Now().UnixMilli()
		}
	}
	return nil
}

func (m *MemoryGuildDB) DeleteChannel(_ context.Context, guildID, channelID string) error {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	m.mu.Lock()
	defer m.mu.Unlock()
	cm := m.channels[guildID]
	if cm == nil || cm[channelID] == nil {
		return errs.ErrChannelNotFound.WrapMsg("channel not found")
	}
	delete(cm, channelID)
	if cp := m.channelPrefs[guildID]; cp != nil {
		prefix := channelID + "\x00"
		for k := range cp {
			if strings.HasPrefix(k, prefix) {
				delete(cp, k)
			}
		}
	}
	ck := chanKey(guildID, channelID)
	delete(m.messages, ck)
	delete(m.channelSeq, ck)
	for code, inv := range m.invites {
		if inv != nil && inv.GuildID == guildID && inv.ChannelID == channelID {
			delete(m.invites, code)
		}
	}
	return nil
}

func (m *MemoryGuildDB) ClearParentChannel(_ context.Context, guildID, parentChannelID string) error {
	guildID = strings.TrimSpace(guildID)
	parentChannelID = strings.TrimSpace(parentChannelID)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ch := range m.channels[guildID] {
		if ch.ParentID == parentChannelID {
			ch.ParentID = ""
			ch.UpdatedAtMs = time.Now().UnixMilli()
		}
	}
	return nil
}

func (m *MemoryGuildDB) GetGuildPref(_ context.Context, guildID, userID string) (*model.GuildMemberPref, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	gp := m.guildPrefs[strings.TrimSpace(guildID)]
	if gp == nil {
		return nil, nil
	}
	p := gp[strings.TrimSpace(userID)]
	if p == nil {
		return nil, nil
	}
	cp := *p
	return &cp, nil
}

func (m *MemoryGuildDB) ListGuildPrefsByGuild(_ context.Context, guildID string) (map[string]*model.GuildMemberPref, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	src := m.guildPrefs[strings.TrimSpace(guildID)]
	out := make(map[string]*model.GuildMemberPref, len(src))
	for uid, p := range src {
		if p != nil {
			cp := *p
			out[uid] = &cp
		}
	}
	return out, nil
}

func (m *MemoryGuildDB) ListUserGuildPrefs(_ context.Context, userID string, guildIDs []string) (map[string]*model.GuildMemberPref, error) {
	userID = strings.TrimSpace(userID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]*model.GuildMemberPref, len(guildIDs))
	for _, gid := range guildIDs {
		gid = strings.TrimSpace(gid)
		if gp := m.guildPrefs[gid]; gp != nil {
			if p := gp[userID]; p != nil {
				cp := *p
				out[gid] = &cp
			}
		}
	}
	return out, nil
}

func (m *MemoryGuildDB) UpsertGuildPref(_ context.Context, pref *model.GuildMemberPref) error {
	if pref == nil {
		return errs.ErrArgs.WrapMsg("guild pref is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.guildPrefs[pref.GuildID] == nil {
		m.guildPrefs[pref.GuildID] = make(map[string]*model.GuildMemberPref)
	}
	cp := *pref
	if cp.UpdatedAtMs <= 0 {
		cp.UpdatedAtMs = time.Now().UnixMilli()
	}
	m.guildPrefs[pref.GuildID][pref.UserID] = &cp
	return nil
}

func (m *MemoryGuildDB) GetChannelPref(_ context.Context, guildID, channelID, userID string) (*model.GuildChannelPref, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := m.channelPrefs[strings.TrimSpace(guildID)]
	if cp == nil {
		return nil, nil
	}
	p := cp[chanKey(strings.TrimSpace(channelID), strings.TrimSpace(userID))]
	if p == nil {
		return nil, nil
	}
	out := *p
	return &out, nil
}

func (m *MemoryGuildDB) ListUserChannelPrefs(_ context.Context, guildID, userID string) (map[string]*model.GuildChannelPref, error) {
	userID = strings.TrimSpace(userID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]*model.GuildChannelPref)
	suffix := "\x00" + userID
	for k, p := range m.channelPrefs[strings.TrimSpace(guildID)] {
		if strings.HasSuffix(k, suffix) && p != nil {
			cp := *p
			out[p.ChannelID] = &cp
		}
	}
	return out, nil
}

func (m *MemoryGuildDB) UpsertChannelPref(_ context.Context, pref *model.GuildChannelPref) error {
	if pref == nil {
		return errs.ErrArgs.WrapMsg("channel pref is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.channelPrefs[pref.GuildID] == nil {
		m.channelPrefs[pref.GuildID] = make(map[string]*model.GuildChannelPref)
	}
	cp := *pref
	if cp.UpdatedAtMs <= 0 {
		cp.UpdatedAtMs = time.Now().UnixMilli()
	}
	m.channelPrefs[pref.GuildID][chanKey(pref.ChannelID, pref.UserID)] = &cp
	return nil
}

func (m *MemoryGuildDB) NextChannelMsgSeq(_ context.Context, guildID, channelID string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := chanKey(strings.TrimSpace(guildID), strings.TrimSpace(channelID))
	m.channelSeq[k]++
	return m.channelSeq[k], nil
}

func (m *MemoryGuildDB) FindChannelMessageByClientID(_ context.Context, guildID, channelID, senderUserID, clientMsgID string) (*model.ChannelMessage, error) {
	clientMsgID = strings.TrimSpace(clientMsgID)
	if clientMsgID == "" {
		return nil, nil
	}
	senderUserID = strings.TrimSpace(senderUserID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, msg := range m.messages[chanKey(strings.TrimSpace(guildID), strings.TrimSpace(channelID))] {
		if msg.SenderUserID == senderUserID && msg.ClientMsgID == clientMsgID {
			return cloneChannelMessage(msg), nil
		}
	}
	return nil, nil
}

func (m *MemoryGuildDB) CreateChannelMessageAndTouchChannel(_ context.Context, msg *model.ChannelMessage, preview string) error {
	if msg == nil {
		return errs.ErrArgs.WrapMsg("channel message is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := chanKey(msg.GuildID, msg.ChannelID)
	if cid := strings.TrimSpace(msg.ClientMsgID); cid != "" {
		for _, existing := range m.messages[k] {
			if existing.SenderUserID == msg.SenderUserID && existing.ClientMsgID == cid {
				return errs.ErrDuplicateKey.WrapMsg("duplicate clientMsgId")
			}
		}
	}
	m.messages[k] = append(m.messages[k], cloneChannelMessage(msg))
	if cm := m.channels[msg.GuildID]; cm != nil {
		if ch := cm[msg.ChannelID]; ch != nil {
			if msg.Seq > ch.LastMsgSeq {
				ch.LastMsgSeq = msg.Seq
			}
			if msg.CreatedAtMs > ch.LastMsgAtMs {
				ch.LastMsgAtMs = msg.CreatedAtMs
			}
			ch.LastMsgPreview = preview
			ch.UpdatedAtMs = msg.CreatedAtMs
		}
	}
	return nil
}

func (m *MemoryGuildDB) GetChannelMessage(_ context.Context, guildID, channelID, messageID string) (*model.ChannelMessage, error) {
	messageID = strings.TrimSpace(messageID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, msg := range m.messages[chanKey(strings.TrimSpace(guildID), strings.TrimSpace(channelID))] {
		if msg.MessageID == messageID {
			return cloneChannelMessage(msg), nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("channel message not found")
}

func (m *MemoryGuildDB) ListChannelMessages(
	_ context.Context,
	guildID, channelID string,
	beforeSeq int64,
	limit int64,
	pinnedOnly bool,
) ([]*model.ChannelMessage, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	src := m.messages[chanKey(strings.TrimSpace(guildID), strings.TrimSpace(channelID))]
	var filtered []*model.ChannelMessage
	for _, msg := range src {
		if msg.Deleted {
			continue
		}
		if pinnedOnly && !msg.Pinned {
			continue
		}
		if beforeSeq > 0 && msg.Seq >= beforeSeq {
			continue
		}
		filtered = append(filtered, cloneChannelMessage(msg))
	}
	slices.SortFunc(filtered, func(a, b *model.ChannelMessage) int {
		return cmp.Compare(b.Seq, a.Seq)
	})
	hasMore := int64(len(filtered)) > limit
	if hasMore {
		filtered = filtered[:limit]
	}
	slices.Reverse(filtered)
	return filtered, hasMore, nil
}

func (m *MemoryGuildDB) ToggleChannelMessageReaction(
	_ context.Context,
	guildID, channelID, messageID, emoji, userID string,
	add bool,
) (*model.ChannelMessage, error) {
	messageID = strings.TrimSpace(messageID)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, msg := range m.messages[chanKey(strings.TrimSpace(guildID), strings.TrimSpace(channelID))] {
		if msg.MessageID == messageID {
			if msg.Deleted {
				return nil, errs.ErrRecordNotFound.WrapMsg("channel message is deleted")
			}
			msg.Reactions = mongorepo.ApplyMessageReaction(msg.Reactions, emoji, userID, add)
			return cloneChannelMessage(msg), nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("channel message not found")
}

func (m *MemoryGuildDB) SetChannelMessagePinned(
	_ context.Context,
	guildID, channelID, messageID string,
	pinned bool,
) (*model.ChannelMessage, error) {
	messageID = strings.TrimSpace(messageID)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, msg := range m.messages[chanKey(strings.TrimSpace(guildID), strings.TrimSpace(channelID))] {
		if msg.MessageID == messageID {
			if msg.Deleted {
				return nil, errs.ErrRecordNotFound.WrapMsg("channel message is deleted")
			}
			msg.Pinned = pinned
			return cloneChannelMessage(msg), nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("channel message not found")
}

func (m *MemoryGuildDB) SoftDeleteChannelMessage(_ context.Context, guildID, channelID, messageID string) error {
	messageID = strings.TrimSpace(messageID)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, msg := range m.messages[chanKey(strings.TrimSpace(guildID), strings.TrimSpace(channelID))] {
		if msg.MessageID == messageID {
			msg.Deleted = true
			msg.Pinned = false
			return nil
		}
	}
	return errs.ErrRecordNotFound.WrapMsg("channel message not found")
}

func (m *MemoryGuildDB) SearchChannelMessages(
	_ context.Context,
	guildID string,
	allowedChannelIDs []string,
	keyword string,
	limit int64,
) ([]*model.ChannelMessage, error) {
	allowedSet := make(map[string]struct{}, len(allowedChannelIDs))
	for _, raw := range allowedChannelIDs {
		if cid := strings.TrimSpace(raw); cid != "" {
			allowedSet[cid] = struct{}{}
		}
	}
	if len(allowedSet) == 0 {
		return []*model.ChannelMessage{}, nil
	}
	kw := strings.TrimSpace(keyword)
	if kw == "" {
		return []*model.ChannelMessage{}, nil
	}
	if runes := []rune(kw); len(runes) > 100 {
		kw = string(runes[:100])
	}
	re, err := regexp.Compile("(?i)" + regexp.QuoteMeta(kw))
	if err != nil {
		return []*model.ChannelMessage{}, nil
	}
	if limit <= 0 {
		limit = 30
	}
	if limit > 100 {
		limit = 100
	}
	guildID = strings.TrimSpace(guildID)

	m.mu.RLock()
	defer m.mu.RUnlock()
	var matches []*model.ChannelMessage
	for cid := range allowedSet {
		list := m.messages[chanKey(guildID, cid)]
		for _, msg := range list {
			if msg.Deleted {
				continue
			}
			if re.MatchString(msg.Content) {
				matches = append(matches, cloneChannelMessage(msg))
			}
		}
	}
	slices.SortFunc(matches, func(a, b *model.ChannelMessage) int {
		if c := cmp.Compare(b.CreatedAtMs, a.CreatedAtMs); c != 0 {
			return c
		}
		return cmp.Compare(b.Seq, a.Seq)
	})
	if int64(len(matches)) > limit {
		matches = matches[:limit]
	}
	return matches, nil
}

func cloneMediaBlob(b *model.MediaBlob) *model.MediaBlob {
	if b == nil {
		return nil
	}
	cp := *b
	if b.Data != nil {
		cp.Data = append([]byte(nil), b.Data...)
	}
	return &cp
}

func (m *MemoryGuildDB) SaveMediaBlob(_ context.Context, blob *model.MediaBlob) error {
	if blob == nil || strings.TrimSpace(blob.MediaID) == "" {
		return errs.ErrArgs.WrapMsg("media blob is invalid")
	}
	id := strings.TrimSpace(blob.MediaID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.mediaBlobs == nil {
		m.mediaBlobs = make(map[string]*model.MediaBlob)
	}
	if _, dup := m.mediaBlobs[id]; dup {
		return errs.ErrDuplicateKey.WrapMsg("duplicate mediaId")
	}
	cp := cloneMediaBlob(blob)
	cp.MediaID = id
	m.mediaBlobs[id] = cp
	return nil
}

func (m *MemoryGuildDB) GetMediaBlob(_ context.Context, mediaID string) (*model.MediaBlob, error) {
	id := strings.TrimSpace(mediaID)
	if id == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("media blob not found")
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	blob, ok := m.mediaBlobs[id]
	if !ok || blob == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("media blob not found")
	}
	return cloneMediaBlob(blob), nil
}
