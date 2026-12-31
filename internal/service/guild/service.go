// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package guild implements community servers (guilds), role-based permissions,
// channel management, real-time voice presence, LiveKit JWT issuance & webhook reconciliation,
// and channel messaging.
package guild

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"math/big"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"golang.org/x/crypto/pbkdf2"
	"golang.org/x/sync/errgroup"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
	"github.com/a980374208/cohavora-server/internal/repo/store"
)

const (
	inviteCodeAlphabet       = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
	defaultGuildColorHex     = "#5C8AFF"
	defaultVoiceBitrateKbps  = 64
	maxGuildNameRunes        = 64
	maxGuildRoles            = 100
	maxRoleNameRunes         = 48
	maxRoleDescriptionRunes  = 200
	maxBanReasonRunes        = 200
	maxChannelNameRunes      = 64
	maxChannelTopicRunes     = 256
	maxChannelPasswordRunes  = 64
	maxChannelMsgRunes       = 4000
	maxChannelPreviewRunes   = 80
	channelPwdPbkdf2Iters           = 4096
	channelUnlockTTL                = 24 * time.Hour
	maxChannelUnlockChannels        = 4096
	maxChannelUnlockUsersPerChannel = 2048
)

var avatarColorPalette = []string{
	"#5C8AFF",
	"#FF6B6B",
	"#2ECC71",
	"#F59E0B",
	"#A855F7",
	"#EC4899",
	"#14B8A6",
	"#6366F1",
}

// GuildRTC is the minimal LiveKit SFU contract required for guild voice channels.
type GuildRTC interface {
	GetJoinTokenWithGrant(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, grant livekit.MediaPublishGrant) (token, liveURL string, err error)
	RemoveParticipant(ctx context.Context, roomID, userID string) error
	CloseRoom(ctx context.Context, roomID string) error
}

// Options configures a Guild Service.
type Options struct {
	Guilds     repo.GuildDB
	Users      repo.UserStore
	VoiceStore repo.GuildVoiceStateStore
	RTC        GuildRTC
	Redis      goredis.UniversalClient
	EventHub   *events.Hub
	Logger     *zap.Logger
}

type guildWebhookTSMarker struct {
	ts    int64
	event string
}

// Service implements community server, channel, voice, and channel messaging operations.
type Service struct {
	guilds   repo.GuildDB
	users    repo.UserStore
	voice    repo.GuildVoiceStateStore
	rtc      GuildRTC
	rdb      goredis.UniversalClient
	eventHub *events.Hub
	log      *zap.Logger

	webhookMu             sync.Mutex
	seenEvents            map[string]int64
	lastWebhookTS         map[string]guildWebhookTSMarker
	unlockMu              sync.RWMutex
	channelUnlocks        map[string]map[string]string // guildID+":"+channelID -> userID -> passwordHash
	patrolMu              sync.Mutex
	voicePatrolIntervalNs atomic.Int64
}

// NewService constructs a Guild Service with automatic in-memory fallback stores when DB or Redis are omitted.
func NewService(opts Options) *Service {
	guilds := opts.Guilds
	if guilds == nil {
		guilds = store.NewMemoryGuildDB()
	}
	voice := opts.VoiceStore
	if voice == nil {
		voice = redisrepo.NewGuildVoiceStore(opts.Redis)
	}
	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}
	return &Service{
		guilds:         guilds,
		users:          opts.Users,
		voice:          voice,
		rtc:            opts.RTC,
		rdb:            opts.Redis,
		eventHub:       opts.EventHub,
		log:            log,
		seenEvents:     make(map[string]int64),
		lastWebhookTS:  make(map[string]guildWebhookTSMarker),
		channelUnlocks: make(map[string]map[string]string),
	}
}

// ListJoinedGuildIDs returns all guild IDs joined by userID (implements ws.GuildMembershipFinder).
func (s *Service) ListJoinedGuildIDs(ctx context.Context, userID string) ([]string, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, nil
	}
	memberships, err := s.guilds.ListUserGuildMemberships(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(memberships))
	for _, m := range memberships {
		if m != nil && m.GuildID != "" {
			out = append(out, m.GuildID)
		}
	}
	return out, nil
}

// FilterMemberGuildIDs returns the subset of guildIDs where userID is a verified member (implements ws.GuildMembershipFinder).
func (s *Service) FilterMemberGuildIDs(ctx context.Context, userID string, guildIDs []string) (map[string]struct{}, error) {
	allowed := make(map[string]struct{})
	userID = strings.TrimSpace(userID)
	if userID == "" || len(guildIDs) == 0 {
		return allowed, nil
	}
	memberships, err := s.guilds.ListUserGuildMemberships(ctx, userID)
	if err != nil {
		return nil, err
	}
	joined := make(map[string]struct{}, len(memberships))
	for _, m := range memberships {
		if m != nil && m.GuildID != "" {
			joined[m.GuildID] = struct{}{}
		}
	}
	for _, raw := range guildIDs {
		gid := strings.TrimSpace(raw)
		if _, ok := joined[gid]; ok {
			allowed[gid] = struct{}{}
		}
	}
	return allowed, nil
}

// FilterCoMemberUserIDs returns the subset of candidateUserIDs sharing at least one guild
// with viewerUserID (implements ws.GuildMembershipFinder).
func (s *Service) FilterCoMemberUserIDs(ctx context.Context, viewerUserID string, candidateUserIDs []string) (map[string]struct{}, error) {
	allowed := make(map[string]struct{})
	viewerUserID = strings.TrimSpace(viewerUserID)
	if viewerUserID == "" || len(candidateUserIDs) == 0 {
		return allowed, nil
	}
	remaining := make(map[string]struct{}, len(candidateUserIDs))
	for _, raw := range candidateUserIDs {
		uid := strings.TrimSpace(raw)
		if uid == "" {
			continue
		}
		if uid == viewerUserID {
			allowed[uid] = struct{}{}
			continue
		}
		remaining[uid] = struct{}{}
	}
	if len(remaining) == 0 {
		return allowed, nil
	}
	memberships, err := s.guilds.ListUserGuildMemberships(ctx, viewerUserID)
	if err != nil {
		return nil, err
	}
	guildIDs := make([]string, 0, len(memberships))
	for _, gm := range memberships {
		if gm != nil && gm.GuildID != "" {
			guildIDs = append(guildIDs, gm.GuildID)
		}
	}
	if len(guildIDs) == 0 {
		return allowed, nil
	}
	remainingSlice := make([]string, 0, len(remaining))
	for uid := range remaining {
		remainingSlice = append(remainingSlice, uid)
	}
	shared, err := s.guilds.FilterSharedGuildUserIDs(ctx, guildIDs, remainingSlice)
	if err != nil {
		return nil, err
	}
	for uid := range shared {
		if _, wanted := remaining[uid]; wanted {
			allowed[uid] = struct{}{}
		}
	}
	return allowed, nil
}

func deterministicAvatarColor(userID string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(userID))
	return avatarColorPalette[int(h.Sum32())%len(avatarColorPalette)]
}

func trimRunes(raw string, maxRunes int) string {
	trimmed := strings.TrimSpace(raw)
	runes := []rune(trimmed)
	if maxRunes > 0 && len(runes) > maxRunes {
		return string(runes[:maxRunes])
	}
	return trimmed
}

func isEightDigitNumeric(raw string) bool {
	if len(raw) != 8 {
		return false
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	return true
}

func isValidHexColor(raw string) bool {
	if len(raw) != 7 || raw[0] != '#' {
		return false
	}
	for i := 1; i < 7; i++ {
		c := raw[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func toRoleDTO(r *model.GuildRole) dto.GuildRoleDto {
	if r == nil {
		return dto.GuildRoleDto{}
	}
	return dto.GuildRoleDto{
		RoleID:      r.RoleID,
		GuildID:     r.GuildID,
		Key:         r.Key,
		Name:        r.Name,
		Description: r.Description,
		ColorHex:    r.ColorHex,
		Permissions: r.Permissions,
		Position:    r.Position,
		Hoist:       r.Hoist,
		Mentionable: r.Mentionable,
		IsSystem:    r.IsSystem,
	}
}

func toRoleDTOs(roles []*model.GuildRole) []dto.GuildRoleDto {
	out := make([]dto.GuildRoleDto, 0, len(roles))
	for _, r := range roles {
		if r == nil {
			continue
		}
		out = append(out, toRoleDTO(r))
	}
	return out
}

func (s *Service) allocateGuildID(ctx context.Context) (string, error) {
	rangeMax := big.NewInt(90000000)
	for i := 0; i < 32; i++ {
		n, err := rand.Int(rand.Reader, rangeMax)
		if err != nil {
			return "", errs.Wrap(err)
		}
		candidate := fmt.Sprintf("%08d", 10000000+n.Int64())
		exists, err := s.guilds.GuildIDExists(ctx, candidate)
		if err != nil {
			return "", err
		}
		if !exists {
			return candidate, nil
		}
	}
	return "", errs.ErrInternalServer.WrapMsg("failed to allocate unique 8-digit guildId")
}

func (s *Service) allocateInviteCode(ctx context.Context) (string, error) {
	alphaLen := big.NewInt(int64(len(inviteCodeAlphabet)))
	for i := 0; i < 32; i++ {
		var b strings.Builder
		b.Grow(8)
		for j := 0; j < 8; j++ {
			n, err := rand.Int(rand.Reader, alphaLen)
			if err != nil {
				return "", errs.Wrap(err)
			}
			b.WriteByte(inviteCodeAlphabet[n.Int64()])
		}
		code := b.String()
		_, err := s.guilds.GetInviteByCode(ctx, code)
		if errs.IsCode(err, errs.GuildInviteInvalidError) {
			return code, nil
		}
		if err != nil {
			return "", err
		}
	}
	return "", errs.ErrInternalServer.WrapMsg("failed to allocate unique inviteCode")
}

func newPrefixedID(prefix string) string {
	return prefix + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
}

func hasPerm(effective int64, required int64) bool {
	if (effective & model.PermAdministrator) != 0 {
		return true
	}
	return (effective & required) == required
}

func hashChannelPassword(raw string) (string, error) {
	pw := trimRunes(raw, maxChannelPasswordRunes)
	if pw == "" {
		return "", nil
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", errs.Wrap(err)
	}
	dk := pbkdf2.Key([]byte(pw), salt, channelPwdPbkdf2Iters, 32, sha256.New)
	return fmt.Sprintf("pbkdf2$%d$%s$%s", channelPwdPbkdf2Iters, hex.EncodeToString(salt), hex.EncodeToString(dk)), nil
}

func verifyChannelPassword(storedHash, candidate string) bool {
	storedHash = strings.TrimSpace(storedHash)
	if storedHash == "" {
		return true
	}
	pw := trimRunes(candidate, maxChannelPasswordRunes)
	if pw == "" {
		return false
	}
	parts := strings.Split(storedHash, "$")
	if len(parts) != 4 || parts[0] != "pbkdf2" {
		return false
	}
	salt, err := hex.DecodeString(parts[2])
	if err != nil || len(salt) == 0 {
		return false
	}
	expected, err := hex.DecodeString(parts[3])
	if err != nil || len(expected) == 0 {
		return false
	}
	actual := pbkdf2.Key([]byte(pw), salt, channelPwdPbkdf2Iters, len(expected), sha256.New)
	return subtle.ConstantTimeCompare(actual, expected) == 1
}

func channelUnlockMapKey(guildID, channelID string) string {
	return strings.TrimSpace(guildID) + ":" + strings.TrimSpace(channelID)
}

func channelUnlockRedisKey(guildID, channelID string) string {
	return "om:guild:ch_unlock:" + strings.TrimSpace(guildID) + ":" + strings.TrimSpace(channelID)
}

func (s *Service) storeChannelUnlockInMemoryLocked(mk, userID, passwordHash string) {
	if s.channelUnlocks == nil {
		s.channelUnlocks = make(map[string]map[string]string)
	}
	users := s.channelUnlocks[mk]
	if users == nil {
		if len(s.channelUnlocks) >= maxChannelUnlockChannels {
			for k := range s.channelUnlocks {
				delete(s.channelUnlocks, k)
				break
			}
		}
		users = make(map[string]string)
		s.channelUnlocks[mk] = users
	}
	if _, exists := users[userID]; !exists && len(users) >= maxChannelUnlockUsersPerChannel {
		for u := range users {
			delete(users, u)
			break
		}
	}
	users[userID] = passwordHash
}

func (s *Service) recordChannelPasswordUnlocked(ctx context.Context, guildID, channelID, userID, passwordHash string) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	userID = strings.TrimSpace(userID)
	passwordHash = strings.TrimSpace(passwordHash)
	if guildID == "" || channelID == "" || userID == "" || passwordHash == "" {
		return
	}
	mk := channelUnlockMapKey(guildID, channelID)
	s.unlockMu.Lock()
	s.storeChannelUnlockInMemoryLocked(mk, userID, passwordHash)
	s.unlockMu.Unlock()

	if s.rdb != nil {
		rk := channelUnlockRedisKey(guildID, channelID)
		_ = s.rdb.HSet(ctx, rk, userID, passwordHash).Err()
		_ = s.rdb.Expire(ctx, rk, channelUnlockTTL).Err()
	}
}

func (s *Service) hasChannelPasswordUnlocked(ctx context.Context, guildID, channelID, userID, passwordHash string) bool {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	userID = strings.TrimSpace(userID)
	passwordHash = strings.TrimSpace(passwordHash)
	if guildID == "" || channelID == "" || userID == "" || passwordHash == "" {
		return false
	}
	if s.rdb != nil {
		rk := channelUnlockRedisKey(guildID, channelID)
		val, err := s.rdb.HGet(ctx, rk, userID).Result()
		if err == nil {
			matched := subtle.ConstantTimeCompare([]byte(val), []byte(passwordHash)) == 1
			if matched {
				mk := channelUnlockMapKey(guildID, channelID)
				s.unlockMu.Lock()
				s.storeChannelUnlockInMemoryLocked(mk, userID, passwordHash)
				s.unlockMu.Unlock()
			}
			return matched
		}
		if errors.Is(err, goredis.Nil) {
			return false
		}
	}
	mk := channelUnlockMapKey(guildID, channelID)
	s.unlockMu.RLock()
	stored := ""
	if m := s.channelUnlocks[mk]; m != nil {
		stored = m[userID]
	}
	s.unlockMu.RUnlock()
	return stored != "" && subtle.ConstantTimeCompare([]byte(stored), []byte(passwordHash)) == 1
}

func (s *Service) clearChannelPasswordUnlocks(ctx context.Context, guildID, channelID string) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	if guildID == "" || channelID == "" {
		return
	}
	mk := channelUnlockMapKey(guildID, channelID)
	s.unlockMu.Lock()
	delete(s.channelUnlocks, mk)
	s.unlockMu.Unlock()
	if s.rdb != nil {
		_ = s.rdb.Del(ctx, channelUnlockRedisKey(guildID, channelID)).Err()
	}
}

func (s *Service) clearUserGuildPasswordUnlocks(ctx context.Context, guildID, userID string) {
	guildID = strings.TrimSpace(guildID)
	userID = strings.TrimSpace(userID)
	if guildID == "" || userID == "" {
		return
	}
	prefix := guildID + ":"
	s.unlockMu.Lock()
	for mk, users := range s.channelUnlocks {
		if strings.HasPrefix(mk, prefix) && users != nil {
			delete(users, userID)
			if len(users) == 0 {
				delete(s.channelUnlocks, mk)
			}
		}
	}
	s.unlockMu.Unlock()
	if s.rdb != nil && s.guilds != nil {
		if channels, err := s.guilds.ListChannels(ctx, guildID); err == nil {
			for _, ch := range channels {
				if ch != nil && strings.TrimSpace(ch.PasswordHash) != "" {
					_ = s.rdb.HDel(ctx, channelUnlockRedisKey(guildID, ch.ChannelID), userID).Err()
				}
			}
		}
	}
}

func isChannelPubliclyViewableToAllMembers(roles []*model.GuildRole, parentCat, ch *model.GuildChannel) bool {
	if len(roles) == 0 {
		return false
	}
	var defaultMemberRole *model.GuildRole
	for _, r := range roles {
		if r == nil {
			continue
		}
		if !hasPerm(legacyExpandedRolePerms(r), model.PermViewChannel) {
			return false
		}
		if r.Key == model.RoleKeyMember {
			defaultMemberRole = r
		}
	}
	if defaultMemberRole == nil {
		return false
	}
	eff := legacyExpandedRolePerms(defaultMemberRole)
	if parentCat != nil {
		eff = applyChannelOverwritesToPerms(eff, nil, "", parentCat.Overwrites)
	}
	if ch != nil {
		eff = applyChannelOverwritesToPerms(eff, nil, "", ch.Overwrites)
	}
	if !hasPerm(eff, model.PermViewChannel) {
		return false
	}
	hasRestrictedDeny := func(overwrites []model.ChannelPermOverwrite) bool {
		for _, ov := range overwrites {
			if (ov.TargetType == model.ChannelOverwriteTargetRole || ov.TargetType == model.ChannelOverwriteTargetMember) &&
				(ov.Deny&model.PermViewChannel) != 0 {
				return true
			}
		}
		return false
	}
	if parentCat != nil && hasRestrictedDeny(parentCat.Overwrites) {
		return false
	}
	if ch != nil && hasRestrictedDeny(ch.Overwrites) {
		return false
	}
	return true
}

func legacyExpandedRolePerms(r *model.GuildRole) int64 {
	if r == nil {
		return 0
	}
	perms := r.Permissions
	if r.IsSystem && perms > 0 && perms < (1<<12) {
		perms |= model.PermExtendedMemberDefaults
		switch r.Key {
		case model.RoleKeyAdmin:
			perms = model.PermAll
		case model.RoleKeyTextAdmin:
			perms |= model.PermMentionEveryone
		case model.RoleKeyVoiceAdmin:
			perms |= model.PermServerDeafenMembers | model.PermServerMuteMembers
		}
	}
	return perms
}

func computeMemberRoleState(
	guild *model.Guild,
	member *model.GuildMember,
	roles []*model.GuildRole,
) (myRoleIDs []string, effectivePerms int64, badgeName string, roleColor string) {
	roleByID := make(map[string]*model.GuildRole, len(roles))
	var defaultMemberRole *model.GuildRole
	for _, r := range roles {
		if r == nil {
			continue
		}
		roleByID[r.RoleID] = r
		if r.Key == model.RoleKeyMember {
			defaultMemberRole = r
		}
	}

	myRoleIDs = make([]string, 0)
	var highestPos int32 = -1
	if member != nil {
		for _, rid := range member.RoleIDs {
			r, ok := roleByID[rid]
			if !ok {
				continue
			}
			myRoleIDs = append(myRoleIDs, rid)
			effectivePerms |= legacyExpandedRolePerms(r)
			if r.Position > highestPos {
				highestPos = r.Position
				badgeName = r.Name
				roleColor = r.ColorHex
			}
		}
	}
	if len(myRoleIDs) == 0 && defaultMemberRole != nil {
		myRoleIDs = append(myRoleIDs, defaultMemberRole.RoleID)
		effectivePerms |= legacyExpandedRolePerms(defaultMemberRole)
		badgeName = defaultMemberRole.Name
		roleColor = defaultMemberRole.ColorHex
	}
	if (guild != nil && member != nil && guild.OwnerUserID == member.UserID) || (effectivePerms&model.PermAdministrator) != 0 {
		effectivePerms = model.PermAll
	}
	if roleColor == "" {
		roleColor = "#94A3B8"
	}
	return myRoleIDs, effectivePerms, badgeName, roleColor
}

func applyChannelOverwritesToPerms(
	perms int64,
	myRoleIDSet map[string]struct{},
	userID string,
	overwrites []model.ChannelPermOverwrite,
) int64 {
	if len(overwrites) == 0 {
		return perms
	}
	for _, ov := range overwrites {
		if ov.TargetType == model.ChannelOverwriteTargetEveryone {
			perms = (perms &^ ov.Deny) | (ov.Allow &^ model.PermAdministrator)
		}
	}
	var roleAllow, roleDeny int64
	for _, ov := range overwrites {
		if ov.TargetType == model.ChannelOverwriteTargetRole {
			if _, has := myRoleIDSet[ov.TargetID]; has {
				roleAllow |= ov.Allow &^ model.PermAdministrator
				roleDeny |= ov.Deny
			}
		}
	}
	perms = (perms &^ roleDeny) | roleAllow
	if userID != "" {
		for _, ov := range overwrites {
			if ov.TargetType == model.ChannelOverwriteTargetMember && ov.TargetID == userID {
				perms = (perms &^ ov.Deny) | (ov.Allow &^ model.PermAdministrator)
			}
		}
	}
	return perms &^ model.PermAdministrator
}

func computeChannelEffectivePerms(
	guild *model.Guild,
	member *model.GuildMember,
	roles []*model.GuildRole,
	parentCat *model.GuildChannel,
	ch *model.GuildChannel,
) int64 {
	myRoleIDs, basePerms, _, _ := computeMemberRoleState(guild, member, roles)
	if (guild != nil && member != nil && guild.OwnerUserID == member.UserID) || (basePerms&model.PermAdministrator) != 0 {
		return model.PermAll
	}
	roleSet := make(map[string]struct{}, len(myRoleIDs))
	for _, rid := range myRoleIDs {
		roleSet[rid] = struct{}{}
	}
	uid := ""
	if member != nil {
		uid = member.UserID
	}
	eff := basePerms
	if parentCat != nil {
		eff = applyChannelOverwritesToPerms(eff, roleSet, uid, parentCat.Overwrites)
	}
	if ch != nil {
		eff = applyChannelOverwritesToPerms(eff, roleSet, uid, ch.Overwrites)
	}
	return eff
}

func (s *Service) loadParentCategoryBestEffort(ctx context.Context, guildID string, ch *model.GuildChannel) *model.GuildChannel {
	if ch == nil || strings.TrimSpace(ch.ParentID) == "" {
		return nil
	}
	parent, err := s.guilds.GetChannel(ctx, guildID, ch.ParentID)
	if err != nil || parent == nil || parent.Kind != model.ChannelKindCategory {
		return nil
	}
	return parent
}

func (s *Service) sanitizeChannelOverwrites(
	ctx context.Context,
	guildID string,
	roles []*model.GuildRole,
	raw []dto.ChannelPermOverwriteDto,
) ([]model.ChannelPermOverwrite, error) {
	if len(raw) == 0 {
		return []model.ChannelPermOverwrite{}, nil
	}
	roleIDs := make(map[string]struct{}, len(roles))
	for _, r := range roles {
		if r != nil {
			roleIDs[r.RoleID] = struct{}{}
		}
	}
	seen := make(map[string]int, len(raw))
	out := make([]model.ChannelPermOverwrite, 0, len(raw))
	validMask := model.PermAll &^ model.PermAdministrator
	for _, item := range raw {
		tt := strings.ToLower(strings.TrimSpace(item.TargetType))
		tid := strings.TrimSpace(item.TargetID)
		switch tt {
		case model.ChannelOverwriteTargetEveryone:
			tid = model.ChannelOverwriteTargetEveryone
		case model.ChannelOverwriteTargetRole:
			if _, ok := roleIDs[tid]; !ok {
				return nil, errs.ErrArgs.WrapMsg("unknown roleId in channel overwrites", "roleId", tid)
			}
		case model.ChannelOverwriteTargetMember:
			if tid == "" {
				return nil, errs.ErrArgs.WrapMsg("member targetId is required in channel overwrites")
			}
			mem, err := s.guilds.GetMember(ctx, guildID, tid)
			if err != nil {
				return nil, err
			}
			if mem == nil {
				return nil, errs.ErrArgs.WrapMsg("target user is not a member of this guild", "userId", tid)
			}
		default:
			return nil, errs.ErrArgs.WrapMsg("invalid overwrite targetType", "targetType", tt)
		}
		allow := item.Allow & validMask
		deny := (item.Deny & validMask) &^ allow
		key := tt + ":" + tid
		if allow == 0 && deny == 0 {
			if idx, exists := seen[key]; exists {
				out[idx].Allow = 0
				out[idx].Deny = 0
			}
			continue
		}
		ov := model.ChannelPermOverwrite{
			TargetType: tt,
			TargetID:   tid,
			Allow:      allow,
			Deny:       deny,
		}
		if idx, exists := seen[key]; exists {
			out[idx] = ov
		} else {
			seen[key] = len(out)
			out = append(out, ov)
		}
	}
	filtered := out[:0]
	for _, ov := range out {
		if ov.Allow != 0 || ov.Deny != 0 {
			filtered = append(filtered, ov)
		}
	}
	return filtered, nil
}

func highestMemberRolePosition(member *model.GuildMember, roles []*model.GuildRole) int32 {
	roleByID := make(map[string]*model.GuildRole, len(roles))
	var defaultPos int32 = 10
	for _, r := range roles {
		if r == nil {
			continue
		}
		roleByID[r.RoleID] = r
		if r.Key == model.RoleKeyMember {
			defaultPos = r.Position
		}
	}
	var highest int32 = -1
	if member != nil {
		for _, rid := range member.RoleIDs {
			if r, ok := roleByID[rid]; ok && r.Position > highest {
				highest = r.Position
			}
		}
	}
	if highest < 0 {
		return defaultPos
	}
	return highest
}

func toVoiceStateDTO(st model.VoiceMemberState) dto.VoiceMemberStateDto {
	return dto.VoiceMemberStateDto{
		GuildID:       st.GuildID,
		ChannelID:     st.ChannelID,
		UserID:        st.UserID,
		Nickname:      st.Nickname,
		AvatarColor:   st.AvatarColor,
		RoleBadge:     st.RoleBadge,
		SelfMuted:     st.SelfMuted,
		SelfDeafened:  st.SelfDeafened,
		ServerMuted:   st.ServerMuted,
		ScreenSharing: st.ScreenSharing,
		ShareTitle:    st.ShareTitle,
		CameraOn:      st.CameraOn,
		JoinedAtMs:    st.JoinedAtMs,
	}
}

func toChannelDTO(ch *model.GuildChannel, pref *model.GuildChannelPref) dto.GuildChannelDto {
	var (
		muteUntilMs int64
		followed    bool
		collapsed   = ch.DefaultCollapsed
		lastReadSeq int64
	)
	if pref != nil {
		muteUntilMs = pref.MuteUntilMs
		followed = pref.Followed
		if pref.HasCollapsedPref {
			collapsed = pref.Collapsed
		}
		lastReadSeq = pref.LastReadSeq
	}
	var unread int64
	if ch.Kind != model.ChannelKindCategory && ch.LastMsgSeq > lastReadSeq {
		unread = ch.LastMsgSeq - lastReadSeq
	}
	overwrites := make([]dto.ChannelPermOverwriteDto, 0, len(ch.Overwrites))
	for _, ov := range ch.Overwrites {
		overwrites = append(overwrites, dto.ChannelPermOverwriteDto{
			TargetType: ov.TargetType,
			TargetID:   ov.TargetID,
			Allow:      ov.Allow,
			Deny:       ov.Deny,
		})
	}
	return dto.GuildChannelDto{
		ChannelID:           ch.ChannelID,
		GuildID:             ch.GuildID,
		ParentID:            ch.ParentID,
		Kind:                ch.Kind,
		Name:                ch.Name,
		Topic:               ch.Topic,
		Position:            ch.Position,
		UserLimit:           ch.UserLimit,
		BitrateKbps:         ch.BitrateKbps,
		DefaultCollapsed:    ch.DefaultCollapsed,
		ExposeVoicePresence: ch.ExposeVoicePresence,
		Locked:              strings.TrimSpace(ch.PasswordHash) != "",
		Overwrites:       overwrites,
		LastMsgSeq:       ch.LastMsgSeq,
		LastMsgPreview:   ch.LastMsgPreview,
		LastMsgAtMs:      ch.LastMsgAtMs,
		UnreadCount:      unread,
		MuteUntilMs:      muteUntilMs,
		Followed:         followed,
		Collapsed:        collapsed,
		LastReadSeq:      lastReadSeq,
	}
}

func (s *Service) buildGuildSnapshot(
	ctx context.Context,
	guild *model.Guild,
	member *model.GuildMember,
	viewerUserID string,
) (dto.GuildSnapshot, error) {
	roles, err := s.guilds.ListRoles(ctx, guild.GuildID)
	if err != nil {
		return dto.GuildSnapshot{}, err
	}
	channels, err := s.guilds.ListChannels(ctx, guild.GuildID)
	if err != nil {
		return dto.GuildSnapshot{}, err
	}
	guildPref, err := s.guilds.GetGuildPref(ctx, guild.GuildID, viewerUserID)
	if err != nil {
		return dto.GuildSnapshot{}, err
	}
	chanPrefs, err := s.guilds.ListUserChannelPrefs(ctx, guild.GuildID, viewerUserID)
	if err != nil {
		return dto.GuildSnapshot{}, err
	}
	voiceRaw, err := s.voice.ListGuildVoiceStates(ctx, guild.GuildID)
	if err != nil {
		return dto.GuildSnapshot{}, err
	}

	roleDTOs := toRoleDTOs(roles)

	myRoleIDs, myPerms, _, _ := computeMemberRoleState(guild, member, roles)
	catByID := make(map[string]*model.GuildChannel, len(channels))
	for _, ch := range channels {
		if ch != nil && ch.Kind == model.ChannelKindCategory {
			catByID[ch.ChannelID] = ch
		}
	}

	viewerActiveVoiceChannel := ""
	for _, st := range voiceRaw {
		if st.UserID == viewerUserID {
			viewerActiveVoiceChannel = st.ChannelID
			break
		}
	}

	var totalUnread int64
	channelDTOs := make([]dto.GuildChannelDto, 0, len(channels))
	visibleVoiceChannelIDs := make(map[string]bool, len(channels))
	for _, ch := range channels {
		if ch == nil {
			continue
		}
		var parentCat *model.GuildChannel
		if ch.ParentID != "" {
			parentCat = catByID[ch.ParentID]
		}
		effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
		canManage := requireChannelManagePermission(effPerms, ch.Kind) == nil || hasPerm(effPerms, model.PermManageRoles)
		if !hasPerm(effPerms, model.PermViewChannel) && !canManage {
			if ch.Kind == model.ChannelKindVoice && ch.ExposeVoicePresence {
				cDTO := toChannelDTO(ch, chanPrefs[ch.ChannelID])
				cDTO.Topic = ""
				cDTO.Overwrites = []dto.ChannelPermOverwriteDto{}
				cDTO.LastMsgPreview = ""
				cDTO.UnreadCount = 0
				channelDTOs = append(channelDTOs, cDTO)
				visibleVoiceChannelIDs[ch.ChannelID] = true
			}
			continue
		}
		if ch.Kind == model.ChannelKindVoice {
			visibleVoiceChannelIDs[ch.ChannelID] = true
		}
		cDTO := toChannelDTO(ch, chanPrefs[ch.ChannelID])
		if strings.TrimSpace(ch.PasswordHash) != "" {
			canBypassLock := guild.OwnerUserID == viewerUserID ||
				hasPerm(myPerms, model.PermAdministrator) ||
				(ch.Kind == model.ChannelKindText && hasPerm(effPerms, model.PermManageTextChannels)) ||
				(ch.Kind == model.ChannelKindVoice && (hasPerm(effPerms, model.PermManageVoiceChannels) || viewerActiveVoiceChannel == ch.ChannelID))
			if !canBypassLock && !s.hasChannelPasswordUnlocked(ctx, guild.GuildID, ch.ChannelID, viewerUserID, ch.PasswordHash) {
				cDTO.LastMsgPreview = ""
				cDTO.UnreadCount = 0
			}
		}
		totalUnread += cDTO.UnreadCount
		channelDTOs = append(channelDTOs, cDTO)
	}

	voiceDTOs := make([]dto.VoiceMemberStateDto, 0, len(voiceRaw))
	for _, st := range voiceRaw {
		if !visibleVoiceChannelIDs[st.ChannelID] {
			continue
		}
		voiceDTOs = append(voiceDTOs, toVoiceStateDTO(st))
	}

	allowDMs := true
	var muteUntilMs int64
	var suppressEveryone bool
	var myNickname string
	if guildPref != nil {
		muteUntilMs = guildPref.MuteUntilMs
		allowDMs = guildPref.AllowDirectMessages
		suppressEveryone = guildPref.SuppressEveryone
		myNickname = guildPref.Nickname
	}

	visibleInviteCode := guild.InviteCode
	if guild.InviteOnly &&
		guild.OwnerUserID != viewerUserID &&
		!hasPerm(myPerms, model.PermAdministrator) &&
		!hasPerm(myPerms, model.PermCreateInvite) {
		visibleInviteCode = ""
	}

	return dto.GuildSnapshot{
		GuildID:             guild.GuildID,
		Name:                guild.Name,
		IconText:            guild.IconText,
		IconColor:           guild.IconColor,
		IconURL:             urlguard.SanitizeAvatarURL(guild.IconURL),
		Description:         guild.Description,
		OwnerUserID:         guild.OwnerUserID,
		TemplateKey:         guild.TemplateKey,
		RegionTag:           guild.RegionTag,
		InviteCode:          visibleInviteCode,
		InviteOnly:          guild.InviteOnly,
		MyNickname:          myNickname,
		MuteUntilMs:         muteUntilMs,
		AllowDirectMessages: allowDMs,
		SuppressEveryone:    suppressEveryone,
		UnreadCount:         totalUnread,
		Roles:               roleDTOs,
		MyRoleIDs:           myRoleIDs,
		MyPermissions:       myPerms,
		Channels:            channelDTOs,
		VoiceStates:         voiceDTOs,
	}, nil
}

func (s *Service) requireGuildAndMember(
	ctx context.Context,
	guildID, userID string,
) (*model.Guild, *model.GuildMember, []*model.GuildRole, int64, string, string, error) {
	guildID = strings.TrimSpace(guildID)
	userID = strings.TrimSpace(userID)
	if guildID == "" || userID == "" {
		return nil, nil, nil, 0, "", "", errs.ErrArgs.WrapMsg("guildId is required")
	}
	guild, err := s.guilds.GetGuild(ctx, guildID)
	if err != nil {
		return nil, nil, nil, 0, "", "", err
	}
	member, err := s.guilds.GetMember(ctx, guildID, userID)
	if err != nil {
		return nil, nil, nil, 0, "", "", err
	}
	if member == nil {
		return nil, nil, nil, 0, "", "", errs.ErrGuildPermissionDenied.WrapMsg("not a member of this guild")
	}
	roles, err := s.guilds.ListRoles(ctx, guildID)
	if err != nil {
		return nil, nil, nil, 0, "", "", err
	}
	_, perms, badge, color := computeMemberRoleState(guild, member, roles)
	return guild, member, roles, perms, badge, color, nil
}

func (s *Service) lookupUserNickname(ctx context.Context, userID string) (nickname string, account string) {
	userID = strings.TrimSpace(userID)
	if s.users != nil && userID != "" {
		if users, err := s.users.FindByUserIDs(ctx, []string{userID}); err == nil && len(users) > 0 && users[0] != nil {
			nick := strings.TrimSpace(users[0].Nickname)
			if nick == "" {
				nick = userID
			}
			return nick, users[0].Account
		}
	}
	return userID, ""
}

func (s *Service) lookupUserAvatars(ctx context.Context, userIDs []string) map[string]string {
	out := make(map[string]string)
	if s.users == nil || len(userIDs) == 0 {
		return out
	}
	seen := make(map[string]struct{}, len(userIDs))
	unique := make([]string, 0, len(userIDs))
	for _, raw := range userIDs {
		uid := strings.TrimSpace(raw)
		if uid == "" {
			continue
		}
		if _, dup := seen[uid]; dup {
			continue
		}
		seen[uid] = struct{}{}
		unique = append(unique, uid)
	}
	if len(unique) == 0 {
		return out
	}
	users, err := s.users.FindByUserIDs(ctx, unique)
	if err != nil {
		return out
	}
	for _, u := range users {
		if u != nil && u.UserID != "" {
			out[u.UserID] = urlguard.SanitizeAvatarURL(u.AvatarURL)
		}
	}
	return out
}

func (s *Service) lookupGuildMemberNickname(ctx context.Context, guildID, userID string) (nickname string, account string) {
	nick, acc := s.lookupUserNickname(ctx, userID)
	if guildID != "" && userID != "" {
		if pref, err := s.guilds.GetGuildPref(ctx, guildID, userID); err == nil && pref != nil {
			if custom := strings.TrimSpace(pref.Nickname); custom != "" {
				return custom, acc
			}
		}
	}
	return nick, acc
}

func (s *Service) publishDurableToAllGuildMembers(ctx context.Context, guildID, eventType string, payload any) {
	if s.eventHub == nil || guildID == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	members, err := s.guilds.ListGuildMembers(ctx, guildID)
	if err != nil {
		return
	}
	userIDs := make([]string, 0, len(members))
	for _, m := range members {
		if m != nil && m.UserID != "" {
			userIDs = append(userIDs, m.UserID)
		}
	}
	if len(userIDs) == 0 {
		return
	}
	if len(userIDs) <= 16 {
		for _, uid := range userIDs {
			_, _ = s.eventHub.PublishDurableEvent(ctx, uid, eventType, payload)
		}
		return
	}
	const workerCount = 8
	ch := make(chan string, len(userIDs))
	for _, uid := range userIDs {
		ch <- uid
	}
	close(ch)
	var wg sync.WaitGroup
	wg.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go func() {
			defer wg.Done()
			for uid := range ch {
				_, _ = s.eventHub.PublishDurableEvent(ctx, uid, eventType, payload)
			}
		}()
	}
	wg.Wait()
}

func (s *Service) publishChannelStructureEvent(
	ctx context.Context,
	guild *model.Guild,
	roles []*model.GuildRole,
	parentCat *model.GuildChannel,
	ch *model.GuildChannel,
	action string,
) {
	if s.eventHub == nil || guild == nil || ch == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	publicDTO := toChannelDTO(ch, nil)
	if strings.TrimSpace(ch.PasswordHash) != "" {
		publicDTO.LastMsgPreview = ""
		publicDTO.UnreadCount = 0
	}
	fullPayload := map[string]any{
		"guildId":   guild.GuildID,
		"action":    action,
		"channelId": ch.ChannelID,
		"channel":   publicDTO,
	}
	if isChannelPubliclyViewableToAllMembers(roles, parentCat, ch) {
		s.publishDurableToAllGuildMembers(ctx, guild.GuildID, events.TypeGuildStructureUpdated, fullPayload)
		return
	}
	members, err := s.guilds.ListGuildMembers(ctx, guild.GuildID)
	if err != nil {
		return
	}
	exposedVoiceDTO := publicDTO
	exposedVoiceDTO.Topic = ""
	exposedVoiceDTO.Overwrites = []dto.ChannelPermOverwriteDto{}
	exposedVoiceDTO.LastMsgPreview = ""
	exposedVoiceDTO.UnreadCount = 0
	exposedPayload := map[string]any{
		"guildId":   guild.GuildID,
		"action":    action,
		"channelId": ch.ChannelID,
		"channel":   exposedVoiceDTO,
	}
	revokedPayload := map[string]any{
		"guildId":   guild.GuildID,
		"action":    "channel_deleted",
		"channelId": ch.ChannelID,
	}
	for _, m := range members {
		if m == nil || strings.TrimSpace(m.UserID) == "" {
			continue
		}
		effPerms := computeChannelEffectivePerms(guild, m, roles, parentCat, ch)
		canManage := guild.OwnerUserID == m.UserID ||
			requireChannelManagePermission(effPerms, ch.Kind) == nil ||
			hasPerm(effPerms, model.PermManageRoles)
		if hasPerm(effPerms, model.PermViewChannel) || canManage {
			_, _ = s.eventHub.PublishDurableEvent(ctx, m.UserID, events.TypeGuildStructureUpdated, fullPayload)
		} else if ch.Kind == model.ChannelKindVoice && ch.ExposeVoicePresence {
			_, _ = s.eventHub.PublishDurableEvent(ctx, m.UserID, events.TypeGuildStructureUpdated, exposedPayload)
		} else if action == "channel_updated" {
			_, _ = s.eventHub.PublishDurableEvent(ctx, m.UserID, events.TypeGuildStructureUpdated, revokedPayload)
		}
	}
}

// ListJoinedGuilds handles POST /guild/list_joined.
func (s *Service) ListJoinedGuilds(ctx context.Context, req *dto.ListJoinedGuildsReq) (*dto.ListJoinedGuildsResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("operator userId is required")
	}
	memberships, err := s.guilds.ListUserGuildMemberships(ctx, userID)
	if err != nil {
		return nil, err
	}
	if len(memberships) == 0 {
		return &dto.ListJoinedGuildsResp{Guilds: []dto.GuildSnapshot{}}, nil
	}
	guildIDs := make([]string, 0, len(memberships))
	for _, m := range memberships {
		if m != nil && m.GuildID != "" {
			guildIDs = append(guildIDs, m.GuildID)
		}
	}
	guilds, err := s.guilds.GetGuildsByIDs(ctx, guildIDs)
	if err != nil {
		return nil, err
	}
	guildByID := make(map[string]*model.Guild, len(guilds))
	for _, g := range guilds {
		if g != nil {
			guildByID[g.GuildID] = g
		}
	}

	type snapshotTarget struct {
		guild  *model.Guild
		member *model.GuildMember
	}
	targets := make([]snapshotTarget, 0, len(memberships))
	for _, m := range memberships {
		if m == nil {
			continue
		}
		g := guildByID[m.GuildID]
		if g == nil {
			continue
		}
		targets = append(targets, snapshotTarget{guild: g, member: m})
	}
	if len(targets) == 0 {
		return &dto.ListJoinedGuildsResp{Guilds: []dto.GuildSnapshot{}}, nil
	}
	if len(targets) == 1 {
		snap, sErr := s.buildGuildSnapshot(ctx, targets[0].guild, targets[0].member, userID)
		if sErr != nil {
			return nil, sErr
		}
		return &dto.ListJoinedGuildsResp{Guilds: []dto.GuildSnapshot{snap}}, nil
	}

	out := make([]dto.GuildSnapshot, len(targets))
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(8)
	for i, tgt := range targets {
		idx := i
		target := tgt
		eg.Go(func() error {
			snap, sErr := s.buildGuildSnapshot(egCtx, target.guild, target.member, userID)
			if sErr != nil {
				return sErr
			}
			out[idx] = snap
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	return &dto.ListJoinedGuildsResp{Guilds: out}, nil
}

// CreateGuild handles POST /guild/create.
func (s *Service) CreateGuild(ctx context.Context, req *dto.CreateGuildReq) (*dto.CreateGuildResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	ownerID := strings.TrimSpace(req.OperatorUserID)
	name := trimRunes(req.Name, maxGuildNameRunes)
	if ownerID == "" || name == "" {
		return nil, errs.ErrArgs.WrapMsg("guild name is required")
	}
	iconText := trimRunes(req.IconText, 4)
	if iconText == "" {
		runes := []rune(name)
		iconText = string(runes[:1])
	}
	iconColor := strings.TrimSpace(req.IconColor)
	if iconColor == "" {
		iconColor = defaultGuildColorHex
	}
	iconURL := strings.TrimSpace(req.IconURL)
	if iconURL != "" {
		if err := urlguard.ValidateAvatarURL(iconURL); err != nil {
			return nil, errs.ErrArgs.WrapMsg(err.Error())
		}
	}
	regionTag := trimRunes(req.RegionTag, 32)
	if regionTag == "" {
		regionTag = "auto"
	}
	tplSpec := model.ResolveGuildTemplateSpec(req.TemplateKey)

	guildID, err := s.allocateGuildID(ctx)
	if err != nil {
		return nil, err
	}
	inviteCode, err := s.allocateInviteCode(ctx)
	if err != nil {
		return nil, err
	}
	nowMs := time.Now().UnixMilli()

	guild := &model.Guild{
		GuildID:     guildID,
		Name:        name,
		IconText:    iconText,
		IconColor:   iconColor,
		IconURL:     iconURL,
		OwnerUserID: ownerID,
		TemplateKey: tplSpec.Key,
		RegionTag:   regionTag,
		InviteCode:  inviteCode,
		InviteOnly:  req.InviteOnly,
		CreatedAtMs: nowMs,
		UpdatedAtMs: nowMs,
	}

	roleSpecs := model.DefaultSystemRoleSpecs()
	roles := make([]*model.GuildRole, 0, len(roleSpecs))
	var adminRoleID string
	for _, rs := range roleSpecs {
		rid := newPrefixedID("role_")
		if rs.Key == model.RoleKeyAdmin {
			adminRoleID = rid
		}
		roles = append(roles, &model.GuildRole{
			RoleID:      rid,
			GuildID:     guildID,
			Key:         rs.Key,
			Name:        rs.Name,
			ColorHex:    rs.ColorHex,
			Permissions: rs.Permissions,
			Position:    rs.Position,
			IsSystem:    true,
			CreatedAtMs: nowMs,
		})
	}

	var channels []*model.GuildChannel
	var pos int32 = 10
	var defaultChannelID string

	textCatID := newPrefixedID("ch_")
	channels = append(channels, &model.GuildChannel{
		ChannelID:   textCatID,
		GuildID:     guildID,
		ParentID:    "",
		Kind:        model.ChannelKindCategory,
		Name:        "文字频道",
		Position:    pos,
		CreatedAtMs: nowMs,
		UpdatedAtMs: nowMs,
	})
	pos += 10
	for _, tc := range tplSpec.TextChannels {
		cid := newPrefixedID("ch_")
		if defaultChannelID == "" {
			defaultChannelID = cid
		}
		channels = append(channels, &model.GuildChannel{
			ChannelID:   cid,
			GuildID:     guildID,
			ParentID:    textCatID,
			Kind:        model.ChannelKindText,
			Name:        tc.Name,
			Position:    pos,
			CreatedAtMs: nowMs,
			UpdatedAtMs: nowMs,
		})
		pos += 10
	}

	voiceCatID := newPrefixedID("ch_")
	channels = append(channels, &model.GuildChannel{
		ChannelID:   voiceCatID,
		GuildID:     guildID,
		ParentID:    "",
		Kind:        model.ChannelKindCategory,
		Name:        "语音频道",
		Position:    pos,
		CreatedAtMs: nowMs,
		UpdatedAtMs: nowMs,
	})
	pos += 10
	for _, vc := range tplSpec.VoiceChannels {
		cid := newPrefixedID("ch_")
		channels = append(channels, &model.GuildChannel{
			ChannelID:   cid,
			GuildID:     guildID,
			ParentID:    voiceCatID,
			Kind:        model.ChannelKindVoice,
			Name:        vc.Name,
			Position:    pos,
			UserLimit:   vc.UserLimit,
			BitrateKbps: defaultVoiceBitrateKbps,
			CreatedAtMs: nowMs,
			UpdatedAtMs: nowMs,
		})
		pos += 10
	}

	ownerMember := &model.GuildMember{
		GuildID:     guildID,
		UserID:      ownerID,
		RoleIDs:     []string{adminRoleID},
		JoinedAtMs:  nowMs,
		UpdatedAtMs: nowMs,
	}
	invite := &model.GuildInvite{
		InviteCode:    inviteCode,
		GuildID:       guildID,
		ChannelID:     defaultChannelID,
		CreatorUserID: ownerID,
		CreatedAtMs:   nowMs,
	}

	if err := s.guilds.CreateGuildBundle(ctx, guild, roles, channels, ownerMember, invite); err != nil {
		return nil, err
	}
	_ = s.guilds.UpsertGuildPref(ctx, &model.GuildMemberPref{
		GuildID:             guildID,
		UserID:              ownerID,
		AllowDirectMessages: true,
		UpdatedAtMs:         nowMs,
	})

	snap, err := s.buildGuildSnapshot(ctx, guild, ownerMember, ownerID)
	if err != nil {
		return nil, err
	}
	if s.eventHub != nil {
		_, _ = s.eventHub.PublishDurableEvent(ctx, ownerID, events.TypeGuildJoined, map[string]any{
			"guildId": guildID,
			"userId":  ownerID,
			"guild":   snap,
		})
	}
	return &dto.CreateGuildResp{Guild: snap}, nil
}

// JoinByInvite handles POST /guild/join_by_invite (accepting either an inviteCode or an 8-digit guildId).
func (s *Service) JoinByInvite(ctx context.Context, req *dto.JoinGuildByInviteReq) (*dto.JoinGuildByInviteResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	code := strings.TrimSpace(req.CodeOrGuildID)
	if userID == "" || code == "" {
		return nil, errs.ErrArgs.WrapMsg("codeOrGuildId is required")
	}

	var guild *model.Guild
	var rejectedInviteOnly bool
	if isEightDigitNumeric(code) {
		if g, err := s.guilds.GetGuild(ctx, code); err == nil && g != nil {
			if g.InviteOnly {
				rejectedInviteOnly = true
			} else {
				guild = g
			}
		} else if err != nil && !errs.IsCode(err, errs.GuildNotFoundError) {
			return nil, err
		}
	}
	if guild == nil {
		inv, err := s.guilds.GetInviteByCode(ctx, code)
		if err != nil {
			if !errs.IsCode(err, errs.GuildInviteInvalidError) {
				return nil, err
			}
			g, gErr := s.guilds.GetGuildByDefaultInviteCode(ctx, code)
			if gErr != nil {
				if rejectedInviteOnly && errs.IsCode(gErr, errs.GuildInviteInvalidError) {
					return nil, errs.ErrGuildInviteInvalid.WrapMsg("this server requires an invite code to join")
				}
				return nil, gErr
			}
			guild = g
		} else {
			g, gErr := s.guilds.GetGuild(ctx, inv.GuildID)
			if gErr != nil {
				return nil, gErr
			}
			guild = g
		}
	}

	ban, bErr := s.guilds.GetBan(ctx, guild.GuildID, userID)
	if bErr != nil {
		return nil, bErr
	}
	if ban != nil {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("you are banned from this guild")
	}

	existingMember, err := s.guilds.GetMember(ctx, guild.GuildID, userID)
	if err != nil {
		return nil, err
	}
	member := existingMember
	joinedNew := false
	if member == nil {
		roles, rErr := s.guilds.ListRoles(ctx, guild.GuildID)
		if rErr != nil {
			return nil, rErr
		}
		var roleIDs []string
		for _, r := range roles {
			if r != nil && r.Key == model.RoleKeyMember {
				roleIDs = []string{r.RoleID}
				break
			}
		}
		nowMs := time.Now().UnixMilli()
		member = &model.GuildMember{
			GuildID:     guild.GuildID,
			UserID:      userID,
			RoleIDs:     roleIDs,
			JoinedAtMs:  nowMs,
			UpdatedAtMs: nowMs,
		}
		if err := s.guilds.AddMember(ctx, member); err != nil {
			return nil, err
		}
		_ = s.guilds.UpsertGuildPref(ctx, &model.GuildMemberPref{
			GuildID:             guild.GuildID,
			UserID:              userID,
			AllowDirectMessages: true,
			UpdatedAtMs:         nowMs,
		})
		joinedNew = true
	}

	snap, err := s.buildGuildSnapshot(ctx, guild, member, userID)
	if err != nil {
		return nil, err
	}
	if joinedNew && s.eventHub != nil {
		_, _ = s.eventHub.PublishDurableEvent(ctx, userID, events.TypeGuildJoined, map[string]any{
			"guildId": guild.GuildID,
			"userId":  userID,
			"guild":   snap,
		})
	}
	return &dto.JoinGuildByInviteResp{Guild: snap}, nil
}

// LeaveGuild handles POST /guild/leave.
func (s *Service) LeaveGuild(ctx context.Context, req *dto.LeaveGuildReq) (*dto.LeaveGuildResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guildID := strings.TrimSpace(req.GuildID)
	if userID == "" || guildID == "" {
		return nil, errs.ErrArgs.WrapMsg("guildId is required")
	}
	guild, err := s.guilds.GetGuild(ctx, guildID)
	if err != nil {
		return nil, err
	}
	if guild.OwnerUserID == userID {
		return nil, errs.ErrGuildOwnerCannotLeave.WrapMsg("guild owner cannot leave without transferring ownership")
	}
	member, err := s.guilds.GetMember(ctx, guildID, userID)
	if err != nil {
		return nil, err
	}
	if member == nil {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("not a member of this guild")
	}

	s.evictUserFromGuildVoice(ctx, guildID, userID)
	s.clearUserGuildPasswordUnlocks(ctx, guildID, userID)

	if err := s.guilds.RemoveMember(ctx, guildID, userID); err != nil {
		return nil, err
	}
	if s.eventHub != nil {
		_, _ = s.eventHub.PublishDurableEvent(ctx, userID, events.TypeGuildLeft, map[string]any{
			"guildId": guildID,
			"userId":  userID,
		})
	}
	return &dto.LeaveGuildResp{GuildID: guildID}, nil
}

// UpdateGuild handles POST /guild/update.
func (s *Service) UpdateGuild(ctx context.Context, req *dto.UpdateGuildReq) (*dto.UpdateGuildResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, member, _, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	if guild.OwnerUserID != userID && !hasPerm(perms, model.PermAdministrator) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("only guild owner or administrator can update guild")
	}

	updates := map[string]any{
		"updated_at_ms": time.Now().UnixMilli(),
	}
	nextName := guild.Name
	if req.Name != nil {
		name := trimRunes(*req.Name, maxGuildNameRunes)
		if name == "" {
			return nil, errs.ErrArgs.WrapMsg("guild name cannot be empty")
		}
		updates["name"] = name
		nextName = name
	}
	if req.IconText != nil {
		iconText := trimRunes(*req.IconText, 4)
		if iconText == "" {
			iconText = trimRunes(nextName, 2)
		}
		updates["icon_text"] = iconText
	}
	if req.IconColor != nil {
		color := strings.TrimSpace(*req.IconColor)
		if color == "" {
			color = defaultGuildColorHex
		}
		updates["icon_color"] = trimRunes(color, 16)
	}
	if req.IconURL != nil {
		iconURL := strings.TrimSpace(*req.IconURL)
		if iconURL != "" {
			if err := urlguard.ValidateAvatarURL(iconURL); err != nil {
				return nil, errs.ErrArgs.WrapMsg(err.Error())
			}
		}
		updates["icon_url"] = iconURL
	}
	if req.Description != nil {
		updates["description"] = trimRunes(*req.Description, 256)
	}
	if req.RegionTag != nil {
		updates["region_tag"] = trimRunes(*req.RegionTag, 32)
	}
	if req.InviteOnly != nil {
		updates["invite_only"] = *req.InviteOnly
	}

	updated, err := s.guilds.UpdateGuild(ctx, guild.GuildID, updates)
	if err != nil {
		return nil, err
	}
	s.publishDurableToAllGuildMembers(ctx, updated.GuildID, events.TypeGuildStructureUpdated, map[string]any{
		"guildId":     updated.GuildID,
		"action":      "guild_updated",
		"name":        updated.Name,
		"iconText":    updated.IconText,
		"iconColor":   updated.IconColor,
		"iconUrl":     urlguard.SanitizeAvatarURL(updated.IconURL),
		"description": updated.Description,
		"regionTag":   updated.RegionTag,
		"inviteOnly":  updated.InviteOnly,
	})
	snap, err := s.buildGuildSnapshot(ctx, updated, member, userID)
	if err != nil {
		return nil, err
	}
	return &dto.UpdateGuildResp{Guild: snap}, nil
}

// DeleteGuild handles POST /guild/delete (strictly owner-only).
func (s *Service) DeleteGuild(ctx context.Context, req *dto.DeleteGuildReq) (*dto.DeleteGuildResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, _, _, _, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	if guild.OwnerUserID != userID {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("only guild owner can delete guild")
	}

	members, _ := s.guilds.ListGuildMembers(ctx, guild.GuildID)
	channels, _ := s.guilds.ListChannels(ctx, guild.GuildID)
	for _, ch := range channels {
		if ch == nil || ch.Kind != model.ChannelKindVoice {
			continue
		}
		evicted, _ := s.voice.LeaveRoomAll(ctx, guild.GuildID, ch.ChannelID)
		for _, st := range evicted {
			s.removeLiveKitParticipantBestEffort(ctx, guild.GuildID, ch.ChannelID, st.UserID)
		}
		if s.rtc != nil {
			_ = s.rtc.CloseRoom(ctx, model.FormatGuildVoiceRoomName(guild.GuildID, ch.ChannelID))
		}
		for _, st := range evicted {
			s.broadcastVoiceState(ctx, st, true)
		}
	}

	if err := s.guilds.DeleteGuildCascade(ctx, guild.GuildID); err != nil {
		return nil, err
	}
	for _, ch := range channels {
		if ch != nil {
			s.clearChannelPasswordUnlocks(ctx, guild.GuildID, ch.ChannelID)
		}
	}
	if s.eventHub != nil {
		for _, m := range members {
			if m != nil && m.UserID != "" {
				_, _ = s.eventHub.PublishDurableEvent(ctx, m.UserID, events.TypeGuildLeft, map[string]any{
					"guildId": guild.GuildID,
					"userId":  m.UserID,
					"deleted": true,
				})
			}
		}
	}
	return &dto.DeleteGuildResp{GuildID: guild.GuildID}, nil
}

// KickMember handles POST /guild/kick_member.
func (s *Service) KickMember(ctx context.Context, req *dto.KickGuildMemberReq) (*dto.KickGuildMemberResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	opUserID := strings.TrimSpace(req.OperatorUserID)
	targetUserID := strings.TrimSpace(req.TargetUserID)
	if targetUserID == "" {
		return nil, errs.ErrArgs.WrapMsg("targetUserId is required")
	}
	guild, opMember, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, opUserID)
	if err != nil {
		return nil, err
	}
	isOwner := guild.OwnerUserID == opUserID
	if !isOwner && !hasPerm(perms, model.PermAdministrator) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermAdministrator")
	}
	if targetUserID == opUserID || targetUserID == guild.OwnerUserID {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot kick self or guild owner")
	}
	targetMember, err := s.guilds.GetMember(ctx, guild.GuildID, targetUserID)
	if err != nil {
		return nil, err
	}
	if targetMember == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("target user is not a member of this guild")
	}
	if !isOwner && highestMemberRolePosition(opMember, roles) <= highestMemberRolePosition(targetMember, roles) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot kick member with equal or higher role")
	}

	s.evictUserFromGuildVoice(ctx, guild.GuildID, targetUserID)
	s.clearUserGuildPasswordUnlocks(ctx, guild.GuildID, targetUserID)

	if err := s.guilds.RemoveMember(ctx, guild.GuildID, targetUserID); err != nil {
		return nil, err
	}
	payload := map[string]any{
		"guildId": guild.GuildID,
		"userId":  targetUserID,
		"kicked":  true,
	}
	if s.eventHub != nil {
		_, _ = s.eventHub.PublishDurableEvent(ctx, targetUserID, events.TypeGuildLeft, payload)
	}
	s.publishDurableToAllGuildMembers(ctx, guild.GuildID, events.TypeGuildLeft, payload)
	return &dto.KickGuildMemberResp{
		GuildID:      guild.GuildID,
		TargetUserID: targetUserID,
	}, nil
}

// CreateInvite handles POST /guild/create_invite.
func (s *Service) CreateInvite(ctx context.Context, req *dto.CreateGuildInviteReq) (*dto.CreateGuildInviteResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	guild, _, _, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, req.OperatorUserID)
	if err != nil {
		return nil, err
	}
	if !hasPerm(perms, model.PermCreateInvite) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermCreateInvite")
	}
	channelID := strings.TrimSpace(req.ChannelID)
	if channelID != "" {
		if _, err := s.guilds.GetChannel(ctx, guild.GuildID, channelID); err != nil {
			return nil, err
		}
	}
	code, err := s.allocateInviteCode(ctx)
	if err != nil {
		return nil, err
	}
	inv := &model.GuildInvite{
		InviteCode:    code,
		GuildID:       guild.GuildID,
		ChannelID:     channelID,
		CreatorUserID: strings.TrimSpace(req.OperatorUserID),
		CreatedAtMs:   time.Now().UnixMilli(),
	}
	if err := s.guilds.CreateInvite(ctx, inv); err != nil {
		return nil, err
	}
	return &dto.CreateGuildInviteResp{
		GuildID:    guild.GuildID,
		ChannelID:  channelID,
		InviteCode: code,
	}, nil
}

// ListMembers handles POST /guild/list_members.
func (s *Service) ListMembers(ctx context.Context, req *dto.ListGuildMembersReq) (*dto.ListGuildMembersResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	guild, viewerMember, roles, _, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, req.OperatorUserID)
	if err != nil {
		return nil, err
	}
	members, err := s.guilds.ListGuildMembers(ctx, guild.GuildID)
	if err != nil {
		return nil, err
	}
	channels, err := s.guilds.ListChannels(ctx, guild.GuildID)
	if err != nil {
		return nil, err
	}
	catByID := make(map[string]*model.GuildChannel, len(channels))
	channelNameByID := make(map[string]string, len(channels))
	for _, ch := range channels {
		if ch != nil {
			channelNameByID[ch.ChannelID] = ch.Name
			if ch.Kind == model.ChannelKindCategory {
				catByID[ch.ChannelID] = ch
			}
		}
	}
	viewerVisibleVoiceChannels := make(map[string]bool, len(channels))
	for _, ch := range channels {
		if ch == nil || ch.Kind != model.ChannelKindVoice {
			continue
		}
		if ch.ExposeVoicePresence {
			viewerVisibleVoiceChannels[ch.ChannelID] = true
			continue
		}
		var parentCat *model.GuildChannel
		if ch.ParentID != "" {
			parentCat = catByID[ch.ParentID]
		}
		effPerms := computeChannelEffectivePerms(guild, viewerMember, roles, parentCat, ch)
		canManage := requireChannelManagePermission(effPerms, ch.Kind) == nil || hasPerm(effPerms, model.PermManageRoles)
		if hasPerm(effPerms, model.PermViewChannel) || canManage {
			viewerVisibleVoiceChannels[ch.ChannelID] = true
		}
	}

	userIDs := make([]string, 0, len(members))
	for _, m := range members {
		if m != nil && m.UserID != "" {
			userIDs = append(userIDs, m.UserID)
		}
	}

	userByID := make(map[string]*model.User, len(userIDs))
	if s.users != nil && len(userIDs) > 0 {
		if users, uErr := s.users.FindByUserIDs(ctx, userIDs); uErr == nil {
			for _, u := range users {
				if u != nil {
					userByID[u.UserID] = u
				}
			}
		}
	}

	presByID := make(map[string]events.PresenceRecord, len(userIDs))
	if s.eventHub != nil && len(userIDs) > 0 {
		if batch, pErr := s.eventHub.GetPresenceBatch(ctx, userIDs); pErr == nil {
			presByID = batch
		}
	}

	voiceStates, err := s.voice.ListGuildVoiceStates(ctx, guild.GuildID)
	if err != nil {
		return nil, err
	}
	voiceByUserID := make(map[string]model.VoiceMemberState, len(voiceStates))
	for _, st := range voiceStates {
		voiceByUserID[st.UserID] = st
	}
	guildPrefsByUser, _ := s.guilds.ListGuildPrefsByGuild(ctx, guild.GuildID)

	operatorID := strings.TrimSpace(req.OperatorUserID)
	out := make([]dto.GuildMemberDto, 0, len(members))
	for _, m := range members {
		if m == nil {
			continue
		}
		roleIDs, _, badge, roleColor := computeMemberRoleState(guild, m, roles)
		nick := m.UserID
		sig := ""
		avatarURL := ""
		if u := userByID[m.UserID]; u != nil {
			if strings.TrimSpace(u.Nickname) != "" {
				nick = u.Nickname
			}
			sig = u.Signature
			avatarURL = urlguard.SanitizeAvatarURL(u.AvatarURL)
		}
		if gp := guildPrefsByUser[m.UserID]; gp != nil && strings.TrimSpace(gp.Nickname) != "" {
			nick = strings.TrimSpace(gp.Nickname)
		}
		presStatus := events.PresenceOffline
		if p, ok := presByID[m.UserID]; ok && p.Status != "" {
			presStatus = p.Status
		}
		online := presStatus != events.PresenceOffline
		if m.UserID == operatorID && !online {
			online = true
			presStatus = events.PresenceOnline
		}

		var (
			activeChID    string
			activeChName  string
			screenSharing bool
			selfMuted     bool
			selfDeafened  bool
		)
		if vs, inVoice := voiceByUserID[m.UserID]; inVoice && viewerVisibleVoiceChannels[vs.ChannelID] {
			activeChID = vs.ChannelID
			activeChName = channelNameByID[vs.ChannelID]
			screenSharing = vs.ScreenSharing
			selfMuted = vs.SelfMuted
			selfDeafened = vs.SelfDeafened
			if !online {
				online = true
				presStatus = events.PresenceOnline
			}
		}

		out = append(out, dto.GuildMemberDto{
			GuildID:           guild.GuildID,
			UserID:            m.UserID,
			Nickname:          nick,
			Signature:         sig,
			AvatarURL:         avatarURL,
			AvatarColor:       deterministicAvatarColor(m.UserID),
			RoleIDs:           roleIDs,
			RoleBadge:         badge,
			RoleColor:         roleColor,
			IsOwner:           guild.OwnerUserID == m.UserID,
			Online:            online,
			PresenceStatus:    presStatus,
			ActiveChannelID:   activeChID,
			ActiveChannelName: activeChName,
			ScreenSharing:     screenSharing,
			SelfMuted:         selfMuted,
			SelfDeafened:      selfDeafened,
			JoinedAtMs:        m.JoinedAtMs,
		})
	}
	return &dto.ListGuildMembersResp{
		GuildID: guild.GuildID,
		Members: out,
	}, nil
}

// UpdateMemberRoles handles POST /guild/update_member_roles.
func (s *Service) UpdateMemberRoles(ctx context.Context, req *dto.UpdateGuildMemberRolesReq) (*dto.UpdateGuildMemberRolesResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	operatorID := strings.TrimSpace(req.OperatorUserID)
	guild, operatorMember, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, operatorID)
	if err != nil {
		return nil, err
	}
	if !hasPerm(perms, model.PermManageRoles) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermManageRoles")
	}
	targetID := strings.TrimSpace(req.TargetUserID)
	if targetID == "" {
		return nil, errs.ErrArgs.WrapMsg("targetUserId is required")
	}
	if targetID == guild.OwnerUserID && operatorID != guild.OwnerUserID {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot modify guild owner's roles")
	}
	targetMember, err := s.guilds.GetMember(ctx, guild.GuildID, targetID)
	if err != nil {
		return nil, err
	}
	if targetMember == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("target user is not a member of this guild")
	}

	roleByID := make(map[string]*model.GuildRole, len(roles))
	var defaultMemberRoleID, adminRoleID string
	for _, r := range roles {
		if r == nil {
			continue
		}
		roleByID[r.RoleID] = r
		if r.Key == model.RoleKeyMember {
			defaultMemberRoleID = r.RoleID
		} else if r.Key == model.RoleKeyAdmin {
			adminRoleID = r.RoleID
		}
	}

	seen := make(map[string]struct{}, len(req.RoleIDs))
	cleaned := make([]string, 0, len(req.RoleIDs))
	for _, raw := range req.RoleIDs {
		rid := strings.TrimSpace(raw)
		if rid == "" {
			continue
		}
		if _, ok := roleByID[rid]; !ok {
			return nil, errs.ErrArgs.WrapMsg("unknown roleId", "roleId", rid)
		}
		if _, dup := seen[rid]; dup {
			continue
		}
		seen[rid] = struct{}{}
		cleaned = append(cleaned, rid)
	}
	if targetID == guild.OwnerUserID && adminRoleID != "" {
		if _, hasAdmin := seen[adminRoleID]; !hasAdmin {
			cleaned = append([]string{adminRoleID}, cleaned...)
			seen[adminRoleID] = struct{}{}
		}
	}
	if len(cleaned) == 0 && defaultMemberRoleID != "" {
		cleaned = []string{defaultMemberRoleID}
		seen[defaultMemberRoleID] = struct{}{}
	}

	// Enforce strict role Position hierarchy for non-owner operators:
	// operator's highest role position must strictly exceed target's current highest role position
	// AND strictly exceed every added or removed role's position.
	if operatorID != guild.OwnerUserID {
		opHighestPos := highestMemberRolePosition(operatorMember, roles)
		targetHighestPos := highestMemberRolePosition(targetMember, roles)
		if opHighestPos <= targetHighestPos {
			return nil, errs.ErrGuildPermissionDenied.WrapMsg("operator role position must strictly exceed target member's highest role")
		}
		oldSet := make(map[string]struct{}, len(targetMember.RoleIDs))
		for _, rid := range targetMember.RoleIDs {
			if _, ok := roleByID[rid]; ok {
				oldSet[rid] = struct{}{}
			}
		}
		if len(oldSet) == 0 && defaultMemberRoleID != "" {
			oldSet[defaultMemberRoleID] = struct{}{}
		}
		for rid := range seen {
			if _, had := oldSet[rid]; !had {
				if r := roleByID[rid]; r != nil && opHighestPos <= r.Position {
					return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot grant a role at or above operator's highest role position")
				}
			}
		}
		for rid := range oldSet {
			if _, keep := seen[rid]; !keep {
				if r := roleByID[rid]; r != nil && opHighestPos <= r.Position {
					return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot revoke a role at or above operator's highest role position")
				}
			}
		}
	}

	nowMs := time.Now().UnixMilli()
	if err := s.guilds.UpdateMemberRoles(ctx, guild.GuildID, targetID, cleaned, nowMs); err != nil {
		return nil, err
	}

	targetMember.RoleIDs = cleaned
	_, nextPerms, nextBadge, _ := computeMemberRoleState(guild, targetMember, roles)

	// Reconcile active voice permissions for target user: evict on lost view/connect permission,
	// otherwise keep roleBadge fresh and revoke screen share if PermShareScreen was lost.
	if activeSt, vErr := s.voice.GetVoiceState(ctx, guild.GuildID, targetID); vErr == nil && activeSt != nil {
		ch, chErr := s.guilds.GetChannel(ctx, guild.GuildID, activeSt.ChannelID)
		if chErr != nil || ch == nil {
			s.evictUserFromVoiceChannel(ctx, guild.GuildID, activeSt.ChannelID, targetID)
		} else {
			parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
			effPerms := computeChannelEffectivePerms(guild, targetMember, roles, parentCat, ch)
			if !hasPerm(effPerms, model.PermViewChannel) || !hasPerm(effPerms, model.PermConnectVoice) {
				s.evictUserFromVoiceChannel(ctx, guild.GuildID, activeSt.ChannelID, targetID)
			} else {
				canShare := hasPerm(effPerms, model.PermShareScreen)
				var updatedSt *model.VoiceMemberState
				clearedShare := false
				_ = events.WithUserJoinLocks(ctx, s.rdb, []string{targetID}, func(userLockCtx context.Context) error {
					return s.withVoiceChannelLock(userLockCtx, guild.GuildID, activeSt.ChannelID, func(lockCtx context.Context) error {
						var uErr error
						updatedSt, uErr = s.voice.UpdateVoiceState(lockCtx, guild.GuildID, activeSt.ChannelID, targetID, func(cur *model.VoiceMemberState) error {
							cur.RoleBadge = nextBadge
							if cur.ScreenSharing && !canShare {
								cur.ScreenSharing = false
								cur.ShareTitle = ""
								clearedShare = true
							}
							return nil
						})
						return uErr
					})
				})
				if updatedSt != nil && clearedShare {
					s.broadcastVoiceState(ctx, *updatedSt, false)
				}
				s.syncLiveKitVoicePublishGrantBestEffort(ctx, guild.GuildID, activeSt.ChannelID, targetID, effPerms)
			}
		}
	}

	s.publishDurableToAllGuildMembers(ctx, guild.GuildID, events.TypeGuildMemberRoleUpdated, map[string]any{
		"guildId":      guild.GuildID,
		"targetUserId": targetID,
		"userId":       targetID,
		"roleIds":      cleaned,
		"permissions":  nextPerms,
	})

	return &dto.UpdateGuildMemberRolesResp{
		GuildID:      guild.GuildID,
		TargetUserID: targetID,
		RoleIDs:      cleaned,
	}, nil
}

func (s *Service) evictUserFromGuildVoice(ctx context.Context, guildID, userID string) {
	_ = events.WithUserJoinLocks(ctx, s.rdb, []string{userID}, func(userLockCtx context.Context) error {
		var (
			evicted    *model.VoiceMemberState
			removed    bool
			curChannel string
		)
		if cur, _ := s.voice.GetVoiceState(userLockCtx, guildID, userID); cur != nil {
			curChannel = cur.ChannelID
		}
		_ = s.withVoiceChannelLock(userLockCtx, guildID, curChannel, func(lockCtx context.Context) error {
			evicted, removed, _ = s.voice.LeaveVoice(lockCtx, guildID, "", userID)
			return nil
		})
		if removed && evicted != nil {
			s.removeLiveKitParticipantBestEffort(userLockCtx, guildID, evicted.ChannelID, userID)
			s.broadcastVoiceState(userLockCtx, *evicted, true)
		}
		return nil
	})
}

func (s *Service) resolveUserByIDOrAccount(ctx context.Context, input string) (*model.User, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return nil, errs.ErrArgs.WrapMsg("targetUserId is required")
	}
	if s.users == nil {
		return &model.User{UserID: input, Nickname: input}, nil
	}
	users, err := s.users.FindByUserIDs(ctx, []string{input})
	if err != nil {
		return nil, err
	}
	if len(users) > 0 && users[0] != nil {
		return users[0], nil
	}
	u, err := s.users.GetByAccount(ctx, input)
	if err != nil {
		if errs.IsCode(err, errs.RecordNotFoundError) || errs.IsCode(err, errs.UserIDNotFoundError) || errs.IsCode(err, errs.NotFoundAccountErr) {
			return nil, errs.ErrRecordNotFound.WrapMsg("target user not found")
		}
		return nil, err
	}
	if u == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("target user not found")
	}
	return u, nil
}

// UpsertRole handles POST /guild/upsert_role.
func (s *Service) UpsertRole(ctx context.Context, req *dto.UpsertGuildRoleReq) (*dto.UpsertGuildRoleResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	opUserID := strings.TrimSpace(req.OperatorUserID)
	guild, opMember, existingRoles, opPerms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, opUserID)
	if err != nil {
		return nil, err
	}
	isOwner := guild.OwnerUserID == opUserID
	isAdmin := isOwner || (opPerms&model.PermAdministrator) != 0
	if !isAdmin && !hasPerm(opPerms, model.PermManageRoles) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermManageRoles")
	}

	name := strings.TrimSpace(req.Name)
	if name == "" || len([]rune(name)) > maxRoleNameRunes {
		return nil, errs.ErrArgs.WrapMsg("role name must be 1..48 characters")
	}
	description := strings.TrimSpace(req.Description)
	if len([]rune(description)) > maxRoleDescriptionRunes {
		return nil, errs.ErrArgs.WrapMsg("role description must be at most 200 characters")
	}
	colorHex := strings.TrimSpace(req.ColorHex)
	if colorHex != "" && !isValidHexColor(colorHex) {
		return nil, errs.ErrArgs.WrapMsg("colorHex must be empty or #RRGGBB")
	}
	nextPerms := req.Permissions & model.PermAll

	roleID := strings.TrimSpace(req.RoleID)
	var role *model.GuildRole
	if roleID == "" {
		if len(existingRoles) >= maxGuildRoles {
			return nil, errs.ErrArgs.WrapMsg("guild role limit reached (max 100)")
		}
		if !isAdmin && (nextPerms&model.PermAdministrator) != 0 {
			return nil, errs.ErrGuildPermissionDenied.WrapMsg("only guild owner or administrator can grant PermAdministrator")
		}
		var pos int32 = 20
		var maxCustomPos int32 = 19
		for _, r := range existingRoles {
			if r != nil && !r.IsSystem && r.Position > maxCustomPos {
				maxCustomPos = r.Position
			}
		}
		if maxCustomPos >= 20 {
			pos = maxCustomPos + 1
		}
		if pos > 69 {
			pos = 69
		}
		if !isAdmin {
			opHighestPos := highestMemberRolePosition(opMember, existingRoles)
			if pos >= opHighestPos && opHighestPos > 1 {
				pos = opHighestPos - 1
			}
		}
		role = &model.GuildRole{
			RoleID:      newPrefixedID("role_"),
			GuildID:     guild.GuildID,
			Key:         model.RoleKeyCustom,
			Name:        name,
			Description: description,
			ColorHex:    colorHex,
			Permissions: nextPerms,
			Position:    pos,
			Hoist:       req.Hoist,
			Mentionable: req.Mentionable,
			IsSystem:    false,
			CreatedAtMs: time.Now().UnixMilli(),
		}
	} else {
		var existing *model.GuildRole
		for _, r := range existingRoles {
			if r != nil && r.RoleID == roleID {
				existing = r
				break
			}
		}
		if existing == nil {
			return nil, errs.ErrRecordNotFound.WrapMsg("guild role not found")
		}
		if !isAdmin {
			if existing.Key == model.RoleKeyAdmin {
				return nil, errs.ErrGuildPermissionDenied.WrapMsg("only guild owner or administrator can edit admin role")
			}
			hadAdmin := (existing.Permissions & model.PermAdministrator) != 0
			wantsAdmin := (nextPerms & model.PermAdministrator) != 0
			if hadAdmin != wantsAdmin || hadAdmin {
				return nil, errs.ErrGuildPermissionDenied.WrapMsg("only guild owner or administrator can modify PermAdministrator")
			}
		}
		if existing.Key == model.RoleKeyAdmin {
			nextPerms |= model.PermAdministrator
		}
		cp := *existing
		cp.Name = name
		cp.Description = description
		cp.ColorHex = colorHex
		cp.Permissions = nextPerms
		cp.Hoist = req.Hoist
		cp.Mentionable = req.Mentionable
		role = &cp
	}

	if err := s.guilds.UpsertRole(ctx, role); err != nil {
		return nil, err
	}
	updatedRoles, err := s.guilds.ListRoles(ctx, guild.GuildID)
	if err != nil {
		return nil, err
	}
	s.reconcileGuildVoicePermissions(ctx, guild, updatedRoles)
	roleDTO := toRoleDTO(role)
	roleDTOs := toRoleDTOs(updatedRoles)
	s.publishDurableToAllGuildMembers(ctx, guild.GuildID, events.TypeGuildStructureUpdated, map[string]any{
		"guildId": guild.GuildID,
		"action":  "role_upserted",
		"role":    roleDTO,
		"roles":   roleDTOs,
	})
	return &dto.UpsertGuildRoleResp{
		Role:  roleDTO,
		Roles: roleDTOs,
	}, nil
}

// DeleteRole handles POST /guild/delete_role.
func (s *Service) DeleteRole(ctx context.Context, req *dto.DeleteGuildRoleReq) (*dto.DeleteGuildRoleResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	opUserID := strings.TrimSpace(req.OperatorUserID)
	roleID := strings.TrimSpace(req.RoleID)
	if roleID == "" {
		return nil, errs.ErrArgs.WrapMsg("roleId is required")
	}
	guild, _, existingRoles, opPerms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, opUserID)
	if err != nil {
		return nil, err
	}
	isOwner := guild.OwnerUserID == opUserID
	isAdmin := isOwner || (opPerms&model.PermAdministrator) != 0
	if !isAdmin && !hasPerm(opPerms, model.PermManageRoles) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermManageRoles")
	}

	var target *model.GuildRole
	for _, r := range existingRoles {
		if r != nil && r.RoleID == roleID {
			target = r
			break
		}
	}
	if target == nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("guild role not found")
	}
	if target.IsSystem {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("system role cannot be deleted")
	}
	if !isAdmin && (target.Permissions&model.PermAdministrator) != 0 {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("only guild owner or administrator can delete a role with PermAdministrator")
	}

	if err := s.guilds.DeleteRoleAndDetach(ctx, guild.GuildID, roleID); err != nil {
		return nil, err
	}
	remainingRoles, err := s.guilds.ListRoles(ctx, guild.GuildID)
	if err != nil {
		return nil, err
	}
	s.reconcileGuildVoicePermissions(ctx, guild, remainingRoles)
	roleDTOs := toRoleDTOs(remainingRoles)
	s.publishDurableToAllGuildMembers(ctx, guild.GuildID, events.TypeGuildStructureUpdated, map[string]any{
		"guildId": guild.GuildID,
		"action":  "role_deleted",
		"roleId":  roleID,
		"roles":   roleDTOs,
	})
	return &dto.DeleteGuildRoleResp{
		GuildID: guild.GuildID,
		RoleID:  roleID,
		Roles:   roleDTOs,
	}, nil
}

// ListBans handles POST /guild/list_bans.
func (s *Service) ListBans(ctx context.Context, req *dto.ListGuildBansReq) (*dto.ListGuildBansResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	opUserID := strings.TrimSpace(req.OperatorUserID)
	guild, _, _, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, opUserID)
	if err != nil {
		return nil, err
	}
	if guild.OwnerUserID != opUserID && !hasPerm(perms, model.PermManageRoles) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermManageRoles or PermAdministrator")
	}

	bans, err := s.guilds.ListBans(ctx, guild.GuildID)
	if err != nil {
		return nil, err
	}
	userIDSet := make(map[string]struct{}, len(bans)*2)
	userIDs := make([]string, 0, len(bans)*2)
	for _, b := range bans {
		if b == nil {
			continue
		}
		for _, id := range []string{b.UserID, b.OperatorUserID} {
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			if _, seen := userIDSet[id]; !seen {
				userIDSet[id] = struct{}{}
				userIDs = append(userIDs, id)
			}
		}
	}

	userByID := make(map[string]*model.User, len(userIDs))
	if s.users != nil && len(userIDs) > 0 {
		if users, uErr := s.users.FindByUserIDs(ctx, userIDs); uErr == nil {
			for _, u := range users {
				if u != nil && u.UserID != "" {
					userByID[u.UserID] = u
				}
			}
		}
	}

	kw := strings.ToLower(strings.TrimSpace(req.Keyword))
	out := make([]dto.GuildBanDto, 0, len(bans))
	for _, b := range bans {
		if b == nil {
			continue
		}
		account := ""
		nick := b.UserID
		avatarURL := ""
		if u := userByID[b.UserID]; u != nil {
			account = u.Account
			if n := strings.TrimSpace(u.Nickname); n != "" {
				nick = n
			}
			avatarURL = urlguard.SanitizeAvatarURL(u.AvatarURL)
		}
		opNick := b.OperatorUserID
		if opU := userByID[b.OperatorUserID]; opU != nil {
			if n := strings.TrimSpace(opU.Nickname); n != "" {
				opNick = n
			}
		}
		item := dto.GuildBanDto{
			GuildID:          b.GuildID,
			UserID:           b.UserID,
			Account:          account,
			Nickname:         nick,
			AvatarURL:        avatarURL,
			OperatorUserID:   b.OperatorUserID,
			OperatorNickname: opNick,
			Reason:           b.Reason,
			CreatedAtMs:      b.CreatedAtMs,
		}
		if kw != "" {
			if !strings.Contains(strings.ToLower(item.UserID), kw) &&
				!strings.Contains(strings.ToLower(item.Account), kw) &&
				!strings.Contains(strings.ToLower(item.Nickname), kw) &&
				!strings.Contains(strings.ToLower(item.Reason), kw) {
				continue
			}
		}
		out = append(out, item)
	}
	return &dto.ListGuildBansResp{
		GuildID: guild.GuildID,
		Total:   len(out),
		Bans:    out,
	}, nil
}

// BanMember handles POST /guild/ban_member.
func (s *Service) BanMember(ctx context.Context, req *dto.BanGuildMemberReq) (*dto.BanGuildMemberResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	opUserID := strings.TrimSpace(req.OperatorUserID)
	guild, opMember, roles, opPerms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, opUserID)
	if err != nil {
		return nil, err
	}
	isOwner := guild.OwnerUserID == opUserID
	isAdmin := isOwner || (opPerms&model.PermAdministrator) != 0
	if !isAdmin {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermAdministrator")
	}

	targetUser, err := s.resolveUserByIDOrAccount(ctx, req.TargetUserID)
	if err != nil {
		return nil, err
	}
	targetUserID := targetUser.UserID
	if targetUserID == opUserID || targetUserID == guild.OwnerUserID {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot ban self or guild owner")
	}

	targetMember, err := s.guilds.GetMember(ctx, guild.GuildID, targetUserID)
	if err != nil {
		return nil, err
	}
	if targetMember != nil && !isOwner {
		_, targetPerms, _, _ := computeMemberRoleState(guild, targetMember, roles)
		if (targetPerms&model.PermAdministrator) != 0 || highestMemberRolePosition(opMember, roles) <= highestMemberRolePosition(targetMember, roles) {
			return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot ban administrator or member with equal or higher role")
		}
	}

	reason := trimRunes(req.Reason, maxBanReasonRunes)
	nowMs := time.Now().UnixMilli()
	ban := &model.GuildBan{
		GuildID:        guild.GuildID,
		UserID:         targetUserID,
		OperatorUserID: opUserID,
		Reason:         reason,
		CreatedAtMs:    nowMs,
	}
	if err := s.guilds.UpsertBan(ctx, ban); err != nil {
		return nil, err
	}

	if targetMember != nil {
		s.evictUserFromGuildVoice(ctx, guild.GuildID, targetUserID)
		s.clearUserGuildPasswordUnlocks(ctx, guild.GuildID, targetUserID)
		if err := s.guilds.RemoveMember(ctx, guild.GuildID, targetUserID); err != nil {
			return nil, err
		}
		if s.eventHub != nil {
			_, _ = s.eventHub.PublishDurableEvent(ctx, targetUserID, events.TypeGuildLeft, map[string]any{
				"guildId": guild.GuildID,
				"userId":  targetUserID,
				"kicked":  true,
				"banned":  true,
			})
		}
		s.publishDurableToAllGuildMembers(ctx, guild.GuildID, events.TypeGuildStructureUpdated, map[string]any{
			"guildId": guild.GuildID,
			"action":  "member_banned",
			"userId":  targetUserID,
		})
	}

	opNick, _ := s.lookupUserNickname(ctx, opUserID)
	targetNick := strings.TrimSpace(targetUser.Nickname)
	if targetNick == "" {
		targetNick = targetUserID
	}
	return &dto.BanGuildMemberResp{
		Ban: dto.GuildBanDto{
			GuildID:          guild.GuildID,
			UserID:           targetUserID,
			Account:          targetUser.Account,
			Nickname:         targetNick,
			AvatarURL:        urlguard.SanitizeAvatarURL(targetUser.AvatarURL),
			OperatorUserID:   opUserID,
			OperatorNickname: opNick,
			Reason:           reason,
			CreatedAtMs:      nowMs,
		},
	}, nil
}

// UnbanMember handles POST /guild/unban_member.
func (s *Service) UnbanMember(ctx context.Context, req *dto.UnbanGuildMemberReq) (*dto.UnbanGuildMemberResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	opUserID := strings.TrimSpace(req.OperatorUserID)
	rawTarget := strings.TrimSpace(req.TargetUserID)
	if rawTarget == "" {
		return nil, errs.ErrArgs.WrapMsg("targetUserId is required")
	}
	guild, _, _, opPerms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, opUserID)
	if err != nil {
		return nil, err
	}
	isOwner := guild.OwnerUserID == opUserID
	if !isOwner && (opPerms&model.PermAdministrator) == 0 {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermAdministrator")
	}

	resolvedTargetID := rawTarget
	deleted, err := s.guilds.DeleteBan(ctx, guild.GuildID, resolvedTargetID)
	if err != nil {
		return nil, err
	}
	if !deleted && s.users != nil {
		if u, uErr := s.users.GetByAccount(ctx, rawTarget); uErr == nil && u != nil && u.UserID != "" && u.UserID != rawTarget {
			resolvedTargetID = u.UserID
			if _, err = s.guilds.DeleteBan(ctx, guild.GuildID, resolvedTargetID); err != nil {
				return nil, err
			}
		}
	}
	return &dto.UnbanGuildMemberResp{
		GuildID:      guild.GuildID,
		TargetUserID: resolvedTargetID,
	}, nil
}

// KickVoiceMember handles POST /guild/kick_voice_member.
func (s *Service) KickVoiceMember(ctx context.Context, req *dto.KickVoiceMemberReq) (*dto.KickVoiceMemberResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	operatorID := strings.TrimSpace(req.OperatorUserID)
	guild, operatorMember, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, operatorID)
	if err != nil {
		return nil, err
	}
	if !hasPerm(perms, model.PermKickVoiceMembers) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermKickVoiceMembers")
	}
	channelID := strings.TrimSpace(req.ChannelID)
	targetID := strings.TrimSpace(req.TargetUserID)
	if channelID == "" || targetID == "" {
		return nil, errs.ErrArgs.WrapMsg("channelId and targetUserId are required")
	}
	if targetID == guild.OwnerUserID {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("cannot kick guild owner from voice channel")
	}
	ch, err := s.guilds.GetChannel(ctx, guild.GuildID, channelID)
	if err != nil {
		return nil, err
	}
	if ch.Kind != model.ChannelKindVoice {
		return nil, errs.ErrArgs.WrapMsg("channel is not a voice channel")
	}
	if operatorID != guild.OwnerUserID {
		targetMember, mErr := s.guilds.GetMember(ctx, guild.GuildID, targetID)
		if mErr != nil {
			return nil, mErr
		}
		opHighestPos := highestMemberRolePosition(operatorMember, roles)
		targetHighestPos := highestMemberRolePosition(targetMember, roles)
		if opHighestPos <= targetHighestPos {
			return nil, errs.ErrGuildPermissionDenied.WrapMsg("operator role position must strictly exceed target member's highest role")
		}
	}

	var (
		evicted *model.VoiceMemberState
		removed bool
	)
	lockErr := events.WithUserJoinLocks(ctx, s.rdb, []string{targetID}, func(userLockCtx context.Context) error {
		err := s.withVoiceChannelLock(userLockCtx, guild.GuildID, channelID, func(lockCtx context.Context) error {
			var lErr error
			evicted, removed, lErr = s.voice.LeaveVoice(lockCtx, guild.GuildID, channelID, targetID)
			return lErr
		})
		if err == nil && removed && evicted != nil {
			s.removeLiveKitParticipantBestEffort(userLockCtx, guild.GuildID, channelID, targetID)
			s.broadcastVoiceState(userLockCtx, *evicted, true)
		}
		return err
	})
	if lockErr != nil {
		return nil, lockErr
	}

	return &dto.KickVoiceMemberResp{
		GuildID:      guild.GuildID,
		ChannelID:    channelID,
		TargetUserID: targetID,
	}, nil
}

func requireChannelManagePermission(perms int64, kind string) error {
	switch kind {
	case model.ChannelKindVoice:
		if !hasPerm(perms, model.PermManageVoiceChannels) {
			return errs.ErrGuildPermissionDenied.WrapMsg("missing PermManageVoiceChannels")
		}
	case model.ChannelKindText:
		if !hasPerm(perms, model.PermManageTextChannels) {
			return errs.ErrGuildPermissionDenied.WrapMsg("missing PermManageTextChannels")
		}
	case model.ChannelKindCategory:
		if !hasPerm(perms, model.PermManageTextChannels) && !hasPerm(perms, model.PermManageVoiceChannels) {
			return errs.ErrGuildPermissionDenied.WrapMsg("missing channel management permission")
		}
	default:
		return errs.ErrArgs.WrapMsg("invalid channel kind")
	}
	return nil
}

// CreateChannel handles POST /guild/create_channel.
func (s *Service) CreateChannel(ctx context.Context, req *dto.CreateChannelReq) (*dto.CreateChannelResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	guild, _, roles, perms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, req.OperatorUserID)
	if err != nil {
		return nil, err
	}
	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if err := requireChannelManagePermission(perms, kind); err != nil {
		return nil, err
	}
	name := trimRunes(req.Name, maxChannelNameRunes)
	if name == "" {
		return nil, errs.ErrArgs.WrapMsg("channel name is required")
	}
	parentID := strings.TrimSpace(req.ParentID)
	if kind == model.ChannelKindCategory {
		parentID = ""
	} else if parentID != "" {
		parent, pErr := s.guilds.GetChannel(ctx, guild.GuildID, parentID)
		if pErr != nil {
			return nil, pErr
		}
		if parent.Kind != model.ChannelKindCategory {
			return nil, errs.ErrArgs.WrapMsg("parentId must reference a category channel")
		}
	}

	existing, err := s.guilds.ListChannels(ctx, guild.GuildID)
	if err != nil {
		return nil, err
	}
	var maxPos int32
	for _, c := range existing {
		if c != nil && c.Position > maxPos {
			maxPos = c.Position
		}
	}

	userLimit := req.UserLimit
	if userLimit < 0 {
		userLimit = 0
	}
	bitrate := req.BitrateKbps
	if kind == model.ChannelKindVoice {
		if bitrate <= 0 {
			bitrate = defaultVoiceBitrateKbps
		}
	} else {
		userLimit = 0
		bitrate = 0
	}

	var defaultCollapsed bool
	var passwordHash string
	if kind == model.ChannelKindCategory {
		defaultCollapsed = req.DefaultCollapsed
	} else if strings.TrimSpace(req.Password) != "" {
		var hErr error
		passwordHash, hErr = hashChannelPassword(req.Password)
		if hErr != nil {
			return nil, hErr
		}
	}
	var overwrites []model.ChannelPermOverwrite
	if len(req.Overwrites) > 0 {
		var ovErr error
		overwrites, ovErr = s.sanitizeChannelOverwrites(ctx, guild.GuildID, roles, req.Overwrites)
		if ovErr != nil {
			return nil, ovErr
		}
	}

	exposeVoicePresence := false
	if kind == model.ChannelKindVoice {
		exposeVoicePresence = req.ExposeVoicePresence
	}

	nowMs := time.Now().UnixMilli()
	ch := &model.GuildChannel{
		ChannelID:           newPrefixedID("ch_"),
		GuildID:             guild.GuildID,
		ParentID:            parentID,
		Kind:                kind,
		Name:                name,
		Topic:               trimRunes(req.Topic, maxChannelTopicRunes),
		Position:            maxPos + 10,
		UserLimit:           userLimit,
		BitrateKbps:         bitrate,
		DefaultCollapsed:    defaultCollapsed,
		ExposeVoicePresence: exposeVoicePresence,
		PasswordHash:        passwordHash,
		Overwrites:       overwrites,
		CreatedAtMs:      nowMs,
		UpdatedAtMs:      nowMs,
	}
	if err := s.guilds.CreateChannel(ctx, ch); err != nil {
		return nil, err
	}

	cDTO := toChannelDTO(ch, nil)
	var parentCat *model.GuildChannel
	if parentID != "" {
		parentCat = s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	}
	s.publishChannelStructureEvent(ctx, guild, roles, parentCat, ch, "channel_created")
	return &dto.CreateChannelResp{Channel: cDTO}, nil
}

// UpdateChannel handles POST /guild/update_channel.
func (s *Service) UpdateChannel(ctx context.Context, req *dto.UpdateChannelReq) (*dto.UpdateChannelResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	guild, member, roles, guildPerms, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, req.OperatorUserID)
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
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	isOwnerOrAdmin := guild.OwnerUserID == strings.TrimSpace(req.OperatorUserID) || hasPerm(guildPerms, model.PermAdministrator)
	canManageChannel := isOwnerOrAdmin || requireChannelManagePermission(effPerms, ch.Kind) == nil
	canManagePerms := canManageChannel || hasPerm(effPerms, model.PermManageRoles)

	hasGeneralEdits := req.Name != nil || req.Topic != nil || req.Position != nil ||
		req.ParentID != nil || req.UserLimit != nil || req.BitrateKbps != nil ||
		req.DefaultCollapsed != nil || req.ExposeVoicePresence != nil || req.Password != nil
	if hasGeneralEdits && !canManageChannel {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing channel management permission")
	}
	if req.Overwrites != nil && !canManagePerms {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing permission to modify channel overwrites")
	}
	if !hasGeneralEdits && req.Overwrites == nil && !canManageChannel {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing channel management permission")
	}

	updates := map[string]any{
		"updated_at_ms": time.Now().UnixMilli(),
	}
	if req.Name != nil {
		name := trimRunes(*req.Name, maxChannelNameRunes)
		if name == "" {
			return nil, errs.ErrArgs.WrapMsg("channel name cannot be empty")
		}
		updates["name"] = name
	}
	if req.Topic != nil {
		updates["topic"] = trimRunes(*req.Topic, maxChannelTopicRunes)
	}
	if req.Position != nil {
		updates["position"] = *req.Position
	}
	if req.ParentID != nil && ch.Kind != model.ChannelKindCategory {
		pid := strings.TrimSpace(*req.ParentID)
		if pid != "" {
			parent, pErr := s.guilds.GetChannel(ctx, guild.GuildID, pid)
			if pErr != nil {
				return nil, pErr
			}
			if parent.Kind != model.ChannelKindCategory {
				return nil, errs.ErrArgs.WrapMsg("parentId must reference a category channel")
			}
		}
		updates["parent_id"] = pid
	}
	if ch.Kind == model.ChannelKindCategory {
		if req.DefaultCollapsed != nil {
			updates["default_collapsed"] = *req.DefaultCollapsed
		}
	} else {
		if req.Password != nil {
			trimmedPwd := trimRunes(*req.Password, maxChannelPasswordRunes)
			if trimmedPwd == "" {
				updates["password_hash"] = ""
			} else {
				hashed, hErr := hashChannelPassword(trimmedPwd)
				if hErr != nil {
					return nil, hErr
				}
				updates["password_hash"] = hashed
			}
		}
	}
	if ch.Kind == model.ChannelKindVoice {
		if req.UserLimit != nil {
			ul := *req.UserLimit
			if ul < 0 {
				ul = 0
			}
			updates["user_limit"] = ul
		}
		if req.BitrateKbps != nil {
			br := *req.BitrateKbps
			if br <= 0 {
				br = defaultVoiceBitrateKbps
			}
			updates["bitrate_kbps"] = br
		}
		if req.ExposeVoicePresence != nil {
			updates["expose_voice_presence"] = *req.ExposeVoicePresence
		}
	}
	if req.Overwrites != nil {
		cleanOv, ovErr := s.sanitizeChannelOverwrites(ctx, guild.GuildID, roles, *req.Overwrites)
		if ovErr != nil {
			return nil, ovErr
		}
		updates["overwrites"] = cleanOv
	}

	updated, err := s.guilds.UpdateChannel(ctx, guild.GuildID, channelID, updates)
	if err != nil {
		return nil, err
	}
	if ch.Kind != model.ChannelKindCategory && req.Password != nil {
		s.clearChannelPasswordUnlocks(ctx, guild.GuildID, channelID)
	}
	passwordChanged := updated.Kind == model.ChannelKindVoice && req.Password != nil && strings.TrimSpace(updated.PasswordHash) != ""
	if updated.Kind == model.ChannelKindVoice && (passwordChanged || req.Overwrites != nil || req.ParentID != nil) {
		var catByID map[string]*model.GuildChannel
		if strings.TrimSpace(updated.ParentID) != "" {
			if pCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, updated); pCat != nil {
				catByID = map[string]*model.GuildChannel{pCat.ChannelID: pCat}
			}
		}
		s.reconcileChannelVoicePermissions(ctx, guild, roles, catByID, updated, passwordChanged)
	} else if updated.Kind == model.ChannelKindCategory && req.Overwrites != nil {
		if allChannels, lErr := s.guilds.ListChannels(ctx, guild.GuildID); lErr == nil {
			catByID := map[string]*model.GuildChannel{updated.ChannelID: updated}
			for _, child := range allChannels {
				if child != nil && child.Kind == model.ChannelKindVoice && child.ParentID == updated.ChannelID {
					s.reconcileChannelVoicePermissions(ctx, guild, roles, catByID, child, false)
				}
			}
		}
	}
	updatedParentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, updated)
	s.publishChannelStructureEvent(ctx, guild, roles, updatedParentCat, updated, "channel_updated")

	pref, _ := s.guilds.GetChannelPref(ctx, guild.GuildID, channelID, req.OperatorUserID)
	callerDTO := toChannelDTO(updated, pref)
	return &dto.UpdateChannelResp{Channel: callerDTO}, nil
}

// DeleteChannel handles POST /guild/delete_channel.
func (s *Service) DeleteChannel(ctx context.Context, req *dto.DeleteChannelReq) (*dto.DeleteChannelResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	guild, member, roles, _, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, req.OperatorUserID)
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
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	if err := requireChannelManagePermission(effPerms, ch.Kind); err != nil {
		return nil, err
	}

	if ch.Kind == model.ChannelKindVoice {
		evicted, _ := s.voice.LeaveRoomAll(ctx, guild.GuildID, channelID)
		for _, st := range evicted {
			s.removeLiveKitParticipantBestEffort(ctx, guild.GuildID, channelID, st.UserID)
		}
		if s.rtc != nil {
			_ = s.rtc.CloseRoom(ctx, model.FormatGuildVoiceRoomName(guild.GuildID, channelID))
		}
		for _, st := range evicted {
			s.broadcastVoiceState(ctx, st, true)
		}
	} else if ch.Kind == model.ChannelKindCategory {
		_ = s.guilds.ClearParentChannel(ctx, guild.GuildID, channelID)
	}

	if err := s.guilds.DeleteChannel(ctx, guild.GuildID, channelID); err != nil {
		return nil, err
	}
	s.clearChannelPasswordUnlocks(ctx, guild.GuildID, channelID)
	s.publishDurableToAllGuildMembers(ctx, guild.GuildID, events.TypeGuildStructureUpdated, map[string]any{
		"guildId":   guild.GuildID,
		"action":    "channel_deleted",
		"channelId": channelID,
	})
	return &dto.DeleteChannelResp{
		GuildID:   guild.GuildID,
		ChannelID: channelID,
	}, nil
}

func resolveMuteUntilMs(minutes int64, nowMs int64) (int64, error) {
	switch {
	case minutes == 0:
		return 0, nil
	case minutes == -1:
		return -1, nil
	case minutes > 0:
		return nowMs + minutes*60*1000, nil
	default:
		return 0, errs.ErrArgs.WrapMsg("invalid muteDurationMinutes")
	}
}

// SetPref handles POST /guild/set_pref.
func (s *Service) SetPref(ctx context.Context, req *dto.SetGuildPrefReq) (*dto.SetGuildPrefResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, _, _, _, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	nowMs := time.Now().UnixMilli()
	channelID := strings.TrimSpace(req.ChannelID)

	guildPref, err := s.guilds.GetGuildPref(ctx, guild.GuildID, userID)
	if err != nil {
		return nil, err
	}
	if guildPref == nil {
		guildPref = &model.GuildMemberPref{
			GuildID:             guild.GuildID,
			UserID:              userID,
			AllowDirectMessages: true,
		}
	}

	guildPrefDirty := false
	nicknameUpdated := false
	if req.AllowDirectMessages != nil {
		guildPref.AllowDirectMessages = *req.AllowDirectMessages
		guildPrefDirty = true
	}
	if req.SuppressEveryone != nil {
		guildPref.SuppressEveryone = *req.SuppressEveryone
		guildPrefDirty = true
	}
	if req.Nickname != nil {
		guildPref.Nickname = trimRunes(*req.Nickname, maxGuildNameRunes)
		guildPrefDirty = true
		nicknameUpdated = true
	}
	if channelID == "" && req.MuteDurationMinutes != nil {
		muteUntil, mErr := resolveMuteUntilMs(*req.MuteDurationMinutes, nowMs)
		if mErr != nil {
			return nil, mErr
		}
		guildPref.MuteUntilMs = muteUntil
		guildPrefDirty = true
	}
	if guildPrefDirty {
		guildPref.UpdatedAtMs = nowMs
		if err := s.guilds.UpsertGuildPref(ctx, guildPref); err != nil {
			return nil, err
		}
	}
	if nicknameUpdated {
		effectiveNick, _ := s.lookupGuildMemberNickname(ctx, guild.GuildID, userID)
		if cur, _ := s.voice.GetVoiceState(ctx, guild.GuildID, userID); cur != nil {
			if updatedSt, uErr := s.voice.UpdateVoiceState(ctx, guild.GuildID, cur.ChannelID, userID, func(st *model.VoiceMemberState) error {
				st.Nickname = effectiveNick
				return nil
			}); uErr == nil && updatedSt != nil {
				s.broadcastVoiceState(ctx, *updatedSt, false)
			}
		}
	}

	if channelID == "" {
		return &dto.SetGuildPrefResp{
			GuildID:             guild.GuildID,
			ChannelID:           "",
			MuteUntilMs:         guildPref.MuteUntilMs,
			AllowDirectMessages: guildPref.AllowDirectMessages,
			SuppressEveryone:    guildPref.SuppressEveryone,
			Nickname:            guildPref.Nickname,
		}, nil
	}

	ch, err := s.guilds.GetChannel(ctx, guild.GuildID, channelID)
	if err != nil {
		return nil, err
	}
	chanPref, err := s.guilds.GetChannelPref(ctx, guild.GuildID, channelID, userID)
	if err != nil {
		return nil, err
	}
	if chanPref == nil {
		chanPref = &model.GuildChannelPref{
			GuildID:   guild.GuildID,
			ChannelID: channelID,
			UserID:    userID,
		}
	}
	if req.MuteDurationMinutes != nil {
		muteUntil, mErr := resolveMuteUntilMs(*req.MuteDurationMinutes, nowMs)
		if mErr != nil {
			return nil, mErr
		}
		chanPref.MuteUntilMs = muteUntil
	}
	if req.Followed != nil {
		chanPref.Followed = *req.Followed
	}
	if req.Collapsed != nil {
		chanPref.Collapsed = *req.Collapsed
		chanPref.HasCollapsedPref = true
	}
	if req.MarkReadSeq != nil {
		targetSeq := *req.MarkReadSeq
		if targetSeq < 0 {
			targetSeq = 0
		}
		if targetSeq > ch.LastMsgSeq {
			targetSeq = ch.LastMsgSeq
		}
		if targetSeq > chanPref.LastReadSeq {
			chanPref.LastReadSeq = targetSeq
		}
		if chanPref.LastReadSeq > ch.LastMsgSeq {
			chanPref.LastReadSeq = ch.LastMsgSeq
		}
	}
	chanPref.UpdatedAtMs = nowMs
	if err := s.guilds.UpsertChannelPref(ctx, chanPref); err != nil {
		return nil, err
	}

	return &dto.SetGuildPrefResp{
		GuildID:             guild.GuildID,
		ChannelID:           channelID,
		MuteUntilMs:         chanPref.MuteUntilMs,
		Followed:            chanPref.Followed,
		Collapsed:           chanPref.Collapsed,
		LastReadSeq:         chanPref.LastReadSeq,
		AllowDirectMessages: guildPref.AllowDirectMessages,
		SuppressEveryone:    guildPref.SuppressEveryone,
		Nickname:            guildPref.Nickname,
	}, nil
}
