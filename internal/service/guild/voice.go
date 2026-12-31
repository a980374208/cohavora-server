// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package guild

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"sync"
	"time"

	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
)

const (
	webhookEventDedupTTL        = 10 * time.Minute
	voiceChannelLockTTL         = 10 * time.Second
	voiceChannelLockWaitTimeout = 8 * time.Second
	voiceChannelLockShards      = 64
	defaultVoicePatrolInterval  = 30 * time.Second
	voicePatrolLockTTL          = 30 * time.Second
	voicePatrolCooldownDefault  = 24 * time.Second
	voicePatrolListTimeout      = 10 * time.Second
	voicePatrolRPCTimeout       = 5 * time.Second
	voicePatrolJoinGraceMs      = 30_000
)

type guildVoicePatrolRTC interface {
	GetAllRooms(ctx context.Context) ([]*lklivekit.Room, error)
	GetParticipantUserIDs(ctx context.Context, roomID string) ([]string, error)
}

type guildVoiceSessionEvictor interface {
	EvictParticipantSession(ctx context.Context, roomID, identity string) error
}

type guildVoicePermissionUpdater interface {
	UpdateParticipantPermission(ctx context.Context, roomID, userID string, grant livekit.MediaPublishGrant) error
	MuteDisallowedParticipantTracks(ctx context.Context, roomID, userID string, allowedSources []lklivekit.TrackSource) error
}

type activeVoiceGuildLister interface {
	ListActiveVoiceGuildIDs(ctx context.Context) ([]string, error)
}

var localVoiceChannelLocks [voiceChannelLockShards]sync.Mutex

func voiceChannelLockShard(guildID, channelID string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(guildID))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte(channelID))
	return h.Sum32() % voiceChannelLockShards
}

// withVoiceChannelLock serializes capacity checks and state mutations on a single voice channel.
// Callers holding a per-user join lock MUST acquire WithUserJoinLocks BEFORE withVoiceChannelLock.
func (s *Service) withVoiceChannelLock(
	ctx context.Context,
	guildID, channelID string,
	fn func(lockCtx context.Context) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	if guildID == "" || channelID == "" {
		return fn(ctx)
	}

	if s.rdb != nil {
		waitCtx, cancel := context.WithTimeout(ctx, voiceChannelLockWaitTimeout)
		release, err := redisrepo.AcquireDistributedLock(
			waitCtx,
			s.rdb,
			redisrepo.GuildVoiceChannelLockKey(guildID, channelID),
			voiceChannelLockTTL,
			15*time.Millisecond,
		)
		cancel()
		if err != nil {
			return fmt.Errorf("acquire guild voice channel lock failed: %w", err)
		}
		defer release()
	}

	shard := voiceChannelLockShard(guildID, channelID)
	localVoiceChannelLocks[shard].Lock()
	defer localVoiceChannelLocks[shard].Unlock()

	return fn(ctx)
}

var luaGuildWebhookCheckTS = goredis.NewScript(`
local prev = redis.call("GET", KEYS[1])
local incomingTS = tonumber(ARGV[1])
local incomingEvt = ARGV[2]
if prev then
    local sep = string.find(prev, "|", 1, true)
    if sep then
        local prevTS = tonumber(string.sub(prev, 1, sep - 1))
        local prevEvt = string.sub(prev, sep + 1)
        if prevTS then
            if incomingTS < prevTS then
                return 0
            end
            if incomingTS == prevTS then
                if prevEvt == "participant_left" or prevEvt == "room_finished" then
                    return 0
                end
                if prevEvt == "track_unpublished" and incomingEvt == "track_published" then
                    return 0
                end
            end
        end
    end
end
if ARGV[4] == "1" then
    redis.call("SET", KEYS[1], ARGV[1] .. "|" .. incomingEvt, "EX", tonumber(ARGV[3]))
end
return 1
`)

func (s *Service) broadcastVoiceState(ctx context.Context, st model.VoiceMemberState, left bool) {
	if s.eventHub == nil || st.GuildID == "" {
		return
	}
	vDTO := toVoiceStateDTO(st)
	evt := dto.VoiceStateUpdatedEvent{
		VoiceMemberStateDto: vDTO,
		Left:                left,
	}
	if !left {
		cp := vDTO
		evt.VoiceState = &cp
	}
	ch, chErr := s.guilds.GetChannel(ctx, st.GuildID, st.ChannelID)
	if chErr != nil || ch == nil || ch.ExposeVoicePresence {
		_ = s.eventHub.PublishGuildEvent(ctx, st.GuildID, events.TypeGuildVoiceStateUpdated, evt)
		return
	}
	roles, rErr := s.guilds.ListRoles(ctx, st.GuildID)
	if rErr != nil {
		return
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, st.GuildID, ch)
	if isChannelPubliclyViewableToAllMembers(roles, parentCat, ch) {
		_ = s.eventHub.PublishGuildEvent(ctx, st.GuildID, events.TypeGuildVoiceStateUpdated, evt)
		return
	}
	guild, gErr := s.guilds.GetGuild(ctx, st.GuildID)
	if gErr != nil || guild == nil {
		return
	}
	members, mErr := s.guilds.ListGuildMembers(ctx, st.GuildID)
	if mErr != nil {
		return
	}
	allowedUserIDs := make([]string, 0, len(members)+1)
	seenSelf := false
	for _, m := range members {
		if m == nil || strings.TrimSpace(m.UserID) == "" {
			continue
		}
		effPerms := computeChannelEffectivePerms(guild, m, roles, parentCat, ch)
		canManage := requireChannelManagePermission(effPerms, ch.Kind) == nil || hasPerm(effPerms, model.PermManageRoles)
		if !hasPerm(effPerms, model.PermViewChannel) && !canManage {
			continue
		}
		allowedUserIDs = append(allowedUserIDs, m.UserID)
		if m.UserID == st.UserID {
			seenSelf = true
		}
	}
	if left && !seenSelf && strings.TrimSpace(st.UserID) != "" {
		allowedUserIDs = append(allowedUserIDs, st.UserID)
	}
	_ = s.eventHub.PublishGuildEventFiltered(ctx, st.GuildID, events.TypeGuildVoiceStateUpdated, evt, allowedUserIDs)
}

func (s *Service) syncLiveKitVoicePublishGrantBestEffort(ctx context.Context, guildID, channelID, userID string, effPerms int64) {
	updater, ok := s.rtc.(guildVoicePermissionUpdater)
	if !ok || guildID == "" || channelID == "" || userID == "" {
		return
	}
	roomName := model.FormatGuildVoiceRoomName(guildID, channelID)
	grant := livekit.ComputeAttendeeMediaPublishGrant(
		true,
		hasPerm(effPerms, model.PermSpeakVoice),
		hasPerm(effPerms, model.PermShareScreen),
	)
	_, _, allowedSources := livekit.EffectiveMediaGrant(grant)
	rpcCtx, cancel := context.WithTimeout(ctx, voicePatrolRPCTimeout)
	defer cancel()
	_ = updater.UpdateParticipantPermission(rpcCtx, roomName, userID, grant)
	_ = updater.MuteDisallowedParticipantTracks(rpcCtx, roomName, userID, allowedSources)
}

func (s *Service) removeLiveKitParticipantBestEffort(ctx context.Context, guildID, channelID, userID string) {
	if s.rtc == nil || guildID == "" || channelID == "" || userID == "" {
		return
	}
	roomName := model.FormatGuildVoiceRoomName(guildID, channelID)
	rpcCtx, cancel := context.WithTimeout(ctx, voicePatrolRPCTimeout)
	defer cancel()
	if evictor, ok := s.rtc.(guildVoiceSessionEvictor); ok {
		_ = evictor.EvictParticipantSession(rpcCtx, roomName, userID)
		return
	}
	_ = s.rtc.RemoveParticipant(rpcCtx, roomName, userID)
}

func (s *Service) evictGhostLiveKitParticipantIfUnregistered(ctx context.Context, guildID, channelID, userID string) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	userID = strings.TrimSpace(userID)
	if s == nil || s.voice == nil || s.rtc == nil || guildID == "" || channelID == "" || userID == "" || isAgentWebhookParticipant(userID, "") {
		return
	}
	_ = events.WithUserJoinLocks(ctx, s.rdb, []string{userID}, func(userLockCtx context.Context) error {
		var isGhost bool
		err := s.withVoiceChannelLock(userLockCtx, guildID, channelID, func(lockCtx context.Context) error {
			cur, gErr := s.voice.GetVoiceState(lockCtx, guildID, userID)
			if gErr != nil && !errs.IsCode(gErr, errs.RecordNotFoundError) {
				return gErr
			}
			isGhost = cur == nil || strings.TrimSpace(cur.ChannelID) != channelID
			return nil
		})
		if err == nil && isGhost {
			s.removeLiveKitParticipantBestEffort(userLockCtx, guildID, channelID, userID)
		}
		return nil
	})
}

func isLiveKitNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errs.ErrRecordNotFound) || errs.IsCode(err, errs.RecordNotFoundError) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "room does not exist") ||
		strings.Contains(lower, "participant does not exist") ||
		strings.Contains(lower, "room not found") ||
		strings.Contains(lower, "participant not found") ||
		strings.Contains(lower, "not found")
}

func (s *Service) evictUserFromVoiceChannel(ctx context.Context, guildID, channelID, userID string) {
	_ = s.removeVoiceMember(ctx, guildID, channelID, userID, nil, true)
}

// A patrol or room close operates on the join it observed, not a later
// occupant of the same channel. Keep the user lock through the RTC removal.
func (s *Service) removeVoiceMember(ctx context.Context, guildID, channelID, userID string, observed *model.VoiceMemberState, removeRTC bool) error {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	userID = strings.TrimSpace(userID)
	if s == nil || s.voice == nil || guildID == "" || channelID == "" || userID == "" {
		return nil
	}
	var (
		evicted *model.VoiceMemberState
		removed bool
	)
	return events.WithUserJoinLocks(ctx, s.rdb, []string{userID}, func(userLockCtx context.Context) error {
		err := s.withVoiceChannelLock(userLockCtx, guildID, channelID, func(lockCtx context.Context) error {
			if observed != nil {
				cur, err := s.voice.GetVoiceState(lockCtx, guildID, userID)
				if err != nil || cur == nil || cur.ChannelID != channelID || cur.JoinID != observed.JoinID ||
					cur.JoinedAtMs != observed.JoinedAtMs || cur.RoomSID != observed.RoomSID || cur.ParticipantSID != observed.ParticipantSID {
					return err
				}
			}
			var err error
			evicted, removed, err = s.voice.LeaveVoice(lockCtx, guildID, channelID, userID)
			return err
		})
		if err != nil || !removed || evicted == nil {
			return err
		}
		if removeRTC {
			s.removeLiveKitParticipantBestEffort(userLockCtx, guildID, channelID, userID)
		}
		s.broadcastVoiceState(userLockCtx, *evicted, true)
		return nil
	})
}

// EvictUserActiveVoice evicts userID from their currently active guild voice channel (if any).
func (s *Service) EvictUserActiveVoice(ctx context.Context, userID string) {
	if s == nil || s.voice == nil {
		return
	}
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ref, err := s.voice.GetUserActiveVoice(ctx, userID)
	if err != nil || ref == nil || strings.TrimSpace(ref.GuildID) == "" || strings.TrimSpace(ref.ChannelID) == "" {
		return
	}
	s.evictUserFromVoiceChannel(ctx, ref.GuildID, ref.ChannelID, userID)
}

func (s *Service) reconcileChannelVoicePermissions(
	ctx context.Context,
	guild *model.Guild,
	roles []*model.GuildRole,
	catByID map[string]*model.GuildChannel,
	ch *model.GuildChannel,
	passwordChanged bool,
) {
	if s == nil || s.voice == nil || guild == nil || ch == nil || ch.Kind != model.ChannelKindVoice {
		return
	}
	states, err := s.voice.ListChannelVoiceStates(ctx, guild.GuildID, ch.ChannelID)
	if err != nil || len(states) == 0 {
		return
	}
	var parentCat *model.GuildChannel
	if strings.TrimSpace(ch.ParentID) != "" {
		if catByID != nil {
			parentCat = catByID[ch.ParentID]
		} else {
			parentCat = s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
		}
	}

	for _, st := range states {
		uid := strings.TrimSpace(st.UserID)
		if uid == "" {
			continue
		}
		mem, mErr := s.guilds.GetMember(ctx, guild.GuildID, uid)
		if mErr != nil && !errs.IsCode(mErr, errs.RecordNotFoundError) {
			continue
		}
		if mem == nil {
			s.evictUserFromVoiceChannel(ctx, guild.GuildID, ch.ChannelID, uid)
			continue
		}
		effPerms := computeChannelEffectivePerms(guild, mem, roles, parentCat, ch)
		_, basePerms, _, _ := computeMemberRoleState(guild, mem, roles)
		if passwordChanged {
			isAdminOrManager := guild.OwnerUserID == uid ||
				hasPerm(basePerms, model.PermAdministrator) ||
				hasPerm(effPerms, model.PermManageVoiceChannels)
			if !isAdminOrManager {
				s.evictUserFromVoiceChannel(ctx, guild.GuildID, ch.ChannelID, uid)
				continue
			}
		}
		if !hasPerm(effPerms, model.PermViewChannel) || !hasPerm(effPerms, model.PermConnectVoice) {
			s.evictUserFromVoiceChannel(ctx, guild.GuildID, ch.ChannelID, uid)
			continue
		}
		if st.ScreenSharing && !hasPerm(effPerms, model.PermShareScreen) {
			var updatedSt *model.VoiceMemberState
			_ = events.WithUserJoinLocks(ctx, s.rdb, []string{uid}, func(userLockCtx context.Context) error {
				return s.withVoiceChannelLock(userLockCtx, guild.GuildID, ch.ChannelID, func(lockCtx context.Context) error {
					var uErr error
					updatedSt, uErr = s.voice.UpdateVoiceState(lockCtx, guild.GuildID, ch.ChannelID, uid, func(cur *model.VoiceMemberState) error {
						cur.ScreenSharing = false
						cur.ShareTitle = ""
						return nil
					})
					return uErr
				})
			})
			if updatedSt != nil {
				s.broadcastVoiceState(ctx, *updatedSt, false)
			}
		}
		s.syncLiveKitVoicePublishGrantBestEffort(ctx, guild.GuildID, ch.ChannelID, uid, effPerms)
	}
}

func (s *Service) reconcileGuildVoicePermissions(ctx context.Context, guild *model.Guild, roles []*model.GuildRole) {
	if s == nil || s.voice == nil || guild == nil {
		return
	}
	states, err := s.voice.ListGuildVoiceStates(ctx, guild.GuildID)
	if err != nil || len(states) == 0 {
		return
	}
	activeChannelIDs := make(map[string]struct{})
	for _, st := range states {
		if cid := strings.TrimSpace(st.ChannelID); cid != "" {
			activeChannelIDs[cid] = struct{}{}
		}
	}
	if len(activeChannelIDs) == 0 {
		return
	}
	channels, err := s.guilds.ListChannels(ctx, guild.GuildID)
	if err != nil {
		return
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
	for cid := range activeChannelIDs {
		if ch := chByID[cid]; ch != nil && ch.Kind == model.ChannelKindVoice {
			s.reconcileChannelVoicePermissions(ctx, guild, roles, catByID, ch, false)
		}
	}
}

func (s *Service) voicePatrolCooldownTTL() time.Duration {
	if s == nil {
		return voicePatrolCooldownDefault
	}
	interval := time.Duration(s.voicePatrolIntervalNs.Load())
	if interval <= 0 || interval >= defaultVoicePatrolInterval {
		return voicePatrolCooldownDefault
	}
	cooldown := interval * 4 / 5
	if cooldown <= 0 {
		cooldown = time.Millisecond
	}
	if cooldown > voicePatrolLockTTL {
		return voicePatrolLockTTL
	}
	return cooldown
}

// RunVoicePatrol periodically sweeps stale guild voice states missing from LiveKit until ctx is canceled.
func (s *Service) RunVoicePatrol(ctx context.Context, interval time.Duration) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if interval <= 0 {
		interval = defaultVoicePatrolInterval
	}
	s.voicePatrolIntervalNs.Store(int64(interval))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.PatrolVoiceOnce(ctx); err != nil {
				logger.FromContext(ctx, s.log).Warn("guild voice patrol failed", zap.Error(err))
			}
		}
	}
}

// PatrolVoiceOnce executes one distributed-locked sweep evicting stale guild voice members
// whose LiveKit room or participant is no longer active beyond the 30s join grace window.
func (s *Service) PatrolVoiceOnce(ctx context.Context) (sweepErr error) {
	if s == nil || s.voice == nil || s.rtc == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	patrolRTC, ok := s.rtc.(guildVoicePatrolRTC)
	if !ok {
		return nil
	}
	lister, ok := s.voice.(activeVoiceGuildLister)
	if !ok {
		return nil
	}
	if !s.patrolMu.TryLock() {
		return nil
	}
	defer s.patrolMu.Unlock()

	if s.rdb != nil {
		acquired, finishLease, err := redisrepo.TryAcquireLeaseLock(
			ctx,
			s.rdb,
			redisrepo.GuildVoicePatrolLockKey(),
			voicePatrolLockTTL,
		)
		if err != nil {
			return errs.WrapMsg(err, "acquire guild voice patrol lock failed")
		}
		if !acquired {
			return nil
		}
		defer func() {
			if sweepErr != nil {
				finishLease(0)
				return
			}
			finishLease(s.voicePatrolCooldownTTL())
		}()
	}

	listCtx, listCancel := context.WithTimeout(ctx, voicePatrolListTimeout)
	rooms, err := patrolRTC.GetAllRooms(listCtx)
	listCancel()
	if err != nil {
		return errs.WrapMsg(err, "list livekit rooms for guild voice patrol failed")
	}
	liveGuildRooms := make(map[string]struct{}, len(rooms))
	for _, room := range rooms {
		if room != nil && model.IsGuildVoiceRoomName(room.GetName()) {
			liveGuildRooms[room.GetName()] = struct{}{}
		}
	}

	activeGuildIDs, err := lister.ListActiveVoiceGuildIDs(ctx)
	if err != nil {
		return err
	}
	if len(activeGuildIDs) == 0 && len(liveGuildRooms) == 0 {
		return nil
	}

	roomParticipants := make(map[string][]string, len(liveGuildRooms))
	validRoomMembers := make(map[string]map[string]struct{}, len(liveGuildRooms))

	nowMs := time.Now().UnixMilli()
	for _, gid := range activeGuildIDs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		gid = strings.TrimSpace(gid)
		if gid == "" {
			continue
		}
		states, lErr := s.voice.ListGuildVoiceStates(ctx, gid)
		if lErr != nil {
			logger.FromContext(ctx, s.log).Warn("list guild voice states failed during patrol",
				zap.Error(lErr),
				zap.String("guildID", gid),
			)
			continue
		}
		if len(states) == 0 {
			if s.rdb != nil {
				if n, hErr := s.rdb.HLen(ctx, redisrepo.GuildVoiceStateKey(gid)).Result(); hErr == nil && n == 0 {
					_ = s.rdb.SRem(ctx, redisrepo.GuildVoiceActiveGuildsKey(), gid).Err()
				}
			}
			continue
		}

		byChannel := make(map[string][]model.VoiceMemberState)
		for _, st := range states {
			cid := strings.TrimSpace(st.ChannelID)
			uid := strings.TrimSpace(st.UserID)
			if cid == "" || uid == "" {
				continue
			}
			byChannel[cid] = append(byChannel[cid], st)
			roomName := model.FormatGuildVoiceRoomName(gid, cid)
			if validRoomMembers[roomName] == nil {
				validRoomMembers[roomName] = make(map[string]struct{})
			}
			validRoomMembers[roomName][uid] = struct{}{}
		}

		for channelID, chStates := range byChannel {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			candidates := make([]model.VoiceMemberState, 0, len(chStates))
			for _, st := range chStates {
				if st.JoinedAtMs > 0 && nowMs-st.JoinedAtMs < voicePatrolJoinGraceMs {
					continue
				}
				candidates = append(candidates, st)
			}
			if len(candidates) == 0 {
				continue
			}

			roomName := model.FormatGuildVoiceRoomName(gid, channelID)
			if _, live := liveGuildRooms[roomName]; !live {
				for _, st := range candidates {
					if err := s.removeVoiceMember(ctx, gid, channelID, st.UserID, &st, true); err != nil {
						return err
					}
				}
				continue
			}

			rpcCtx, rpcCancel := context.WithTimeout(ctx, voicePatrolRPCTimeout)
			pIDs, pErr := patrolRTC.GetParticipantUserIDs(rpcCtx, roomName)
			rpcCancel()
			if pErr != nil {
				if isLiveKitNotFoundError(pErr) {
					for _, st := range candidates {
						if err := s.removeVoiceMember(ctx, gid, channelID, st.UserID, &st, true); err != nil {
							return err
						}
					}
				} else {
					logger.FromContext(ctx, s.log).Warn("list guild voice room participants failed during patrol; skipping room",
						zap.Error(pErr),
						zap.String("roomName", roomName),
					)
				}
				continue
			}
			roomParticipants[roomName] = pIDs
			present := make(map[string]struct{}, len(pIDs))
			for _, pid := range pIDs {
				if trimmed := strings.TrimSpace(pid); trimmed != "" {
					present[trimmed] = struct{}{}
				}
			}
			for _, st := range candidates {
				if _, ok := present[st.UserID]; !ok {
					if err := s.removeVoiceMember(ctx, gid, channelID, st.UserID, &st, true); err != nil {
						return err
					}
				}
			}
		}
	}

	// Reverse patrol: evict any ghost LiveKit participants in guild voice rooms who lack a valid VoiceMemberState.
	for roomName := range liveGuildRooms {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		gid, cid, ok := model.ParseGuildVoiceRoomName(roomName)
		if !ok {
			continue
		}
		pIDs, fetched := roomParticipants[roomName]
		if !fetched {
			rpcCtx, rpcCancel := context.WithTimeout(ctx, voicePatrolRPCTimeout)
			var pErr error
			pIDs, pErr = patrolRTC.GetParticipantUserIDs(rpcCtx, roomName)
			rpcCancel()
			if pErr != nil {
				if !isLiveKitNotFoundError(pErr) {
					logger.FromContext(ctx, s.log).Warn("list live guild voice room participants failed during reverse patrol",
						zap.Error(pErr),
						zap.String("roomName", roomName),
					)
				}
				continue
			}
		}
		validSet := validRoomMembers[roomName]
		for _, rawPID := range pIDs {
			pid := strings.TrimSpace(rawPID)
			if pid == "" || isAgentWebhookParticipant(pid, "") {
				continue
			}
			if validSet != nil {
				if _, ok := validSet[pid]; ok {
					continue
				}
			}
			s.evictGhostLiveKitParticipantIfUnregistered(ctx, gid, cid, pid)
		}
	}
	return nil
}

// JoinVoice handles POST /guild/join_voice.
func (s *Service) JoinVoice(ctx context.Context, req *dto.JoinVoiceReq) (*dto.JoinVoiceResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, member, roles, perms, badge, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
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
	if ch.Kind != model.ChannelKindVoice {
		return nil, errs.ErrArgs.WrapMsg("channel is not a voice channel")
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	if !hasPerm(effPerms, model.PermViewChannel) || !hasPerm(effPerms, model.PermConnectVoice) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing voice connect permission")
	}
	passwordVerified := false
	if strings.TrimSpace(ch.PasswordHash) != "" {
		isAdminOrManager := guild.OwnerUserID == userID ||
			hasPerm(perms, model.PermAdministrator) ||
			hasPerm(effPerms, model.PermManageVoiceChannels)
		if !isAdminOrManager {
			if !verifyChannelPassword(ch.PasswordHash, req.Password) {
				return nil, errs.ErrChannelPasswordNotMatch.WrapMsg("invalid channel password")
			}
			passwordVerified = true
		}
	}

	selfDeafened := req.SelfDeafened
	selfMuted := req.SelfMuted
	if selfDeafened {
		selfMuted = true
	}

	nick, account := s.lookupGuildMemberNickname(ctx, guild.GuildID, userID)
	roomName := model.FormatGuildVoiceRoomName(guild.GuildID, channelID)
	canSpeak := hasPerm(effPerms, model.PermSpeakVoice)
	canShareScreen := hasPerm(effPerms, model.PermShareScreen)
	grant := livekit.ComputeAttendeeMediaPublishGrant(true, canSpeak, canShareScreen)

	var (
		resp        *dto.JoinVoiceResp
		prevEvicted *model.VoiceMemberState
		joinedState model.VoiceMemberState
	)
	lockErr := events.WithUserJoinLocks(ctx, s.rdb, []string{userID}, func(userLockCtx context.Context) error {
		if s.eventHub != nil {
			if inRoom, mErr := s.eventHub.GetUserInMeeting(userLockCtx, userID); mErr == nil && inRoom != "" && !model.IsGuildVoiceRoomName(inRoom) {
				if patrolRTC, ok := s.rtc.(guildVoicePatrolRTC); ok {
					rpcCtx, rpcCancel := context.WithTimeout(userLockCtx, voicePatrolRPCTimeout)
					pIDs, pErr := patrolRTC.GetParticipantUserIDs(rpcCtx, inRoom)
					rpcCancel()
					if pErr != nil {
						if isLiveKitNotFoundError(pErr) {
							_ = s.eventHub.ClearUserInMeeting(userLockCtx, userID, inRoom)
						} else {
							return errs.ErrCallBusy.WrapMsg("cannot join voice channel while active in a meeting or call")
						}
					} else if slices.Contains(pIDs, userID) {
						return errs.ErrCallBusy.WrapMsg("cannot join voice channel while active in a meeting or call")
					} else {
						_ = s.eventHub.ClearUserInMeeting(userLockCtx, userID, inRoom)
					}
				} else {
					return errs.ErrCallBusy.WrapMsg("cannot join voice channel while active in a meeting or call")
				}
			}
		}
		err := s.withVoiceChannelLock(userLockCtx, guild.GuildID, channelID, func(lockCtx context.Context) error {
			if ch.UserLimit > 0 {
				curStates, lErr := s.voice.ListChannelVoiceStates(lockCtx, guild.GuildID, channelID)
				if lErr != nil {
					return lErr
				}
				others := 0
				for _, st := range curStates {
					if st.UserID != userID {
						others++
					}
				}
				if others >= int(ch.UserLimit) {
					return errs.ErrVoiceChannelFull.WrapMsg("voice channel has reached its userLimit")
				}
			}

			joinID := newPrefixedID("vc_")
			var token, lkURL string
			if s.rtc != nil {
				meta := &dto.ParticipantMetaData{
					GuildVoiceJoinID: joinID,
					UserInfo: &dto.UserInfo{
						UserID:   userID,
						Nickname: nick,
						Account:  account,
					},
				}
				var tErr error
				token, lkURL, tErr = s.rtc.GetJoinTokenWithGrant(lockCtx, roomName, userID, meta, grant)
				if tErr != nil {
					return tErr
				}
			}

			newState := model.VoiceMemberState{
				JoinID:       joinID,
				GuildID:      guild.GuildID,
				ChannelID:    channelID,
				UserID:       userID,
				Nickname:     nick,
				AvatarColor:  deterministicAvatarColor(userID),
				RoleBadge:    badge,
				SelfMuted:    selfMuted,
				SelfDeafened: selfDeafened,
				JoinedAtMs:   time.Now().UnixMilli(),
			}
			var channelStates []model.VoiceMemberState
			var jErr error
			prevEvicted, channelStates, jErr = s.voice.JoinVoice(lockCtx, newState)
			if jErr != nil {
				return jErr
			}
			joinedState = newState
			for _, st := range channelStates {
				if st.UserID == userID {
					joinedState = st
					break
				}
			}

			voiceDTOs := make([]dto.VoiceMemberStateDto, 0, len(channelStates))
			for _, st := range channelStates {
				voiceDTOs = append(voiceDTOs, toVoiceStateDTO(st))
			}
			resp = &dto.JoinVoiceResp{
				GuildID:     guild.GuildID,
				ChannelID:   channelID,
				RoomName:    roomName,
				LiveKitURL:  lkURL,
				Token:       token,
				VoiceStates: voiceDTOs,
			}
			return nil
		})
		if err != nil {
			return err
		}
		if prevEvicted != nil && (prevEvicted.GuildID != guild.GuildID || prevEvicted.ChannelID != channelID) {
			s.removeLiveKitParticipantBestEffort(userLockCtx, prevEvicted.GuildID, prevEvicted.ChannelID, userID)
			s.broadcastVoiceState(userLockCtx, *prevEvicted, true)
		}
		s.broadcastVoiceState(userLockCtx, joinedState, false)
		return nil
	})
	if lockErr != nil {
		return nil, lockErr
	}
	if passwordVerified {
		s.recordChannelPasswordUnlocked(ctx, guild.GuildID, channelID, userID, ch.PasswordHash)
	}

	return resp, nil
}

// UpdateVoiceState handles POST /guild/update_voice_state.
func (s *Service) UpdateVoiceState(ctx context.Context, req *dto.UpdateVoiceStateReq) (*dto.UpdateVoiceStateResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, member, roles, _, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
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
	if ch.Kind != model.ChannelKindVoice {
		return nil, errs.ErrArgs.WrapMsg("channel is not a voice channel")
	}
	parentCat := s.loadParentCategoryBestEffort(ctx, guild.GuildID, ch)
	effPerms := computeChannelEffectivePerms(guild, member, roles, parentCat, ch)
	if req.ScreenSharing && !hasPerm(effPerms, model.PermShareScreen) {
		return nil, errs.ErrGuildPermissionDenied.WrapMsg("missing PermShareScreen")
	}

	selfDeafened := req.SelfDeafened
	selfMuted := req.SelfMuted
	if selfDeafened {
		selfMuted = true
	}
	shareTitle := trimRunes(req.ShareTitle, 64)
	if !req.ScreenSharing {
		shareTitle = ""
	}

	var updated *model.VoiceMemberState
	lockErr := events.WithUserJoinLocks(ctx, s.rdb, []string{userID}, func(userLockCtx context.Context) error {
		err := s.withVoiceChannelLock(userLockCtx, guild.GuildID, channelID, func(lockCtx context.Context) error {
			var uErr error
			updated, uErr = s.voice.UpdateVoiceState(lockCtx, guild.GuildID, channelID, userID, func(cur *model.VoiceMemberState) error {
				cur.SelfMuted = selfMuted
				cur.SelfDeafened = selfDeafened
				cur.ScreenSharing = req.ScreenSharing
				cur.ShareTitle = shareTitle
				cur.CameraOn = req.CameraOn
				return nil
			})
			return uErr
		})
		if err == nil && updated != nil {
			s.broadcastVoiceState(userLockCtx, *updated, false)
		}
		return err
	})
	if lockErr != nil {
		return nil, lockErr
	}
	return &dto.UpdateVoiceStateResp{
		VoiceState: toVoiceStateDTO(*updated),
	}, nil
}

// LeaveVoice handles POST /guild/leave_voice.
func (s *Service) LeaveVoice(ctx context.Context, req *dto.LeaveVoiceReq) (*dto.LeaveVoiceResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	userID := strings.TrimSpace(req.OperatorUserID)
	guild, _, _, _, _, _, err := s.requireGuildAndMember(ctx, req.GuildID, userID)
	if err != nil {
		return nil, err
	}
	channelID := strings.TrimSpace(req.ChannelID)
	var (
		evicted *model.VoiceMemberState
		removed bool
	)
	lockErr := events.WithUserJoinLocks(ctx, s.rdb, []string{userID}, func(userLockCtx context.Context) error {
		targetChannel := channelID
		if targetChannel == "" {
			if cur, _ := s.voice.GetVoiceState(userLockCtx, guild.GuildID, userID); cur != nil {
				targetChannel = cur.ChannelID
			}
		}
		err := s.withVoiceChannelLock(userLockCtx, guild.GuildID, targetChannel, func(lockCtx context.Context) error {
			var lErr error
			evicted, removed, lErr = s.voice.LeaveVoice(lockCtx, guild.GuildID, channelID, userID)
			return lErr
		})
		if err == nil && removed && evicted != nil {
			s.removeLiveKitParticipantBestEffort(userLockCtx, guild.GuildID, evicted.ChannelID, userID)
			s.broadcastVoiceState(userLockCtx, *evicted, true)
		}
		return err
	})
	if lockErr != nil {
		return nil, lockErr
	}
	if removed && evicted != nil && channelID == "" {
		channelID = evicted.ChannelID
	}
	return &dto.LeaveVoiceResp{
		GuildID:   guild.GuildID,
		ChannelID: channelID,
	}, nil
}

func isAgentWebhookParticipant(identity, kind string) bool {
	upperKind := strings.ToUpper(strings.TrimSpace(kind))
	id := strings.TrimSpace(identity)
	return strings.Contains(upperKind, "AGENT") ||
		strings.HasPrefix(id, "lk-agent-") ||
		strings.HasPrefix(id, "agent-") ||
		strings.HasPrefix(id, "agent_") ||
		strings.HasPrefix(id, "bot_")
}

func (s *Service) claimWebhookEventID(ctx context.Context, eventID string) bool {
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return true
	}
	if s.rdb != nil {
		ok, err := s.rdb.SetNX(ctx, redisrepo.LiveKitWebhookEventKey("guild:"+eventID), "1", webhookEventDedupTTL).Result()
		if err == nil {
			return ok
		}
	}
	nowMs := time.Now().UnixMilli()
	s.webhookMu.Lock()
	defer s.webhookMu.Unlock()
	if exp, seen := s.seenEvents[eventID]; seen && exp > nowMs {
		return false
	}
	if len(s.seenEvents) > 4096 {
		for k, exp := range s.seenEvents {
			if exp <= nowMs {
				delete(s.seenEvents, k)
			}
		}
	}
	s.seenEvents[eventID] = nowMs + int64(webhookEventDedupTTL/time.Millisecond)
	return true
}

func (s *Service) rollbackWebhookEventID(ctx context.Context, eventID string) {
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return
	}
	if s.rdb != nil {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_ = s.rdb.Del(delCtx, redisrepo.LiveKitWebhookEventKey("guild:"+eventID)).Err()
		cancel()
	}
	s.webhookMu.Lock()
	delete(s.seenEvents, eventID)
	s.webhookMu.Unlock()
}

// The per-user lock must span the check, state mutation and final commit.
func (s *Service) allowWebhookMonotonicTS(ctx context.Context, roomName, identity, eventName string, createdAt int64, commit bool) bool {
	if createdAt <= 0 || roomName == "" {
		return true
	}
	scopeIdentity := identity
	if scopeIdentity == "" {
		scopeIdentity = "_room_"
	}
	if s.rdb != nil {
		tsKey := redisrepo.LiveKitWebhookTimestampKey("guild:"+roomName, scopeIdentity)
		ok, err := luaGuildWebhookCheckTS.Run(ctx, s.rdb, []string{tsKey}, createdAt, eventName, int64(webhookEventDedupTTL.Seconds()), commit).Int()
		if err == nil {
			return ok == 1
		}
	}
	scopeKey := roomName + ":" + scopeIdentity
	s.webhookMu.Lock()
	defer s.webhookMu.Unlock()
	if s.lastWebhookTS == nil {
		s.lastWebhookTS = make(map[string]guildWebhookTSMarker)
	}
	if prev, ok := s.lastWebhookTS[scopeKey]; ok {
		if createdAt < prev.ts {
			return false
		}
		if createdAt == prev.ts {
			if prev.event == "participant_left" || prev.event == "room_finished" {
				return false
			}
			if prev.event == "track_unpublished" && eventName == "track_published" {
				return false
			}
		}
	}
	if !commit {
		return true
	}
	if len(s.lastWebhookTS) >= 4096 {
		clear(s.lastWebhookTS)
	}
	s.lastWebhookTS[scopeKey] = guildWebhookTSMarker{
		ts:    createdAt,
		event: eventName,
	}
	return true
}

func isWebhookOlderThanSessionJoin(webhookCreatedAt int64, joinedAtMs int64) bool {
	if webhookCreatedAt <= 0 || joinedAtMs <= 0 {
		return false
	}
	// Only compare against real Unix timestamps (>= year 2001 in seconds or milliseconds).
	var webhookMs int64
	switch {
	case webhookCreatedAt >= 1_000_000_000_000:
		webhookMs = webhookCreatedAt
	case webhookCreatedAt >= 1_000_000_000:
		// LiveKit webhook CreatedAt has 1-second resolution; allow 1000ms sub-second tolerance for same-second joins.
		webhookMs = webhookCreatedAt*1000 + 999
	default:
		return false
	}
	return webhookMs < joinedAtMs
}

// HandleLiveKitWebhookEvent reconciles LiveKit `guild_<guildId>_vc_<channelId>` room/participant/track transitions.
func (s *Service) HandleLiveKitWebhookEvent(ctx context.Context, req *dto.LiveKitWebhookEventReq) (*dto.LiveKitWebhookEventResp, error) {
	if req == nil {
		return &dto.LiveKitWebhookEventResp{Handled: false}, nil
	}
	guildID, channelID, ok := model.ParseGuildVoiceRoomName(req.RoomName)
	if !ok {
		return &dto.LiveKitWebhookEventResp{Handled: false}, nil
	}
	identity := strings.TrimSpace(req.ParticipantIdentity)
	if isAgentWebhookParticipant(identity, req.ParticipantKind) {
		return &dto.LiveKitWebhookEventResp{Handled: true}, nil
	}
	if !s.claimWebhookEventID(ctx, req.EventID) {
		return &dto.LiveKitWebhookEventResp{Handled: true}, nil
	}

	resp, err := s.processGuildWebhookEvent(ctx, guildID, channelID, strings.TrimSpace(req.RoomName), identity, req)
	if err != nil {
		s.rollbackWebhookEventID(ctx, req.EventID)
		return nil, err
	}
	return resp, nil
}

// A participant's application join and RTC connection have distinct lifetimes.
func (s *Service) matchesVoiceParticipant(ctx context.Context, st *model.VoiceMemberState, channelID string, req *dto.LiveKitWebhookEventReq) (bool, error) {
	if st == nil || st.ChannelID != channelID || isWebhookOlderThanSessionJoin(req.CreatedAt, st.JoinedAtMs) {
		return false, nil
	}
	if req.GuildVoiceJoinID != st.JoinID {
		// Reduced events may omit metadata. Only a previously bound SID can identify the owner.
		if req.GuildVoiceJoinID != "" || st.ParticipantSID == "" || st.ParticipantSID != req.ParticipantSID {
			return false, nil
		}
	}
	sidChanged := st.ParticipantSID != "" && st.ParticipantSID != req.ParticipantSID
	joining := req.Event == "participant_joined"
	if sidChanged && (!joining || req.ParticipantSID == "") {
		return false, nil
	}
	if !sidChanged && st.RoomSID != "" && req.RoomSID != "" && st.RoomSID != req.RoomSID {
		return false, nil
	}

	// The RTC may have replaced p1 with p2 before either webhook arrives.
	// Query one participant, not the whole room, on a conflicting join or a departure.
	if sidChanged || (req.Event == "participant_left" && req.ParticipantSID != "") {
		rtc, ok := s.rtc.(interface {
			GetParticipantSID(context.Context, string, string) (string, error)
		})
		if !ok {
			return !sidChanged, nil
		}
		rpcCtx, cancel := context.WithTimeout(ctx, voicePatrolRPCTimeout)
		defer cancel()
		current, err := rtc.GetParticipantSID(rpcCtx, req.RoomName, st.UserID)
		if isLiveKitNotFoundError(err) {
			return !joining, nil
		}
		if err != nil {
			return false, err
		}
		return current == req.ParticipantSID, nil
	}
	return true, nil
}

func (s *Service) processGuildWebhookEvent(
	ctx context.Context,
	guildID, channelID, roomName, identity string,
	req *dto.LiveKitWebhookEventReq,
) (*dto.LiveKitWebhookEventResp, error) {
	eventName := strings.TrimSpace(req.Event)
	handled := &dto.LiveKitWebhookEventResp{Handled: true}
	switch eventName {
	case "room_finished":
		if req.RoomSID == "" {
			return handled, nil
		}
		members, err := s.voice.ListChannelVoiceStates(ctx, guildID, channelID)
		if err != nil {
			return nil, err
		}
		for _, st := range members {
			if req.RoomSID != st.RoomSID || isWebhookOlderThanSessionJoin(req.CreatedAt, st.JoinedAtMs) {
				continue
			}
			if err := s.removeVoiceMember(ctx, guildID, channelID, st.UserID, &st, false); err != nil {
				return nil, err
			}
		}
		return handled, nil
	case "track_published", "track_unpublished":
		if !strings.EqualFold(strings.TrimSpace(req.TrackSource), "SCREEN_SHARE") {
			return handled, nil
		}
	case "participant_joined", "participant_left":
	default:
		return handled, nil
	}
	if identity == "" {
		return handled, nil
	}

	err := events.WithUserJoinLocks(ctx, s.rdb, []string{identity}, func(userCtx context.Context) error {
		var (
			changed    *model.VoiceMemberState
			evictGhost bool
		)
		err := s.withVoiceChannelLock(userCtx, guildID, channelID, func(lockCtx context.Context) error {
			existing, err := s.voice.GetVoiceState(lockCtx, guildID, identity)
			if err != nil && !errs.IsCode(err, errs.RecordNotFoundError) {
				return err
			}
			match, err := s.matchesVoiceParticipant(lockCtx, existing, channelID, req)
			if err != nil {
				return err
			}
			if !match {
				if (eventName == "participant_joined" || eventName == "track_published") &&
					(existing == nil || strings.TrimSpace(existing.ChannelID) != channelID) {
					evictGhost = true
				}
				return nil
			}
			scope := identity + ":" + existing.JoinID
			if !s.allowWebhookMonotonicTS(lockCtx, roomName, scope, eventName, req.CreatedAt, false) {
				return nil
			}
			if eventName == "participant_left" {
				var removed bool
				changed, removed, err = s.voice.LeaveVoice(lockCtx, guildID, channelID, identity)
				if !removed {
					changed = nil
				}
			} else {
				changed, err = s.voice.UpdateVoiceState(lockCtx, guildID, channelID, identity, func(st *model.VoiceMemberState) error {
					if req.RoomSID != "" {
						st.RoomSID = req.RoomSID
					}
					if req.ParticipantSID != "" {
						st.ParticipantSID = req.ParticipantSID
					}
					if eventName != "participant_joined" {
						st.ScreenSharing = eventName == "track_published"
						if !st.ScreenSharing {
							st.ShareTitle = ""
						}
					}
					return nil
				})
			}
			if errs.IsCode(err, errs.RecordNotFoundError) {
				changed = nil
				return nil
			}
			if err == nil && changed != nil {
				s.allowWebhookMonotonicTS(lockCtx, roomName, scope, eventName, req.CreatedAt, true)
			}
			return err
		})
		if err == nil && evictGhost {
			s.removeLiveKitParticipantBestEffort(userCtx, guildID, channelID, identity)
		}
		// A new join must not publish before the previous left event.
		if err == nil && changed != nil && eventName != "participant_joined" {
			s.broadcastVoiceState(userCtx, *changed, eventName == "participant_left")
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return handled, nil
}
