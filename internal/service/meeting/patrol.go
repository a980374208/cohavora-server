// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package meeting

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
)

// RunStatusPatrol runs the periodic meeting lifecycle and direct-call grace patrol until ctx is canceled.
func (s *Service) RunStatusPatrol(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	interval := s.patrolInterval
	if interval <= 0 {
		interval = defaultPatrolInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.PatrolOnce(ctx); err != nil {
				logger.FromContext(ctx, s.log).Warn("meeting status patrol failed", zap.Error(err))
			}
		}
	}
}

// PatrolOnce executes one distributed-locked sweep completing or advancing expired Scheduled meetings,
// stale In-Progress meetings missing from LiveKit, and idle direct_call solo rooms.
func (s *Service) PatrolOnce(ctx context.Context) (sweepErr error) {
	if err := s.ensureMeetings(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !s.patrolMu.TryLock() {
		return nil
	}
	defer s.patrolMu.Unlock()

	if s.rdb != nil {
		acquired, finishLease, err := rediskeys.TryAcquireLeaseLock(
			ctx,
			s.rdb,
			rediskeys.MeetingPatrolLockKey(),
			patrolLockTTL,
		)
		if err != nil {
			return errs.WrapMsg(err, "acquire meeting patrol lock failed")
		}
		if !acquired {
			return nil
		}
		defer func() {
			if sweepErr != nil {
				finishLease(0)
				return
			}
			finishLease(s.patrolCooldownTTL())
		}()
	}

	var liveRooms map[string]*lklivekit.Room
	if s.rtc != nil {
		listCtx, listCancel := context.WithTimeout(ctx, patrolListRoomsTimeout)
		rooms, err := s.rtc.GetAllRooms(listCtx)
		listCancel()
		if err != nil {
			return errs.WrapMsg(err, "list livekit rooms for patrol failed")
		}
		liveRooms = make(map[string]*lklivekit.Room, len(rooms))
		for _, room := range rooms {
			if room != nil && room.GetName() != "" {
				liveRooms[room.GetName()] = room
			}
		}
	}

	now := time.Now()
	if err := s.completeExpiredScheduledMeetings(ctx, now, liveRooms); err != nil {
		return err
	}
	if err := s.reconcileInProgressMeetings(ctx, now, liveRooms); err != nil {
		return err
	}
	return nil
}

func (s *Service) patrolCooldownTTL() time.Duration {
	if s == nil || s.patrolInterval <= 0 || s.patrolInterval >= defaultPatrolInterval {
		return patrolLockTTL
	}
	cooldown := s.patrolInterval * 4 / 5
	if cooldown <= 0 {
		cooldown = time.Millisecond
	}
	if cooldown > patrolLockTTL {
		return patrolLockTTL
	}
	return cooldown
}

func advanceOrCompleteMeetingFields(m *model.MeetingInfo, now time.Time) map[string]any {
	if m != nil && strings.TrimSpace(m.RepeatType) != "" {
		nowSec := now.Unix()
		candidate := *m
		const maxCatchupSteps = 400
		for step := 0; step < maxCatchupSteps; step++ {
			nextScheduled, nextRepeatTimes, hasNext := nextRecurringScheduledTime(&candidate, now)
			if !hasNext {
				break
			}
			candidate.ScheduledTime = nextScheduled
			if candidate.RepeatTimes > 0 {
				candidate.RepeatTimes = nextRepeatTimes
			}
			endAt := nextScheduled
			if candidate.MeetingDuration > 0 {
				endAt += candidate.MeetingDuration
			}
			if endAt >= nowSec {
				fields := map[string]any{
					"status":         model.MeetingStatusScheduled,
					"scheduled_time": nextScheduled,
					"start_time":     int64(0),
				}
				if m.RepeatTimes > 0 {
					fields["repeat_times"] = candidate.RepeatTimes
				}
				return fields
			}
		}
	}
	return map[string]any{
		"status": model.MeetingStatusCompleted,
	}
}

func (s *Service) updateMeetingIfStatus(ctx context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error) {
	if updater, ok := s.meetings.(repo.MeetingConditionalUpdater); ok {
		return updater.UpdateIfStatus(ctx, meetingID, expectedStatus, fields)
	}
	cur, err := s.meetings.TakeWithError(ctx, meetingID)
	if err != nil {
		if isNotFoundError(err) {
			return false, nil
		}
		return false, err
	}
	if cur == nil || cur.Status != expectedStatus {
		return false, nil
	}
	if err := s.meetings.Update(ctx, meetingID, fields); err != nil {
		if isNotFoundError(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *Service) completeExpiredScheduledMeetings(ctx context.Context, now time.Time, liveRooms map[string]*lklivekit.Room) error {
	scheduled, err := s.meetings.FindByStatus(ctx, []string{model.MeetingStatusScheduled})
	if err != nil {
		return err
	}
	nowSec := now.Unix()
	for _, m := range scheduled {
		if m == nil || m.MeetingID == "" || m.ScheduledTime <= 0 {
			continue
		}
		if liveRooms != nil {
			if _, active := liveRooms[m.MeetingID]; active {
				continue
			}
		}
		endAt := m.ScheduledTime
		if m.MeetingDuration > 0 {
			endAt += m.MeetingDuration
		}
		if endAt >= nowSec {
			continue
		}
		meetingID := m.MeetingID
		if lErr := s.withRoomLock(ctx, meetingID, func() error {
			cur, tErr := s.meetings.TakeWithError(ctx, meetingID)
			if tErr != nil {
				if isNotFoundError(tErr) {
					return nil
				}
				return tErr
			}
			if cur == nil || cur.Status != model.MeetingStatusScheduled || cur.ScheduledTime <= 0 {
				return nil
			}
			curEndAt := cur.ScheduledTime
			if cur.MeetingDuration > 0 {
				curEndAt += cur.MeetingDuration
			}
			if curEndAt >= nowSec {
				return nil
			}
			if s.rtc != nil {
				rpcCtx, rpcCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
				_, rErr := s.rtc.RoomExists(rpcCtx, meetingID)
				rpcCancel()
				if rErr == nil {
					return nil
				}
				if !isNotFoundError(rErr) {
					logger.FromContext(ctx, s.log).Warn("recheck scheduled meeting livekit room failed; skipping patrol update",
						zap.Error(rErr),
						zap.String("meetingID", meetingID),
					)
					return nil
				}
			}
			_, uErr := s.updateMeetingIfStatus(ctx, meetingID, model.MeetingStatusScheduled, advanceOrCompleteMeetingFields(cur, now))
			return uErr
		}); lErr != nil {
			logger.FromContext(ctx, s.log).Warn("complete expired scheduled meeting failed",
				zap.Error(lErr),
				zap.String("meetingID", meetingID),
			)
		}
	}
	return nil
}

func (s *Service) reconcileInProgressMeetings(ctx context.Context, now time.Time, liveRooms map[string]*lklivekit.Room) error {
	if s.rtc == nil {
		return nil
	}
	inProgress, err := s.meetings.FindByStatus(ctx, []string{model.MeetingStatusInProgress})
	if err != nil {
		return err
	}
	for _, m := range inProgress {
		if m == nil || m.MeetingID == "" {
			continue
		}
		meetingID := m.MeetingID
		if _, live := liveRooms[meetingID]; !live {
			if lErr := s.withRoomLock(ctx, meetingID, func() error {
				cur, tErr := s.meetings.TakeWithError(ctx, meetingID)
				if tErr != nil {
					if isNotFoundError(tErr) {
						return nil
					}
					return tErr
				}
				if cur == nil || cur.Status != model.MeetingStatusInProgress {
					return nil
				}
				rpcCtx, rpcCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
				_, rErr := s.rtc.RoomExists(rpcCtx, meetingID)
				rpcCancel()
				if rErr == nil {
					return nil
				}
				if !isNotFoundError(rErr) {
					logger.FromContext(ctx, s.log).Warn("recheck livekit room existence failed; skipping patrol completion",
						zap.Error(rErr),
						zap.String("meetingID", meetingID),
					)
					return nil
				}
				updated, uErr := s.updateMeetingIfStatus(ctx, meetingID, model.MeetingStatusInProgress, advanceOrCompleteMeetingFields(cur, now))
				if uErr != nil {
					return uErr
				}
				if updated {
					s.cleanupClosedMeetingState(ctx, cur, nil)
				}
				return nil
			}); lErr != nil {
				logger.FromContext(ctx, s.log).Warn("complete missing livekit meeting failed",
					zap.Error(lErr),
					zap.String("meetingID", meetingID),
				)
			}
			continue
		}
		if s.isMeetingMetaDirty(ctx, meetingID) {
			s.reconcileDirtyRoomMetadata(ctx, meetingID)
		}
		if s.isMeetingPermDirty(ctx, meetingID) {
			s.reconcileDirtyRoomPermissions(ctx, meetingID)
		}
		if m.MeetingType == model.MeetingTypeDirectCall {
			s.enforceDirectCallSoloGrace(ctx, m, now)
		}
	}
	return nil
}

func (s *Service) reconcileDirtyRoomMetadata(ctx context.Context, meetingID string) {
	if s == nil || s.rtc == nil || meetingID == "" {
		return
	}
	if lErr := s.withRoomLock(ctx, meetingID, func() error {
		if !s.isMeetingMetaDirty(ctx, meetingID) {
			return nil
		}
		cur, tErr := s.meetings.TakeWithError(ctx, meetingID)
		if tErr != nil {
			if isNotFoundError(tErr) {
				s.clearMeetingMetaDirty(ctx, meetingID)
				return nil
			}
			return tErr
		}
		if cur == nil || cur.Status != model.MeetingStatusInProgress {
			s.clearMeetingMetaDirty(ctx, meetingID)
			return nil
		}
		readCtx, readCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
		remote, rErr := s.rtc.GetRoomData(readCtx, meetingID)
		readCancel()
		if rErr != nil {
			if isNotFoundError(rErr) {
				s.clearMeetingMetaDirty(ctx, meetingID)
				return nil
			}
			logger.FromContext(ctx, s.log).Warn("patrol metadata reconcile read failed; retaining dirty marker",
				zap.Error(rErr),
				zap.String("meetingID", meetingID),
			)
			return nil
		}
		detail, dErr := s.catalog.BuildMeetingDetailWithMetadata(ctx, cur, remote, nil)
		if dErr != nil {
			logger.FromContext(ctx, s.log).Warn("patrol metadata reconcile build detail failed; retaining dirty marker",
				zap.Error(dErr),
				zap.String("meetingID", meetingID),
			)
			return nil
		}
		var personal []*dto.PersonalData
		if remote != nil {
			personal = remote.PersonalData
		}
		targetMeta := &dto.MeetingMetadata{
			Detail:       sanitizeDetailForRoomMetadata(detail),
			PersonalData: personal,
		}
		if remote != nil && meetingDetailsEqual(remote.Detail, targetMeta.Detail) {
			s.clearMeetingMetaDirty(ctx, meetingID)
			return nil
		}
		updCtx, updCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
		uErr := s.rtc.UpdateMetadata(updCtx, targetMeta)
		updCancel()
		if uErr == nil || isNotFoundError(uErr) {
			s.clearMeetingMetaDirty(ctx, meetingID)
			return nil
		}
		logger.FromContext(ctx, s.log).Warn("patrol metadata reconcile update failed; retaining dirty marker",
			zap.Error(uErr),
			zap.String("meetingID", meetingID),
		)
		return nil
	}); lErr != nil {
		logger.FromContext(ctx, s.log).Warn("patrol metadata reconcile lock or DB read failed",
			zap.Error(lErr),
			zap.String("meetingID", meetingID),
		)
	}
}

func (s *Service) reconcileDirtyRoomPermissions(ctx context.Context, meetingID string) {
	if s == nil || s.rtc == nil || meetingID == "" {
		return
	}
	if lErr := s.withRoomLock(ctx, meetingID, func() error {
		if !s.isMeetingPermDirty(ctx, meetingID) {
			return nil
		}
		cur, tErr := s.meetings.TakeWithError(ctx, meetingID)
		if tErr != nil {
			if isNotFoundError(tErr) {
				s.clearMeetingPermDirty(ctx, meetingID)
				return nil
			}
			return tErr
		}
		if cur == nil || cur.Status != model.MeetingStatusInProgress {
			s.clearMeetingPermDirty(ctx, meetingID)
			return nil
		}
		readCtx, readCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
		remote, rErr := s.rtc.GetRoomData(readCtx, meetingID)
		readCancel()
		if rErr != nil {
			if isNotFoundError(rErr) {
				s.clearMeetingPermDirty(ctx, meetingID)
				return nil
			}
			logger.FromContext(ctx, s.log).Warn("patrol permission reconcile read failed; retaining dirty marker",
				zap.Error(rErr),
				zap.String("meetingID", meetingID),
			)
			return nil
		}
		syncCtx, syncCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
		s.syncRoomParticipantsMediaPermissions(syncCtx, meetingID, remote, cur, nil)
		syncCancel()
		return nil
	}); lErr != nil {
		logger.FromContext(ctx, s.log).Warn("patrol permission reconcile lock or DB read failed",
			zap.Error(lErr),
			zap.String("meetingID", meetingID),
		)
	}
}

func (s *Service) enforceDirectCallSoloGrace(ctx context.Context, m *model.MeetingInfo, now time.Time) {
	meetingID := m.MeetingID
	rpcCtx, rpcCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
	pIDs, err := s.rtc.GetParticipantUserIDs(rpcCtx, meetingID)
	rpcCancel()
	if err != nil {
		if isNotFoundError(err) {
			_ = s.withRoomLock(ctx, meetingID, func() error {
				cur, tErr := s.meetings.TakeWithError(ctx, meetingID)
				if tErr != nil || cur == nil || cur.Status != model.MeetingStatusInProgress {
					return nil
				}
				checkCtx, checkCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
				_, rErr := s.rtc.RoomExists(checkCtx, meetingID)
				checkCancel()
				if rErr == nil || !isNotFoundError(rErr) {
					return nil
				}
				updated, uErr := s.updateMeetingIfStatus(ctx, meetingID, model.MeetingStatusInProgress, advanceOrCompleteMeetingFields(cur, now))
				if uErr == nil && updated {
					s.cleanupClosedMeetingState(ctx, cur, nil)
				}
				return uErr
			})
		}
		return
	}
	humans := filterNonAgentIdentities(pIDs)
	if len(humans) > 1 {
		s.clearSoloSince(ctx, meetingID)
		return
	}

	sinceSec, recordedNow := s.getOrSetSoloSince(ctx, meetingID, now.Unix())
	if recordedNow || sinceSec <= 0 {
		return
	}
	if now.Unix()-sinceSec < int64(directCallSoloGrace.Seconds()) {
		return
	}

	if lErr := s.withRoomLock(ctx, meetingID, func() error {
		cur, tErr := s.meetings.TakeWithError(ctx, meetingID)
		if tErr != nil {
			if isNotFoundError(tErr) {
				return nil
			}
			return tErr
		}
		if cur == nil || cur.Status != model.MeetingStatusInProgress {
			return nil
		}
		recheckCtx, recheckCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
		freshIDs, pErr := s.rtc.GetParticipantUserIDs(recheckCtx, meetingID)
		recheckCancel()
		if pErr != nil {
			if !isNotFoundError(pErr) {
				logger.FromContext(ctx, s.log).Warn("recheck direct_call participants failed; skipping close",
					zap.Error(pErr),
					zap.String("meetingID", meetingID),
				)
				return nil
			}
			updated, uErr := s.updateMeetingIfStatus(ctx, meetingID, model.MeetingStatusInProgress, advanceOrCompleteMeetingFields(cur, now))
			if uErr != nil {
				return uErr
			}
			if updated {
				s.cleanupClosedMeetingState(ctx, cur, humans)
			}
			return nil
		}
		freshHumans := filterNonAgentIdentities(freshIDs)
		if len(freshHumans) > 1 {
			s.clearSoloSince(ctx, meetingID)
			return nil
		}
		closeCtx, closeCancel := context.WithTimeout(ctx, patrolRoomRPCTimeout)
		closeErr := s.rtc.CloseRoom(closeCtx, meetingID)
		closeCancel()
		if closeErr != nil && !isNotFoundError(closeErr) {
			logger.FromContext(ctx, s.log).Warn("close idle direct_call room failed",
				zap.Error(closeErr),
				zap.String("meetingID", meetingID),
			)
			return nil
		}
		updated, uErr := s.updateMeetingIfStatus(ctx, meetingID, model.MeetingStatusInProgress, advanceOrCompleteMeetingFields(cur, now))
		if uErr != nil {
			return uErr
		}
		if updated {
			s.cleanupClosedMeetingState(ctx, cur, freshHumans)
		}
		return nil
	}); lErr != nil {
		logger.FromContext(ctx, s.log).Warn("mark closed direct_call completed failed",
			zap.Error(lErr),
			zap.String("meetingID", meetingID),
		)
	}
}

func (s *Service) getOrSetSoloSince(ctx context.Context, meetingID string, nowSec int64) (sinceSec int64, newlySet bool) {
	if s.rdb != nil {
		soloKey := rediskeys.MeetingSoloSinceKey(meetingID)
		ok, err := s.rdb.SetNX(ctx, soloKey, strconv.FormatInt(nowSec, 10), directCallSoloKeyTTL).Result()
		if err != nil {
			return 0, false
		}
		if ok {
			return nowSec, true
		}
		raw, gErr := s.rdb.Get(ctx, soloKey).Result()
		if errors.Is(gErr, goredis.Nil) {
			return 0, false
		}
		if gErr != nil {
			return 0, false
		}
		parsed, pErr := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if pErr != nil {
			return 0, false
		}
		return parsed, false
	}

	s.soloMu.Lock()
	defer s.soloMu.Unlock()
	if s.soloSince == nil {
		s.soloSince = make(map[string]int64)
	}
	if prev, ok := s.soloSince[meetingID]; ok {
		return prev, false
	}
	s.soloSince[meetingID] = nowSec
	return nowSec, true
}

func (s *Service) clearSoloSince(ctx context.Context, meetingID string) {
	if s.rdb != nil {
		_ = s.rdb.Del(ctx, rediskeys.MeetingSoloSinceKey(meetingID)).Err()
	}
	s.soloMu.Lock()
	if s.soloSince != nil {
		delete(s.soloSince, meetingID)
	}
	s.soloMu.Unlock()
}

func (s *Service) cleanupClosedMeetingState(ctx context.Context, m *model.MeetingInfo, activeHumans []string) {
	s.clearSoloSince(ctx, m.MeetingID)
	s.clearMeetingMetaDirty(ctx, m.MeetingID)
	s.clearMeetingPermDirty(ctx, m.MeetingID)
	users := make(map[string]struct{})
	if m.CreatorUserID != "" {
		users[m.CreatorUserID] = struct{}{}
	}
	if callerPeer, calleePeer := directCallPeers(m); callerPeer != "" || calleePeer != "" {
		if callerPeer != "" {
			users[callerPeer] = struct{}{}
		}
		if calleePeer != "" {
			users[calleePeer] = struct{}{}
		}
	}
	for _, inv := range m.InviteeUserIDs {
		if inv != "" {
			users[inv] = struct{}{}
		}
	}
	for _, uid := range activeHumans {
		if uid != "" {
			users[uid] = struct{}{}
		}
	}
	for uid := range users {
		s.clearUserInMeetingAndMarkIdle(ctx, uid, m.MeetingID)
		s.clearParticipantSession(ctx, m.MeetingID, uid)
	}
}
