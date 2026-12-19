// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// MeetingCache provides cache-aside JSON storage for MeetingInfo and 9-digit ID sequence generation.
type MeetingCache struct {
	rdb     goredis.UniversalClient
	baseTTL time.Duration
}

// NewMeetingCache constructs a MeetingCache backed by rdb.
func NewMeetingCache(rdb goredis.UniversalClient) *MeetingCache {
	return &MeetingCache{
		rdb:     rdb,
		baseTTL: DefaultEntityCacheTTL,
	}
}

func (c *MeetingCache) ttl() time.Duration {
	base := DefaultEntityCacheTTL
	if c != nil && c.baseTTL > 0 {
		base = c.baseTTL
	}
	return RandomizedCacheTTL(base)
}

// GetMeeting fetches a cached meeting by meetingID, returning errs.ErrRecordNotFound on cache miss.
func (c *MeetingCache) GetMeeting(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	if c == nil || c.rdb == nil || strings.TrimSpace(meetingID) == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting cache miss")
	}
	return getJSON[model.MeetingInfo](ctx, c.rdb, MeetingInfoKey(meetingID))
}

// GetMeetingsBatch fetches cached meetings for meetingIDs, returning (hits, misses, err).
func (c *MeetingCache) GetMeetingsBatch(ctx context.Context, meetingIDs []string) (map[string]*model.MeetingInfo, []string, error) {
	return getJSONBatch(ctx, c.rdb, meetingIDs, MeetingInfoKey, func(m *model.MeetingInfo) string { return m.MeetingID })
}

// SetMeeting caches m under cohavora:cache:meeting:<meetingID> with randomized 12h +/-20% TTL.
func (c *MeetingCache) SetMeeting(ctx context.Context, m *model.MeetingInfo) error {
	if c == nil || c.rdb == nil || m == nil {
		return nil
	}
	return c.SetMeetings(ctx, []*model.MeetingInfo{m})
}

// SetMeetings caches all non-nil meetings under cohavora:cache:meeting:<meetingID>.
func (c *MeetingCache) SetMeetings(ctx context.Context, meetings []*model.MeetingInfo) error {
	if c == nil || c.rdb == nil || len(meetings) == 0 {
		return nil
	}
	entries := make(map[string][]byte, len(meetings))
	for _, m := range meetings {
		if m == nil || strings.TrimSpace(m.MeetingID) == "" {
			continue
		}
		raw, err := json.Marshal(m)
		if err != nil {
			return errs.Wrap(err)
		}
		entries[MeetingInfoKey(m.MeetingID)] = raw
	}
	return setBytesBatch(ctx, c.rdb, entries, c.ttl)
}

// DeleteMeeting invalidates cohavora:cache:meeting:<meetingID>.
func (c *MeetingCache) DeleteMeeting(ctx context.Context, meetingID string) error {
	if strings.TrimSpace(meetingID) == "" {
		return nil
	}
	return c.DeleteMeetings(ctx, []string{meetingID})
}

// DeleteMeetings invalidates cached entries for all specified meetingIDs.
func (c *MeetingCache) DeleteMeetings(ctx context.Context, meetingIDs []string) error {
	if c == nil || c.rdb == nil {
		return nil
	}
	keys := make([]string, 0, len(meetingIDs))
	for _, id := range meetingIDs {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			keys = append(keys, MeetingInfoKey(trimmed))
		}
	}
	return deleteKeys(ctx, c.rdb, keys)
}

// NextMeetingID allocates a monotonic 9-digit zero-padded meeting ID via Redis INCR on GENERATE_MEETING_ID_KEY.
func (c *MeetingCache) NextMeetingID(ctx context.Context) (string, error) {
	if c == nil || c.rdb == nil {
		return "", errs.ErrInternalServer.WrapMsg("redis unavailable")
	}
	seq, err := c.rdb.Incr(ctx, GenerateMeetingIDKey()).Result()
	if err != nil {
		return "", errs.Wrap(err)
	}
	return fmt.Sprintf("%09d", seq), nil
}
