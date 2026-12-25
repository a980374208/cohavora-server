// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/mongo"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/inflight"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/repo/redis"
)

type meetingStore struct {
	db           repo.MeetingDB
	cache        *redis.MeetingCache
	seqGen       func(context.Context) (string, error)
	tx           repo.TxRunner
	meetingGroup inflight.Group[*model.MeetingInfo]
	catalogGroup inflight.Group[*model.MeetingInfo]
}

// NewMeetingStore constructs a repo.MeetingStore combining MongoDB MeetingDB,
// Redis cache-aside MeetingCache, optional sequence generator, and TxRunner.
func NewMeetingStore(db repo.MeetingDB, cache *redis.MeetingCache, seqGen func(context.Context) (string, error), tx repo.TxRunner) repo.MeetingStore {
	return &meetingStore{
		db:     db,
		cache:  cache,
		seqGen: seqGen,
		tx:     tx,
	}
}

func (s *meetingStore) Create(ctx context.Context, meetings []*model.MeetingInfo) error {
	if len(meetings) == 0 {
		return nil
	}
	if err := s.db.Create(ctx, meetings); err != nil {
		return err
	}
	if s.cache != nil {
		ids := make([]string, 0, len(meetings))
		for _, m := range meetings {
			if m != nil && m.MeetingID != "" {
				ids = append(ids, m.MeetingID)
			}
		}
		_ = s.cache.DeleteMeetings(ctx, ids)
	}
	return nil
}

func (s *meetingStore) Delete(ctx context.Context, meetingID string) error {
	if err := s.db.Delete(ctx, meetingID); err != nil {
		return err
	}
	if s.cache != nil {
		_ = s.cache.DeleteMeeting(ctx, meetingID)
	}
	return nil
}

func (s *meetingStore) TakeWithError(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	if repo.IsInTransaction(ctx) {
		return s.db.Take(ctx, meetingID)
	}
	if s.cache != nil {
		if m, err := s.cache.GetMeeting(ctx, meetingID); err == nil && m != nil {
			return m, nil
		}
	}
	return s.meetingGroup.Do(meetingID, func() (*model.MeetingInfo, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		m, err := s.db.Take(loadCtx, meetingID)
		if err != nil {
			return nil, err
		}
		if s.cache != nil && m != nil {
			_ = s.cache.SetMeeting(loadCtx, m)
		}
		return m, nil
	})
}

func (s *meetingStore) normalizeCatalogResult(m *model.MeetingInfo, err error) (*model.MeetingInfo, error) {
	if err != nil {
		if errs.ErrRecordNotFound.Is(err) || errors.Is(err, mongo.ErrNoDocuments) {
			return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
		}
		return nil, err
	}
	if m != nil && m.MeetingType == model.MeetingTypeDirectCall {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	return m, nil
}

func (s *meetingStore) TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	if repo.IsInTransaction(ctx) {
		m, err := s.db.TakeCatalog(ctx, meetingID)
		return s.normalizeCatalogResult(m, err)
	}
	// Catalog ownership queries must read fresh DB state and never consult or populate session cache.
	return s.catalogGroup.Do(meetingID, func() (*model.MeetingInfo, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		m, err := s.db.TakeCatalog(loadCtx, meetingID)
		return s.normalizeCatalogResult(m, err)
	})
}

func (s *meetingStore) FindByMeetingIDs(ctx context.Context, meetingIDs []string) ([]*model.MeetingInfo, error) {
	cleanIDs := deduplicateNonEmpty(meetingIDs)
	if len(cleanIDs) == 0 {
		return []*model.MeetingInfo{}, nil
	}
	if repo.IsInTransaction(ctx) {
		loaded, err := s.db.FindByMeetingIDs(ctx, cleanIDs)
		if err != nil {
			return nil, err
		}
		if loaded == nil {
			return []*model.MeetingInfo{}, nil
		}
		return loaded, nil
	}

	var hits map[string]*model.MeetingInfo
	misses := cleanIDs
	if s.cache != nil {
		if h, m, err := s.cache.GetMeetingsBatch(ctx, cleanIDs); err == nil {
			hits = h
			misses = m
		}
	}
	if hits == nil {
		hits = make(map[string]*model.MeetingInfo, len(cleanIDs))
	}

	if len(misses) > 0 {
		loaded, err := s.db.FindByMeetingIDs(ctx, misses)
		if err != nil {
			return nil, err
		}
		if s.cache != nil && len(loaded) > 0 {
			_ = s.cache.SetMeetings(ctx, loaded)
		}
		for _, m := range loaded {
			if m != nil && m.MeetingID != "" {
				hits[m.MeetingID] = m
			}
		}
	}

	out := make([]*model.MeetingInfo, 0, len(hits))
	for _, id := range cleanIDs {
		if m, ok := hits[id]; ok {
			out = append(out, m)
		}
	}
	return out, nil
}

func (s *meetingStore) FindByCreatorAndStatus(ctx context.Context, creatorUserID string, statuses []string) ([]*model.MeetingInfo, error) {
	return s.db.FindByCreatorAndStatus(ctx, creatorUserID, statuses)
}

func (s *meetingStore) FindVisibleMeetings(ctx context.Context, userID string, statuses []string) ([]*model.MeetingInfo, error) {
	return s.db.FindVisibleMeetings(ctx, userID, statuses)
}

func (s *meetingStore) FindByStatus(ctx context.Context, statuses []string) ([]*model.MeetingInfo, error) {
	return s.db.FindByStatus(ctx, statuses)
}

func (s *meetingStore) Update(ctx context.Context, meetingID string, fields map[string]any) error {
	if err := s.db.Update(ctx, meetingID, fields); err != nil {
		return err
	}
	if s.cache != nil {
		_ = s.cache.DeleteMeeting(ctx, meetingID)
	}
	return nil
}

var _ repo.MeetingConditionalUpdater = (*meetingStore)(nil)

func (s *meetingStore) UpdateIfStatus(ctx context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error) {
	updated, err := s.db.UpdateIfStatus(ctx, meetingID, expectedStatus, fields)
	if err != nil {
		return false, err
	}
	if updated && s.cache != nil {
		_ = s.cache.DeleteMeeting(ctx, meetingID)
	}
	return updated, nil
}

func (s *meetingStore) NextMeetingID(ctx context.Context) (string, error) {
	if s.seqGen != nil {
		id, err := s.seqGen(ctx)
		if err == nil {
			return id, nil
		}
		if s.cache != nil {
			if fbID, fbErr := s.cache.NextMeetingID(ctx); fbErr == nil {
				return fbID, nil
			}
		}
		return "", err
	}
	if s.db != nil {
		id, err := s.db.NextMeetingID(ctx)
		if err == nil {
			return id, nil
		}
		if s.cache != nil {
			if fbID, fbErr := s.cache.NextMeetingID(ctx); fbErr == nil {
				return fbID, nil
			}
		}
		return "", err
	}
	if s.cache != nil {
		return s.cache.NextMeetingID(ctx)
	}
	return "", errs.ErrInternalServer.WrapMsg("meeting ID generator unavailable")
}
