// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"strings"
	"time"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/inflight"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/repo/redis"
)

const defaultUserEpochCacheTTL = 24 * time.Hour

type userStore struct {
	db        repo.UserDB
	cache     *redis.UserCache
	seqGen    func(context.Context) (string, error)
	tx        repo.TxRunner
	acctGroup inflight.Group[*model.User]
}

// NewUserStore constructs a repo.UserStore combining MongoDB UserDB, Redis cache-aside UserCache,
// optional sequence generator, and TxRunner.
func NewUserStore(db repo.UserDB, cache *redis.UserCache, seqGen func(context.Context) (string, error), tx repo.TxRunner) repo.UserStore {
	return &userStore{
		db:     db,
		cache:  cache,
		seqGen: seqGen,
		tx:     tx,
	}
}

var _ repo.UserCacheInvalidator = (*userStore)(nil)

func (s *userStore) runTx(ctx context.Context, fn func(context.Context) error) error {
	if s.tx != nil {
		return s.tx.Transaction(ctx, fn)
	}
	return fn(ctx)
}

func (s *userStore) InvalidateUsers(ctx context.Context, userIDs, accounts []string) {
	if s.cache == nil || (len(userIDs) == 0 && len(accounts) == 0) {
		return
	}
	_ = s.cache.DeleteUsers(ctx, deduplicateNonEmpty(userIDs), deduplicateNonEmpty(accounts))
}

func (s *userStore) SyncUserEpochAfterTx(ctx context.Context, userID, account string, epoch int64) {
	s.invalidateAndSyncEpoch(ctx, userID, account, epoch)
}

func (s *userStore) Create(ctx context.Context, users []*model.User) error {
	if len(users) == 0 {
		return nil
	}
	if err := s.db.Create(ctx, users); err != nil {
		return err
	}
	if s.cache != nil && !repo.IsInTransaction(ctx) {
		ids := make([]string, 0, len(users))
		accts := make([]string, 0, len(users))
		for _, u := range users {
			if u == nil {
				continue
			}
			if u.UserID != "" {
				ids = append(ids, u.UserID)
			}
			if u.Account != "" {
				accts = append(accts, u.Account)
			}
		}
		_ = s.cache.DeleteUsers(ctx, ids, accts)
	}
	return nil
}

func (s *userStore) FindByUserIDs(ctx context.Context, userIDs []string) ([]*model.User, error) {
	cleanIDs := deduplicateNonEmpty(userIDs)
	if len(cleanIDs) == 0 {
		return []*model.User{}, nil
	}

	if repo.IsInTransaction(ctx) {
		loaded, err := s.db.Find(ctx, cleanIDs)
		if err != nil {
			return nil, err
		}
		if loaded == nil {
			return []*model.User{}, nil
		}
		return loaded, nil
	}

	var hits map[string]*model.User
	misses := cleanIDs
	if s.cache != nil {
		if h, m, err := s.cache.GetUsersBatch(ctx, cleanIDs); err == nil {
			hits = h
			misses = m
		}
	}
	if hits == nil {
		hits = make(map[string]*model.User, len(cleanIDs))
	}

	if len(misses) > 0 {
		loaded, err := s.db.Find(ctx, misses)
		if err != nil {
			return nil, err
		}
		if s.cache != nil && len(loaded) > 0 {
			_ = s.cache.SetUsers(ctx, loaded)
		}
		for _, u := range loaded {
			if u != nil && u.UserID != "" {
				hits[u.UserID] = u
			}
		}
	}

	out := make([]*model.User, 0, len(hits))
	for _, id := range cleanIDs {
		if u, ok := hits[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

func (s *userStore) FindWithError(ctx context.Context, userIDs []string) ([]*model.User, error) {
	cleanIDs := deduplicateNonEmpty(userIDs)
	if len(cleanIDs) == 0 {
		return []*model.User{}, nil
	}
	users, err := s.FindByUserIDs(ctx, cleanIDs)
	if err != nil {
		return nil, err
	}
	if len(users) != len(cleanIDs) {
		found := make(map[string]struct{}, len(users))
		for _, u := range users {
			if u != nil {
				found[u.UserID] = struct{}{}
			}
		}
		for _, id := range cleanIDs {
			if _, ok := found[id]; !ok {
				return nil, errs.ErrRecordNotFound.WrapMsg("user not found", "userID", id)
			}
		}
	}
	return users, nil
}

func (s *userStore) GetByAccount(ctx context.Context, account string) (*model.User, error) {
	account = strings.TrimSpace(account)
	if account == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	if repo.IsInTransaction(ctx) {
		return s.db.TakeByAccount(ctx, account)
	}
	if s.cache != nil {
		if u, err := s.cache.GetUserByAccount(ctx, account); err == nil && u != nil {
			return u, nil
		}
	}
	return s.acctGroup.Do(account, func() (*model.User, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		u, err := s.db.TakeByAccount(loadCtx, account)
		if err != nil {
			return nil, err
		}
		if s.cache != nil && u != nil {
			_ = s.cache.SetUser(loadCtx, u)
		}
		return u, nil
	})
}

func (s *userStore) FindByAccounts(ctx context.Context, accounts []string) ([]*model.User, error) {
	cleanAccts := deduplicateNonEmpty(accounts)
	if len(cleanAccts) == 0 {
		return []*model.User{}, nil
	}

	if repo.IsInTransaction(ctx) {
		loaded, err := s.db.FindByAccounts(ctx, cleanAccts)
		if err != nil {
			return nil, err
		}
		if loaded == nil {
			return []*model.User{}, nil
		}
		return loaded, nil
	}

	var hits map[string]*model.User
	misses := cleanAccts
	if s.cache != nil {
		if h, m, err := s.cache.GetUsersByAccounts(ctx, cleanAccts); err == nil {
			hits = h
			misses = m
		}
	}
	if hits == nil {
		hits = make(map[string]*model.User, len(cleanAccts))
	}

	if len(misses) > 0 {
		loaded, err := s.db.FindByAccounts(ctx, misses)
		if err != nil {
			return nil, err
		}
		if s.cache != nil && len(loaded) > 0 {
			_ = s.cache.SetUsers(ctx, loaded)
		}
		for _, u := range loaded {
			if u != nil && u.Account != "" {
				hits[u.Account] = u
			}
		}
	}

	out := make([]*model.User, 0, len(hits))
	for _, acct := range cleanAccts {
		if u, ok := hits[acct]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

func (s *userStore) TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error) {
	return s.db.TakeByExactIdentifier(ctx, identifier)
}

func (s *userStore) SearchByPrefix(ctx context.Context, keyword string, deptID string, restrictUserIDs []string, offset, limit int64) ([]*model.User, int64, error) {
	return s.db.SearchByPrefix(ctx, keyword, deptID, restrictUserIDs, offset, limit)
}

func (s *userStore) ListAll(ctx context.Context, keyword string, offset, limit int64) ([]*model.User, int64, error) {
	return s.db.ListAll(ctx, keyword, offset, limit)
}

var _ repo.UserCursorScanner = (*userStore)(nil)

func (s *userStore) ListAfterUserID(ctx context.Context, afterUserID string, limit int64) ([]*model.User, error) {
	return s.db.ListAfterUserID(ctx, afterUserID, limit)
}

func (s *userStore) UpdateProfile(ctx context.Context, userID, account string, fields map[string]any) error {
	if len(fields) == 0 {
		return nil
	}
	inTx := repo.IsInTransaction(ctx)
	if !inTx && strings.TrimSpace(account) == "" && s.cache != nil {
		if existing, err := s.db.TakeByUserID(ctx, userID); err == nil && existing != nil {
			account = existing.Account
		}
	}
	if err := s.db.UpdateByMap(ctx, userID, fields); err != nil {
		return err
	}
	if !inTx && s.cache != nil {
		accts := []string{account}
		if nextAcct, ok := fields["account"].(string); ok && nextAcct != "" && nextAcct != account {
			accts = append(accts, nextAcct)
		}
		_ = s.cache.DeleteUsers(ctx, []string{userID}, accts)
	}
	return nil
}

func (s *userStore) UpdatePassword(ctx context.Context, userID, account, passwordHash string) (int64, error) {
	var epoch int64
	err := s.runTx(ctx, func(txCtx context.Context) error {
		if err := s.db.UpdateByMap(txCtx, userID, map[string]any{
			"password":   passwordHash,
			"salt_value": "",
		}); err != nil {
			return err
		}
		var bumpErr error
		epoch, bumpErr = s.db.IncrementAuthEpoch(txCtx, userID)
		return bumpErr
	})
	if err != nil {
		return 0, err
	}
	if !repo.IsInTransaction(ctx) {
		s.invalidateAndSyncEpoch(ctx, userID, account, epoch)
	}
	return epoch, nil
}

func (s *userStore) IncrementAuthEpoch(ctx context.Context, userID, account string) (int64, error) {
	epoch, err := s.db.IncrementAuthEpoch(ctx, userID)
	if err != nil {
		return 0, err
	}
	if !repo.IsInTransaction(ctx) {
		s.invalidateAndSyncEpoch(ctx, userID, account, epoch)
	}
	return epoch, nil
}

func (s *userStore) UpdateStatusAndBumpEpoch(ctx context.Context, userID, account string, status int32) (int64, error) {
	epoch, err := s.db.UpdateStatusAndBumpEpoch(ctx, userID, status)
	if err != nil {
		return 0, err
	}
	if !repo.IsInTransaction(ctx) && s.cache != nil {
		if strings.TrimSpace(account) == "" {
			if cur, lookupErr := s.db.TakeByUserID(ctx, userID); lookupErr == nil && cur != nil {
				account = cur.Account
			}
		}
		_ = s.cache.DeleteUser(ctx, userID, account)
		_ = s.cache.SyncUserEpoch(ctx, userID, epoch, status, defaultUserEpochCacheTTL)
	}
	return epoch, nil
}

func (s *userStore) invalidateAndSyncEpoch(ctx context.Context, userID, account string, epoch int64) {
	if s.cache == nil {
		return
	}
	cur, err := s.db.TakeByUserID(ctx, userID)
	if err == nil && cur != nil {
		if strings.TrimSpace(account) == "" {
			account = cur.Account
		}
		_ = s.cache.DeleteUser(ctx, userID, account)
		_ = s.cache.SyncUserEpoch(ctx, userID, epoch, cur.Status, defaultUserEpochCacheTTL)
		return
	}
	_ = s.cache.DeleteUser(ctx, userID, account)
	_ = s.cache.DeleteUserEpoch(ctx, userID)
}

func (s *userStore) NextUserID(ctx context.Context) (string, error) {
	if s.seqGen != nil {
		id, err := s.seqGen(ctx)
		if err == nil {
			return id, nil
		}
		if s.cache != nil {
			if fbID, fbErr := s.cache.NextUserID(ctx); fbErr == nil {
				return fbID, nil
			}
		}
		return "", err
	}
	if s.db != nil {
		id, err := s.db.NextUserID(ctx)
		if err == nil {
			return id, nil
		}
		if s.cache != nil && !repo.IsInTransaction(ctx) {
			if fbID, fbErr := s.cache.NextUserID(ctx); fbErr == nil {
				return fbID, nil
			}
		}
		return "", err
	}
	if s.cache != nil && !repo.IsInTransaction(ctx) {
		return s.cache.NextUserID(ctx)
	}
	return "", errs.ErrInternalServer.WrapMsg("user ID generator unavailable")
}

func deduplicateNonEmpty(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		val := strings.TrimSpace(raw)
		if val == "" {
			continue
		}
		if _, exists := seen[val]; exists {
			continue
		}
		seen[val] = struct{}{}
		out = append(out, val)
	}
	return out
}
