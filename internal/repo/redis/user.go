// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	randv2 "math/rand/v2"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	// DefaultEntityCacheTTL is the base 12-hour TTL for cache-aside user and meeting entries.
	DefaultEntityCacheTTL = 12 * time.Hour
	// MinEntityCacheTTL is the lower -20% jitter bound (9h36m).
	MinEntityCacheTTL = DefaultEntityCacheTTL - DefaultEntityCacheTTL/5
	// MaxEntityCacheTTL is the upper +20% jitter bound (14h24m).
	MaxEntityCacheTTL = DefaultEntityCacheTTL + DefaultEntityCacheTTL/5

	defaultUserEpochTTL = 24 * time.Hour
)

// UserCache provides cache-aside JSON storage for users and fallback sequence generation in Redis.
type UserCache struct {
	rdb     goredis.UniversalClient
	baseTTL time.Duration
}

// NewUserCache constructs a UserCache backed by rdb.
func NewUserCache(rdb goredis.UniversalClient) *UserCache {
	return &UserCache{
		rdb:     rdb,
		baseTTL: DefaultEntityCacheTTL,
	}
}

// RandomizedCacheTTL returns base jittered uniformly within +/-20% to prevent synchronized expiry spikes.
func RandomizedCacheTTL(base time.Duration) time.Duration {
	if base <= 0 {
		base = DefaultEntityCacheTTL
	}
	jitter := base / 5
	if jitter <= 0 {
		return base
	}
	span := int64(jitter) * 2
	delta := randv2.Int64N(span + 1)
	return base - jitter + time.Duration(delta)
}

func (c *UserCache) ttl() time.Duration {
	base := DefaultEntityCacheTTL
	if c != nil && c.baseTTL > 0 {
		base = c.baseTTL
	}
	return RandomizedCacheTTL(base)
}

// GetUser fetches a cached user by userID, returning errs.ErrRecordNotFound on cache miss.
func (c *UserCache) GetUser(ctx context.Context, userID string) (*model.User, error) {
	if c == nil || c.rdb == nil || strings.TrimSpace(userID) == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("user cache miss")
	}
	return getJSON[model.User](ctx, c.rdb, UserInfoKey(userID))
}

// GetUserByAccount fetches a cached user by account, returning errs.ErrRecordNotFound on cache miss.
func (c *UserCache) GetUserByAccount(ctx context.Context, account string) (*model.User, error) {
	if c == nil || c.rdb == nil || strings.TrimSpace(account) == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("user cache miss")
	}
	return getJSON[model.User](ctx, c.rdb, UserAccountInfoKey(account))
}

// GetUsersBatch fetches cached users for userIDs, returning (hits, misses, err).
func (c *UserCache) GetUsersBatch(ctx context.Context, userIDs []string) (map[string]*model.User, []string, error) {
	return getJSONBatch(ctx, c.rdb, userIDs, UserInfoKey, func(u *model.User) string { return u.UserID })
}

// GetUsersByAccounts fetches cached users for accounts, returning (hits, misses, err).
func (c *UserCache) GetUsersByAccounts(ctx context.Context, accounts []string) (map[string]*model.User, []string, error) {
	return getJSONBatch(ctx, c.rdb, accounts, UserAccountInfoKey, func(u *model.User) string { return u.Account })
}

// SetUser caches u under cohavora:cache:user:<userID> (and cohavora:cache:user_account:<account> when account is non-empty).
func (c *UserCache) SetUser(ctx context.Context, u *model.User) error {
	if c == nil || c.rdb == nil || u == nil {
		return nil
	}
	return c.SetUsers(ctx, []*model.User{u})
}

// SetUsers caches all non-nil users using randomized 12h +/-20% TTLs.
func (c *UserCache) SetUsers(ctx context.Context, users []*model.User) error {
	if c == nil || c.rdb == nil || len(users) == 0 {
		return nil
	}
	entries := make(map[string][]byte, len(users)*2)
	for _, u := range users {
		if u == nil {
			continue
		}
		raw, err := json.Marshal(u)
		if err != nil {
			return errs.Wrap(err)
		}
		if strings.TrimSpace(u.UserID) != "" {
			entries[UserInfoKey(u.UserID)] = raw
		}
		if strings.TrimSpace(u.Account) != "" {
			entries[UserAccountInfoKey(u.Account)] = raw
		}
	}
	return setBytesBatch(ctx, c.rdb, entries, c.ttl)
}

// DeleteUser removes cached USER_INFO and USER_ACCOUNT_INFO entries for userID and account.
func (c *UserCache) DeleteUser(ctx context.Context, userID, account string) error {
	var ids, accts []string
	if strings.TrimSpace(userID) != "" {
		ids = []string{userID}
	}
	if strings.TrimSpace(account) != "" {
		accts = []string{account}
	}
	return c.DeleteUsers(ctx, ids, accts)
}

// DeleteUsers invalidates cached user entries for the specified userIDs and accounts.
func (c *UserCache) DeleteUsers(ctx context.Context, userIDs, accounts []string) error {
	if c == nil || c.rdb == nil {
		return nil
	}
	keys := make([]string, 0, len(userIDs)+len(accounts))
	for _, id := range userIDs {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			keys = append(keys, UserInfoKey(trimmed))
		}
	}
	for _, acct := range accounts {
		if trimmed := strings.TrimSpace(acct); trimmed != "" {
			keys = append(keys, UserAccountInfoKey(trimmed))
		}
	}
	return deleteKeys(ctx, c.rdb, keys)
}

// SyncUserEpoch updates the hot-path `om:auth:user_epoch:<userID>` entry in Redis.
func (c *UserCache) SyncUserEpoch(ctx context.Context, userID string, authEpoch int64, status int32, ttl time.Duration) error {
	if c == nil || c.rdb == nil || strings.TrimSpace(userID) == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = defaultUserEpochTTL
	}
	raw, err := json.Marshal(repo.UserEpochEntry{
		AuthEpoch: authEpoch,
		Status:    status,
	})
	if err != nil {
		return errs.Wrap(err)
	}
	return errs.Wrap(c.rdb.Set(ctx, GetUserEpochKey(userID), raw, ttl).Err())
}

// DeleteUserEpoch removes `om:auth:user_epoch:<userID>` when status is unknown so the next auth check reloads from DB.
func (c *UserCache) DeleteUserEpoch(ctx context.Context, userID string) error {
	if c == nil || c.rdb == nil || strings.TrimSpace(userID) == "" {
		return nil
	}
	return deleteKeys(ctx, c.rdb, []string{GetUserEpochKey(userID)})
}

// NextUserID allocates an 8-digit zero-padded fallback user ID via Redis INCR on GENERATE_USER_ID_KEY.
func (c *UserCache) NextUserID(ctx context.Context) (string, error) {
	if c == nil || c.rdb == nil {
		return "", errs.ErrInternalServer.WrapMsg("redis unavailable")
	}
	seq, err := c.rdb.Incr(ctx, GenerateUserIDKey()).Result()
	if err != nil {
		return "", errs.Wrap(err)
	}
	return fmt.Sprintf("%08d", seq), nil
}

func getJSON[T any](ctx context.Context, rdb goredis.UniversalClient, key string) (*T, error) {
	raw, err := rdb.Get(ctx, key).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, errs.ErrRecordNotFound.WrapMsg("cache miss")
		}
		return nil, errs.Wrap(err)
	}
	if strings.TrimSpace(raw) == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("cache miss")
	}
	var out T
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, errs.ErrRecordNotFound.WrapMsg("corrupt cache entry")
	}
	return &out, nil
}

func getJSONBatch[T any](
	ctx context.Context,
	rdb goredis.UniversalClient,
	ids []string,
	keyFn func(string) string,
	idFn func(*T) string,
) (map[string]*T, []string, error) {
	clean := deduplicateStrings(ids)
	hits := make(map[string]*T, len(clean))
	if len(clean) == 0 {
		return hits, nil, nil
	}
	if rdb == nil {
		return hits, clean, nil
	}

	keys := make([]string, len(clean))
	for i, id := range clean {
		keys[i] = keyFn(id)
	}
	rawVals, err := mgetStrings(ctx, rdb, keys)
	if err != nil {
		return nil, nil, err
	}

	misses := make([]string, 0)
	for i, id := range clean {
		raw := ""
		if i < len(rawVals) {
			raw = rawVals[i]
		}
		if strings.TrimSpace(raw) == "" {
			misses = append(misses, id)
			continue
		}
		var parsed T
		if uErr := json.Unmarshal([]byte(raw), &parsed); uErr != nil {
			misses = append(misses, id)
			continue
		}
		if parsedID := idFn(&parsed); parsedID != "" {
			hits[parsedID] = &parsed
		} else {
			hits[id] = &parsed
		}
	}
	return hits, misses, nil
}

func mgetStrings(ctx context.Context, rdb goredis.UniversalClient, keys []string) ([]string, error) {
	if rdb == nil || len(keys) == 0 {
		return nil, nil
	}
	out := make([]string, len(keys))
	if _, clustered := rdb.(*goredis.ClusterClient); clustered {
		cmds, pipeErr := rdb.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for _, key := range keys {
				pipe.Get(ctx, key)
			}
			return nil
		})
		if pipeErr != nil && !errors.Is(pipeErr, goredis.Nil) {
			return nil, errs.Wrap(pipeErr)
		}
		for i, cmd := range cmds {
			val, getErr := cmd.(*goredis.StringCmd).Result()
			if getErr != nil {
				if errors.Is(getErr, goredis.Nil) {
					continue
				}
				return nil, errs.Wrap(getErr)
			}
			out[i] = val
		}
		return out, nil
	}

	vals, err := rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, errs.Wrap(err)
	}
	for i, val := range vals {
		if val == nil {
			continue
		}
		switch v := val.(type) {
		case string:
			out[i] = v
		case []byte:
			out[i] = string(v)
		}
	}
	return out, nil
}

func setBytesBatch(ctx context.Context, rdb goredis.UniversalClient, entries map[string][]byte, ttlFn func() time.Duration) error {
	if rdb == nil || len(entries) == 0 {
		return nil
	}
	_, err := rdb.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
		for key, raw := range entries {
			pipe.Set(ctx, key, raw, ttlFn())
		}
		return nil
	})
	return errs.Wrap(err)
}

func deleteKeys(ctx context.Context, rdb goredis.UniversalClient, keys []string) error {
	clean := deduplicateStrings(keys)
	if rdb == nil || len(clean) == 0 {
		return nil
	}
	if _, clustered := rdb.(*goredis.ClusterClient); clustered {
		_, err := rdb.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for _, key := range clean {
				pipe.Del(ctx, key)
			}
			return nil
		})
		return errs.Wrap(err)
	}
	return errs.Wrap(rdb.Del(ctx, clean...).Err())
}

func deduplicateStrings(items []string) []string {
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
