// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
)

var luaReleaseRefreshLock = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

// SessionCache implements repo.SessionCache over Redis with AES-256-GCM refresh grace replay
// and secret rotation support.
type SessionCache struct {
	rdb      goredis.UniversalClient
	aeadKeys [][32]byte
}

// NewSessionCache constructs a repo.SessionCache backed by rdb and configured with activeSecret
// plus optional prevSecrets for seamless decryption during secret rotation.
func NewSessionCache(rdb goredis.UniversalClient, activeSecret string, prevSecrets []string) repo.SessionCache {
	s := &SessionCache{rdb: rdb}
	seen := make(map[string]struct{}, 1+len(prevSecrets))
	appendSecret := func(secret string) {
		if secret == "" {
			return
		}
		if _, exists := seen[secret]; exists {
			return
		}
		seen[secret] = struct{}{}
		s.aeadKeys = append(s.aeadKeys, sha256.Sum256([]byte(secret+":om-refresh-grace-v1")))
	}
	appendSecret(activeSecret)
	for _, secret := range prevSecrets {
		appendSecret(secret)
	}
	return s
}

func (s *SessionCache) SetSessionCache(ctx context.Context, sessionID string, entry *repo.SessionCacheEntry, ttl time.Duration) error {
	if s == nil || s.rdb == nil || sessionID == "" || entry == nil {
		return nil
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return errs.Wrap(err)
	}
	return errs.Wrap(s.rdb.Set(ctx, GetSessionKey(sessionID), raw, ttl).Err())
}

func (s *SessionCache) SetUserEpochCache(ctx context.Context, userID string, entry *repo.UserEpochEntry, ttl time.Duration) error {
	if s == nil || s.rdb == nil || userID == "" || entry == nil {
		return nil
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return errs.Wrap(err)
	}
	return errs.Wrap(s.rdb.Set(ctx, GetUserEpochKey(userID), raw, ttl).Err())
}

// GetSessionAndUserEpochClient is a convenience wrapper around GetSessionAndUserEpochDirect for *Client.
func GetSessionAndUserEpochClient(ctx context.Context, client *Client, sessionID, userID string) (*repo.SessionCacheEntry, *repo.UserEpochEntry, error) {
	if client == nil {
		return nil, nil, errs.ErrRecordNotFound.WrapMsg("redis unavailable")
	}
	return GetSessionAndUserEpochDirect(ctx, client.Raw(), sessionID, userID)
}

// GetSessionAndUserEpochDirect reads both hot-path auth records in a single round-trip
// (MGET in standalone mode, Pipeline GET in Cluster mode).
func GetSessionAndUserEpochDirect(ctx context.Context, rdb goredis.UniversalClient, sessionID, userID string) (*repo.SessionCacheEntry, *repo.UserEpochEntry, error) {
	if rdb == nil {
		return nil, nil, errs.ErrRecordNotFound.WrapMsg("redis unavailable")
	}
	keys := []string{GetSessionKey(sessionID), GetUserEpochKey(userID)}
	var vals []any
	if _, clustered := rdb.(*goredis.ClusterClient); clustered {
		// Session and user-epoch keys intentionally have independent lifetimes and slots.
		commands, pipeErr := rdb.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for _, key := range keys {
				pipe.Get(ctx, key)
			}
			return nil
		})
		if pipeErr != nil && !errors.Is(pipeErr, goredis.Nil) {
			return nil, nil, errs.Wrap(pipeErr)
		}
		for _, command := range commands {
			value, getErr := command.(*goredis.StringCmd).Result()
			if getErr != nil && !errors.Is(getErr, goredis.Nil) {
				return nil, nil, errs.Wrap(getErr)
			}
			vals = append(vals, value)
		}
	} else {
		var err error
		vals, err = rdb.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, nil, errs.Wrap(err)
		}
	}

	var sessOut *repo.SessionCacheEntry
	if len(vals) > 0 && vals[0] != nil {
		if str, ok := vals[0].(string); ok && str != "" {
			var parsed repo.SessionCacheEntry
			if uErr := json.Unmarshal([]byte(str), &parsed); uErr == nil {
				sessOut = &parsed
			}
		}
	}
	var epochOut *repo.UserEpochEntry
	if len(vals) > 1 && vals[1] != nil {
		if str, ok := vals[1].(string); ok && str != "" {
			var parsed repo.UserEpochEntry
			if uErr := json.Unmarshal([]byte(str), &parsed); uErr == nil {
				epochOut = &parsed
			}
		}
	}
	return sessOut, epochOut, nil
}

func (s *SessionCache) sealGrace(plain []byte) (string, error) {
	if len(s.aeadKeys) == 0 {
		return "", errors.New("session cache: refresh grace secret is empty")
	}
	block, err := aes.NewCipher(s.aeadKeys[0][:])
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := gcm.Seal(nonce, nonce, plain, nil)
	return base64.StdEncoding.EncodeToString(sealed), nil
}

func (s *SessionCache) openGrace(encoded string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	for _, key := range s.aeadKeys {
		block, err := aes.NewCipher(key[:])
		if err != nil {
			return nil, err
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		ns := gcm.NonceSize()
		if len(raw) <= ns {
			return nil, errors.New("corrupt grace cipher")
		}
		if plain, err := gcm.Open(nil, raw[:ns], raw[ns:], nil); err == nil {
			return plain, nil
		}
	}
	return nil, errors.New("invalid grace cipher")
}

func (s *SessionCache) SaveRefreshGrace(ctx context.Context, prevRtHash string, payload *repo.RefreshGracePayload, ttl time.Duration) error {
	if s == nil || s.rdb == nil || prevRtHash == "" || payload == nil {
		return nil
	}
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	plain, err := json.Marshal(payload)
	if err != nil {
		return errs.Wrap(err)
	}
	cipherB64, err := s.sealGrace(plain)
	if err != nil {
		return errs.Wrap(err)
	}
	return errs.Wrap(s.rdb.Set(ctx, GetRefreshGraceKey(prevRtHash), cipherB64, ttl).Err())
}

func (s *SessionCache) LoadRefreshGrace(ctx context.Context, prevRtHash string) (*repo.RefreshGracePayload, error) {
	if s == nil || s.rdb == nil || prevRtHash == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("refresh grace miss")
	}
	encoded, err := s.rdb.Get(ctx, GetRefreshGraceKey(prevRtHash)).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, errs.ErrRecordNotFound.WrapMsg("refresh grace miss")
		}
		return nil, errs.Wrap(err)
	}
	plain, err := s.openGrace(encoded)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	var out repo.RefreshGracePayload
	if err := json.Unmarshal(plain, &out); err != nil {
		return nil, errs.Wrap(err)
	}
	return &out, nil
}

func (s *SessionCache) DeleteRefreshGrace(ctx context.Context, prevRtHash string) error {
	if s == nil || s.rdb == nil || prevRtHash == "" {
		return nil
	}
	return errs.Wrap(s.rdb.Del(ctx, GetRefreshGraceKey(prevRtHash)).Err())
}

func (s *SessionCache) AcquireRefreshLock(ctx context.Context, sessionID, lockToken string, ttl time.Duration) (bool, error) {
	if s == nil || s.rdb == nil || sessionID == "" {
		return true, nil
	}
	if ttl <= 0 {
		ttl = 5 * time.Second
	}
	ok, err := s.rdb.SetNX(ctx, GetRefreshLockKey(sessionID), lockToken, ttl).Result()
	if err != nil {
		return false, errs.Wrap(err)
	}
	return ok, nil
}

func (s *SessionCache) ReleaseRefreshLock(ctx context.Context, sessionID, lockToken string) error {
	if s == nil || s.rdb == nil || sessionID == "" {
		return nil
	}
	return errs.Wrap(luaReleaseRefreshLock.Run(ctx, s.rdb, []string{GetRefreshLockKey(sessionID)}, lockToken).Err())
}
