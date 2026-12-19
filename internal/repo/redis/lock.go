// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

var luaReleaseDistributedLock = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`)

var luaRenewDistributedLock = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
end
return 0
`)

// AcquireDistributedLock acquires an owner-tagged Redis lock on key with periodic lease renewal
// until ctx expires or the lock is obtained. The returned release function is idempotent and
// safely stops background renewal before compare-and-deleting the lock key.
func AcquireDistributedLock(
	ctx context.Context,
	rdb goredis.UniversalClient,
	key string,
	ttl time.Duration,
	retryInterval time.Duration,
) (func(), error) {
	key = strings.TrimSpace(key)
	if rdb == nil || key == "" {
		return func() {}, nil
	}
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	if retryInterval <= 0 {
		retryInterval = 25 * time.Millisecond
	}

	owner := uuid.NewString()
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ok, err := rdb.SetNX(ctx, key, owner, ttl).Result()
		if err != nil {
			return nil, err
		}
		if ok {
			stopRenew := startLockRenewer(rdb, key, owner, ttl)
			var once sync.Once
			return func() {
				once.Do(func() {
					stopRenew()
					releaseCtx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					_ = luaReleaseDistributedLock.Run(releaseCtx, rdb, []string{key}, owner).Err()
				})
			}, nil
		}

		if timer == nil {
			timer = time.NewTimer(retryInterval)
		} else {
			timer.Reset(retryInterval)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// TryAcquireLeaseLock attempts a single non-blocking acquisition of an owner-tagged Redis lease lock
// with automatic periodic renewal while active. Calling finish(0) releases the lock immediately
// (e.g. on failed sweeps), whereas finish(cooldownTTL) stops renewal and leaves the owner-tagged
// cooldown lease active for cooldownTTL to suppress redundant sweeps on peer instances.
func TryAcquireLeaseLock(
	ctx context.Context,
	rdb goredis.UniversalClient,
	key string,
	ttl time.Duration,
) (bool, func(keepCooldownTTL time.Duration), error) {
	key = strings.TrimSpace(key)
	if rdb == nil || key == "" {
		return true, func(time.Duration) {}, nil
	}
	if ttl <= 0 {
		ttl = 50 * time.Second
	}

	owner := uuid.NewString()
	ok, err := rdb.SetNX(ctx, key, owner, ttl).Result()
	if err != nil || !ok {
		return false, nil, err
	}

	stopRenew := startLockRenewer(rdb, key, owner, ttl)
	var once sync.Once
	finish := func(keepCooldownTTL time.Duration) {
		once.Do(func() {
			stopRenew()
			opCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if keepCooldownTTL <= 0 {
				_ = luaReleaseDistributedLock.Run(opCtx, rdb, []string{key}, owner).Err()
				return
			}
			ms := keepCooldownTTL.Milliseconds()
			if ms <= 0 {
				ms = 1
			}
			_ = luaRenewDistributedLock.Run(opCtx, rdb, []string{key}, owner, ms).Err()
		})
	}
	return true, finish, nil
}

func startLockRenewer(rdb goredis.UniversalClient, key, owner string, ttl time.Duration) func() {
	interval := ttl / 3
	if interval < 50*time.Millisecond {
		return func() {}
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	ttlMs := ttl.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				renewCtx, cancel := context.WithTimeout(context.Background(), min(interval, time.Second))
				res, err := luaRenewDistributedLock.Run(renewCtx, rdb, []string{key}, owner, ttlMs).Int64()
				cancel()
				if err == nil && res == 0 {
					return
				}
			}
		}
	}()

	return func() {
		close(stopCh)
		<-doneCh
	}
}
