// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

// ErrLockLeaseLost is reported as the context cause when a distributed lock lease can no longer be renewed.
var ErrLockLeaseLost = errors.New("distributed lock lease lost")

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
	_, release, err := AcquireDistributedLockContext(ctx, rdb, key, ttl, retryInterval)
	return release, err
}

// AcquireDistributedLockContext acquires an owner-tagged Redis lock on key and returns a
// lock-scoped context cancelled with ErrLockLeaseLost if renewal detects lease loss or fails
// persistently past the local lease deadline.
func AcquireDistributedLockContext(
	ctx context.Context,
	rdb goredis.UniversalClient,
	key string,
	ttl time.Duration,
	retryInterval time.Duration,
) (context.Context, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	key = strings.TrimSpace(key)
	if rdb == nil || key == "" {
		return ctx, func() {}, nil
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
			return nil, nil, err
		}
		acquireStart := time.Now()
		ok, err := rdb.SetNX(ctx, key, owner, ttl).Result()
		if err != nil {
			return nil, nil, err
		}
		if ok {
			// Lease lifetime is owned by the renewer/release, not the lock-wait timeout ctx.
			leaseCtx, cancelLease := context.WithCancelCause(context.Background())
			stopRenew := startLockRenewer(rdb, key, owner, ttl, acquireStart.Add(ttl), func() {
				cancelLease(ErrLockLeaseLost)
			})
			var once sync.Once
			return leaseCtx, func() {
				once.Do(func() {
					stopRenew()
					releaseCtx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					_ = luaReleaseDistributedLock.Run(releaseCtx, rdb, []string{key}, owner).Err()
					cancelLease(nil)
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
			return nil, nil, ctx.Err()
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
	acquireStart := time.Now()
	ok, err := rdb.SetNX(ctx, key, owner, ttl).Result()
	if err != nil || !ok {
		return false, nil, err
	}

	stopRenew := startLockRenewer(rdb, key, owner, ttl, acquireStart.Add(ttl), nil)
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

func startLockRenewer(
	rdb goredis.UniversalClient,
	key, owner string,
	ttl time.Duration,
	initialDeadline time.Time,
	onLeaseLost func(),
) func() {
	interval := ttl / 3
	if interval < 25*time.Millisecond {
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
		deadline := initialDeadline
		timer := time.NewTimer(interval)
		defer timer.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-timer.C:
				renewStart := time.Now()
				renewTimeout := min(interval, time.Second)
				if remaining := time.Until(deadline); remaining > 0 && remaining < renewTimeout {
					renewTimeout = remaining
				}
				if !renewStart.Before(deadline) {
					if onLeaseLost != nil {
						onLeaseLost()
					}
					return
				}
				renewCtx, cancel := context.WithTimeout(context.Background(), renewTimeout)
				res, err := luaRenewDistributedLock.Run(renewCtx, rdb, []string{key}, owner, ttlMs).Int64()
				cancel()
				if err == nil {
					if res == 0 {
						if onLeaseLost != nil {
							onLeaseLost()
						}
						return
					}
					deadline = renewStart.Add(ttl)
				} else if !time.Now().Before(deadline) {
					if onLeaseLost != nil {
						onLeaseLost()
					}
					return
				}
				wait := interval
				if remaining := time.Until(deadline); remaining <= 0 {
					if onLeaseLost != nil {
						onLeaseLost()
					}
					return
				} else if remaining < wait {
					wait = remaining
				}
				timer.Reset(wait)
			}
		}
	}()

	return func() {
		close(stopCh)
		<-doneCh
	}
}
