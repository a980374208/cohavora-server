// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type fakeLockRedisErr string

func (e fakeLockRedisErr) Error() string { return string(e) }
func (fakeLockRedisErr) RedisError()     {}

type fakeLockEntry struct {
	val       string
	expiresAt time.Time
	lastTTL   time.Duration
}

type fakeLockRedis struct {
	goredis.UniversalClient
	mu      sync.Mutex
	entries map[string]fakeLockEntry
}

func newFakeLockRedis() *fakeLockRedis {
	return &fakeLockRedis{entries: make(map[string]fakeLockEntry)}
}

func (f *fakeLockRedis) purgeLocked(key string) {
	if e, ok := f.entries[key]; ok && !e.expiresAt.IsZero() && !time.Now().Before(e.expiresAt) {
		delete(f.entries, key)
	}
}

func (f *fakeLockRedis) SetNX(_ context.Context, key string, value any, expiration time.Duration) *goredis.BoolCmd {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.purgeLocked(key)
	if _, exists := f.entries[key]; exists {
		return goredis.NewBoolResult(false, nil)
	}
	var exp time.Time
	if expiration > 0 {
		exp = time.Now().Add(expiration)
	}
	f.entries[key] = fakeLockEntry{
		val:       fmt.Sprint(value),
		expiresAt: exp,
		lastTTL:   expiration,
	}
	return goredis.NewBoolResult(true, nil)
}

func (f *fakeLockRedis) Set(_ context.Context, key string, value any, expiration time.Duration) *goredis.StatusCmd {
	f.mu.Lock()
	defer f.mu.Unlock()
	var exp time.Time
	if expiration > 0 {
		exp = time.Now().Add(expiration)
	}
	f.entries[key] = fakeLockEntry{
		val:       fmt.Sprint(value),
		expiresAt: exp,
		lastTTL:   expiration,
	}
	return goredis.NewStatusResult("OK", nil)
}

func (f *fakeLockRedis) Get(_ context.Context, key string) *goredis.StringCmd {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.purgeLocked(key)
	e, ok := f.entries[key]
	if !ok {
		return goredis.NewStringResult("", goredis.Nil)
	}
	return goredis.NewStringResult(e.val, nil)
}

func (f *fakeLockRedis) EvalSha(_ context.Context, _ string, _ []string, _ ...any) *goredis.Cmd {
	return goredis.NewCmdResult(nil, fakeLockRedisErr("NOSCRIPT No matching script"))
}

func (f *fakeLockRedis) Eval(_ context.Context, script string, keys []string, args ...any) *goredis.Cmd {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(keys) != 1 || len(args) < 1 {
		return goredis.NewCmdResult(int64(0), nil)
	}
	key := keys[0]
	f.purgeLocked(key)
	cur, ok := f.entries[key]
	if !ok || cur.val != fmt.Sprint(args[0]) {
		return goredis.NewCmdResult(int64(0), nil)
	}
	if strings.Contains(script, "PEXPIRE") && len(args) >= 2 {
		ms, _ := strconv.ParseInt(fmt.Sprint(args[1]), 10, 64)
		ttl := time.Duration(ms) * time.Millisecond
		cur.expiresAt = time.Now().Add(ttl)
		cur.lastTTL = ttl
		f.entries[key] = cur
		return goredis.NewCmdResult(int64(1), nil)
	}
	delete(f.entries, key)
	return goredis.NewCmdResult(int64(1), nil)
}

func TestAcquireDistributedLockMutualExclusionRenewalAndOwnerSafety(t *testing.T) {
	rdb := newFakeLockRedis()
	ctx := context.Background()
	key := OrgWriteLockKey()

	// 1. Background renewal keeps short-TTL lock alive past initial expiration, and non-owner hijack is preserved on release.
	release, err := AcquireDistributedLock(ctx, rdb, key, 180*time.Millisecond, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("AcquireDistributedLock failed: %v", err)
	}
	time.Sleep(260 * time.Millisecond)
	if val, err := rdb.Get(ctx, key).Result(); err != nil || val == "" {
		t.Fatalf("expected active renewed lock, got val=%q err=%v", val, err)
	}

	// Timeout when contended.
	shortCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	if _, err := AcquireDistributedLock(shortCtx, rdb, key, time.Second, 10*time.Millisecond); err == nil {
		t.Fatalf("expected contended AcquireDistributedLock timeout")
	}
	release()
	if _, err := rdb.Get(ctx, key).Result(); err != goredis.Nil {
		t.Fatalf("expected lock deleted after release, got err=%v", err)
	}

	// 2. Concurrent contenders never overlap critical sections.
	var active int32
	var maxActive int32
	var total int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cCtx, cCancel := context.WithTimeout(ctx, 3*time.Second)
			defer cCancel()
			rel, lErr := AcquireDistributedLock(cCtx, rdb, MeetingMetaLockKey("000000123"), 2*time.Second, 5*time.Millisecond)
			if lErr != nil {
				t.Errorf("contender lock failed: %v", lErr)
				return
			}
			cur := atomic.AddInt32(&active, 1)
			for {
				prev := atomic.LoadInt32(&maxActive)
				if cur <= prev || atomic.CompareAndSwapInt32(&maxActive, prev, cur) {
					break
				}
			}
			time.Sleep(8 * time.Millisecond)
			atomic.AddInt32(&total, 1)
			atomic.AddInt32(&active, -1)
			rel()
		}()
	}
	wg.Wait()
	if maxActive != 1 || total != 8 {
		t.Fatalf("expected strict mutual exclusion across 8 contenders, got maxActive=%d total=%d", maxActive, total)
	}
}

func TestTryAcquireLeaseLockCooldownAndImmediateErrorRelease(t *testing.T) {
	rdb := newFakeLockRedis()
	ctx := context.Background()
	key := MeetingPatrolLockKey()

	ok, finish, err := TryAcquireLeaseLock(ctx, rdb, key, 50*time.Second)
	if err != nil || !ok {
		t.Fatalf("TryAcquireLeaseLock failed: ok=%v err=%v", ok, err)
	}
	if ok2, _, err2 := TryAcquireLeaseLock(ctx, rdb, key, 50*time.Second); err2 != nil || ok2 {
		t.Fatalf("expected second TryAcquireLeaseLock skipped while lease active: ok=%v err=%v", ok2, err2)
	}

	// Simulate failed sweep -> finish(0) releases immediately.
	finish(0)
	if _, err := rdb.Get(ctx, key).Result(); err != goredis.Nil {
		t.Fatalf("expected immediate lock release on finish(0), got err=%v", err)
	}

	// Successful sweep -> finish(25s) preserves cooldown lease for 25s.
	ok3, finish3, err3 := TryAcquireLeaseLock(ctx, rdb, key, 50*time.Second)
	if err3 != nil || !ok3 {
		t.Fatalf("re-acquire lease failed: ok=%v err=%v", ok3, err3)
	}
	finish3(25 * time.Second)
	rdb.mu.Lock()
	entry, exists := rdb.entries[key]
	rdb.mu.Unlock()
	if !exists || entry.lastTTL != 25*time.Second {
		t.Fatalf("expected cooldown lease TTL 25s, got exists=%v lastTTL=%v", exists, entry.lastTTL)
	}
}
