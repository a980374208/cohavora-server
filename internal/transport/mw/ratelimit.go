// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package mw provides HTTP rate limiting and authentication middleware.
package mw

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
)

const defaultMaxRateBuckets = 65536

var luaRateLimitIncr = goredis.NewScript(`
local c = redis.call("INCR", KEYS[1])
if c == 1 or redis.call("PTTL", KEYS[1]) < 0 then
    redis.call("PEXPIRE", KEYS[1], ARGV[1])
end
return c
`)

type rateBucket struct {
	count   int
	resetAt time.Time
}

// IPRateLimiter enforces fixed-window request limits per client key with bounded bucket memory
// and optional shared Redis backing across processes.
type IPRateLimiter struct {
	rdb        goredis.UniversalClient
	prefix     string
	limit      int
	window     time.Duration
	maxBuckets int
	nowFn      func() time.Time
	mu         sync.Mutex
	buckets    map[string]rateBucket
	ops        int
}

// NewIPRateLimiter constructs an in-memory fixed-window limiter with fail-closed bucket capacity.
func NewIPRateLimiter(limit int, window time.Duration) *IPRateLimiter {
	if limit <= 0 {
		limit = 1
	}
	if window <= 0 {
		window = time.Minute
	}
	return &IPRateLimiter{
		limit:      limit,
		window:     window,
		maxBuckets: defaultMaxRateBuckets,
		nowFn:      time.Now,
		buckets:    make(map[string]rateBucket),
	}
}

// NewRedisIPRateLimiter constructs a Redis-backed fixed-window IP rate limiter with in-memory fallback.
func NewRedisIPRateLimiter(rdb goredis.UniversalClient, prefix string, limit int, window time.Duration) *IPRateLimiter {
	l := NewIPRateLimiter(limit, window)
	l.rdb = rdb
	l.prefix = strings.TrimSpace(prefix)
	return l
}

// Allow reports whether one request for key is permitted in the current window.
func (l *IPRateLimiter) Allow(key string) bool {
	if key == "" {
		key = "unknown"
	}
	now := l.nowFn()
	l.mu.Lock()
	defer l.mu.Unlock()

	l.ops++
	if l.ops%256 == 0 {
		for k, b := range l.buckets {
			if !now.Before(b.resetAt) {
				delete(l.buckets, k)
			}
		}
	}

	b, ok := l.buckets[key]
	if !ok || !now.Before(b.resetAt) {
		if !ok && l.maxBuckets > 0 && len(l.buckets) >= l.maxBuckets {
			for k, entry := range l.buckets {
				if !now.Before(entry.resetAt) {
					delete(l.buckets, k)
				}
			}
			if len(l.buckets) >= l.maxBuckets {
				return false
			}
		}
		l.buckets[key] = rateBucket{count: 1, resetAt: now.Add(l.window)}
		return true
	}
	if b.count >= l.limit {
		return false
	}
	b.count++
	l.buckets[key] = b
	return true
}

// AllowContext checks Redis fixed-window counter when configured, falling back to in-memory buckets on Redis error.
func (l *IPRateLimiter) AllowContext(ctx context.Context, key string) bool {
	if key == "" {
		key = "unknown"
	}
	if l.rdb != nil && l.prefix != "" {
		if ctx == nil {
			ctx = context.Background()
		}
		rKey := "om:rl:" + l.prefix + ":ip:" + key
		ttlMs := l.window.Milliseconds()
		if ttlMs <= 0 {
			ttlMs = 60_000
		}
		if cnt, err := luaRateLimitIncr.Run(ctx, l.rdb, []string{rKey}, ttlMs).Int64(); err == nil {
			return cnt <= int64(l.limit)
		}
	}
	return l.Allow(key)
}

// Middleware returns a Gin middleware returning HTTP 429 when the client IP exceeds the limit.
func (l *IPRateLimiter) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		key := strings.TrimSpace(c.ClientIP())
		if key == "" {
			key = strings.TrimSpace(c.Request.RemoteAddr)
		}
		if !l.AllowContext(c.Request.Context(), key) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"errCode": http.StatusTooManyRequests,
				"errMsg":  "too many requests, please try again later",
			})
			return
		}
		c.Next()
	}
}

// DualBucketLimiter enforces fine-grained per-key limits alongside high-headroom per-IP limits
// backed by Redis when available, falling back to in-memory buckets on Redis errors or nil client.
type DualBucketLimiter struct {
	rdb      goredis.UniversalClient
	prefix   string
	keyLimit int
	ipLimit  int
	window   time.Duration
	keyLocal *IPRateLimiter
	ipLocal  *IPRateLimiter
}

// NewDualBucketLimiter creates a DualBucketLimiter for keyLimit and ipLimit over window.
func NewDualBucketLimiter(rdb goredis.UniversalClient, prefix string, keyLimit, ipLimit int, window time.Duration) *DualBucketLimiter {
	if window <= 0 {
		window = time.Minute
	}
	return &DualBucketLimiter{
		rdb:      rdb,
		prefix:   prefix,
		keyLimit: keyLimit,
		ipLimit:  ipLimit,
		window:   window,
		keyLocal: NewIPRateLimiter(keyLimit, window),
		ipLocal:  NewIPRateLimiter(ipLimit, window),
	}
}

func (d *DualBucketLimiter) allowBucket(ctx context.Context, kind, id string, limit int, local *IPRateLimiter) bool {
	if limit <= 0 || id == "" {
		return true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if d.rdb != nil {
		key := "om:rl:" + d.prefix + ":" + kind + ":" + id
		ttlMs := d.window.Milliseconds()
		if ttlMs <= 0 {
			ttlMs = 60_000
		}
		cnt, err := luaRateLimitIncr.Run(ctx, d.rdb, []string{key}, ttlMs).Int64()
		if err == nil {
			return cnt <= int64(limit)
		}
	}
	return local.Allow(id)
}

// Allow checks both the fine-grained key bucket (if non-empty) and the client IP bucket.
func (d *DualBucketLimiter) Allow(ctx context.Context, fineKey, clientIP string) bool {
	if fineKey != "" && !d.allowBucket(ctx, "k", fineKey, d.keyLimit, d.keyLocal) {
		return false
	}
	ip := strings.TrimSpace(clientIP)
	if ip == "" {
		ip = "unknown"
	}
	return d.allowBucket(ctx, "ip", ip, d.ipLimit, d.ipLocal)
}
