// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mw

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
)

func TestIPRateLimiterMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)
	now := time.Unix(1700000000, 0)
	limiter := NewIPRateLimiter(2, time.Minute)
	limiter.nowFn = func() time.Time { return now }

	r := gin.New()
	r.POST("/login", limiter.Middleware(), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/login", nil)
		req.RemoteAddr = "192.0.2.10:12345"
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("attempt %d got status %d, want 200", i, w.Code)
		}
	}

	req3 := httptest.NewRequest(http.MethodPost, "/login", nil)
	req3.RemoteAddr = "192.0.2.10:12345"
	w3 := httptest.NewRecorder()
	r.ServeHTTP(w3, req3)
	if w3.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd attempt got status %d, want 429", w3.Code)
	}
	var env struct {
		ErrCode int    `json:"errCode"`
		ErrMsg  string `json:"errMsg"`
	}
	if err := json.Unmarshal(w3.Body.Bytes(), &env); err != nil || env.ErrCode != http.StatusTooManyRequests || env.ErrMsg == "" {
		t.Fatalf("unexpected 429 JSON body: %s", w3.Body.String())
	}

	reqOther := httptest.NewRequest(http.MethodPost, "/login", nil)
	reqOther.RemoteAddr = "192.0.2.11:12345"
	wOther := httptest.NewRecorder()
	r.ServeHTTP(wOther, reqOther)
	if wOther.Code != http.StatusOK {
		t.Fatalf("other IP got status %d, want 200", wOther.Code)
	}

	now = now.Add(time.Minute)
	reqReset := httptest.NewRequest(http.MethodPost, "/login", nil)
	reqReset.RemoteAddr = "192.0.2.10:12345"
	wReset := httptest.NewRecorder()
	r.ServeHTTP(wReset, reqReset)
	if wReset.Code != http.StatusOK {
		t.Fatalf("reset attempt got status %d, want 200", wReset.Code)
	}
}

func TestIPRateLimiterCapacityCapFailClosed(t *testing.T) {
	now := time.Unix(1700000000, 0)
	limiter := NewIPRateLimiter(5, time.Minute)
	limiter.nowFn = func() time.Time { return now }

	limiter.mu.Lock()
	for i := 0; i < defaultMaxRateBuckets; i++ {
		limiter.buckets[strconv.Itoa(i)] = rateBucket{
			count:   1,
			resetAt: now.Add(30 * time.Second),
		}
	}
	limiter.mu.Unlock()

	if limiter.Allow("198.51.100.99") {
		t.Fatalf("expected new IP rejected when active bucket capacity %d is full", defaultMaxRateBuckets)
	}
}

type stubRateRedis struct {
	goredis.UniversalClient
	counts map[string]int64
	err    error
}

func (s *stubRateRedis) EvalSha(_ context.Context, _ string, keys []string, _ ...any) *goredis.Cmd {
	if s.err != nil {
		return goredis.NewCmdResult(nil, s.err)
	}
	if s.counts == nil {
		s.counts = make(map[string]int64)
	}
	s.counts[keys[0]]++
	return goredis.NewCmdResult(s.counts[keys[0]], nil)
}

func (s *stubRateRedis) Eval(_ context.Context, _ string, keys []string, args ...any) *goredis.Cmd {
	return s.EvalSha(context.Background(), "", keys, args...)
}

func TestDualBucketLimiter_RedisAndFallback(t *testing.T) {
	rdb := &stubRateRedis{counts: make(map[string]int64)}
	limiter := NewDualBucketLimiter(rdb, "refresh", 2, 3, time.Minute)

	// Fine key limit (2) trips before IP limit (3).
	if !limiter.Allow(context.Background(), "dev_1", "10.0.0.1") {
		t.Fatal("1st request for dev_1 should pass")
	}
	if !limiter.Allow(context.Background(), "dev_1", "10.0.0.1") {
		t.Fatal("2nd request for dev_1 should pass")
	}
	if limiter.Allow(context.Background(), "dev_1", "10.0.0.1") {
		t.Fatal("3rd request for dev_1 should fail on key limit")
	}

	// Another fine key on same IP still passes until IP limit (3) is exceeded.
	if !limiter.Allow(context.Background(), "dev_2", "10.0.0.1") {
		t.Fatal("1st request for dev_2 should pass within IP limit 3")
	}
	if limiter.Allow(context.Background(), "dev_3", "10.0.0.1") {
		t.Fatal("4th request from 10.0.0.1 should fail on IP limit")
	}
	if rdb.counts["om:rl:refresh:k:dev_1"] != 3 {
		t.Fatalf("expected redis key count 3, got %d", rdb.counts["om:rl:refresh:k:dev_1"])
	}

	// On Redis error, falls back cleanly to in-memory local limiters.
	rdbErr := &stubRateRedis{err: errors.New("redis unavailable")}
	fallback := NewDualBucketLimiter(rdbErr, "refresh", 1, 5, time.Minute)
	if !fallback.Allow(context.Background(), "dev_fb", "10.0.0.2") {
		t.Fatal("1st fallback request should pass")
	}
	if fallback.Allow(context.Background(), "dev_fb", "10.0.0.2") {
		t.Fatal("2nd fallback request should fail in-memory key limit")
	}
}

func TestRedisIPRateLimiterMiddlewareAndFallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rdb := &stubRateRedis{counts: make(map[string]int64)}
	limiter := NewRedisIPRateLimiter(rdb, "login", 2, time.Minute)

	r := gin.New()
	r.POST("/login", limiter.Middleware(), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/login", nil)
		req.RemoteAddr = "198.51.100.55:1000"
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("attempt %d status=%d, want 200", i, w.Code)
		}
	}
	req3 := httptest.NewRequest(http.MethodPost, "/login", nil)
	req3.RemoteAddr = "198.51.100.55:1000"
	w3 := httptest.NewRecorder()
	r.ServeHTTP(w3, req3)
	if w3.Code != http.StatusTooManyRequests || rdb.counts["om:rl:login:ip:198.51.100.55"] != 3 {
		t.Fatalf("expected Redis IP bucket to trip 429 at count 3, code=%d counts=%+v", w3.Code, rdb.counts)
	}

	// Fallback to local buckets on Redis error.
	rdb.err = errors.New("redis down")
	fb := NewRedisIPRateLimiter(rdb, "admin_auth", 1, time.Minute)
	if !fb.AllowContext(context.Background(), "203.0.113.9") {
		t.Fatal("1st fallback IP request should pass")
	}
	if fb.AllowContext(context.Background(), "203.0.113.9") {
		t.Fatal("2nd fallback IP request should hit local limit")
	}
}
