// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package inflight

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGroupDeduplicatesConcurrentSameKey(t *testing.T) {
	var g Group[int]
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	results := make([]int, workers)
	errs := make([]error, workers)

	// Start leader first and wait until it is blocked inside fn.
	go func() {
		defer wg.Done()
		results[0], errs[0] = g.Do("k1", func() (int, error) {
			calls.Add(1)
			close(started)
			<-release
			return 42, nil
		})
	}()
	<-started

	var followersReady sync.WaitGroup
	followersReady.Add(workers - 1)
	for i := 1; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			followersReady.Done()
			results[idx], errs[idx] = g.Do("k1", func() (int, error) {
				calls.Add(1)
				return 42, nil
			})
		}(i)
	}

	followersReady.Wait()
	// Give follower goroutines a brief moment to enter g.Do and block on c.wg.Wait().
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected fn to run once, got %d", got)
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil || results[i] != 42 {
			t.Fatalf("worker %d got (%d, %v), want (42, nil)", i, results[i], errs[i])
		}
	}

	// After completion, a new call with the same key executes again.
	v, err := g.Do("k1", func() (int, error) {
		calls.Add(1)
		return 99, nil
	})
	if err != nil || v != 99 || calls.Load() != 2 {
		t.Fatalf("second Do got (%d, %v) calls=%d, want (99, nil) calls=2", v, err, calls.Load())
	}
}

func TestGroupDistinctKeysAndErrors(t *testing.T) {
	var g Group[string]
	wantErr := errors.New("boom")

	var wg sync.WaitGroup
	wg.Add(2)
	var v1, v2 string
	var e1, e2 error

	go func() {
		defer wg.Done()
		v1, e1 = g.Do("alpha", func() (string, error) {
			return "ok", nil
		})
	}()
	go func() {
		defer wg.Done()
		v2, e2 = g.Do("beta", func() (string, error) {
			return "", wantErr
		})
	}()
	wg.Wait()

	if v1 != "ok" || e1 != nil {
		t.Fatalf("alpha got (%q, %v), want (ok, nil)", v1, e1)
	}
	if v2 != "" || !errors.Is(e2, wantErr) {
		t.Fatalf("beta got (%q, %v), want (\"\", boom)", v2, e2)
	}
}

func TestGroupPanicPropagatesErrorToWaitersAndRethrows(t *testing.T) {
	var g Group[string]
	started := make(chan struct{})
	release := make(chan struct{})

	var followerWG sync.WaitGroup
	followerWG.Add(1)
	var followerVal string
	var followerErr error
	followerEntered := make(chan struct{})

	var leaderWG sync.WaitGroup
	leaderWG.Add(1)
	var leaderRecovered any

	go func() {
		defer leaderWG.Done()
		defer func() {
			leaderRecovered = recover()
		}()
		_, _ = g.Do("panic_key", func() (string, error) {
			close(started)
			<-release
			panic("db driver exploded")
		})
	}()
	<-started

	go func() {
		defer followerWG.Done()
		close(followerEntered)
		followerVal, followerErr = g.Do("panic_key", func() (string, error) {
			return "should_not_run", nil
		})
	}()
	<-followerEntered
	time.Sleep(20 * time.Millisecond)
	close(release)

	leaderWG.Wait()
	followerWG.Wait()

	if leaderRecovered != "db driver exploded" {
		t.Fatalf("expected leader panic rethrown, got %v", leaderRecovered)
	}
	if followerVal != "" || followerErr == nil {
		t.Fatalf("expected follower to receive non-nil error on leader panic, got (%q, %v)", followerVal, followerErr)
	}
}
