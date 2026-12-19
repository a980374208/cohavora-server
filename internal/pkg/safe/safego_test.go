// SPDX-License-Identifier: Apache-2.0

package safe

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
)

func TestGoRecoversPanicAndInvokesCallback(t *testing.T) {
	core, logs := observer.New(zap.ErrorLevel)
	log := zap.New(core)

	ctx := reqctx.WithContext(context.Background(), reqctx.RequestContext{
		OperationID: "op-panic",
		UserID:      "u-panic",
	})

	var wg sync.WaitGroup
	wg.Add(1)
	var panickedName string
	Go(ctx, log, "ws-pump", func(name string) {
		panickedName = name
		wg.Done()
	}, func(_ context.Context) {
		panic("boom")
	})

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for panic recovery callback")
	}

	if panickedName != "ws-pump" {
		t.Fatalf("expected panicked name ws-pump, got %q", panickedName)
	}
	if logs.Len() != 1 {
		t.Fatalf("expected 1 error log, got %d", logs.Len())
	}
	fields := logs.All()[0].ContextMap()
	if fields["goroutine"] != "ws-pump" || fields["panic"] != "boom" || fields["operationID"] != "op-panic" {
		t.Fatalf("unexpected panic log fields: %+v", fields)
	}
}

func TestGoNormalExecutionAndNilFn(t *testing.T) {
	Go(nil, nil, "noop", nil, nil)

	ch := make(chan bool, 1)
	Go(nil, nil, "worker", nil, func(ctx context.Context) {
		ch <- (ctx != nil)
	})

	select {
	case ok := <-ch:
		if !ok {
			t.Fatal("expected non-nil context")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for worker")
	}
}
