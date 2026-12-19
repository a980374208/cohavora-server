// SPDX-License-Identifier: Apache-2.0

package reqctx

import (
	"context"
	"testing"
)

func TestWithContextAndFromContext(t *testing.T) {
	if got := FromContext(nil); got != (RequestContext{}) {
		t.Fatalf("expected zero RequestContext for nil ctx, got %+v", got)
	}
	if got := FromContext(context.Background()); got != (RequestContext{}) {
		t.Fatalf("expected zero RequestContext for empty ctx, got %+v", got)
	}

	want := RequestContext{
		OperationID:   "op-1",
		UserID:        "u-1",
		SessionID:     "s-1",
		DeviceID:      "d-1",
		Platform:      "windows",
		PlatformGroup: "desktop",
		ClientIP:      "127.0.0.1",
	}
	ctx := WithContext(nil, want)
	got := FromContext(ctx)
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
