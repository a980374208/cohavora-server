// SPDX-License-Identifier: Apache-2.0

package reqctx

import "context"

// RequestContext holds per-request identity and tracing metadata propagated across boundaries.
type RequestContext struct {
	OperationID   string
	UserID        string
	SessionID     string
	DeviceID      string
	Platform      string
	PlatformGroup string
	ClientIP      string
	IsGuest       bool
	Nickname      string
}

type ctxKey struct{}

// WithContext returns a derived context carrying rc.
func WithContext(ctx context.Context, rc RequestContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKey{}, rc)
}

// FromContext extracts RequestContext from ctx, returning a zero struct if absent.
func FromContext(ctx context.Context) RequestContext {
	if ctx == nil {
		return RequestContext{}
	}
	rc, ok := ctx.Value(ctxKey{}).(RequestContext)
	if !ok {
		return RequestContext{}
	}
	return rc
}
