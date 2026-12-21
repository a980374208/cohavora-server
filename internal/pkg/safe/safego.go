// SPDX-License-Identifier: Apache-2.0

package safe

import (
	"context"
	"fmt"
	"runtime/debug"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
)

// Go runs fn in a new goroutine with panic recovery, optional zap logging, and an optional callback.
func Go(ctx context.Context, log *zap.Logger, name string, onPanic func(string), fn func(context.Context)) {
	if fn == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	go func() {
		defer func() {
			if r := recover(); r != nil {
				if log != nil {
					rc := reqctx.FromContext(ctx)
					fields := []zap.Field{
						zap.String("goroutine", name),
						zap.String("panic", logger.RedactText(fmt.Sprintf("%v", r))),
						zap.String("stack", logger.RedactText(string(debug.Stack()))),
					}
					if rc.OperationID != "" {
						fields = append(fields, zap.String("operationID", rc.OperationID))
					}
					if rc.UserID != "" {
						fields = append(fields, zap.String("userID", rc.UserID))
					}
					log.Error("recovered panic in background goroutine", fields...)
				}
				if onPanic != nil {
					onPanic(name)
				}
			}
		}()
		fn(ctx)
	}()
}
