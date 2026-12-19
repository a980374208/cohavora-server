// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
)

func TestNewFileJSONLoggerAndSync(t *testing.T) {
	dir := t.TempDir()
	logDir := filepath.Join(dir, "logs") + string(filepath.Separator)

	log, closeLog, err := NewWithCloser(config.LogConfig{
		StorageLocation:     logDir,
		RotationTime:        24,
		RemainRotationCount: 2,
		RemainLogLevel:      6,
		IsStdout:            false,
		IsJson:              true,
		WithStack:           true,
	})
	if err != nil {
		t.Fatalf("NewWithCloser logger failed: %v", err)
	}
	t.Cleanup(func() {
		_ = closeLog()
	})

	log.Debug("debug event", zap.String("component", "test"))
	log.Info("second event", zap.Int("seq", 2))
	if err := log.Sync(); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if err := closeLog(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	entries, err := os.ReadDir(logDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 log file in %s, got entries=%v err=%v", logDir, entries, err)
	}
	raw, err := os.ReadFile(filepath.Join(logDir, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSON log lines in reused handle, got %d: %q", len(lines), string(raw))
	}
	var line map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(lines[0])), &line); err != nil {
		t.Fatalf("expected valid JSON log line, got %q: %v", lines[0], err)
	}
	if line["msg"] != "debug event" || line["component"] != "test" {
		t.Fatalf("unexpected log JSON payload: %+v", line)
	}
}

func TestFromContextAttachesOperationAndUserID(t *testing.T) {
	core, recorded := observer.New(zap.InfoLevel)
	base := zap.New(core)

	ctx := reqctx.WithContext(context.Background(), reqctx.RequestContext{
		OperationID: "op-123",
		UserID:      "user-456",
	})
	FromContext(ctx, base).Info("handled request")

	if recorded.Len() != 1 {
		t.Fatalf("expected 1 log entry, got %d", recorded.Len())
	}
	fields := recorded.All()[0].ContextMap()
	if fields["operationID"] != "op-123" || fields["userID"] != "user-456" {
		t.Fatalf("unexpected context fields: %+v", fields)
	}

	// Nil context and nil logger remain safe.
	if FromContext(nil, nil) == nil {
		t.Fatal("expected non-nil nop logger when base is nil")
	}
	if FromContext(context.Background(), base) != base {
		t.Fatal("expected unchanged base logger when RequestContext is empty")
	}
}
