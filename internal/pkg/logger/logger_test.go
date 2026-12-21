// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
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
	if runtime.GOOS != "windows" {
		dirInfo, err := os.Stat(logDir)
		if err != nil {
			t.Fatalf("stat logDir: %v", err)
		}
		if perm := dirInfo.Mode().Perm(); perm&0o077 != 0 {
			t.Fatalf("expected logDir private mode (0700), got %o", perm)
		}
		fileInfo, err := os.Stat(filepath.Join(logDir, entries[0].Name()))
		if err != nil {
			t.Fatalf("stat log file: %v", err)
		}
		if perm := fileInfo.Mode().Perm(); perm&0o077 != 0 {
			t.Fatalf("expected log file private mode (0600), got %o", perm)
		}
	}
}

func TestRedactTextAndSafeError(t *testing.T) {
	in := `Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signature123456; ` +
		`Authorization: Basic dXNlcjpzZWNyZXRwYXNz; ` +
		`https://alice:topsecret@example.com/ws?token=tok_abc123&password%3DmyPass99&e2ee_key=deadbeef ` +
		`{"shared_key":"k_secret","api_key":"sk-proj1234567890abcdef","x-cohavora-push-secret":"wh_sec_9"} ` +
		`a=ice-pwd:supersecreticepwd a=ice-ufrag:ufrag1234 pin=9876 spinning=ok`
	out := RedactText(in)
	for _, leaked := range []string{
		"eyJhbGciOiJIUzI1NiJ9",
		"dXNlcjpzZWNyZXRwYXNz",
		"alice:topsecret",
		"tok_abc123",
		"myPass99",
		"deadbeef",
		"k_secret",
		"sk-proj1234567890abcdef",
		"wh_sec_9",
		"supersecreticepwd",
		"ufrag1234",
		"9876",
	} {
		if strings.Contains(out, leaked) {
			t.Fatalf("expected %q to be redacted, got: %s", leaked, out)
		}
	}
	if !strings.Contains(out, "spinning=ok") {
		t.Fatalf("expected non-sensitive key spinning=ok preserved, got: %s", out)
	}
	if SafeError(nil).Type != zap.Skip().Type {
		t.Fatal("expected SafeError(nil) to return zap.Skip()")
	}
	field := SafeError(errors.New("dial failed with token=secret_tok_value"))
	if strings.Contains(field.String, "secret_tok_value") || !strings.Contains(field.String, "[REDACTED]") {
		t.Fatalf("expected SafeError to redact token, got %q", field.String)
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

func TestRedactingCoreRedactsDiagnosticFieldsAndLeavesInfoMessageUntouched(t *testing.T) {
	obsCore, recorded := observer.New(zap.InfoLevel)
	log := zap.New(wrapRedactingCore(obsCore))

	// Normal Info message and non-diagnostic string field must remain untouched (no regex scan on Info messages).
	infoMsg := "diagnostic sample token=keep_info_msg_raw"
	log.Info(infoMsg, zap.String("detail", "password=keep_detail_raw"))

	// Error, panic, and stack fields must be redacted both on Write and on With.
	log.Error("request failed",
		zap.Error(errors.New("dial failed with Authorization: Bearer supersecretbearer12345")),
		zap.String("panic", "panic with token=panic_tok_secret"),
		zap.String("stack", "goroutine 1: https://alice:topsecret@example.com/ws"),
	)
	log.With(zap.Error(errors.New("wrapped secret password=with_secret_pw"))).Warn("with field redacted")

	entries := recorded.All()
	if len(entries) != 3 {
		t.Fatalf("expected 3 log entries, got %d", len(entries))
	}
	if entries[0].Message != infoMsg {
		t.Fatalf("info message was altered: got %q want %q", entries[0].Message, infoMsg)
	}
	if got := entries[0].ContextMap()["detail"]; got != "password=keep_detail_raw" {
		t.Fatalf("non-diagnostic info field was altered: got %q", got)
	}

	errFields := entries[1].ContextMap()
	for _, tc := range []struct {
		key    string
		leaked string
	}{
		{"error", "supersecretbearer12345"},
		{"panic", "panic_tok_secret"},
		{"stack", "alice:topsecret"},
	} {
		val, _ := errFields[tc.key].(string)
		if strings.Contains(val, tc.leaked) || !strings.Contains(val, "[REDACTED]") {
			t.Fatalf("field %q not redacted: got %q", tc.key, val)
		}
	}

	withFields := entries[2].ContextMap()
	withErr, _ := withFields["error"].(string)
	if strings.Contains(withErr, "with_secret_pw") || !strings.Contains(withErr, "[REDACTED]") {
		t.Fatalf("With(zap.Error) field not redacted: got %q", withErr)
	}

	// Verify entry.Stack is also redacted when attached via zapcore.Core.Write.
	stackCore := wrapRedactingCore(obsCore)
	_ = stackCore.Write(zapcore.Entry{
		Level:   zapcore.ErrorLevel,
		Message: "stack check",
		Stack:   "main.go:1 token=entry_stack_secret",
	}, nil)
	stackEntry := recorded.All()[3]
	if strings.Contains(stackEntry.Stack, "entry_stack_secret") || !strings.Contains(stackEntry.Stack, "[REDACTED]") {
		t.Fatalf("entry.Stack not redacted: got %q", stackEntry.Stack)
	}
}
