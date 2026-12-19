// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func TestCLIFlagParsingAndValidation(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"-h"}, func(string) string { return "" }, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("-h exit code = %d, want 0 (stderr=%s)", code, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = runCLI([]string{"-unknown-flag"}, func(string) string { return "" }, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("unknown flag exit code = %d, want 2", code)
	}

	stdout.Reset()
	stderr.Reset()
	code = runCLI([]string{"-database", "openmeeting_v1"}, func(string) string { return "" }, &stdout, &stderr)
	if code != 2 || !strings.Contains(stderr.String(), "COHAVORA_MONGO_URI") {
		t.Fatalf("missing URI got code=%d stderr=%q", code, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = runCLI([]string{}, func(k string) string {
		if k == "COHAVORA_MONGO_URI" {
			return "mongodb://127.0.0.1:27017"
		}
		return ""
	}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("missing -database got code=%d, want 2", code)
	}

	stdout.Reset()
	stderr.Reset()
	code = runCLI([]string{"-config", filepath.Join(t.TempDir(), "missing.yml")}, func(string) string { return "" }, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("missing config file got code=%d, want 1", code)
	}
}

func TestResolveMongoConfigModes(t *testing.T) {
	// Env-only mode supports both COHAVORA_MONGO_URI and OPENMEETING_MONGO_URI.
	cfg, err := resolveMongoConfig("", "openmeeting_v1", func(k string) string {
		if k == "OPENMEETING_MONGO_URI" {
			return "mongodb://localhost:37017"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("resolveMongoConfig env failed: %v", err)
	}
	if cfg.URI != "mongodb://localhost:37017" || cfg.Database != "openmeeting_v1" {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}

	// Config file mode with overrides.
	tmpCfg := filepath.Join(t.TempDir(), "server.yml")
	yamlContent := "mongo:\n  address:\n    - 127.0.0.1:37017\n  database: default_db\n"
	if err := os.WriteFile(tmpCfg, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	cfg2, err := resolveMongoConfig(tmpCfg, "override_db", func(k string) string {
		if k == "COHAVORA_MONGO_URI" {
			return "mongodb://user:pass@mongo.local:27017"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("resolveMongoConfig config mode failed: %v", err)
	}
	if cfg2.Database != "override_db" || cfg2.URI != "mongodb://user:pass@mongo.local:27017" {
		t.Fatalf("unexpected config override result: %+v", cfg2)
	}
}

func TestSafeErrorReasonRedactsCredentialsAndURIs(t *testing.T) {
	if got := safeErrorReason(nil, "mongodb://u:p@host:27017"); got != "" {
		t.Fatalf("safeErrorReason(nil) = %q, want empty", got)
	}
	uri := "mongodb://admin:s3cr3tPass!@db.internal:27017/openmeeting_v1"
	err := errors.New("dial " + uri + " failed on host db.internal:27017 with secret s3cr3tPass!")
	got := safeErrorReason(err, uri)
	for _, sensitive := range []string{"s3cr3tPass!", "admin:s3cr3tPass!", "db.internal:27017"} {
		if strings.Contains(got, sensitive) {
			t.Fatalf("redacted error leaked %q: %q", sensitive, got)
		}
	}

	embedded := errors.New("cannot connect to mongodb+srv://alice:pw@cluster0.example.net/db")
	got2 := safeErrorReason(embedded, "")
	if strings.Contains(got2, "alice") || strings.Contains(got2, "pw") || strings.Contains(got2, "cluster0.example.net") {
		t.Fatalf("regex redaction leaked URI details: %q", got2)
	}
}

func TestCleanupUsersDryRunAndApply(t *testing.T) {
	users := []*model.User{
		// Has obsolete user_id token "00000042" that should be stripped.
		{
			UserID:       "00000042",
			Account:      "alice",
			SearchTokens: []string{"alice", "00000042"},
		},
		// Seeded account where account == user_id ("10000") must NOT be stripped.
		{
			UserID:       "10000",
			Account:      "10000",
			SearchTokens: []string{"10000"},
		},
		// Clean user without user_id in search_tokens.
		{
			UserID:       "00000043",
			Account:      "bob",
			SearchTokens: []string{"bob"},
		},
	}

	// Dry run: counts candidates without calling removeFn.
	var dryOut bytes.Buffer
	called := 0
	if err := cleanupUsers(context.Background(), users, false, &dryOut, func(context.Context, *model.User, []string) error {
		called++
		return nil
	}); err != nil {
		t.Fatalf("dry-run cleanupUsers failed: %v", err)
	}
	if called != 0 || dryOut.String() != "apply=false candidates=1\n" {
		t.Fatalf("dry-run got called=%d out=%q", called, dryOut.String())
	}

	// Apply mode: invokes removeFn only for 00000042 with ["00000042"].
	var applyOut bytes.Buffer
	var stripped []string
	if err := cleanupUsers(context.Background(), users, true, &applyOut, func(_ context.Context, u *model.User, rem []string) error {
		if u.UserID != "00000042" {
			t.Fatalf("unexpected user stripped: %s", u.UserID)
		}
		stripped = append(stripped, rem...)
		return nil
	}); err != nil {
		t.Fatalf("apply cleanupUsers failed: %v", err)
	}
	if !slices.Equal(stripped, []string{"00000042"}) || applyOut.String() != "apply=true candidates=1\n" {
		t.Fatalf("apply got stripped=%v out=%q", stripped, applyOut.String())
	}

	// Propagates removeFn error.
	wantErr := errors.New("concurrent change")
	if err := cleanupUsers(context.Background(), users, true, &applyOut, func(context.Context, *model.User, []string) error {
		return wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("expected error %v, got %v", wantErr, err)
	}
}
