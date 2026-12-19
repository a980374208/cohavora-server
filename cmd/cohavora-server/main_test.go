// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunVersionFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-version"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr=%s)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "cohavora-server") {
		t.Fatalf("stdout = %q, want cohavora-server version", stdout.String())
	}
}

func TestRunMissingConfigReturnsNonZeroWithUsage(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist.yml")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", missing}, &stdout, &stderr)
	if code == 0 {
		t.Fatal("exit code = 0 for missing config, want non-zero")
	}
	errOut := stderr.String()
	if !strings.Contains(errOut, "not found") || !strings.Contains(errOut, "Usage:") {
		t.Fatalf("stderr = %q, want not found error and Usage", errOut)
	}
}

func TestRunInvalidModeReturnsNonZeroWithUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-mode", "bogus"}, &stdout, &stderr)
	if code == 0 {
		t.Fatal("exit code = 0 for invalid mode, want non-zero")
	}
	errOut := stderr.String()
	if !strings.Contains(errOut, "invalid -mode") || !strings.Contains(errOut, "Usage:") {
		t.Fatalf("stderr = %q, want invalid -mode and Usage", errOut)
	}
}
