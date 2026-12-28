// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/gin-gonic/gin"
)

func setupI18nTestRouter(dir string) *gin.Engine {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	handler := NewI18nHandler(dir)
	group := engine.Group("/downloads/i18n")
	group.GET("/manifest.json", handler.ServeManifest)
	group.GET("/:filename", handler.ServeCatalog)
	return engine
}

func TestI18nHandler_DisabledReturns404(t *testing.T) {
	engine := setupI18nTestRouter("")
	for _, path := range []string{"/downloads/i18n/manifest.json", "/downloads/i18n/cohavora_ja_JP.qm"} {
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404", path, w.Code)
		}
	}
}

func TestI18nHandler_ServesManifestAndCatalogWithETag(t *testing.T) {
	dir := t.TempDir()
	manifest := []byte(`{"schema":1,"files":{"ja_JP":{"filename":"cohavora_ja_JP.qm","size":4,"sha256":"00"}}}`)
	catalog := []byte{0x3c, 0xb8, 0x64, 0x18}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), manifest, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cohavora_ja_JP.qm"), catalog, 0o600); err != nil {
		t.Fatal(err)
	}
	engine := setupI18nTestRouter(dir)

	// Manifest
	wM := httptest.NewRecorder()
	engine.ServeHTTP(wM, httptest.NewRequest(http.MethodGet, "/downloads/i18n/manifest.json", nil))
	if wM.Code != http.StatusOK {
		t.Fatalf("manifest status = %d, want 200", wM.Code)
	}
	if got := wM.Header().Get("Cache-Control"); got != "no-cache" {
		t.Fatalf("manifest Cache-Control = %q, want no-cache", got)
	}
	if got := wM.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("manifest nosniff = %q, want nosniff", got)
	}
	if got := wM.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("manifest Content-Type = %q", got)
	}
	if wM.Body.String() != string(manifest) {
		t.Fatalf("manifest body mismatch: %q", wM.Body.String())
	}

	// Catalog + ETag + 304
	sum := sha256.Sum256(catalog)
	wantETag := `"` + hex.EncodeToString(sum[:]) + `"`
	wC := httptest.NewRecorder()
	engine.ServeHTTP(wC, httptest.NewRequest(http.MethodGet, "/downloads/i18n/cohavora_ja_JP.qm", nil))
	if wC.Code != http.StatusOK {
		t.Fatalf("catalog status = %d, want 200", wC.Code)
	}
	if got := wC.Header().Get("ETag"); got != wantETag {
		t.Fatalf("catalog ETag = %q, want %q", got, wantETag)
	}
	if got := wC.Header().Get("Cache-Control"); got != "public, max-age=60, must-revalidate" {
		t.Fatalf("catalog Cache-Control = %q", got)
	}
	if got := wC.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Fatalf("catalog Content-Type = %q", got)
	}

	req304 := httptest.NewRequest(http.MethodGet, "/downloads/i18n/cohavora_ja_JP.qm", nil)
	req304.Header.Set("If-None-Match", wantETag)
	w304 := httptest.NewRecorder()
	engine.ServeHTTP(w304, req304)
	if w304.Code != http.StatusNotModified {
		t.Fatalf("If-None-Match status = %d, want 304", w304.Code)
	}
}

func TestI18nHandler_RejectsInvalidNamesMissingOversizedAndSymlinkEscape(t *testing.T) {
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.qm")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	// Oversized manifest (> 1 MiB)
	bigManifest := make([]byte, maxI18nManifestBytes+1)
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), bigManifest, 0o600); err != nil {
		t.Fatal(err)
	}
	// Best-effort symlink escape check (Windows unprivileged may disallow symlinks).
	symlinkCreated := os.Symlink(outsideFile, filepath.Join(dir, "cohavora_fr_FR.qm")) == nil

	engine := setupI18nTestRouter(dir)
	for _, bad := range []string{
		"/downloads/i18n/evil.txt",
		"/downloads/i18n/.env",
		"/downloads/i18n/cohavora_JA_jp.qm",
		"/downloads/i18n/other_ja_JP.qm",
	} {
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, bad, nil))
		if w.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400", bad, w.Code)
		}
	}

	wBig := httptest.NewRecorder()
	engine.ServeHTTP(wBig, httptest.NewRequest(http.MethodGet, "/downloads/i18n/manifest.json", nil))
	if wBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized manifest status = %d, want 413", wBig.Code)
	}

	wMissing := httptest.NewRecorder()
	engine.ServeHTTP(wMissing, httptest.NewRequest(http.MethodGet, "/downloads/i18n/cohavora_de_DE.qm", nil))
	if wMissing.Code != http.StatusNotFound {
		t.Fatalf("missing catalog status = %d, want 404", wMissing.Code)
	}

	if err := os.WriteFile(filepath.Join(dir, "cohavora_it_IT.qm"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	wEmpty := httptest.NewRecorder()
	engine.ServeHTTP(wEmpty, httptest.NewRequest(http.MethodGet, "/downloads/i18n/cohavora_it_IT.qm", nil))
	if wEmpty.Code != http.StatusNotFound {
		t.Fatalf("empty catalog status = %d, want 404", wEmpty.Code)
	}

	if symlinkCreated {
		wSym := httptest.NewRecorder()
		engine.ServeHTTP(wSym, httptest.NewRequest(http.MethodGet, "/downloads/i18n/cohavora_fr_FR.qm", nil))
		if wSym.Code == http.StatusOK {
			t.Fatalf("symlink escape unexpectedly returned 200")
		}
	}
}
