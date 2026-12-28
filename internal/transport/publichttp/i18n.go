// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

const (
	maxI18nManifestBytes int64 = 1 * 1024 * 1024
	maxI18nCatalogBytes  int64 = 4 * 1024 * 1024
)

var validI18nFilenameRe = regexp.MustCompile(`^(?:cohavora|qt)_[a-z]{2}(?:_[A-Z]{2})?\.qm$`)

type i18nCachedFile struct {
	size    int64
	modTime time.Time
	etag    string
	data    []byte
}

// I18nHandler serves desktop Qt translation manifests and .qm catalogs from a fixed directory.
type I18nHandler struct {
	rootDir string
	mu      sync.RWMutex
	cache   map[string]i18nCachedFile
}

// NewI18nHandler constructs an I18nHandler rooted at dir (empty disables serving).
func NewI18nHandler(dir string) *I18nHandler {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		return &I18nHandler{}
	}
	return &I18nHandler{
		rootDir: filepath.Clean(trimmed),
		cache:   make(map[string]i18nCachedFile),
	}
}

// ServeManifest handles GET /downloads/i18n/manifest.json.
func (h *I18nHandler) ServeManifest(c *gin.Context) {
	h.serveFile(c, "manifest.json", "application/json; charset=utf-8", "no-cache", maxI18nManifestBytes)
}

// ServeCatalog handles GET /downloads/i18n/:filename.
func (h *I18nHandler) ServeCatalog(c *gin.Context) {
	name := c.Param("filename")
	if !validI18nFilenameRe.MatchString(name) {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "invalid translation catalog filename"})
		return
	}
	h.serveFile(c, name, "application/octet-stream", "public, max-age=60, must-revalidate", maxI18nCatalogBytes)
}

func (h *I18nHandler) serveFile(c *gin.Context, name, contentType, cacheControl string, maxBytes int64) {
	if h == nil || h.rootDir == "" {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	if name == "" || strings.ContainsAny(name, `/\`) || filepath.Base(name) != name || name == "." || name == ".." {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "invalid translation filename"})
		return
	}
	rootReal, err := filepath.EvalSymlinks(h.rootDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		c.AbortWithStatus(http.StatusInternalServerError)
		return
	}
	rootAbs, err := filepath.Abs(rootReal)
	if err != nil {
		c.AbortWithStatus(http.StatusInternalServerError)
		return
	}
	candidate := filepath.Join(rootAbs, name)
	rel, err := filepath.Rel(rootAbs, candidate)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) || strings.ContainsRune(rel, filepath.Separator) {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	lst, err := os.Lstat(candidate)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	if lst.Mode()&os.ModeSymlink != 0 {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	if !lst.Mode().IsRegular() {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	if lst.Size() <= 0 {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	if lst.Size() > maxBytes {
		c.AbortWithStatus(http.StatusRequestEntityTooLarge)
		return
	}

	var entry i18nCachedFile
	h.mu.RLock()
	cached, ok := h.cache[name]
	h.mu.RUnlock()
	if ok && cached.size == lst.Size() && cached.modTime.Equal(lst.ModTime()) {
		entry = cached
	} else {
		f, err := os.Open(candidate)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				c.AbortWithStatus(http.StatusNotFound)
				return
			}
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		defer func() { _ = f.Close() }()

		fi, err := f.Stat()
		if err != nil || !fi.Mode().IsRegular() || !os.SameFile(lst, fi) {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		if fi.Size() <= 0 {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		if fi.Size() > maxBytes {
			c.AbortWithStatus(http.StatusRequestEntityTooLarge)
			return
		}

		data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
		if err != nil {
			c.AbortWithStatus(http.StatusInternalServerError)
			return
		}
		if int64(len(data)) > maxBytes {
			c.AbortWithStatus(http.StatusRequestEntityTooLarge)
			return
		}
		sum := sha256.Sum256(data)
		entry = i18nCachedFile{
			size:    fi.Size(),
			modTime: fi.ModTime(),
			etag:    `"` + hex.EncodeToString(sum[:]) + `"`,
			data:    data,
		}
		h.mu.Lock()
		h.cache[name] = entry
		h.mu.Unlock()
	}

	c.Header("ETag", entry.etag)
	c.Header("Cache-Control", cacheControl)
	c.Header("X-Content-Type-Options", "nosniff")

	if etagMatches(c.GetHeader("If-None-Match"), entry.etag) {
		c.Status(http.StatusNotModified)
		return
	}
	c.Data(http.StatusOK, contentType, entry.data)
}

func etagMatches(headerValue, etag string) bool {
	if strings.TrimSpace(headerValue) == "" {
		return false
	}
	for _, candidate := range strings.Split(headerValue, ",") {
		trimmed := strings.TrimSpace(candidate)
		if trimmed == "*" || trimmed == etag || trimmed == "W/"+etag {
			return true
		}
	}
	return false
}
