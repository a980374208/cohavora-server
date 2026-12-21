// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
)

// New builds a structured zap.Logger configured according to cfg.
func New(cfg config.LogConfig) (*zap.Logger, error) {
	log, _, err := NewWithCloser(cfg)
	return log, err
}

// NewWithCloser builds a structured zap.Logger alongside a close callback releasing any open log file handles.
func NewWithCloser(cfg config.LogConfig) (*zap.Logger, func() error, error) {
	level := mapLogLevel(cfg.RemainLogLevel)

	encCfg := zap.NewProductionEncoderConfig()
	encCfg.TimeKey = "ts"
	encCfg.EncodeTime = zapcore.ISO8601TimeEncoder
	if cfg.IsSimplify {
		encCfg.EncodeCaller = zapcore.ShortCallerEncoder
	} else {
		encCfg.EncodeCaller = zapcore.FullCallerEncoder
	}
	if cfg.IsJson {
		encCfg.EncodeLevel = zapcore.LowercaseLevelEncoder
	} else {
		encCfg.EncodeLevel = zapcore.CapitalLevelEncoder
	}

	var enc zapcore.Encoder
	if cfg.IsJson {
		enc = zapcore.NewJSONEncoder(encCfg)
	} else {
		enc = zapcore.NewConsoleEncoder(encCfg)
	}

	var (
		sinks    []zapcore.WriteSyncer
		fileSink *rotatingFileSink
	)
	if cfg.IsStdout {
		sinks = append(sinks, zapcore.AddSync(os.Stdout))
	}
	if loc := strings.TrimSpace(cfg.StorageLocation); loc != "" {
		rotHours := cfg.RotationTime
		if rotHours == 0 {
			rotHours = 24
		}
		remainCount := cfg.RemainRotationCount
		if remainCount == 0 {
			remainCount = 7
		}
		fs, err := newRotatingFileSink(loc, time.Duration(rotHours)*time.Hour, int(remainCount))
		if err != nil {
			return nil, nil, fmt.Errorf("init log sink %q: %w", loc, err)
		}
		fileSink = fs
		sinks = append(sinks, fs)
	}
	if len(sinks) == 0 {
		sinks = append(sinks, zapcore.AddSync(io.Discard))
	}

	core := wrapRedactingCore(zapcore.NewCore(enc, zapcore.NewMultiWriteSyncer(sinks...), level))
	opts := []zap.Option{zap.AddCaller()}
	if cfg.WithStack {
		opts = append(opts, zap.AddStacktrace(zapcore.ErrorLevel))
	}
	closeFn := func() error {
		if fileSink != nil {
			return fileSink.Close()
		}
		return nil
	}
	return zap.New(core, opts...), closeFn, nil
}

// FromContext enriches base with operationID and userID extracted from ctx when present.
func FromContext(ctx context.Context, base *zap.Logger) *zap.Logger {
	if base == nil {
		base = zap.NewNop()
	}
	if ctx == nil {
		return base
	}
	rc := reqctx.FromContext(ctx)
	var fields []zap.Field
	if rc.OperationID != "" {
		fields = append(fields, zap.String("operationID", rc.OperationID))
	}
	if rc.UserID != "" {
		fields = append(fields, zap.String("userID", rc.UserID))
	}
	if len(fields) == 0 {
		return base
	}
	return base.With(fields...)
}

func mapLogLevel(remain int) zapcore.Level {
	switch {
	case remain <= 0:
		return zapcore.InfoLevel
	case remain == 1:
		return zapcore.ErrorLevel
	case remain == 2:
		return zapcore.WarnLevel
	case remain <= 4:
		return zapcore.InfoLevel
	default:
		return zapcore.DebugLevel
	}
}

type rotatingFileSink struct {
	mu          sync.Mutex
	dir         string
	prefix      string
	ext         string
	interval    time.Duration
	remainCount int
	lastBucket  string
	currentPath string
	file        *os.File
}

func newRotatingFileSink(location string, interval time.Duration, remainCount int) (*rotatingFileSink, error) {
	cleaned := filepath.Clean(location)
	isDir := strings.HasSuffix(location, "/") || strings.HasSuffix(location, `\`) || filepath.Ext(cleaned) == ""
	var dir, prefix, ext string
	if isDir {
		dir = cleaned
		prefix = "cohavora"
		ext = ".log"
	} else {
		dir = filepath.Dir(cleaned)
		base := filepath.Base(cleaned)
		ext = filepath.Ext(base)
		prefix = strings.TrimSuffix(base, ext)
		if ext == "" {
			ext = ".log"
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(dir, 0o700)
	return &rotatingFileSink{
		dir:         dir,
		prefix:      prefix,
		ext:         ext,
		interval:    interval,
		remainCount: remainCount,
	}, nil
}

func (s *rotatingFileSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	bucket := time.Now().UTC().Truncate(s.interval).Format("20060102-15")
	fullPath := filepath.Join(s.dir, fmt.Sprintf("%s-%s%s", s.prefix, bucket, s.ext))
	if s.file == nil || fullPath != s.currentPath {
		if s.file != nil {
			_ = s.file.Close()
			s.file = nil
			s.currentPath = ""
		}
		f, err := os.OpenFile(fullPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return 0, err
		}
		_ = os.Chmod(fullPath, 0o600)
		s.file = f
		s.currentPath = fullPath
	}
	n, writeErr := s.file.Write(p)

	if bucket != s.lastBucket {
		s.lastBucket = bucket
		s.pruneOldFiles(filepath.Base(fullPath))
	}
	return n, writeErr
}

func (s *rotatingFileSink) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	return s.file.Sync()
}

func (s *rotatingFileSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	s.currentPath = ""
	return err
}

func (s *rotatingFileSink) pruneOldFiles(activeBase string) {
	if s.remainCount <= 0 {
		return
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	var matching []string
	prefix := s.prefix + "-"
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, s.ext) {
			matching = append(matching, name)
		}
	}
	if len(matching) <= s.remainCount {
		return
	}
	sort.Strings(matching)
	for _, oldName := range matching[:len(matching)-s.remainCount] {
		if oldName == activeBase {
			continue
		}
		_ = os.Remove(filepath.Join(s.dir, oldName))
	}
}
