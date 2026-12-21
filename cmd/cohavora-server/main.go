// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/transport/server"
)

// Version is overridden at build time via -ldflags "-X main.Version=...".
var Version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cohavora-server", flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("config", "config/server.yml", "path to YAML server configuration file")
	modeFlag := fs.String("mode", server.ModeAll, "runtime mode: all|public|admin")
	versionFlag := fs.Bool("version", false, "print version information and exit")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: cohavora-server [-config path] [-mode all|public|admin] [-version]\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	if *versionFlag {
		fmt.Fprintf(stdout, "cohavora-server %s\n", Version)
		return 0
	}

	mode := strings.ToLower(strings.TrimSpace(*modeFlag))
	switch mode {
	case server.ModeAll, server.ModePublic, server.ModeAdmin:
	default:
		fmt.Fprintf(stderr, "error: invalid -mode %q (expected all, public, or admin)\n\n", *modeFlag)
		fs.Usage()
		return 2
	}

	if strings.TrimSpace(*configPath) == "" {
		fmt.Fprintf(stderr, "error: -config path is required\n\n")
		fs.Usage()
		return 2
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(stderr, "error: config file %q not found: %v\n\n", *configPath, logger.RedactText(err.Error()))
		} else {
			fmt.Fprintf(stderr, "error: failed to load config %q: %v\n\n", *configPath, logger.RedactText(err.Error()))
		}
		fs.Usage()
		return 1
	}

	if err := cfg.Validate(mode); err != nil {
		fmt.Fprintf(stderr, "error: invalid configuration: %v\n\n", logger.RedactText(err.Error()))
		fs.Usage()
		return 1
	}

	log, closeLog, err := logger.NewWithCloser(cfg.Log)
	if err != nil {
		fmt.Fprintf(stderr, "error: failed to initialize logger: %v\n", logger.RedactText(err.Error()))
		return 1
	}
	defer func() {
		_ = log.Sync()
		if closeLog != nil {
			_ = closeLog()
		}
	}()

	reg := metrics.NewRegistry()

	gin.SetMode(gin.ReleaseMode)
	rt, err := BuildRuntime(ctx, cfg, mode, log, reg)
	if err != nil {
		fmt.Fprintf(stderr, "error: failed to build server runtime: %v\n", logger.RedactText(err.Error()))
		return 1
	}

	log.Info("starting cohavora-server", zap.String("mode", mode), zap.String("version", Version))
	if err := rt.Start(ctx); err != nil {
		log.Error("cohavora-server exited with error", zap.Error(err))
		fmt.Fprintf(stderr, "error: server exited: %v\n", logger.RedactText(err.Error()))
		return 1
	}
	log.Info("cohavora-server stopped gracefully")
	return 0
}
