// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
)

const (
	// ModeAll starts public, admin, signal proxy (when configured), and metrics (when enabled).
	ModeAll = "all"
	// ModePublic starts public, signal proxy (when configured), and metrics (when enabled).
	ModePublic = "public"
	// ModeAdmin starts admin and metrics (when enabled).
	ModeAdmin = "admin"

	defaultShutdownTimeout = 15 * time.Second
	readinessCheckTimeout  = 5 * time.Second
)

// WorkerFunc executes a long-lived background task until ctx is canceled.
type WorkerFunc func(ctx context.Context)

// Options configures the 4-port HTTP/WS server runtime.
type Options struct {
	Config            *config.Config
	Mode              string
	Logger            *zap.Logger
	Metrics           *metrics.Registry
	ReadinessCheck    func(context.Context) error
	PublicRegister    func(*gin.Engine)
	AdminRegister     func(*gin.Engine)
	SignalHandler     http.Handler
	BackgroundWorkers []WorkerFunc
	OnWSClose         func()
	Cleanup           func()
}

type managedListener struct {
	name     string
	listener net.Listener
	server   *http.Server
}

// Runtime manages the lifecycle of cohavora-server HTTP listeners and background workers.
type Runtime struct {
	opts    Options
	mode    string
	logger  *zap.Logger
	metrics *metrics.Registry

	mu          sync.RWMutex
	listenOnce  sync.Once
	listenErr   error
	readyCh     chan struct{}
	readyOnce   sync.Once
	publicAddr  string
	adminAddr   string
	signalAddr  string
	metricsAddr string
	listeners   []managedListener

	workerCancel context.CancelFunc
	workerWG     sync.WaitGroup

	stopOnce     sync.Once
	stopCh       chan struct{}
	shutdownOnce sync.Once
	shutdownErr  error
	shutdownDone chan struct{}
}

// New constructs a Runtime from opts after validating the mode and required config.
func New(opts Options) (*Runtime, error) {
	if opts.Config == nil {
		return nil, errors.New("server: config is required")
	}
	mode, err := normalizeMode(opts.Mode)
	if err != nil {
		return nil, err
	}

	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}
	reg := opts.Metrics
	if reg == nil {
		reg = metrics.NewRegistry()
	}

	return &Runtime{
		opts:         opts,
		mode:         mode,
		logger:       log,
		metrics:      reg,
		readyCh:      make(chan struct{}),
		stopCh:       make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}, nil
}

func normalizeMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", ModeAll:
		return ModeAll, nil
	case ModePublic:
		return ModePublic, nil
	case ModeAdmin:
		return ModeAdmin, nil
	default:
		return "", fmt.Errorf("server: unsupported mode %q (expected all, public, or admin)", raw)
	}
}

func formatListenAddr(ip string, port int) string {
	host := strings.TrimSpace(ip)
	if host == "" {
		host = "0.0.0.0"
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}

func (r *Runtime) buildPublicEngine() *gin.Engine {
	engine := gin.New()
	engine.Use(gin.Recovery())
	if len(r.opts.Config.Server.Public.TrustedProxies) > 0 {
		_ = engine.SetTrustedProxies(r.opts.Config.Server.Public.TrustedProxies)
	} else {
		_ = engine.SetTrustedProxies(nil)
		if r.opts.Config.Server.IsProduction() && config.IsLoopbackListenIP(r.opts.Config.Server.Public.ListenIP) {
			r.logger.Warn("production public listener is bound to loopback with empty trustedProxies; reverse-proxied requests will share one loopback IP rate-limit bucket until server.public.trustedProxies or COHAVORA_PUBLIC_TRUSTED_PROXIES is configured",
				zap.String("listenIP", r.opts.Config.Server.Public.ListenIP),
				zap.Int("port", r.opts.Config.Server.Public.Port),
			)
		}
	}
	engine.Use(r.metrics.GinMiddleware("public"))

	engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	engine.GET("/readyz", func(c *gin.Context) {
		if r.opts.ReadinessCheck == nil {
			c.JSON(http.StatusOK, gin.H{"status": "ok"})
			return
		}
		checkCtx, cancel := context.WithTimeout(c.Request.Context(), readinessCheckTimeout)
		defer cancel()
		if err := r.opts.ReadinessCheck(checkCtx); err != nil {
			logger.FromContext(c.Request.Context(), r.logger).Warn("readiness check failed", zap.Error(err))
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unavailable"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	if r.opts.PublicRegister != nil {
		r.opts.PublicRegister(engine)
	}
	return engine
}

func (r *Runtime) buildAdminEngine() *gin.Engine {
	engine := gin.New()
	engine.Use(gin.Recovery())
	if len(r.opts.Config.Server.Admin.TrustedProxies) > 0 {
		_ = engine.SetTrustedProxies(r.opts.Config.Server.Admin.TrustedProxies)
	} else {
		_ = engine.SetTrustedProxies(nil)
		if r.opts.Config.Server.IsProduction() && config.IsLoopbackListenIP(r.opts.Config.Server.Admin.ListenIP) {
			r.logger.Warn("production admin listener is bound to loopback with empty trustedProxies; reverse-proxied requests will share one loopback IP rate-limit bucket until server.admin.trustedProxies or COHAVORA_ADMIN_TRUSTED_PROXIES is configured",
				zap.String("listenIP", r.opts.Config.Server.Admin.ListenIP),
				zap.Int("port", r.opts.Config.Server.Admin.Port),
			)
		}
	}
	engine.Use(r.metrics.GinMiddleware("admin"))

	engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	if r.opts.AdminRegister != nil {
		r.opts.AdminRegister(engine)
	}
	return engine
}

func (r *Runtime) buildSignalHandler() http.Handler {
	if r.opts.SignalHandler != nil {
		return r.opts.SignalHandler
	}
	mux := http.NewServeMux()
	stubHandler := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"not_configured","error":"livekit signal proxy not configured"}`))
	}
	mux.HandleFunc("/rtc/validate", stubHandler)
	mux.HandleFunc("/", stubHandler)
	return mux
}

func (r *Runtime) buildMetricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", r.metrics.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	return mux
}

// Listen binds all active TCP listeners and populates PublicAddr, AdminAddr, SignalAddr, and MetricsAddr.
func (r *Runtime) Listen() error {
	r.listenOnce.Do(func() {
		defer r.readyOnce.Do(func() { close(r.readyCh) })

		var opened []managedListener
		rollback := func() {
			for _, item := range opened {
				_ = item.listener.Close()
			}
		}

		bind := func(name, addr string, handler http.Handler) (string, error) {
			ln, err := net.Listen("tcp", addr)
			if err != nil {
				return "", fmt.Errorf("server: listen %s on %q: %w", name, addr, err)
			}
			srv := &http.Server{
				Addr:              ln.Addr().String(),
				Handler:           handler,
				ReadHeaderTimeout: 10 * time.Second,
				IdleTimeout:       120 * time.Second,
			}
			switch name {
			case "public", "admin":
				srv.ReadTimeout = 30 * time.Second
				srv.WriteTimeout = 30 * time.Second
			case "metrics":
				srv.ReadHeaderTimeout = 5 * time.Second
				srv.ReadTimeout = 10 * time.Second
				srv.WriteTimeout = 15 * time.Second
				srv.IdleTimeout = 60 * time.Second
			}
			opened = append(opened, managedListener{
				name:     name,
				listener: ln,
				server:   srv,
			})
			return ln.Addr().String(), nil
		}

		var pubAddr, admAddr, sigAddr, metAddr string
		var err error

		if r.mode == ModeAll || r.mode == ModePublic {
			addr := formatListenAddr(r.opts.Config.Server.Public.ListenIP, r.opts.Config.Server.Public.Port)
			pubAddr, err = bind("public", addr, r.buildPublicEngine())
			if err != nil {
				rollback()
				r.listenErr = err
				return
			}
		}

		if r.mode == ModeAll || r.mode == ModeAdmin {
			addr := formatListenAddr(r.opts.Config.Server.Admin.ListenIP, r.opts.Config.Server.Admin.Port)
			admAddr, err = bind("admin", addr, r.buildAdminEngine())
			if err != nil {
				rollback()
				r.listenErr = err
				return
			}
		}

		if r.mode != ModeAdmin && strings.TrimSpace(r.opts.Config.LiveKit.SignalListen) != "" {
			sigListen := strings.TrimSpace(r.opts.Config.LiveKit.SignalListen)
			sigAddr, err = bind("signal", sigListen, r.buildSignalHandler())
			if err != nil {
				rollback()
				r.listenErr = err
				return
			}
		}

		if r.opts.Config.Server.Metrics.IsEnabled() {
			addr := formatListenAddr(r.opts.Config.Server.Metrics.ListenIP, r.opts.Config.Server.Metrics.Port)
			metAddr, err = bind("metrics", addr, r.buildMetricsHandler())
			if err != nil {
				rollback()
				r.listenErr = err
				return
			}
		}

		r.mu.Lock()
		r.publicAddr = pubAddr
		r.adminAddr = admAddr
		r.signalAddr = sigAddr
		r.metricsAddr = metAddr
		r.listeners = opened
		r.mu.Unlock()
	})
	return r.listenErr
}

// Ready returns a channel closed once Listen completes and bound addresses are populated.
func (r *Runtime) Ready() <-chan struct{} {
	return r.readyCh
}

// PublicAddr returns the bound address of the public listener, or "" if inactive.
func (r *Runtime) PublicAddr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.publicAddr
}

// AdminAddr returns the bound address of the admin listener, or "" if inactive.
func (r *Runtime) AdminAddr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.adminAddr
}

// SignalAddr returns the bound address of the LiveKit signaling proxy listener, or "" if inactive.
func (r *Runtime) SignalAddr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.signalAddr
}

// MetricsAddr returns the bound address of the Prometheus metrics listener, or "" if inactive.
func (r *Runtime) MetricsAddr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.metricsAddr
}

// Start binds listeners, launches background workers and HTTP servers, and blocks until ctx is canceled
// or an unexpected server error occurs, then runs graceful shutdown.
func (r *Runtime) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.Listen(); err != nil {
		return err
	}

	r.mu.Lock()
	workerCtx, workerCancel := context.WithCancel(context.Background())
	r.workerCancel = workerCancel
	listeners := append([]managedListener(nil), r.listeners...)
	r.mu.Unlock()

	for i, w := range r.opts.BackgroundWorkers {
		if w == nil {
			continue
		}
		name := fmt.Sprintf("background-worker-%d", i)
		workerFn := w
		r.workerWG.Add(1)
		safe.Go(workerCtx, r.logger, name, func(panicName string) {
			if r.metrics != nil {
				r.metrics.IncBackgroundPanic(panicName)
			}
		}, func(wctx context.Context) {
			defer r.workerWG.Done()
			workerFn(wctx)
		})
	}

	serverErrCh := make(chan error, len(listeners))
	for _, item := range listeners {
		ml := item
		r.logger.Info("http listener started", zap.String("listener", ml.name), zap.String("addr", ml.listener.Addr().String()))
		go func() {
			err := ml.server.Serve(ml.listener)
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				serverErrCh <- fmt.Errorf("server: %s listener failed: %w", ml.name, err)
			}
		}()
	}

	var runErr error
	select {
	case <-ctx.Done():
	case <-r.stopCh:
	case err := <-serverErrCh:
		runErr = err
	}

	shutdownErr := r.Shutdown(context.Background())
	if runErr != nil {
		return runErr
	}
	return shutdownErr
}

// Shutdown executes the ordered graceful shutdown sequence:
// OnWSClose -> cancel background workers & Wait -> 15s HTTP server shutdown -> Cleanup.
func (r *Runtime) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r.stopOnce.Do(func() {
		close(r.stopCh)
	})
	r.shutdownOnce.Do(func() {
		defer close(r.shutdownDone)

		if r.opts.OnWSClose != nil {
			r.opts.OnWSClose()
		}

		r.mu.RLock()
		cancelWorkers := r.workerCancel
		listeners := append([]managedListener(nil), r.listeners...)
		r.mu.RUnlock()

		if cancelWorkers != nil {
			cancelWorkers()
		}
		r.workerWG.Wait()

		shutdownBase := ctx
		if shutdownBase.Err() != nil {
			shutdownBase = context.Background()
		}
		shutdownCtx, cancel := context.WithTimeout(shutdownBase, defaultShutdownTimeout)
		defer cancel()

		var errs []error
		var errMu sync.Mutex
		var srvWG sync.WaitGroup
		for _, item := range listeners {
			ml := item
			srvWG.Add(1)
			go func() {
				defer srvWG.Done()
				if err := ml.server.Shutdown(shutdownCtx); err != nil {
					_ = ml.server.Close()
					errMu.Lock()
					errs = append(errs, fmt.Errorf("shutdown %s: %w", ml.name, err))
					errMu.Unlock()
				}
			}()
		}
		srvWG.Wait()

		if r.opts.Cleanup != nil {
			r.opts.Cleanup()
		}

		r.shutdownErr = errors.Join(errs...)
	})
	<-r.shutdownDone
	return r.shutdownErr
}
