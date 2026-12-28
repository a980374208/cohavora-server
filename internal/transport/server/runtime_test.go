// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func boolPtr(v bool) *bool {
	return &v
}

func testConfigAllEphemeral(metricsEnable bool) *config.Config {
	return &config.Config{
		Server: config.ServerConfig{
			Public: config.ListenerConfig{
				ListenIP: "127.0.0.1",
				Port:     0,
			},
			Admin: config.AdminListenerConfig{
				ListenIP: "127.0.0.1",
				Port:     0,
			},
			Metrics: config.MetricsConfig{
				Enable:   boolPtr(metricsEnable),
				ListenIP: "127.0.0.1",
				Port:     0,
			},
		},
		LiveKit: config.LiveKitConfig{
			SignalListen: "127.0.0.1:0",
		},
	}
}

func mustHTTPGet(t *testing.T, url string) (int, string) {
	t.Helper()
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s failed: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read GET %s body failed: %v", url, err)
	}
	return resp.StatusCode, string(body)
}

func TestRuntimeAllFourListenersHealthReadyMetricsAndShutdownOrder(t *testing.T) {
	var readyOK atomic.Bool
	readyOK.Store(true)

	var mu sync.Mutex
	var events []string
	recordEvent := func(e string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
	}

	workerStarted := make(chan struct{})
	reg := metrics.NewRegistry()

	rt, err := New(Options{
		Config:  testConfigAllEphemeral(true),
		Mode:    ModeAll,
		Logger:  zap.NewNop(),
		Metrics: reg,
		ReadinessCheck: func(context.Context) error {
			if !readyOK.Load() {
				return errors.New("mongo unavailable")
			}
			return nil
		},
		PublicRegister: func(e *gin.Engine) {
			e.GET("/ping-public", func(c *gin.Context) {
				c.JSON(http.StatusOK, gin.H{"surface": "public"})
			})
		},
		AdminRegister: func(e *gin.Engine) {
			e.GET("/ping-admin", func(c *gin.Context) {
				c.JSON(http.StatusOK, gin.H{"surface": "admin"})
			})
		},
		BackgroundWorkers: []WorkerFunc{
			func(ctx context.Context) {
				recordEvent("worker-started")
				close(workerStarted)
				<-ctx.Done()
				recordEvent("worker-exited")
			},
		},
		OnWSClose: func() {
			recordEvent("on-ws-close")
		},
		Cleanup: func() {
			recordEvent("cleanup")
		},
	})
	if err != nil {
		t.Fatalf("New runtime failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	startErrCh := make(chan error, 1)
	go func() {
		startErrCh <- rt.Start(ctx)
	}()

	select {
	case <-rt.Ready():
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for runtime listeners to bind")
	}
	select {
	case <-workerStarted:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for background worker start")
	}

	pubAddr := rt.PublicAddr()
	admAddr := rt.AdminAddr()
	sigAddr := rt.SignalAddr()
	metAddr := rt.MetricsAddr()
	if pubAddr == "" || admAddr == "" || sigAddr == "" || metAddr == "" {
		cancel()
		t.Fatalf("expected all 4 addresses bound, got pub=%q adm=%q sig=%q met=%q", pubAddr, admAddr, sigAddr, metAddr)
	}

	// Verify /healthz on Public, Admin, and Metrics listeners.
	for _, target := range []struct {
		name string
		url  string
	}{
		{"public_healthz", "http://" + pubAddr + "/healthz"},
		{"admin_healthz", "http://" + admAddr + "/healthz"},
		{"metrics_healthz", "http://" + metAddr + "/healthz"},
	} {
		code, body := mustHTTPGet(t, target.url)
		if code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200 (body=%s)", target.name, code, body)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(body), &payload); err != nil || payload["status"] != "ok" {
			t.Fatalf("%s body = %q, want JSON status=ok", target.name, body)
		}
	}

	// Verify PublicRegister & AdminRegister routes.
	if code, _ := mustHTTPGet(t, "http://"+pubAddr+"/ping-public"); code != http.StatusOK {
		t.Fatalf("/ping-public status = %d, want 200", code)
	}
	if code, _ := mustHTTPGet(t, "http://"+admAddr+"/ping-admin"); code != http.StatusOK {
		t.Fatalf("/ping-admin status = %d, want 200", code)
	}

	// Verify SignalProxy stub returns 503 when SignalHandler is nil.
	if code, body := mustHTTPGet(t, "http://"+sigAddr+"/rtc/validate"); code != http.StatusServiceUnavailable {
		t.Fatalf("/rtc/validate stub status = %d, want 503 (body=%s)", code, body)
	}

	// Verify /readyz toggles between 200 and 503.
	if code, _ := mustHTTPGet(t, "http://"+pubAddr+"/readyz"); code != http.StatusOK {
		t.Fatalf("/readyz initial status = %d, want 200", code)
	}
	readyOK.Store(false)
	code503, body503 := mustHTTPGet(t, "http://"+pubAddr+"/readyz")
	if code503 != http.StatusServiceUnavailable {
		t.Fatalf("/readyz degraded status = %d, want 503", code503)
	}
	if strings.Contains(body503, "mongo") || strings.Contains(body503, "error") {
		t.Fatalf("/readyz 503 leaked internal readiness error details: %s", body503)
	}
	readyOK.Store(true)
	if code, _ := mustHTTPGet(t, "http://"+pubAddr+"/readyz"); code != http.StatusOK {
		t.Fatalf("/readyz recovered status = %d, want 200", code)
	}

	// Verify /metrics Prometheus exposition with cohavora_ prefix.
	code, metricsBody := mustHTTPGet(t, "http://"+metAddr+"/metrics")
	if code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", code)
	}
	for _, wantMetric := range []string{
		"cohavora_http_requests_total",
		`service="public"`,
		`service="admin"`,
		`path="/healthz"`,
		`path="/readyz"`,
	} {
		if !strings.Contains(metricsBody, wantMetric) {
			t.Fatalf("/metrics missing %q in:\n%s", wantMetric, metricsBody)
		}
	}

	// Cancel context and verify clean shutdown & ordering.
	cancel()
	select {
	case err := <-startErrCh:
		if err != nil {
			t.Fatalf("Start returned error on clean shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Start to return after cancellation")
	}

	mu.Lock()
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	wantEvents := []string{"worker-started", "on-ws-close", "worker-exited", "cleanup"}
	if len(gotEvents) != len(wantEvents) {
		t.Fatalf("shutdown events = %v, want %v", gotEvents, wantEvents)
	}
	for i := range wantEvents {
		if gotEvents[i] != wantEvents[i] {
			t.Fatalf("shutdown event[%d] = %q, want %q (all=%v)", i, gotEvents[i], wantEvents[i], gotEvents)
		}
	}
}

func TestRuntimeModesAndInvalidMode(t *testing.T) {
	if _, err := New(Options{Config: testConfigAllEphemeral(false), Mode: "invalid"}); err == nil {
		t.Fatal("New with invalid mode succeeded, want error")
	}

	t.Run("public_mode", func(t *testing.T) {
		rt, err := New(Options{Config: testConfigAllEphemeral(false), Mode: ModePublic})
		if err != nil {
			t.Fatalf("New public mode failed: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errCh := make(chan error, 1)
		go func() { errCh <- rt.Start(ctx) }()
		<-rt.Ready()

		if rt.PublicAddr() == "" || rt.SignalAddr() == "" {
			t.Fatalf("expected public and signal bound, got pub=%q sig=%q", rt.PublicAddr(), rt.SignalAddr())
		}
		if rt.AdminAddr() != "" || rt.MetricsAddr() != "" {
			t.Fatalf("expected admin and metrics disabled, got adm=%q met=%q", rt.AdminAddr(), rt.MetricsAddr())
		}
		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("Start exit error: %v", err)
		}
	})

	t.Run("admin_mode", func(t *testing.T) {
		rt, err := New(Options{Config: testConfigAllEphemeral(true), Mode: ModeAdmin})
		if err != nil {
			t.Fatalf("New admin mode failed: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errCh := make(chan error, 1)
		go func() { errCh <- rt.Start(ctx) }()
		<-rt.Ready()

		if rt.AdminAddr() == "" || rt.MetricsAddr() == "" {
			t.Fatalf("expected admin and metrics bound, got adm=%q met=%q", rt.AdminAddr(), rt.MetricsAddr())
		}
		if rt.PublicAddr() != "" || rt.SignalAddr() != "" {
			t.Fatalf("expected public and signal disabled in admin mode, got pub=%q sig=%q", rt.PublicAddr(), rt.SignalAddr())
		}
		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("Start exit error: %v", err)
		}
	})
}

func TestRuntimeListenerHTTPTimeouts(t *testing.T) {
	rt, err := New(Options{
		Config: testConfigAllEphemeral(true),
		Mode:   ModeAll,
		Logger: zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := rt.Listen(); err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	t.Cleanup(func() {
		_ = rt.Shutdown(context.Background())
	})

	byName := make(map[string]*http.Server, len(rt.listeners))
	for _, item := range rt.listeners {
		byName[item.name] = item.server
	}
	for _, name := range []string{"public", "admin"} {
		srv := byName[name]
		if srv == nil || srv.ReadHeaderTimeout != 10*time.Second || srv.ReadTimeout != 30*time.Second || srv.WriteTimeout != 30*time.Second || srv.IdleTimeout != 120*time.Second {
			t.Fatalf("%s server timeouts unexpected: %+v", name, srv)
		}
	}
	if srv := byName["metrics"]; srv == nil || srv.ReadHeaderTimeout != 5*time.Second || srv.ReadTimeout != 10*time.Second || srv.WriteTimeout != 15*time.Second || srv.IdleTimeout != 60*time.Second {
		t.Fatalf("metrics server timeouts unexpected: %+v", srv)
	}
	if srv := byName["signal"]; srv == nil || srv.ReadHeaderTimeout != 10*time.Second || srv.IdleTimeout != 120*time.Second || srv.ReadTimeout != 0 || srv.WriteTimeout != 0 {
		t.Fatalf("signal server timeouts unexpected: %+v", srv)
	}
}

func TestRuntimeWarnsOnEmptyTrustedProxiesInProduction(t *testing.T) {
	t.Run("warns_even_when_bound_to_0.0.0.0", func(t *testing.T) {
		core, recorded := observer.New(zapcore.WarnLevel)
		cfg := testConfigAllEphemeral(false)
		cfg.Server.Environment = "production"
		cfg.Server.Public.ListenIP = "0.0.0.0"
		cfg.Server.Admin.ListenIP = "0.0.0.0"

		rt, err := New(Options{
			Config: cfg,
			Mode:   ModeAll,
			Logger: zap.New(core),
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		_ = rt.buildPublicEngine()
		_ = rt.buildAdminEngine()

		entries := recorded.All()
		if len(entries) != 2 {
			t.Fatalf("expected 2 WARN logs (public + admin) in production with empty trustedProxies on 0.0.0.0, got %d: %+v", len(entries), entries)
		}
		if !strings.Contains(entries[0].Message, "public") || !strings.Contains(entries[0].Message, "trustedProxies") {
			t.Fatalf("unexpected public warn message: %q", entries[0].Message)
		}
		if !strings.Contains(entries[1].Message, "admin") || !strings.Contains(entries[1].Message, "trustedProxies") {
			t.Fatalf("unexpected admin warn message: %q", entries[1].Message)
		}
	})

	t.Run("silent_when_trusted_proxies_configured_or_non_prod", func(t *testing.T) {
		core, recorded := observer.New(zapcore.WarnLevel)
		prodConfigured := testConfigAllEphemeral(false)
		prodConfigured.Server.Environment = "production"
		prodConfigured.Server.Public.ListenIP = "0.0.0.0"
		prodConfigured.Server.Public.TrustedProxies = []string{"172.16.0.0/12"}
		prodConfigured.Server.Admin.ListenIP = "127.0.0.1"
		prodConfigured.Server.Admin.TrustedProxies = []string{"127.0.0.1"}

		rtProd, err := New(Options{Config: prodConfigured, Mode: ModeAll, Logger: zap.New(core)})
		if err != nil {
			t.Fatalf("New prodConfigured failed: %v", err)
		}
		_ = rtProd.buildPublicEngine()
		_ = rtProd.buildAdminEngine()

		devCfg := testConfigAllEphemeral(false)
		devCfg.Server.Public.ListenIP = "0.0.0.0"
		rtDev, err := New(Options{Config: devCfg, Mode: ModeAll, Logger: zap.New(core)})
		if err != nil {
			t.Fatalf("New devCfg failed: %v", err)
		}
		_ = rtDev.buildPublicEngine()
		_ = rtDev.buildAdminEngine()

		if entries := recorded.All(); len(entries) != 0 {
			t.Fatalf("expected 0 WARN logs when trustedProxies configured or non-production, got %d: %+v", len(entries), entries)
		}
	})
}
