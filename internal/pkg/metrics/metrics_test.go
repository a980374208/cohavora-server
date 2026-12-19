// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestIsolatedRegistryMiddlewareAndHandler(t *testing.T) {
	gin.SetMode(gin.TestMode)

	r1 := NewRegistry()
	r2 := NewRegistry()

	engine := gin.New()
	engine.Use(r1.GinMiddleware("public"))
	engine.GET("/healthz", func(c *gin.Context) {
		c.String(http.StatusOK, "ok")
	})

	w1 := httptest.NewRecorder()
	engine.ServeHTTP(w1, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if w1.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w1.Code)
	}

	w404 := httptest.NewRecorder()
	engine.ServeHTTP(w404, httptest.NewRequest(http.MethodGet, "/does-not-exist", nil))
	if w404.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", w404.Code)
	}

	r1.IncBackgroundPanic("ws-pump")
	r1.SetWSConnections(42)
	r1.IncMeetingCreated()
	r1.IncUserRegistered()

	// Scrape r1.
	scrape1 := httptest.NewRecorder()
	r1.Handler().ServeHTTP(scrape1, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if scrape1.Code != http.StatusOK {
		t.Fatalf("expected 200 from metrics handler, got %d", scrape1.Code)
	}
	body1 := scrape1.Body.String()
	for _, want := range []string{
		`cohavora_http_requests_total{method="GET",path="/healthz",service="public",status="200"} 1`,
		`cohavora_http_requests_total{method="GET",path="unmatched",service="public",status="404"} 1`,
		`cohavora_http_request_duration_seconds_count{method="GET",path="/healthz",service="public"} 1`,
		`cohavora_background_panics_total{name="ws-pump"} 1`,
		`cohavora_ws_connections 42`,
		`meeting_created_counter 1`,
		`user_register_total 1`,
	} {
		if !strings.Contains(body1, want) {
			t.Fatalf("missing expected metric %q in:\n%s", want, body1)
		}
	}

	// Ensure r2 is completely isolated from r1.
	scrape2 := httptest.NewRecorder()
	r2.Handler().ServeHTTP(scrape2, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body2 := scrape2.Body.String()
	if strings.Contains(body2, `ws-pump`) || strings.Contains(body2, `/healthz`) || strings.Contains(body2, `cohavora_ws_connections 42`) {
		t.Fatalf("registry r2 leaked metrics from r1:\n%s", body2)
	}
}
