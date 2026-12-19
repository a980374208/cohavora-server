// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry owns an isolated Prometheus registry and core server metrics.
type Registry struct {
	reg                   *prometheus.Registry
	httpRequestsTotal     *prometheus.CounterVec
	httpRequestDuration   *prometheus.HistogramVec
	backgroundPanicsTotal *prometheus.CounterVec
	wsConnections         prometheus.Gauge
	meetingCreatedTotal   prometheus.Counter
	userRegisterTotal     prometheus.Counter
}

// NewRegistry creates a new isolated Prometheus Registry with Go/process collectors and app metrics.
func NewRegistry() *Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	httpRequestsTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cohavora_http_requests_total",
			Help: "Total number of HTTP requests handled by service, method, route path, and status.",
		},
		[]string{"service", "method", "path", "status"},
	)
	httpRequestDuration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "cohavora_http_request_duration_seconds",
			Help:    "Latency distribution of HTTP requests in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"service", "method", "path"},
	)
	backgroundPanicsTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cohavora_background_panics_total",
			Help: "Total number of recovered panics in background goroutines.",
		},
		[]string{"name"},
	)
	wsConnections := prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "cohavora_ws_connections",
			Help: "Current number of active WebSocket event connections.",
		},
	)
	meetingCreatedTotal := prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "meeting_created_counter",
			Help: "Total number of scheduled and immediate meetings created.",
		},
	)
	userRegisterTotal := prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "user_register_total",
			Help: "Total number of users registered or imported.",
		},
	)

	reg.MustRegister(
		httpRequestsTotal,
		httpRequestDuration,
		backgroundPanicsTotal,
		wsConnections,
		meetingCreatedTotal,
		userRegisterTotal,
	)

	return &Registry{
		reg:                   reg,
		httpRequestsTotal:     httpRequestsTotal,
		httpRequestDuration:   httpRequestDuration,
		backgroundPanicsTotal: backgroundPanicsTotal,
		wsConnections:         wsConnections,
		meetingCreatedTotal:   meetingCreatedTotal,
		userRegisterTotal:     userRegisterTotal,
	}
}

// GinMiddleware records per-request count and latency using bounded route template paths.
func (r *Registry) GinMiddleware(service string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if r == nil {
			c.Next()
			return
		}
		start := time.Now()
		c.Next()

		path := c.FullPath()
		if path == "" {
			path = "unmatched"
		}
		status := strconv.Itoa(c.Writer.Status())
		method := c.Request.Method
		elapsed := time.Since(start).Seconds()

		r.httpRequestsTotal.WithLabelValues(service, method, path, status).Inc()
		r.httpRequestDuration.WithLabelValues(service, method, path).Observe(elapsed)
	}
}

// IncBackgroundPanic increments the recovered background panic counter for the named worker.
func (r *Registry) IncBackgroundPanic(name string) {
	if r == nil {
		return
	}
	if name == "" {
		name = "unknown"
	}
	r.backgroundPanicsTotal.WithLabelValues(name).Inc()
}

// SetWSConnections sets the current active WebSocket connection gauge.
func (r *Registry) SetWSConnections(n float64) {
	if r == nil {
		return
	}
	r.wsConnections.Set(n)
}

// IncMeetingCreated increments meeting_created_counter when a meeting is booked or created.
func (r *Registry) IncMeetingCreated() {
	if r == nil {
		return
	}
	r.meetingCreatedTotal.Inc()
}

// IncUserRegistered increments user_register_total when a user is registered or imported.
func (r *Registry) IncUserRegistered() {
	if r == nil {
		return
	}
	r.userRegisterTotal.Inc()
}

// Handler returns an http.Handler serving metrics from this isolated Registry.
func (r *Registry) Handler() http.Handler {
	if r == nil || r.reg == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(r.reg, promhttp.HandlerOpts{})
}
