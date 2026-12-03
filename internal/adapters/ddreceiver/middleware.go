package ddreceiver

import (
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	httpRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "prism_http_requests_total",
		Help: "Total HTTP requests by method, path, and status.",
	}, []string{"method", "path", "status"})

	httpRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "prism_http_request_duration_seconds",
		Help:    "HTTP request latency in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "path"})

	TracesReceivedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "prism_traces_received_total",
		Help: "Total traces received by version.",
	}, []string{"version"})

	SpansReceivedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_spans_received_total",
		Help: "Total spans received.",
	})

	DecodeErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "prism_decode_errors_total",
		Help: "Total decode errors by version.",
	}, []string{"version"})

	StatsBucketsReceivedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_stats_buckets_received_total",
		Help: "Total Datadog stats buckets received.",
	})

	StatsGroupsReceivedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_stats_groups_received_total",
		Help: "Total Datadog stats groups received.",
	})
)

// statusRecorder wraps http.ResponseWriter to capture the status code.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// loggingMiddleware logs each request and records Prometheus metrics.
func loggingMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		defer func() {
			if rv := recover(); rv != nil {
				logger.Error("panic recovered",
					"method", r.Method,
					"path", r.URL.Path,
					"panic", fmt.Sprintf("%v", rv),
				)
				http.Error(rec.ResponseWriter, "internal server error", http.StatusInternalServerError)
				rec.status = http.StatusInternalServerError
			}

			dur := time.Since(start)
			logger.Info("request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", rec.status,
				"duration", dur,
			)

			statusStr := strconv.Itoa(rec.status)
			httpRequestsTotal.WithLabelValues(r.Method, r.URL.Path, statusStr).Inc()
			httpRequestDuration.WithLabelValues(r.Method, r.URL.Path).Observe(dur.Seconds())
		}()

		next.ServeHTTP(rec, r)
	})
}
