package otlpexporter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"prism/internal/domain"
	"prism/internal/otlp"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/proto"
)

var (
	metricsExportDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "prism_metrics_export_duration_seconds",
		Help:    "Duration of OTLP HTTP metrics export requests.",
		Buckets: prometheus.DefBuckets,
	})
	metricsExportErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_metrics_export_errors_total",
		Help: "Total number of failed OTLP HTTP metrics export attempts.",
	})
	metricsSeriesExported = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_metrics_series_exported_total",
		Help: "Total number of cumulative stats series successfully exported over HTTP.",
	})
)

// MetricsExporter sends OTLP metric data over HTTP using protobuf encoding.
type MetricsExporter struct {
	endpoint string
	client   *http.Client
	logger   *slog.Logger
}

// MetricsOption configures the MetricsExporter.
type MetricsOption func(*MetricsExporter)

// WithMetricsHTTPClient sets a custom HTTP client on the MetricsExporter.
func WithMetricsHTTPClient(c *http.Client) MetricsOption {
	return func(e *MetricsExporter) {
		e.client = c
	}
}

// WithMetricsTimeout sets the HTTP client timeout on the MetricsExporter.
func WithMetricsTimeout(d time.Duration) MetricsOption {
	return func(e *MetricsExporter) {
		e.client.Timeout = d
	}
}

// NewMetrics creates a MetricsExporter that POSTs OTLP metrics protobuf to endpoint.
func NewMetrics(endpoint string, logger *slog.Logger, opts ...MetricsOption) *MetricsExporter {
	e := &MetricsExporter{
		endpoint: endpoint,
		client:   &http.Client{Timeout: 30 * time.Second},
		logger:   logger,
	}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// ExportStats converts the cumulative stats batch to OTLP protobuf and POSTs it via HTTP.
func (e *MetricsExporter) ExportStats(ctx context.Context, batch domain.CumulativeStatsBatch) error {
	md := otlp.ConvertStatsBatch(batch)
	reqMsg := &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: md.ResourceMetrics,
	}

	body, err := proto.Marshal(reqMsg)
	if err != nil {
		return fmt.Errorf("otlpexporter: marshal metrics protobuf: %w", err)
	}

	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			var rerr *retryableError
			var retryAfter time.Duration
			if errors.As(lastErr, &rerr) {
				retryAfter = rerr.retryAfter
			}
			backoff := backoffDuration(attempt, retryAfter)
			e.logger.Debug("retrying metrics export", "attempt", attempt, "backoff", backoff)

			select {
			case <-ctx.Done():
				metricsExportErrors.Inc()
				return fmt.Errorf("otlpexporter: context cancelled during metrics retry: %w", ctx.Err())
			case <-time.After(backoff):
			}
		}

		lastErr = e.doSend(ctx, body)
		if lastErr == nil {
			metricsSeriesExported.Add(float64(len(batch.Series)))
			return nil
		}

		var rerr *retryableError
		if errors.As(lastErr, &rerr) {
			continue
		}

		metricsExportErrors.Inc()
		return lastErr
	}

	metricsExportErrors.Inc()
	return fmt.Errorf("otlpexporter: metrics export exhausted %d retries: %w", maxRetries, lastErr)
}

// Shutdown closes idle connections on the HTTP client.
func (e *MetricsExporter) Shutdown(_ context.Context) error {
	e.client.CloseIdleConnections()
	return nil
}

func (e *MetricsExporter) doSend(ctx context.Context, body []byte) error {
	start := time.Now()
	defer func() {
		metricsExportDuration.Observe(time.Since(start).Seconds())
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("otlpexporter: create metrics request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")

	resp, err := e.client.Do(req)
	if err != nil {
		return &retryableError{err: err}
	}
	defer func() {
		if cerr := resp.Body.Close(); cerr != nil {
			e.logger.Warn("otlp metrics response body close failed", "error", cerr)
		}
	}()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
		return &retryableError{
			err:        fmt.Errorf("server returned %d", resp.StatusCode),
			retryAfter: retryAfter,
		}
	}

	return fmt.Errorf("otlpexporter: metrics server returned %d", resp.StatusCode)
}
