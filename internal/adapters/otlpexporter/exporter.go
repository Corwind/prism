package otlpexporter

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"prism/internal/domain"
	"prism/internal/otlp"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/protobuf/proto"
)

var (
	exportDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "prism_export_duration_seconds",
		Help:    "Duration of OTLP export requests.",
		Buckets: prometheus.DefBuckets,
	})
	exportErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_export_errors_total",
		Help: "Total number of failed OTLP export attempts.",
	})
	spansExported = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_spans_exported_total",
		Help: "Total number of spans successfully exported.",
	})
)

const (
	maxRetries   = 3
	baseBackoff  = 1 * time.Second
	maxJitter    = 500 * time.Millisecond
)

// Exporter sends OTLP trace data over HTTP using protobuf encoding.
type Exporter struct {
	endpoint string
	client   *http.Client
	logger   *slog.Logger
}

// Option configures the Exporter.
type Option func(*Exporter)

// WithHTTPClient sets a custom HTTP client.
func WithHTTPClient(c *http.Client) Option {
	return func(e *Exporter) {
		e.client = c
	}
}

// WithTimeout sets the HTTP client timeout.
func WithTimeout(d time.Duration) Option {
	return func(e *Exporter) {
		e.client.Timeout = d
	}
}

// New creates an Exporter that POSTs OTLP protobuf to the given endpoint.
func New(endpoint string, logger *slog.Logger, opts ...Option) *Exporter {
	e := &Exporter{
		endpoint: endpoint,
		client:   &http.Client{Timeout: 30 * time.Second},
		logger:   logger,
	}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// Export converts the batch to OTLP protobuf and sends it via HTTP POST.
func (e *Exporter) Export(ctx context.Context, batch domain.TraceBatch) error {
	td := otlp.ConvertBatch(batch)

	body, err := proto.Marshal(td)
	if err != nil {
		return fmt.Errorf("otlpexporter: marshal protobuf: %w", err)
	}

	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			backoff := backoffDuration(attempt, 0)
			e.logger.Debug("retrying export", "attempt", attempt, "backoff", backoff)

			select {
			case <-ctx.Done():
				exportErrors.Inc()
				return fmt.Errorf("otlpexporter: context cancelled during retry: %w", ctx.Err())
			case <-time.After(backoff):
			}
		}

		lastErr = e.doSend(ctx, body)
		if lastErr == nil {
			spansExported.Add(float64(batch.TotalSpans()))
			return nil
		}

		if retryErr, ok := lastErr.(*retryableError); ok {
			if retryErr.retryAfter > 0 {
				select {
				case <-ctx.Done():
					exportErrors.Inc()
					return fmt.Errorf("otlpexporter: context cancelled during Retry-After: %w", ctx.Err())
				case <-time.After(retryErr.retryAfter):
				}
				// The Retry-After sleep replaces the normal backoff for this attempt,
				// so we continue to the next attempt directly.
			}
			continue
		}

		// Non-retryable error — return immediately.
		exportErrors.Inc()
		return lastErr
	}

	exportErrors.Inc()
	return fmt.Errorf("otlpexporter: exhausted %d retries: %w", maxRetries, lastErr)
}

// Shutdown closes idle connections on the HTTP client.
func (e *Exporter) Shutdown(_ context.Context) error {
	e.client.CloseIdleConnections()
	return nil
}

func (e *Exporter) doSend(ctx context.Context, body []byte) error {
	start := time.Now()
	defer func() {
		exportDuration.Observe(time.Since(start).Seconds())
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("otlpexporter: create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")

	resp, err := e.client.Do(req)
	if err != nil {
		// Network errors are retryable.
		return &retryableError{err: err}
	}
	defer func() {
		if cerr := resp.Body.Close(); cerr != nil {
			e.logger.Warn("otlp response body close failed", "error", cerr)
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

	// 4xx (not 429) — non-retryable.
	return fmt.Errorf("otlpexporter: server returned %d", resp.StatusCode)
}

type retryableError struct {
	err        error
	retryAfter time.Duration
}

func (e *retryableError) Error() string {
	return e.err.Error()
}

func (e *retryableError) Unwrap() error {
	return e.err
}

func backoffDuration(attempt int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		return retryAfter
	}
	backoff := baseBackoff * time.Duration(1<<(attempt-1))
	jitter := time.Duration(rand.Int64N(int64(maxJitter)))
	return backoff + jitter
}

func parseRetryAfter(val string) time.Duration {
	if val == "" {
		return 0
	}
	seconds, err := strconv.Atoi(val)
	if err != nil {
		return 0
	}
	return time.Duration(seconds) * time.Second
}
