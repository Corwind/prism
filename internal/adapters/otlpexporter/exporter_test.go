package otlpexporter

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"prism/internal/domain"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testBatch() domain.TraceBatch {
	return domain.TraceBatch{
		Traces: []domain.Trace{
			{
				TraceID: domain.TraceID{Low: 0xdeadbeef},
				Spans: []domain.Span{
					{
						TraceID:           domain.TraceID{Low: 0xdeadbeef},
						SpanID:            0x1234,
						Name:              "test-op",
						Service:           "test-svc",
						Resource:          "GET /test",
						Type:              "web",
						StartTimeUnixNano: 1000000000,
						EndTimeUnixNano:   2000000000,
						Kind:              domain.SpanKindServer,
						Status:            domain.SpanStatus{Code: domain.StatusCodeOK},
						Attributes:        map[string]string{"http.method": "GET"},
					},
				},
			},
		},
		Env:      "test",
		Hostname: "test-host",
	}
}

func TestExport_Success(t *testing.T) {
	var receivedBody []byte
	var receivedContentType string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedContentType = r.Header.Get("Content-Type")
		var err error
		receivedBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("failed to read request body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exporter := New(srv.URL, testLogger(), WithTimeout(5*time.Second))

	err := exporter.Export(context.Background(), testBatch())
	if err != nil {
		t.Fatalf("Export() error = %v", err)
	}

	if receivedContentType != "application/x-protobuf" {
		t.Errorf("Content-Type = %q, want %q", receivedContentType, "application/x-protobuf")
	}

	// Verify the body is valid protobuf that deserializes to TracesData
	var td tracepb.TracesData
	if err := proto.Unmarshal(receivedBody, &td); err != nil {
		t.Fatalf("failed to unmarshal protobuf: %v", err)
	}

	if len(td.ResourceSpans) == 0 {
		t.Fatal("expected at least one ResourceSpans in deserialized data")
	}

	span := td.ResourceSpans[0].ScopeSpans[0].Spans[0]
	if span.Name != "test-op" {
		t.Errorf("span name = %q, want %q", span.Name, "test-op")
	}
}

func TestExport_RetryOn503(t *testing.T) {
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempt := attempts.Add(1)
		if attempt <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exporter := New(srv.URL, testLogger(),
		WithTimeout(30*time.Second),
		WithHTTPClient(srv.Client()),
	)

	err := exporter.Export(context.Background(), testBatch())
	if err != nil {
		t.Fatalf("Export() error = %v, expected success after retries", err)
	}

	if got := attempts.Load(); got != 3 {
		t.Errorf("expected 3 attempts (2 failures + 1 success), got %d", got)
	}
}

func TestExport_RetryOn429WithRetryAfter(t *testing.T) {
	var attempts atomic.Int32
	start := time.Now()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempt := attempts.Add(1)
		if attempt == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exporter := New(srv.URL, testLogger(),
		WithTimeout(30*time.Second),
		WithHTTPClient(srv.Client()),
	)

	err := exporter.Export(context.Background(), testBatch())
	if err != nil {
		t.Fatalf("Export() error = %v", err)
	}

	elapsed := time.Since(start)
	if elapsed < 900*time.Millisecond {
		t.Errorf("expected at least ~1s delay from Retry-After, got %v", elapsed)
	}

	if got := attempts.Load(); got != 2 {
		t.Errorf("expected 2 attempts, got %d", got)
	}
}

func TestExport_NoRetryOn400(t *testing.T) {
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	exporter := New(srv.URL, testLogger(), WithHTTPClient(srv.Client()))

	err := exporter.Export(context.Background(), testBatch())
	if err == nil {
		t.Fatal("expected error on 400 response")
	}

	if got := attempts.Load(); got != 1 {
		t.Errorf("expected exactly 1 attempt (no retry on 400), got %d", got)
	}
}

func TestExport_ContextCancellation(t *testing.T) {
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())

	exporter := New(srv.URL, testLogger(), WithHTTPClient(srv.Client()))

	// Cancel after a short delay
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()

	err := exporter.Export(ctx, testBatch())
	if err == nil {
		t.Fatal("expected error when context is cancelled")
	}

	// Should have at most a couple attempts before context was cancelled
	if got := attempts.Load(); got > 3 {
		t.Errorf("expected few attempts before cancellation, got %d", got)
	}
}

func TestExport_EmptyBatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exporter := New(srv.URL, testLogger(), WithHTTPClient(srv.Client()))

	err := exporter.Export(context.Background(), domain.TraceBatch{})
	if err != nil {
		t.Fatalf("Export() error = %v, expected no error for empty batch", err)
	}
}

func TestShutdown(t *testing.T) {
	exporter := New("http://localhost:0", testLogger())

	err := exporter.Shutdown(context.Background())
	if err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
}

func TestExport_ExhaustedRetries(t *testing.T) {
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	exporter := New(srv.URL, testLogger(), WithHTTPClient(srv.Client()))

	err := exporter.Export(context.Background(), testBatch())
	if err == nil {
		t.Fatal("expected error after exhausting retries")
	}

	// 1 initial attempt + 3 retries = 4 total
	if got := attempts.Load(); got != 4 {
		t.Errorf("expected 4 attempts, got %d", got)
	}
}

func TestWithHTTPClient(t *testing.T) {
	customClient := &http.Client{Timeout: 10 * time.Second}
	exporter := New("http://localhost:0", testLogger(), WithHTTPClient(customClient))

	if exporter.client != customClient {
		t.Error("expected custom HTTP client to be set")
	}
}

func TestWithTimeout(t *testing.T) {
	exporter := New("http://localhost:0", testLogger(), WithTimeout(42*time.Second))

	if exporter.client.Timeout != 42*time.Second {
		t.Errorf("timeout = %v, want 42s", exporter.client.Timeout)
	}
}

func TestExport_ImplementsTraceExporter(t *testing.T) {
	// Compile-time check that Exporter implements ports.TraceExporter
	var _ interface {
		Export(ctx context.Context, batch domain.TraceBatch) error
		Shutdown(ctx context.Context) error
	} = (*Exporter)(nil)
}

func TestExport_RetriesAllServerErrors(t *testing.T) {
	serverErrors := []int{500, 502, 503, 504}

	for _, code := range serverErrors {
		t.Run(fmt.Sprintf("status_%d", code), func(t *testing.T) {
			var attempts atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempt := attempts.Add(1)
				if attempt == 1 {
					w.WriteHeader(code)
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			exporter := New(srv.URL, testLogger(), WithHTTPClient(srv.Client()))

			err := exporter.Export(context.Background(), testBatch())
			if err != nil {
				t.Fatalf("Export() with %d then 200 should succeed, got: %v", code, err)
			}

			if got := attempts.Load(); got != 2 {
				t.Errorf("expected 2 attempts, got %d", got)
			}
		})
	}
}
