package otlpexporter

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"prism/internal/domain"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/proto"
)

func TestMetricsExporter_ExportStats_Success(t *testing.T) {
	var received colmetricspb.ExportMetricsServiceRequest
	var contentType string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentType = r.Header.Get("Content-Type")
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if err := proto.Unmarshal(body, &received); err != nil {
			t.Errorf("unmarshal metrics request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	exp := NewMetrics(srv.URL+"/v1/metrics", logger)
	defer func() { _ = exp.Shutdown(context.Background()) }()

	batch := domain.CumulativeStatsBatch{
		Series: []domain.CumulativeStatsSeries{
			{
				Service:           "api",
				Name:              "http.request",
				Resource:          "GET /health",
				StartTimeUnixNano: 1000,
				TimeUnixNano:      2000,
				Hits:              42,
				TopLevelHits:      42,
				DurationNs:        100_000_000,
			},
		},
	}

	if err := exp.ExportStats(context.Background(), batch); err != nil {
		t.Fatalf("ExportStats: %v", err)
	}

	if contentType != "application/x-protobuf" {
		t.Errorf("Content-Type = %q, want application/x-protobuf", contentType)
	}
	if len(received.ResourceMetrics) != 1 {
		t.Fatalf("expected 1 ResourceMetrics, got %d", len(received.ResourceMetrics))
	}
}

func TestMetricsExporter_ExportStats_NonRetryable4xx(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	exp := NewMetrics(srv.URL, logger)

	err := exp.ExportStats(context.Background(), domain.CumulativeStatsBatch{
		Series: []domain.CumulativeStatsSeries{{Service: "api", Hits: 1}},
	})
	if err == nil {
		t.Fatal("expected error on 400 response")
	}
	if calls != 1 {
		t.Errorf("expected 1 attempt on 400, got %d", calls)
	}
}
