package app

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"

	"prism/internal/domain"
)

type mockMetricsExporter struct {
	mu      sync.Mutex
	batches []domain.CumulativeStatsBatch
	err     error
}

func (m *mockMetricsExporter) ExportStats(_ context.Context, batch domain.CumulativeStatsBatch) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.batches = append(m.batches, batch)
	return m.err
}

func (m *mockMetricsExporter) Shutdown(_ context.Context) error { return nil }

func TestStatsPipeline_DeltaToCumulative(t *testing.T) {
	exp := &mockMetricsExporter{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := NewStatsPipeline(exp, logger)

	dist1 := &domain.LatencyDistribution{
		Count:        2,
		SumSeconds:   0.04,
		MinSeconds:   0.01,
		MaxSeconds:   0.03,
		HasMinMax:    true,
		Bounds:       []float64{0.01, 0.05},
		BucketCounts: []uint64{1, 1, 0},
	}
	dist2 := &domain.LatencyDistribution{
		Count:        3,
		SumSeconds:   0.30,
		MinSeconds:   0.02,
		MaxSeconds:   0.20,
		HasMinMax:    true,
		Bounds:       []float64{0.01, 0.05},
		BucketCounts: []uint64{0, 2, 1},
	}

	p1 := domain.StatsPayload{
		Hostname: "h1",
		Env:      "local",
		Buckets: []domain.StatsBucket{
			{
				StartUnixNano:    1000,
				DurationUnixNano: 100,
				Groups: []domain.GroupedStats{
					{
						Service:      "api",
						Name:         "http.request",
						Resource:     "GET /items",
						Hits:         10,
						TopLevelHits: 10,
						Errors:       1,
						DurationNs:   50_000_000,
						OkLatency:    dist1,
					},
				},
			},
		},
	}

	p2 := domain.StatsPayload{
		Hostname: "h1",
		Env:      "local",
		Buckets: []domain.StatsBucket{
			{
				StartUnixNano:    1100,
				DurationUnixNano: 100,
				Groups: []domain.GroupedStats{
					{
						Service:      "api",
						Name:         "http.request",
						Resource:     "GET /items",
						Hits:         5,
						TopLevelHits: 5,
						Errors:       2,
						DurationNs:   25_000_000,
						OkLatency:    dist2,
					},
				},
			},
		},
	}

	if err := p.IngestStats(context.Background(), p1); err != nil {
		t.Fatalf("IngestStats p1: %v", err)
	}
	if err := p.IngestStats(context.Background(), p2); err != nil {
		t.Fatalf("IngestStats p2: %v", err)
	}

	if len(exp.batches) != 2 {
		t.Fatalf("expected 2 exported batches, got %d", len(exp.batches))
	}

	s2 := exp.batches[1].Series[0]
	if s2.StartTimeUnixNano != 1000 {
		t.Errorf("StartTimeUnixNano = %d, want 1000", s2.StartTimeUnixNano)
	}
	if s2.TimeUnixNano != 1200 {
		t.Errorf("TimeUnixNano = %d, want 1200", s2.TimeUnixNano)
	}
	if s2.Hits != 15 || s2.TopLevelHits != 15 || s2.Errors != 3 || s2.DurationNs != 75_000_000 {
		t.Errorf("unexpected cumulative counters: %+v", s2)
	}
	if s2.OkLatency == nil || s2.OkLatency.Count != 5 {
		t.Fatalf("unexpected OkLatency: %+v", s2.OkLatency)
	}
	if s2.OkLatency.BucketCounts[0] != 1 || s2.OkLatency.BucketCounts[1] != 3 || s2.OkLatency.BucketCounts[2] != 1 {
		t.Errorf("unexpected cumulative bucket counts: %v", s2.OkLatency.BucketCounts)
	}
	if s2.OkLatency.MinSeconds != 0.01 || s2.OkLatency.MaxSeconds != 0.20 {
		t.Errorf("unexpected min/max: min=%v max=%v", s2.OkLatency.MinSeconds, s2.OkLatency.MaxSeconds)
	}
}

func TestStatsPipeline_SeriesCap(t *testing.T) {
	exp := &mockMetricsExporter{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := NewStatsPipeline(exp, logger, WithMaxStatsSeries(1))

	payload := domain.StatsPayload{
		Buckets: []domain.StatsBucket{
			{
				StartUnixNano:    1000,
				DurationUnixNano: 100,
				Groups: []domain.GroupedStats{
					{Service: "api", Name: "op1", Hits: 1},
					{Service: "api", Name: "op2", Hits: 1},
				},
			},
		},
	}

	if err := p.IngestStats(context.Background(), payload); err != nil {
		t.Fatalf("IngestStats: %v", err)
	}
	if len(exp.batches) != 1 || len(exp.batches[0].Series) != 1 {
		t.Fatalf("expected 1 series due to cap, got %+v", exp.batches)
	}
}
