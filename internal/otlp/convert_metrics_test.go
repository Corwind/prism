package otlp

import (
	"testing"

	"prism/internal/domain"

	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
)

func TestConvertStatsBatch_Empty(t *testing.T) {
	md := ConvertStatsBatch(domain.CumulativeStatsBatch{})
	if len(md.ResourceMetrics) != 0 {
		t.Errorf("expected 0 ResourceMetrics, got %d", len(md.ResourceMetrics))
	}
}

func TestConvertStatsBatch_FullConversion(t *testing.T) {
	batch := domain.CumulativeStatsBatch{
		Series: []domain.CumulativeStatsSeries{
			{
				Service:           "checkout",
				Env:               "local",
				Version:           "1.0.0",
				Hostname:          "host-1",
				Lang:              "go",
				TracerVersion:     "v1.68.0",
				Name:              "http.request",
				Resource:          "POST /pay",
				Type:              "web",
				HTTPStatusCode:    500,
				HTTPMethod:        "POST",
				PeerTags:          []string{"peer.service:stripe"},
				StartTimeUnixNano: 1000,
				TimeUnixNano:      2000,
				Hits:              20,
				TopLevelHits:      20,
				Errors:            2,
				DurationNs:        400_000_000,
				OkLatency: &domain.LatencyDistribution{
					Count:        18,
					SumSeconds:   0.36,
					MinSeconds:   0.01,
					MaxSeconds:   0.05,
					HasMinMax:    true,
					Bounds:       []float64{0.01, 0.05},
					BucketCounts: []uint64{2, 16, 0},
				},
				ErrorLatency: &domain.LatencyDistribution{
					Count:        2,
					SumSeconds:   0.04,
					MinSeconds:   0.02,
					MaxSeconds:   0.02,
					HasMinMax:    true,
					Bounds:       []float64{0.01, 0.05},
					BucketCounts: []uint64{0, 2, 0},
				},
			},
		},
	}

	md := ConvertStatsBatch(batch)
	if len(md.ResourceMetrics) != 1 {
		t.Fatalf("expected 1 ResourceMetrics, got %d", len(md.ResourceMetrics))
	}

	rm := md.ResourceMetrics[0]
	if len(rm.ScopeMetrics) != 1 {
		t.Fatalf("expected 1 ScopeMetrics, got %d", len(rm.ScopeMetrics))
	}

	metrics := rm.ScopeMetrics[0].Metrics
	if len(metrics) != 6 {
		t.Fatalf("expected 6 metrics (4 sums + 2 histograms), got %d", len(metrics))
	}

	byName := make(map[string]*metricspb.Metric, len(metrics))
	for _, m := range metrics {
		byName[m.Name] = m
	}

	hits := byName["dd.trace.stats.hits"].GetSum()
	if hits == nil || hits.AggregationTemporality != metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE || !hits.IsMonotonic {
		t.Fatalf("unexpected hits sum metadata: %+v", hits)
	}
	if hits.DataPoints[0].GetAsInt() != 20 {
		t.Errorf("hits = %d, want 20", hits.DataPoints[0].GetAsInt())
	}

	dur := byName["dd.trace.stats.duration"].GetSum()
	if dur.DataPoints[0].GetAsDouble() != 0.4 {
		t.Errorf("duration = %v, want 0.4", dur.DataPoints[0].GetAsDouble())
	}

	okHist := byName["dd.trace.stats.ok_latency"].GetHistogram()
	if okHist == nil || okHist.AggregationTemporality != metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE {
		t.Fatalf("unexpected ok_latency histogram: %+v", okHist)
	}
	if okHist.DataPoints[0].Count != 18 || okHist.DataPoints[0].GetSum() != 0.36 {
		t.Errorf("unexpected ok_latency datapoint: %+v", okHist.DataPoints[0])
	}

	errHist := byName["dd.trace.stats.error_latency"].GetHistogram()
	if errHist == nil || errHist.DataPoints[0].Count != 2 {
		t.Errorf("unexpected error_latency histogram: %+v", errHist)
	}
}
