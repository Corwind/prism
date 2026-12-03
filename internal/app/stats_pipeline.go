package app

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"prism/internal/domain"
	"prism/internal/ports"
)

const defaultMaxStatsSeries = 50_000

var (
	statsPayloadsProcessed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_stats_pipeline_payloads_processed_total",
		Help: "Total number of stats payloads processed by the stats pipeline.",
	})
	statsSeriesActive = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "prism_stats_pipeline_active_series",
		Help: "Number of cumulative stats series currently tracked in memory.",
	})
	statsSeriesDropped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_stats_pipeline_series_dropped_total",
		Help: "Total number of new stats series dropped because the series cap was reached.",
	})
)

type statsSeriesKey struct {
	service        string
	env            string
	version        string
	hostname       string
	lang           string
	tracerVersion  string
	containerID    string
	name           string
	resource       string
	spanType       string
	dbType         string
	httpStatusCode uint32
	httpMethod     string
	httpEndpoint   string
	grpcStatusCode string
	spanKind       string
	peerTags       string
	synthetics     bool
}

// StatsPipelineOption configures a StatsPipeline.
type StatsPipelineOption func(*StatsPipeline)

// WithMaxStatsSeries sets the maximum number of distinct cumulative series retained.
func WithMaxStatsSeries(n int) StatsPipelineOption {
	return func(p *StatsPipeline) {
		if n > 0 {
			p.maxSeries = n
		}
	}
}

// StatsPipeline converts delta Datadog v0.6 stats buckets into cumulative OTLP
// metric series and forwards them to a MetricsExporter.
// It satisfies ports.StatsIngester.
type StatsPipeline struct {
	exporter  ports.MetricsExporter
	logger    *slog.Logger
	maxSeries int

	mu     sync.Mutex
	series map[statsSeriesKey]*domain.CumulativeStatsSeries
}

// NewStatsPipeline creates a new StatsPipeline.
func NewStatsPipeline(exporter ports.MetricsExporter, logger *slog.Logger, opts ...StatsPipelineOption) *StatsPipeline {
	p := &StatsPipeline{
		exporter:  exporter,
		logger:    logger,
		maxSeries: defaultMaxStatsSeries,
		series:    make(map[statsSeriesKey]*domain.CumulativeStatsSeries),
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// IngestStats accumulates delta buckets into cumulative series and exports the
// updated snapshots.
func (p *StatsPipeline) IngestStats(ctx context.Context, payload domain.StatsPayload) error {
	batch := p.accumulate(payload)
	statsPayloadsProcessed.Inc()

	if len(batch.Series) == 0 {
		return nil
	}

	return p.exporter.ExportStats(ctx, batch)
}

func (p *StatsPipeline) accumulate(payload domain.StatsPayload) domain.CumulativeStatsBatch {
	p.mu.Lock()
	defer p.mu.Unlock()

	nowNs := uint64(time.Now().UnixNano())
	touched := make(map[statsSeriesKey]struct{})

	for _, bucket := range payload.Buckets {
		bucketEnd := bucket.StartUnixNano + bucket.DurationUnixNano
		if bucketEnd == 0 {
			bucketEnd = nowNs
		}
		bucketStart := bucket.StartUnixNano
		if bucketStart == 0 {
			bucketStart = bucketEnd
		}

		for _, g := range bucket.Groups {
			svc := g.Service
			if svc == "" {
				svc = payload.Service
			}

			sortedPeers := normalizePeerTags(g.PeerTags)
			key := statsSeriesKey{
				service:        svc,
				env:            payload.Env,
				version:        payload.Version,
				hostname:       payload.Hostname,
				lang:           payload.Lang,
				tracerVersion:  payload.TracerVersion,
				containerID:    payload.ContainerID,
				name:           g.Name,
				resource:       g.Resource,
				spanType:       g.Type,
				dbType:         g.DBType,
				httpStatusCode: g.HTTPStatusCode,
				httpMethod:     g.HTTPMethod,
				httpEndpoint:   g.HTTPEndpoint,
				grpcStatusCode: g.GRPCStatusCode,
				spanKind:       g.SpanKind,
				peerTags:       strings.Join(sortedPeers, "\x00"),
				synthetics:     g.Synthetics,
			}

			cur, ok := p.series[key]
			if !ok {
				if len(p.series) >= p.maxSeries {
					statsSeriesDropped.Inc()
					p.logger.Warn("stats series cap reached, dropping new series",
						"max_series", p.maxSeries,
						"service", svc,
						"resource", g.Resource,
					)
					continue
				}
				cur = &domain.CumulativeStatsSeries{
					Service:           svc,
					Env:               payload.Env,
					Version:           payload.Version,
					Hostname:          payload.Hostname,
					Lang:              payload.Lang,
					TracerVersion:     payload.TracerVersion,
					ContainerID:       payload.ContainerID,
					Name:              g.Name,
					Resource:          g.Resource,
					Type:              g.Type,
					DBType:            g.DBType,
					HTTPStatusCode:    g.HTTPStatusCode,
					HTTPMethod:        g.HTTPMethod,
					HTTPEndpoint:      g.HTTPEndpoint,
					GRPCStatusCode:    g.GRPCStatusCode,
					SpanKind:          g.SpanKind,
					PeerTags:          sortedPeers,
					Synthetics:        g.Synthetics,
					StartTimeUnixNano: bucketStart,
					TimeUnixNano:      bucketEnd,
				}
				p.series[key] = cur
				statsSeriesActive.Set(float64(len(p.series)))
			}

			cur.Hits += g.Hits
			cur.TopLevelHits += g.TopLevelHits
			cur.Errors += g.Errors
			cur.DurationNs += g.DurationNs

			if g.OkLatency != nil && g.OkLatency.Count > 0 {
				if cur.OkLatency == nil {
					cur.OkLatency = g.OkLatency.Clone()
				} else {
					cur.OkLatency.Merge(g.OkLatency)
				}
			}
			if g.ErrorLatency != nil && g.ErrorLatency.Count > 0 {
				if cur.ErrorLatency == nil {
					cur.ErrorLatency = g.ErrorLatency.Clone()
				} else {
					cur.ErrorLatency.Merge(g.ErrorLatency)
				}
			}

			if bucketEnd > cur.TimeUnixNano {
				cur.TimeUnixNano = bucketEnd
			}

			touched[key] = struct{}{}
		}
	}

	if len(touched) == 0 {
		return domain.CumulativeStatsBatch{}
	}

	out := make([]domain.CumulativeStatsSeries, 0, len(touched))
	for key := range touched {
		cur := p.series[key]
		snap := *cur
		if len(cur.PeerTags) > 0 {
			snap.PeerTags = append([]string(nil), cur.PeerTags...)
		}
		snap.OkLatency = cur.OkLatency.Clone()
		snap.ErrorLatency = cur.ErrorLatency.Clone()
		out = append(out, snap)
	}

	return domain.CumulativeStatsBatch{Series: out}
}

func normalizePeerTags(tags []string) []string {
	if len(tags) == 0 {
		return nil
	}
	cp := make([]string, len(tags))
	copy(cp, tags)
	sort.Strings(cp)
	return cp
}
