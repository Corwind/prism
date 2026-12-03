package otlp

import (
	"sort"
	"strconv"
	"strings"

	"prism/internal/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

type statsResourceKey struct {
	service       string
	env           string
	version       string
	hostname      string
	lang          string
	tracerVersion string
	containerID   string
}

// ConvertStatsBatch converts a domain CumulativeStatsBatch into OTLP MetricsData.
// Series are grouped by resource metadata; each unique resource becomes one ResourceMetrics.
func ConvertStatsBatch(batch domain.CumulativeStatsBatch) *metricspb.MetricsData {
	if len(batch.Series) == 0 {
		return &metricspb.MetricsData{}
	}

	grouped := make(map[statsResourceKey][]domain.CumulativeStatsSeries)
	for _, s := range batch.Series {
		rk := statsResourceKey{
			service:       s.Service,
			env:           s.Env,
			version:       s.Version,
			hostname:      s.Hostname,
			lang:          s.Lang,
			tracerVersion: s.TracerVersion,
			containerID:   s.ContainerID,
		}
		grouped[rk] = append(grouped[rk], s)
	}

	keys := make([]statsResourceKey, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].service != keys[j].service {
			return keys[i].service < keys[j].service
		}
		if keys[i].env != keys[j].env {
			return keys[i].env < keys[j].env
		}
		if keys[i].hostname != keys[j].hostname {
			return keys[i].hostname < keys[j].hostname
		}
		return keys[i].version < keys[j].version
	})

	resourceMetrics := make([]*metricspb.ResourceMetrics, 0, len(keys))
	for _, rk := range keys {
		seriesList := grouped[rk]
		rm := &metricspb.ResourceMetrics{
			Resource: buildStatsResource(rk),
			ScopeMetrics: []*metricspb.ScopeMetrics{
				{
					Scope: &commonpb.InstrumentationScope{
						Name:    "prism",
						Version: "0.1.0",
					},
					Metrics: buildMetricsForResource(seriesList),
				},
			},
		}
		resourceMetrics = append(resourceMetrics, rm)
	}

	return &metricspb.MetricsData{ResourceMetrics: resourceMetrics}
}

func buildStatsResource(rk statsResourceKey) *resourcepb.Resource {
	attrs := []*commonpb.KeyValue{
		stringKV("service.name", rk.service),
		stringKV("telemetry.sdk.name", "dd-trace"),
	}
	if rk.version != "" {
		attrs = append(attrs, stringKV("service.version", rk.version))
	}
	if rk.env != "" {
		attrs = append(attrs, stringKV("deployment.environment", rk.env))
	}
	if rk.hostname != "" {
		attrs = append(attrs, stringKV("host.name", rk.hostname))
	}
	if rk.lang != "" {
		attrs = append(attrs, stringKV("telemetry.sdk.language", rk.lang))
	}
	if rk.tracerVersion != "" {
		attrs = append(attrs, stringKV("telemetry.sdk.version", rk.tracerVersion))
	}
	if rk.containerID != "" {
		attrs = append(attrs, stringKV("container.id", rk.containerID))
	}
	return &resourcepb.Resource{Attributes: attrs}
}

func buildMetricsForResource(seriesList []domain.CumulativeStatsSeries) []*metricspb.Metric {
	hitsDPs := make([]*metricspb.NumberDataPoint, 0, len(seriesList))
	topLevelDPs := make([]*metricspb.NumberDataPoint, 0, len(seriesList))
	errorsDPs := make([]*metricspb.NumberDataPoint, 0, len(seriesList))
	durationDPs := make([]*metricspb.NumberDataPoint, 0, len(seriesList))
	var okHistDPs []*metricspb.HistogramDataPoint
	var errHistDPs []*metricspb.HistogramDataPoint

	for _, s := range seriesList {
		attrs := buildStatsAttributes(s)

		hitsDPs = append(hitsDPs, intSumDataPoint(attrs, s.StartTimeUnixNano, s.TimeUnixNano, int64(s.Hits)))
		topLevelDPs = append(topLevelDPs, intSumDataPoint(attrs, s.StartTimeUnixNano, s.TimeUnixNano, int64(s.TopLevelHits)))
		errorsDPs = append(errorsDPs, intSumDataPoint(attrs, s.StartTimeUnixNano, s.TimeUnixNano, int64(s.Errors)))
		durationDPs = append(durationDPs, doubleSumDataPoint(attrs, s.StartTimeUnixNano, s.TimeUnixNano, float64(s.DurationNs)/1e9))

		if s.OkLatency != nil && s.OkLatency.Count > 0 {
			okHistDPs = append(okHistDPs, histogramDataPoint(attrs, s.StartTimeUnixNano, s.TimeUnixNano, s.OkLatency))
		}
		if s.ErrorLatency != nil && s.ErrorLatency.Count > 0 {
			errHistDPs = append(errHistDPs, histogramDataPoint(attrs, s.StartTimeUnixNano, s.TimeUnixNano, s.ErrorLatency))
		}
	}

	metrics := []*metricspb.Metric{
		cumulativeSumMetric("dd.trace.stats.hits", "Total span hits from Datadog client stats.", "1", hitsDPs),
		cumulativeSumMetric("dd.trace.stats.top_level_hits", "Top-level span hits from Datadog client stats.", "1", topLevelDPs),
		cumulativeSumMetric("dd.trace.stats.errors", "Error span count from Datadog client stats.", "1", errorsDPs),
		cumulativeSumMetric("dd.trace.stats.duration", "Cumulative span duration in seconds from Datadog client stats.", "s", durationDPs),
	}

	if len(okHistDPs) > 0 {
		metrics = append(metrics, cumulativeHistogramMetric(
			"dd.trace.stats.ok_latency",
			"Latency distribution in seconds for OK spans from Datadog client stats.",
			"s",
			okHistDPs,
		))
	}
	if len(errHistDPs) > 0 {
		metrics = append(metrics, cumulativeHistogramMetric(
			"dd.trace.stats.error_latency",
			"Latency distribution in seconds for error spans from Datadog client stats.",
			"s",
			errHistDPs,
		))
	}

	return metrics
}

func buildStatsAttributes(s domain.CumulativeStatsSeries) []*commonpb.KeyValue {
	var attrs []*commonpb.KeyValue

	if s.Name != "" {
		attrs = append(attrs, stringKV("operation", s.Name))
	}
	if s.Resource != "" {
		attrs = append(attrs, stringKV("resource", s.Resource))
	}
	if s.Type != "" {
		attrs = append(attrs, stringKV("span.type", s.Type))
	}
	if s.SpanKind != "" {
		attrs = append(attrs, stringKV("span.kind", s.SpanKind))
	}
	if s.HTTPStatusCode > 0 {
		attrs = append(attrs, stringKV("http.status_code", strconv.FormatUint(uint64(s.HTTPStatusCode), 10)))
	}
	if s.HTTPMethod != "" {
		attrs = append(attrs, stringKV("http.method", s.HTTPMethod))
	}
	if s.HTTPEndpoint != "" {
		attrs = append(attrs, stringKV("http.route", s.HTTPEndpoint))
	}
	if s.DBType != "" {
		attrs = append(attrs, stringKV("db.system", s.DBType))
	}
	if s.GRPCStatusCode != "" {
		attrs = append(attrs, stringKV("rpc.grpc.status_code", s.GRPCStatusCode))
	}
	if s.Synthetics {
		attrs = append(attrs, stringKV("synthetics", "true"))
	}
	for _, tag := range s.PeerTags {
		if k, v, ok := strings.Cut(tag, ":"); ok && k != "" {
			attrs = append(attrs, stringKV(k, v))
		}
	}

	return attrs
}

func intSumDataPoint(attrs []*commonpb.KeyValue, startNano, timeNano uint64, val int64) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: startNano,
		TimeUnixNano:      timeNano,
		Value:             &metricspb.NumberDataPoint_AsInt{AsInt: val},
	}
}

func doubleSumDataPoint(attrs []*commonpb.KeyValue, startNano, timeNano uint64, val float64) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: startNano,
		TimeUnixNano:      timeNano,
		Value:             &metricspb.NumberDataPoint_AsDouble{AsDouble: val},
	}
}

func histogramDataPoint(attrs []*commonpb.KeyValue, startNano, timeNano uint64, dist *domain.LatencyDistribution) *metricspb.HistogramDataPoint {
	sum := dist.SumSeconds
	dp := &metricspb.HistogramDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: startNano,
		TimeUnixNano:      timeNano,
		Count:             dist.Count,
		Sum:               &sum,
		ExplicitBounds:    append([]float64(nil), dist.Bounds...),
		BucketCounts:      append([]uint64(nil), dist.BucketCounts...),
	}
	if dist.HasMinMax {
		minVal := dist.MinSeconds
		maxVal := dist.MaxSeconds
		dp.Min = &minVal
		dp.Max = &maxVal
	}
	return dp
}

func cumulativeSumMetric(name, desc, unit string, dps []*metricspb.NumberDataPoint) *metricspb.Metric {
	return &metricspb.Metric{
		Name:        name,
		Description: desc,
		Unit:        unit,
		Data: &metricspb.Metric_Sum{
			Sum: &metricspb.Sum{
				DataPoints:             dps,
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
				IsMonotonic:            true,
			},
		},
	}
}

func cumulativeHistogramMetric(name, desc, unit string, dps []*metricspb.HistogramDataPoint) *metricspb.Metric {
	return &metricspb.Metric{
		Name:        name,
		Description: desc,
		Unit:        unit,
		Data: &metricspb.Metric_Histogram{
			Histogram: &metricspb.Histogram{
				DataPoints:             dps,
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
			},
		},
	}
}
