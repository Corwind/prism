// Package otlpgrpcexporter implements a TraceExporter that sends OTLP trace
// data over gRPC to an OTLP-compatible collector (e.g., OTel Collector, ClickHouse).
package otlpgrpcexporter

import (
	"context"
	"fmt"
	"log/slog"

	"prism/internal/domain"
	"prism/internal/otlp"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	grpcExportDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "prism_grpc_export_duration_seconds",
		Help:    "Duration of gRPC OTLP export calls.",
		Buckets: prometheus.DefBuckets,
	})
	grpcExportErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_grpc_export_errors_total",
		Help: "Total number of failed gRPC OTLP export attempts.",
	})
	grpcSpansExported = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_grpc_spans_exported_total",
		Help: "Total number of spans successfully exported via gRPC.",
	})
	grpcMetricsExportDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "prism_grpc_metrics_export_duration_seconds",
		Help:    "Duration of gRPC OTLP metrics export calls.",
		Buckets: prometheus.DefBuckets,
	})
	grpcMetricsExportErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_grpc_metrics_export_errors_total",
		Help: "Total number of failed gRPC OTLP metrics export attempts.",
	})
	grpcMetricsSeriesExported = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_grpc_metrics_series_exported_total",
		Help: "Total number of cumulative stats series successfully exported via gRPC.",
	})
)

// Exporter sends OTLP trace and metric data over gRPC.
type Exporter struct {
	conn          *grpc.ClientConn
	client        coltracepb.TraceServiceClient
	metricsClient colmetricspb.MetricsServiceClient
	logger        *slog.Logger
}

// Option configures the Exporter.
type Option func(*options)

type options struct {
	insecure    bool
	dialOptions []grpc.DialOption
}

// WithInsecure disables TLS for the gRPC connection.
func WithInsecure() Option {
	return func(o *options) { o.insecure = true }
}

// WithDialOptions appends additional gRPC dial options.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) { o.dialOptions = append(o.dialOptions, opts...) }
}

// New creates a gRPC exporter that connects to the given target address.
// The target follows gRPC naming conventions (e.g., "localhost:4317").
func New(target string, logger *slog.Logger, opts ...Option) (*Exporter, error) {
	o := &options{}
	for _, opt := range opts {
		opt(o)
	}

	dialOpts := append([]grpc.DialOption{}, o.dialOptions...)
	if o.insecure {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("otlpgrpcexporter: dial %s: %w", target, err)
	}

	return &Exporter{
		conn:          conn,
		client:        coltracepb.NewTraceServiceClient(conn),
		metricsClient: colmetricspb.NewMetricsServiceClient(conn),
		logger:        logger,
	}, nil
}

// Export converts the batch to OTLP protobuf and sends it via gRPC.
func (e *Exporter) Export(ctx context.Context, batch domain.TraceBatch) error {
	timer := prometheus.NewTimer(grpcExportDuration)
	defer timer.ObserveDuration()

	td := otlp.ConvertBatch(batch)

	req := &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: td.ResourceSpans,
	}

	_, err := e.client.Export(ctx, req)
	if err != nil {
		grpcExportErrors.Inc()
		return fmt.Errorf("otlpgrpcexporter: export: %w", err)
	}

	grpcSpansExported.Add(float64(batch.TotalSpans()))
	return nil
}

// ExportStats converts the cumulative stats batch to OTLP metrics and sends it via gRPC.
func (e *Exporter) ExportStats(ctx context.Context, batch domain.CumulativeStatsBatch) error {
	timer := prometheus.NewTimer(grpcMetricsExportDuration)
	defer timer.ObserveDuration()

	md := otlp.ConvertStatsBatch(batch)
	req := &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: md.ResourceMetrics,
	}

	_, err := e.metricsClient.Export(ctx, req)
	if err != nil {
		grpcMetricsExportErrors.Inc()
		return fmt.Errorf("otlpgrpcexporter: export metrics: %w", err)
	}

	grpcMetricsSeriesExported.Add(float64(len(batch.Series)))
	return nil
}

// Shutdown closes the gRPC connection.
func (e *Exporter) Shutdown(_ context.Context) error {
	if e.conn != nil {
		return e.conn.Close()
	}
	return nil
}
