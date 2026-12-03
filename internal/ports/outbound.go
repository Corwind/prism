package ports

import (
	"context"

	"prism/internal/domain"
)

// TraceExporter is the outbound port. The application service calls Export
// after processing. Outbound adapters (e.g., the OTLP exporter) implement this.
type TraceExporter interface {
	Export(ctx context.Context, batch domain.TraceBatch) error
	Shutdown(ctx context.Context) error
}

// MetricsExporter is the outbound port for exporting cumulative stats as OTLP metrics.
type MetricsExporter interface {
	ExportStats(ctx context.Context, batch domain.CumulativeStatsBatch) error
	Shutdown(ctx context.Context) error
}
