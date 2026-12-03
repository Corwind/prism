// Package ports defines the interfaces (ports) that connect the application
// core to the outside world via adapters.
package ports

import (
	"context"

	"prism/internal/domain"
)

// TraceIngester is the inbound port. Inbound adapters (e.g., the Datadog
// receiver) convert wire format data to domain.TraceBatch and call Ingest.
type TraceIngester interface {
	Ingest(ctx context.Context, batch domain.TraceBatch) error
}

// StatsIngester is the inbound port for Datadog v0.6 client trace stats.
type StatsIngester interface {
	IngestStats(ctx context.Context, payload domain.StatsPayload) error
}
