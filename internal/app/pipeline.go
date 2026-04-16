package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"prism/internal/domain"
	"prism/internal/ports"
)

var (
	batchesProcessed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_pipeline_batches_processed_total",
		Help: "Total number of batches processed by the pipeline.",
	})
	processingErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "prism_pipeline_processing_errors_total",
		Help: "Total number of processing errors in the pipeline.",
	})
	processingDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "prism_pipeline_processing_duration_seconds",
		Help:    "Duration of pipeline processing in seconds.",
		Buckets: prometheus.DefBuckets,
	})
)

// TracePipeline runs a batch through a chain of processors and then exports it.
// It satisfies the ports.TraceIngester interface.
type TracePipeline struct {
	processors []Processor
	exporter   ports.TraceExporter
	logger     *slog.Logger
}

// NewTracePipeline creates a new TracePipeline with the given exporter, logger,
// and optional processors.
func NewTracePipeline(exporter ports.TraceExporter, logger *slog.Logger, processors ...Processor) *TracePipeline {
	return &TracePipeline{
		processors: processors,
		exporter:   exporter,
		logger:     logger,
	}
}

// Ingest runs the batch through each processor in order, then exports it.
// If any processor returns an error, the batch is not exported.
func (p *TracePipeline) Ingest(ctx context.Context, batch domain.TraceBatch) error {
	start := time.Now()
	defer func() {
		processingDuration.Observe(time.Since(start).Seconds())
	}()

	for _, proc := range p.processors {
		if err := proc.Process(ctx, &batch); err != nil {
			processingErrors.Inc()
			p.logger.ErrorContext(ctx, "processor error", "error", err)
			return err
		}
	}

	batchesProcessed.Inc()

	return p.exporter.Export(ctx, batch)
}
