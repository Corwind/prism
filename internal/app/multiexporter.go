package app

import (
	"context"
	"errors"

	"prism/internal/domain"
	"prism/internal/ports"
)

// MultiExporter fans out Export and Shutdown calls to multiple TraceExporters.
// All exporters are called even if some fail; errors are joined.
type MultiExporter struct {
	exporters []ports.TraceExporter
}

// NewMultiExporter creates a MultiExporter that delegates to all given exporters.
func NewMultiExporter(exporters ...ports.TraceExporter) *MultiExporter {
	return &MultiExporter{exporters: exporters}
}

// Export calls Export on all exporters and joins any errors.
func (m *MultiExporter) Export(ctx context.Context, batch domain.TraceBatch) error {
	var errs []error
	for _, exp := range m.exporters {
		if err := exp.Export(ctx, batch); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Shutdown calls Shutdown on all exporters and joins any errors.
func (m *MultiExporter) Shutdown(ctx context.Context) error {
	var errs []error
	for _, exp := range m.exporters {
		if err := exp.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
