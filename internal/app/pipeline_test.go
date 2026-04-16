package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"prism/internal/domain"
	"prism/internal/ports"
)

// Compile-time check: TracePipeline must implement ports.TraceIngester.
var _ ports.TraceIngester = (*TracePipeline)(nil)

// mockExporter records calls for assertions.
type mockExporter struct {
	exportFunc   func(ctx context.Context, batch domain.TraceBatch) error
	shutdownFunc func(ctx context.Context) error
	batches      []domain.TraceBatch
	mu           sync.Mutex
}

func (m *mockExporter) Export(ctx context.Context, batch domain.TraceBatch) error {
	m.mu.Lock()
	m.batches = append(m.batches, batch)
	m.mu.Unlock()
	if m.exportFunc != nil {
		return m.exportFunc(ctx, batch)
	}
	return nil
}

func (m *mockExporter) Shutdown(ctx context.Context) error {
	if m.shutdownFunc != nil {
		return m.shutdownFunc(ctx)
	}
	return nil
}

func newTestBatch() domain.TraceBatch {
	return domain.TraceBatch{
		Traces: []domain.Trace{
			{
				TraceID: domain.TraceID{Low: 1},
				Spans: []domain.Span{
					{Name: "test-span", Service: "test-svc"},
				},
			},
		},
		Hostname: "test-host",
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestPipeline_NoProcessors(t *testing.T) {
	exp := &mockExporter{}
	p := NewTracePipeline(exp, discardLogger())

	batch := newTestBatch()
	err := p.Ingest(context.Background(), batch)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(exp.batches) != 1 {
		t.Fatalf("expected 1 exported batch, got %d", len(exp.batches))
	}
	if exp.batches[0].Hostname != "test-host" {
		t.Errorf("expected hostname test-host, got %s", exp.batches[0].Hostname)
	}
}

func TestPipeline_OneProcessor(t *testing.T) {
	exp := &mockExporter{}
	processorCalled := false
	proc := ProcessorFunc(func(ctx context.Context, batch *domain.TraceBatch) error {
		processorCalled = true
		return nil
	})

	p := NewTracePipeline(exp, discardLogger(), proc)

	err := p.Ingest(context.Background(), newTestBatch())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !processorCalled {
		t.Error("expected processor to be called")
	}
	if len(exp.batches) != 1 {
		t.Fatalf("expected 1 exported batch, got %d", len(exp.batches))
	}
}

func TestPipeline_MultipleProcessors_CalledInOrder(t *testing.T) {
	exp := &mockExporter{}
	var order []string

	proc1 := ProcessorFunc(func(ctx context.Context, batch *domain.TraceBatch) error {
		order = append(order, "first")
		return nil
	})
	proc2 := ProcessorFunc(func(ctx context.Context, batch *domain.TraceBatch) error {
		order = append(order, "second")
		return nil
	})
	proc3 := ProcessorFunc(func(ctx context.Context, batch *domain.TraceBatch) error {
		order = append(order, "third")
		return nil
	})

	p := NewTracePipeline(exp, discardLogger(), proc1, proc2, proc3)

	err := p.Ingest(context.Background(), newTestBatch())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(order) != 3 {
		t.Fatalf("expected 3 processors called, got %d", len(order))
	}
	if order[0] != "first" || order[1] != "second" || order[2] != "third" {
		t.Errorf("processors called out of order: %v", order)
	}
}

func TestPipeline_ProcessorError_ExporterNotCalled(t *testing.T) {
	exp := &mockExporter{}
	procErr := errors.New("processor failed")

	proc := ProcessorFunc(func(ctx context.Context, batch *domain.TraceBatch) error {
		return procErr
	})

	p := NewTracePipeline(exp, discardLogger(), proc)

	err := p.Ingest(context.Background(), newTestBatch())
	if !errors.Is(err, procErr) {
		t.Fatalf("expected processor error, got %v", err)
	}
	if len(exp.batches) != 0 {
		t.Error("expected exporter NOT to be called when processor fails")
	}
}

func TestPipeline_ExporterError_Propagated(t *testing.T) {
	expErr := errors.New("export failed")
	exp := &mockExporter{
		exportFunc: func(ctx context.Context, batch domain.TraceBatch) error {
			return expErr
		},
	}

	p := NewTracePipeline(exp, discardLogger())

	err := p.Ingest(context.Background(), newTestBatch())
	if !errors.Is(err, expErr) {
		t.Fatalf("expected exporter error, got %v", err)
	}
}

func TestPipeline_ProcessorMutatesBatch_ExporterSeesMutation(t *testing.T) {
	exp := &mockExporter{}
	proc := ProcessorFunc(func(ctx context.Context, batch *domain.TraceBatch) error {
		batch.Hostname = "mutated-host"
		return nil
	})

	p := NewTracePipeline(exp, discardLogger(), proc)

	err := p.Ingest(context.Background(), newTestBatch())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(exp.batches) != 1 {
		t.Fatalf("expected 1 exported batch, got %d", len(exp.batches))
	}
	if exp.batches[0].Hostname != "mutated-host" {
		t.Errorf("expected mutated hostname, got %s", exp.batches[0].Hostname)
	}
}

func TestPipeline_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	exp := &mockExporter{
		exportFunc: func(ctx context.Context, batch domain.TraceBatch) error {
			return ctx.Err()
		},
	}

	proc := ProcessorFunc(func(ctx context.Context, batch *domain.TraceBatch) error {
		return ctx.Err()
	})

	p := NewTracePipeline(exp, discardLogger(), proc)

	err := p.Ingest(ctx, newTestBatch())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
