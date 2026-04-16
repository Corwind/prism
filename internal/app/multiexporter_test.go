package app

import (
	"context"
	"errors"
	"sync"
	"testing"

	"prism/internal/domain"
	"prism/internal/ports"
)

// Compile-time check: MultiExporter must implement ports.TraceExporter.
var _ ports.TraceExporter = (*MultiExporter)(nil)

func TestMultiExporter_SingleExporter(t *testing.T) {
	exp := &mockExporter{}
	m := NewMultiExporter(exp)

	batch := newTestBatch()
	err := m.Export(context.Background(), batch)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(exp.batches) != 1 {
		t.Fatalf("expected 1 batch, got %d", len(exp.batches))
	}
	if exp.batches[0].Hostname != "test-host" {
		t.Errorf("expected hostname test-host, got %s", exp.batches[0].Hostname)
	}
}

func TestMultiExporter_AllExportersCalled(t *testing.T) {
	exp1 := &mockExporter{}
	exp2 := &mockExporter{}
	exp3 := &mockExporter{}
	m := NewMultiExporter(exp1, exp2, exp3)

	err := m.Export(context.Background(), newTestBatch())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	for i, exp := range []*mockExporter{exp1, exp2, exp3} {
		if len(exp.batches) != 1 {
			t.Errorf("exporter %d: expected 1 batch, got %d", i, len(exp.batches))
		}
	}
}

func TestMultiExporter_OneFailsOthersStillCalled(t *testing.T) {
	expErr := errors.New("exporter 2 failed")
	exp1 := &mockExporter{}
	exp2 := &mockExporter{
		exportFunc: func(ctx context.Context, batch domain.TraceBatch) error {
			return expErr
		},
	}
	exp3 := &mockExporter{}

	m := NewMultiExporter(exp1, exp2, exp3)

	err := m.Export(context.Background(), newTestBatch())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !errors.Is(err, expErr) {
		t.Errorf("expected error to contain exporter 2 error, got %v", err)
	}
	// All exporters must have been called
	if len(exp1.batches) != 1 {
		t.Error("exporter 1 was not called")
	}
	if len(exp3.batches) != 1 {
		t.Error("exporter 3 was not called")
	}
}

func TestMultiExporter_MultipleFailures(t *testing.T) {
	err1 := errors.New("fail-1")
	err2 := errors.New("fail-2")

	exp1 := &mockExporter{
		exportFunc: func(ctx context.Context, batch domain.TraceBatch) error {
			return err1
		},
	}
	exp2 := &mockExporter{
		exportFunc: func(ctx context.Context, batch domain.TraceBatch) error {
			return err2
		},
	}

	m := NewMultiExporter(exp1, exp2)

	err := m.Export(context.Background(), newTestBatch())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !errors.Is(err, err1) {
		t.Errorf("expected error to contain fail-1, got %v", err)
	}
	if !errors.Is(err, err2) {
		t.Errorf("expected error to contain fail-2, got %v", err)
	}
}

func TestMultiExporter_AllSucceed(t *testing.T) {
	exp1 := &mockExporter{}
	exp2 := &mockExporter{}
	m := NewMultiExporter(exp1, exp2)

	err := m.Export(context.Background(), newTestBatch())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestMultiExporter_EmptyList(t *testing.T) {
	m := NewMultiExporter()

	err := m.Export(context.Background(), newTestBatch())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestMultiExporter_Shutdown(t *testing.T) {
	shutdownErr := errors.New("shutdown failed")
	var shutdownOrder []string
	var mu sync.Mutex

	exp1 := &mockExporter{
		shutdownFunc: func(ctx context.Context) error {
			mu.Lock()
			shutdownOrder = append(shutdownOrder, "exp1")
			mu.Unlock()
			return nil
		},
	}
	exp2 := &mockExporter{
		shutdownFunc: func(ctx context.Context) error {
			mu.Lock()
			shutdownOrder = append(shutdownOrder, "exp2")
			mu.Unlock()
			return shutdownErr
		},
	}
	exp3 := &mockExporter{
		shutdownFunc: func(ctx context.Context) error {
			mu.Lock()
			shutdownOrder = append(shutdownOrder, "exp3")
			mu.Unlock()
			return nil
		},
	}

	m := NewMultiExporter(exp1, exp2, exp3)

	err := m.Shutdown(context.Background())
	if !errors.Is(err, shutdownErr) {
		t.Errorf("expected shutdown error, got %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(shutdownOrder) != 3 {
		t.Errorf("expected all 3 exporters shut down, got %d", len(shutdownOrder))
	}
}

func TestMultiExporter_ShutdownEmpty(t *testing.T) {
	m := NewMultiExporter()

	err := m.Shutdown(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}
