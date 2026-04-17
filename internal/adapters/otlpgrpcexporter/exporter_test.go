package otlpgrpcexporter

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"prism/internal/domain"
	"prism/internal/ports"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testBatch() domain.TraceBatch {
	return domain.TraceBatch{
		Traces: []domain.Trace{
			{
				TraceID: domain.TraceID{Low: 0xdeadbeef},
				Spans: []domain.Span{
					{
						TraceID:           domain.TraceID{Low: 0xdeadbeef},
						SpanID:            0x1234,
						Name:              "grpc-test-op",
						Service:           "grpc-test-svc",
						Resource:          "GET /test",
						Type:              "web",
						StartTimeUnixNano: 1000000000,
						EndTimeUnixNano:   2000000000,
						Kind:              domain.SpanKindServer,
						Status:            domain.SpanStatus{Code: domain.StatusCodeOK},
						Attributes:        map[string]string{"http.method": "GET"},
					},
				},
			},
		},
		Env:      "test",
		Hostname: "test-host",
	}
}

// mockTraceService is a mock gRPC server for the OTLP TraceService.
type mockTraceService struct {
	coltracepb.UnimplementedTraceServiceServer
	mu       sync.Mutex
	received []*coltracepb.ExportTraceServiceRequest
	handler  func(*coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error)
}

func (m *mockTraceService) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	m.mu.Lock()
	m.received = append(m.received, req)
	m.mu.Unlock()

	if m.handler != nil {
		return m.handler(req)
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

func (m *mockTraceService) getReceived() []*coltracepb.ExportTraceServiceRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*coltracepb.ExportTraceServiceRequest{}, m.received...)
}

// startMockServer starts a gRPC server with the mock TraceService and returns
// the server address and a cleanup function.
func startMockServer(t *testing.T, svc *mockTraceService) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	srv := grpc.NewServer()
	coltracepb.RegisterTraceServiceServer(srv, svc)

	go func() {
		// Serve returns grpc.ErrServerStopped after GracefulStop; that's expected.
		if err := srv.Serve(ln); err != nil && err != grpc.ErrServerStopped {
			t.Errorf("mock grpc server: %v", err)
		}
	}()

	return ln.Addr().String(), func() {
		srv.GracefulStop()
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("listener close: %v", err)
		}
	}
}

// Compile-time check that Exporter implements ports.TraceExporter.
var _ ports.TraceExporter = (*Exporter)(nil)

func TestExport_Success(t *testing.T) {
	svc := &mockTraceService{}
	addr, cleanup := startMockServer(t, svc)
	defer cleanup()

	exporter, err := New(addr, testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() {
		if serr := exporter.Shutdown(context.Background()); serr != nil {
			t.Errorf("exporter shutdown: %v", serr)
		}
	}()

	if err := exporter.Export(context.Background(), testBatch()); err != nil {
		t.Fatalf("Export() error = %v", err)
	}

	reqs := svc.getReceived()
	if len(reqs) != 1 {
		t.Fatalf("expected 1 request, got %d", len(reqs))
	}

	rs := reqs[0].ResourceSpans
	if len(rs) == 0 {
		t.Fatal("expected at least one ResourceSpans")
	}

	span := rs[0].ScopeSpans[0].Spans[0]
	if span.Name != "grpc-test-op" {
		t.Errorf("span name = %q, want %q", span.Name, "grpc-test-op")
	}
}

func TestExport_VerifiesProtobufContent(t *testing.T) {
	svc := &mockTraceService{}
	addr, cleanup := startMockServer(t, svc)
	defer cleanup()

	exporter, err := New(addr, testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() {
		if serr := exporter.Shutdown(context.Background()); serr != nil {
			t.Errorf("exporter shutdown: %v", serr)
		}
	}()

	batch := testBatch()
	if err := exporter.Export(context.Background(), batch); err != nil {
		t.Fatalf("Export() error = %v", err)
	}

	reqs := svc.getReceived()
	rs := reqs[0].ResourceSpans
	span := rs[0].ScopeSpans[0].Spans[0]

	// Verify TraceID is 16 bytes
	if len(span.TraceId) != 16 {
		t.Errorf("TraceId length = %d, want 16", len(span.TraceId))
	}

	// Verify SpanID is 8 bytes
	if len(span.SpanId) != 8 {
		t.Errorf("SpanId length = %d, want 8", len(span.SpanId))
	}

	// Verify status
	if span.Status.Code != tracepb.Status_STATUS_CODE_OK {
		t.Errorf("status = %v, want OK", span.Status.Code)
	}

	// Verify kind
	if span.Kind != tracepb.Span_SPAN_KIND_SERVER {
		t.Errorf("kind = %v, want SERVER", span.Kind)
	}
}

func TestExport_EmptyBatch(t *testing.T) {
	svc := &mockTraceService{}
	addr, cleanup := startMockServer(t, svc)
	defer cleanup()

	exporter, err := New(addr, testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() {
		if serr := exporter.Shutdown(context.Background()); serr != nil {
			t.Errorf("exporter shutdown: %v", serr)
		}
	}()

	if err := exporter.Export(context.Background(), domain.TraceBatch{}); err != nil {
		t.Fatalf("Export() error = %v", err)
	}

	reqs := svc.getReceived()
	if len(reqs) != 1 {
		t.Fatalf("expected 1 request even for empty batch, got %d", len(reqs))
	}
}

func TestExport_ServerError(t *testing.T) {
	svc := &mockTraceService{
		handler: func(req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
			return nil, status.Error(codes.Internal, "internal error")
		},
	}
	addr, cleanup := startMockServer(t, svc)
	defer cleanup()

	exporter, err := New(addr, testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() {
		if serr := exporter.Shutdown(context.Background()); serr != nil {
			t.Errorf("exporter shutdown: %v", serr)
		}
	}()

	err = exporter.Export(context.Background(), testBatch())
	if err == nil {
		t.Fatal("expected error on server failure")
	}
}

func TestExport_ContextCancellation(t *testing.T) {
	svc := &mockTraceService{
		handler: func(req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
			time.Sleep(5 * time.Second)
			return &coltracepb.ExportTraceServiceResponse{}, nil
		},
	}
	addr, cleanup := startMockServer(t, svc)
	defer cleanup()

	exporter, err := New(addr, testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() {
		if serr := exporter.Shutdown(context.Background()); serr != nil {
			t.Errorf("exporter shutdown: %v", serr)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	err = exporter.Export(ctx, testBatch())
	if err == nil {
		t.Fatal("expected error when context times out")
	}
}

func TestExport_ConnectionFailure(t *testing.T) {
	// Point at an address with nothing listening.
	exporter, err := New("127.0.0.1:1", testLogger(),
		WithInsecure(),
		//nolint:staticcheck // WithBlock/WithTimeout drive the connection-failure assertions below.
		WithDialOptions(grpc.WithBlock(), grpc.WithTimeout(500*time.Millisecond)),
	)
	// Connection failure might happen at New() or at Export() depending on dial behavior.
	if err != nil {
		// Acceptable — can't connect.
		return
	}
	defer func() {
		if serr := exporter.Shutdown(context.Background()); serr != nil {
			t.Errorf("exporter shutdown: %v", serr)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err = exporter.Export(ctx, testBatch())
	if err == nil {
		t.Fatal("expected error when server is unreachable")
	}
}

func TestShutdown(t *testing.T) {
	svc := &mockTraceService{}
	addr, cleanup := startMockServer(t, svc)
	defer cleanup()

	exporter, err := New(addr, testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
}

func TestWithInsecure(t *testing.T) {
	svc := &mockTraceService{}
	addr, cleanup := startMockServer(t, svc)
	defer cleanup()

	// Without WithInsecure, connecting to a non-TLS server should still work
	// because we pass insecure creds by default when WithInsecure is used.
	exporter, err := New(addr, testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New() with WithInsecure error = %v", err)
	}
	defer func() {
		if serr := exporter.Shutdown(context.Background()); serr != nil {
			t.Errorf("exporter shutdown: %v", serr)
		}
	}()

	if err := exporter.Export(context.Background(), testBatch()); err != nil {
		t.Fatalf("Export() error = %v", err)
	}
}

func TestResourceGroupingViaGRPC(t *testing.T) {
	svc := &mockTraceService{}
	addr, cleanup := startMockServer(t, svc)
	defer cleanup()

	exporter, err := New(addr, testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() {
		if serr := exporter.Shutdown(context.Background()); serr != nil {
			t.Errorf("exporter shutdown: %v", serr)
		}
	}()

	batch := domain.TraceBatch{
		Traces: []domain.Trace{
			{
				TraceID: domain.TraceID{Low: 1},
				Spans: []domain.Span{
					{TraceID: domain.TraceID{Low: 1}, SpanID: 1, Name: "op1", Service: "svc-a", StartTimeUnixNano: 1000, EndTimeUnixNano: 2000},
					{TraceID: domain.TraceID{Low: 1}, SpanID: 2, Name: "op2", Service: "svc-b", StartTimeUnixNano: 1000, EndTimeUnixNano: 2000},
				},
			},
		},
	}

	if err := exporter.Export(context.Background(), batch); err != nil {
		t.Fatalf("Export() error = %v", err)
	}

	reqs := svc.getReceived()
	rs := reqs[0].ResourceSpans
	if len(rs) != 2 {
		t.Errorf("expected 2 ResourceSpans (one per service), got %d", len(rs))
	}
}

