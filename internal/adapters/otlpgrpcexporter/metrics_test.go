package otlpgrpcexporter

import (
	"context"
	"net"
	"sync"
	"testing"

	"prism/internal/domain"
	"prism/internal/ports"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
)

type mockMetricsService struct {
	colmetricspb.UnimplementedMetricsServiceServer
	mu       sync.Mutex
	received []*colmetricspb.ExportMetricsServiceRequest
}

func (m *mockMetricsService) Export(_ context.Context, req *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	m.mu.Lock()
	m.received = append(m.received, req)
	m.mu.Unlock()
	return &colmetricspb.ExportMetricsServiceResponse{}, nil
}

func TestExporter_ExportStats_Success(t *testing.T) {
	var _ ports.MetricsExporter = (*Exporter)(nil)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	svc := &mockMetricsService{}
	srv := grpc.NewServer()
	colmetricspb.RegisterMetricsServiceServer(srv, svc)
	go func() {
		if serveErr := srv.Serve(ln); serveErr != nil && serveErr != grpc.ErrServerStopped {
			t.Errorf("serve: %v", serveErr)
		}
	}()
	defer srv.GracefulStop()

	exp, err := New(ln.Addr().String(), testLogger(), WithInsecure())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = exp.Shutdown(context.Background()) }()

	batch := domain.CumulativeStatsBatch{
		Series: []domain.CumulativeStatsSeries{
			{
				Service:           "payments",
				Name:              "http.request",
				Resource:          "POST /charge",
				StartTimeUnixNano: 1000,
				TimeUnixNano:      2000,
				Hits:              10,
				TopLevelHits:      10,
				Errors:            1,
				DurationNs:        50_000_000,
			},
		},
	}

	if err := exp.ExportStats(context.Background(), batch); err != nil {
		t.Fatalf("ExportStats: %v", err)
	}

	svc.mu.Lock()
	defer svc.mu.Unlock()
	if len(svc.received) != 1 {
		t.Fatalf("expected 1 ExportMetricsServiceRequest, got %d", len(svc.received))
	}
	if len(svc.received[0].ResourceMetrics) != 1 {
		t.Fatalf("expected 1 ResourceMetrics, got %d", len(svc.received[0].ResourceMetrics))
	}
}
