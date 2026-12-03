package ddreceiver

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"prism/internal/domain"

	"github.com/vmihailenco/msgpack/v5"
)

// mockIngester records calls to Ingest for test assertions.
type mockIngester struct {
	mu      sync.Mutex
	batches []domain.TraceBatch
	err     error
}

func (m *mockIngester) Ingest(_ context.Context, batch domain.TraceBatch) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.batches = append(m.batches, batch)
	return m.err
}

func (m *mockIngester) lastBatch() domain.TraceBatch {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.batches) == 0 {
		return domain.TraceBatch{}
	}
	return m.batches[len(m.batches)-1]
}

func (m *mockIngester) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.batches)
}

func newTestServer(t *testing.T, ingester *mockIngester) *Server {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return New(":0", ingester, logger)
}

func TestServer_GetInfo(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	req := httptest.NewRequest(http.MethodGet, "/info", nil)
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var info InfoResponse
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		t.Fatalf("failed to decode info response: %v", err)
	}

	if len(info.Endpoints) != 3 {
		t.Errorf("expected 3 endpoints, got %d", len(info.Endpoints))
	}
	if !info.ClientDropP0s {
		t.Error("expected client_drop_p0s to be true")
	}
	if !info.SpanMetaStructs {
		t.Error("expected span_meta_structs to be true")
	}
	if !info.SpanEvents {
		t.Error("expected span_events to be true")
	}
	if info.ObfuscationVersion != 1 {
		t.Errorf("expected obfuscation_version 1, got %d", info.ObfuscationVersion)
	}
}

func TestServer_GetHealth(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
}

func TestServer_PostV04Traces(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name": "http.request", "service": "web-app",
				"resource": "/api/users", "type": "web",
				"trace_id": uint64(12345), "span_id": uint64(67890),
				"parent_id": uint64(0), "start": int64(1700000000000000000),
				"duration": int64(50000000), "error": int32(0),
				"meta":    map[string]string{},
				"metrics": map[string]float64{},
			},
		},
	})

	req := httptest.NewRequest(http.MethodPost, "/v0.4/traces", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/msgpack")
	req.Header.Set("Datadog-Meta-Lang", "go")
	req.Header.Set("Datadog-Meta-Tracer-Version", "v2.7.1")
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}

	var traceResp TraceResponse
	if err := json.NewDecoder(w.Body).Decode(&traceResp); err != nil {
		t.Fatalf("failed to decode trace response: %v", err)
	}
	if traceResp.RateByService == nil {
		t.Error("expected non-nil rate_by_service")
	}

	if ingester.callCount() != 1 {
		t.Fatalf("expected Ingest called once, got %d", ingester.callCount())
	}
	batch := ingester.lastBatch()
	if len(batch.Traces) != 1 {
		t.Errorf("expected 1 trace in batch, got %d", len(batch.Traces))
	}
	if batch.TracerLanguage != "go" {
		t.Errorf("expected tracer language 'go', got %q", batch.TracerLanguage)
	}
}

func TestServer_PutV04Traces(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name": "op", "service": "svc", "resource": "r",
				"type": "", "trace_id": uint64(1), "span_id": uint64(2),
				"parent_id": uint64(0), "start": int64(1000),
				"duration": int64(100), "error": int32(0),
			},
		},
	})

	req := httptest.NewRequest(http.MethodPut, "/v0.4/traces", bytes.NewReader(payload))
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}
}

func TestServer_PostV06Stats(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	// Stats endpoint should accept and discard body
	body := []byte("some stats payload")
	req := httptest.NewRequest(http.MethodPost, "/v0.6/stats", bytes.NewReader(body))
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
}

func TestServer_PostV04Traces_Gzip(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name": "http.request", "service": "web-app",
				"resource": "/api/users", "type": "web",
				"trace_id": uint64(12345), "span_id": uint64(67890),
				"parent_id": uint64(0), "start": int64(1700000000000000000),
				"duration": int64(50000000), "error": int32(0),
				"meta":    map[string]string{},
				"metrics": map[string]float64{},
			},
		},
	})

	// Gzip-compress the payload
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	if _, err := gz.Write(payload); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	req := httptest.NewRequest(http.MethodPut, "/v0.4/traces", &compressed)
	req.Header.Set("Content-Type", "application/msgpack")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Datadog-Meta-Lang", "go")
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for gzip payload, got %d; body: %s", w.Code, w.Body.String())
	}

	if ingester.callCount() != 1 {
		t.Fatalf("expected Ingest called once, got %d", ingester.callCount())
	}
	batch := ingester.lastBatch()
	if len(batch.Traces) != 1 {
		t.Errorf("expected 1 trace, got %d", len(batch.Traces))
	}
	if batch.Traces[0].Spans[0].Name != "http.request" {
		t.Errorf("expected span name 'http.request', got %q", batch.Traces[0].Spans[0].Name)
	}
}

func TestServer_PostV04Traces_InvalidMsgpack(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	req := httptest.NewRequest(http.MethodPost, "/v0.4/traces", bytes.NewReader([]byte("not msgpack")))
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}

func TestServer_PostV10Traces(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	// Build a minimal v1.0 payload using the streaming-string wire format.
	payload := encodeV10(t, testV10Payload{
		LanguageName: "go",
		Chunks: []testV10Chunk{
			{
				HasPriority: true, Priority: 1,
				HasTraceID: true, TraceIDLow: 12345,
				Spans: []testV10Span{
					{
						Service: "svc", Name: "op", Resource: "r",
						SpanID: 2, Start: 1000, Duration: 100,
					},
				},
			},
		},
	})

	req := httptest.NewRequest(http.MethodPost, "/v1.0/traces", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/msgpack")
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}

	if ingester.callCount() != 1 {
		t.Fatalf("expected Ingest called once, got %d", ingester.callCount())
	}
	batch := ingester.lastBatch()
	if len(batch.Traces) != 1 {
		t.Fatalf("expected 1 trace in batch, got %d", len(batch.Traces))
	}
	if batch.Traces[0].Spans[0].Name != "op" {
		t.Errorf("expected span name 'op', got %q", batch.Traces[0].Spans[0].Name)
	}
	if batch.Traces[0].TraceID.Low != 12345 {
		t.Errorf("expected trace ID 12345, got %d", batch.Traces[0].TraceID.Low)
	}
}

func TestServer_GetRemoteConfig(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	req := httptest.NewRequest(http.MethodGet, "/v0.7/config", nil)
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	if got := w.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	var body map[string]any
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if _, ok := body["client_configs"]; !ok {
		t.Errorf("response missing client_configs key: %v", body)
	}
}

func TestServer_PostRemoteConfig(t *testing.T) {
	ingester := &mockIngester{}
	srv := newTestServer(t, ingester)

	// Tracers POST a client-state payload (opaque JSON) here.
	req := httptest.NewRequest(http.MethodPost, "/v0.7/config",
		bytes.NewReader([]byte(`{"client":{"id":"abc"}}`)))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
}

type mockStatsIngester struct {
	mu       sync.Mutex
	payloads []domain.StatsPayload
	err      error
}

func (m *mockStatsIngester) IngestStats(_ context.Context, p domain.StatsPayload) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.payloads = append(m.payloads, p)
	return m.err
}

func TestServer_PutStats_WithIngester(t *testing.T) {
	traceIngester := &mockIngester{}
	statsIngester := &mockStatsIngester{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(":0", traceIngester, logger, WithStatsIngester(statsIngester))

	raw, err := msgpack.Marshal(map[string]any{
		"Hostname": "app-1",
		"Env":      "local",
		"Stats": []map[string]any{
			{
				"Start":    uint64(1000),
				"Duration": uint64(10_000_000_000),
				"Stats": []map[string]any{
					{
						"Service":      "api",
						"Name":         "http.request",
						"Resource":     "GET /ping",
						"Hits":         uint64(3),
						"TopLevelHits": uint64(3),
						"Duration":     uint64(30_000_000),
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal msgpack: %v", err)
	}

	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	if _, err := gz.Write(raw); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	req := httptest.NewRequest(http.MethodPut, "/v0.6/stats", &gzBuf)
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Datadog-Meta-Lang", "go")
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	statsIngester.mu.Lock()
	defer statsIngester.mu.Unlock()
	if len(statsIngester.payloads) != 1 {
		t.Fatalf("expected 1 ingested stats payload, got %d", len(statsIngester.payloads))
	}
	p := statsIngester.payloads[0]
	if p.Lang != "go" {
		t.Errorf("Lang = %q, want go (from header)", p.Lang)
	}
	if len(p.Buckets) != 1 || len(p.Buckets[0].Groups) != 1 || p.Buckets[0].Groups[0].Hits != 3 {
		t.Errorf("unexpected ingested stats payload: %+v", p)
	}
}

func TestServer_PutStats_InvalidBody(t *testing.T) {
	traceIngester := &mockIngester{}
	statsIngester := &mockStatsIngester{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(":0", traceIngester, logger, WithStatsIngester(statsIngester))

	req := httptest.NewRequest(http.MethodPut, "/v0.6/stats", bytes.NewReader([]byte{0xc1}))
	w := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid msgpack, got %d", w.Code)
	}
}
