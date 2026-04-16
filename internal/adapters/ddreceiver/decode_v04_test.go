package ddreceiver

import (
	"bytes"
	"testing"

	"prism/internal/domain"

	"github.com/vmihailenco/msgpack/v5"
)

// encodeDDSpan is a helper that produces a msgpack-encoded DD v0.4 span map.
func encodeDDSpan(fields map[string]any) []byte {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	_ = enc.EncodeMapLen(len(fields))
	for k, v := range fields {
		_ = enc.EncodeString(k)
		_ = enc.Encode(v)
	}
	return buf.Bytes()
}

// encodeV04Payload encodes a full v0.4 payload: array of traces, each trace an array of span maps.
func encodeV04Payload(traces [][]map[string]any) []byte {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	_ = enc.EncodeArrayLen(len(traces))
	for _, trace := range traces {
		_ = enc.EncodeArrayLen(len(trace))
		for _, span := range trace {
			_ = enc.EncodeMapLen(len(span))
			for k, v := range span {
				_ = enc.EncodeString(k)
				_ = enc.Encode(v)
			}
		}
	}
	return buf.Bytes()
}

func TestDecodeV04_SimpleTwoSpans(t *testing.T) {
	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name":      "http.request",
				"service":   "web-app",
				"resource":  "/api/users",
				"type":      "web",
				"trace_id":  uint64(12345),
				"span_id":   uint64(67890),
				"parent_id": uint64(0),
				"start":     int64(1700000000000000000),
				"duration":  int64(50000000),
				"error":     int32(0),
				"meta":      map[string]string{"http.method": "GET"},
				"metrics":   map[string]float64{"_sampling_priority_v1": 1.0},
			},
			{
				"name":      "sql.query",
				"service":   "postgres",
				"resource":  "SELECT * FROM users",
				"type":      "sql",
				"trace_id":  uint64(12345),
				"span_id":   uint64(99999),
				"parent_id": uint64(67890),
				"start":     int64(1700000000010000000),
				"duration":  int64(5000000),
				"error":     int32(0),
				"meta":      map[string]string{},
				"metrics":   map[string]float64{},
			},
		},
	})

	traces, err := DecodeV04(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(traces) != 1 {
		t.Fatalf("expected 1 trace, got %d", len(traces))
	}
	tr := traces[0]
	if len(tr.Spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(tr.Spans))
	}
	if tr.TraceID.Low != 12345 {
		t.Errorf("expected trace ID low 12345, got %d", tr.TraceID.Low)
	}

	s0 := tr.Spans[0]
	if s0.Name != "http.request" {
		t.Errorf("expected name http.request, got %s", s0.Name)
	}
	if s0.Service != "web-app" {
		t.Errorf("expected service web-app, got %s", s0.Service)
	}
	if s0.Resource != "/api/users" {
		t.Errorf("expected resource /api/users, got %s", s0.Resource)
	}
	if s0.Type != "web" {
		t.Errorf("expected type web, got %s", s0.Type)
	}
	if s0.SpanID != domain.SpanID(67890) {
		t.Errorf("expected span ID 67890, got %d", s0.SpanID)
	}
	if s0.ParentSpanID != 0 {
		t.Errorf("expected parent span ID 0, got %d", s0.ParentSpanID)
	}
	if s0.StartTimeUnixNano != 1700000000000000000 {
		t.Errorf("expected start 1700000000000000000, got %d", s0.StartTimeUnixNano)
	}
	if s0.EndTimeUnixNano != 1700000000050000000 {
		t.Errorf("expected end 1700000000050000000, got %d", s0.EndTimeUnixNano)
	}
	if s0.Kind != domain.SpanKindServer {
		t.Errorf("expected SpanKindServer for web type, got %d", s0.Kind)
	}
	if s0.Status.Code != domain.StatusCodeUnset {
		t.Errorf("expected StatusCodeUnset for error=0, got %d", s0.Status.Code)
	}

	s1 := tr.Spans[1]
	if s1.Name != "sql.query" {
		t.Errorf("expected name sql.query, got %s", s1.Name)
	}
	if s1.ParentSpanID != domain.SpanID(67890) {
		t.Errorf("expected parent 67890, got %d", s1.ParentSpanID)
	}
}

func TestDecodeV04_ErrorSpan(t *testing.T) {
	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name":      "http.request",
				"service":   "web-app",
				"resource":  "/api/fail",
				"type":      "web",
				"trace_id":  uint64(111),
				"span_id":   uint64(222),
				"parent_id": uint64(0),
				"start":     int64(1000),
				"duration":  int64(500),
				"error":     int32(1),
				"meta": map[string]string{
					"error.msg": "something went wrong",
				},
				"metrics": map[string]float64{},
			},
		},
	})

	traces, err := DecodeV04(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	s := traces[0].Spans[0]
	if s.Status.Code != domain.StatusCodeError {
		t.Errorf("expected StatusCodeError, got %d", s.Status.Code)
	}
	if s.Status.Message != "something went wrong" {
		t.Errorf("expected error message 'something went wrong', got %q", s.Status.Message)
	}
}

func TestDecodeV04_128BitTraceID(t *testing.T) {
	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name":      "op",
				"service":   "svc",
				"resource":  "res",
				"type":      "",
				"trace_id":  uint64(0xDEADBEEF),
				"span_id":   uint64(1),
				"parent_id": uint64(0),
				"start":     int64(1000),
				"duration":  int64(100),
				"error":     int32(0),
				"meta": map[string]string{
					"_dd.p.tid": "00000000aabbccdd",
				},
				"metrics": map[string]float64{},
			},
		},
	})

	traces, err := DecodeV04(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	tid := traces[0].Spans[0].TraceID
	if tid.High != 0x00000000aabbccdd {
		t.Errorf("expected High=0x00000000aabbccdd, got 0x%x", tid.High)
	}
	if tid.Low != 0xDEADBEEF {
		t.Errorf("expected Low=0xDEADBEEF, got 0x%x", tid.Low)
	}
}

func TestDecodeV04_SpanKindFromMeta(t *testing.T) {
	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name":      "grpc.call",
				"service":   "svc",
				"resource":  "/pkg.Svc/Method",
				"type":      "",
				"trace_id":  uint64(1),
				"span_id":   uint64(2),
				"parent_id": uint64(0),
				"start":     int64(1000),
				"duration":  int64(100),
				"error":     int32(0),
				"meta": map[string]string{
					"span.kind": "client",
				},
				"metrics": map[string]float64{},
			},
		},
	})

	traces, err := DecodeV04(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if traces[0].Spans[0].Kind != domain.SpanKindClient {
		t.Errorf("expected SpanKindClient, got %d", traces[0].Spans[0].Kind)
	}
}

func TestDecodeV04_EmptyTraces(t *testing.T) {
	payload := encodeV04Payload([][]map[string]any{})

	traces, err := DecodeV04(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(traces) != 0 {
		t.Errorf("expected 0 traces, got %d", len(traces))
	}
}

func TestDecodeV04_NilMetaMetrics(t *testing.T) {
	// Span with no meta or metrics keys at all
	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name":      "bare",
				"service":   "svc",
				"resource":  "res",
				"type":      "",
				"trace_id":  uint64(1),
				"span_id":   uint64(2),
				"parent_id": uint64(0),
				"start":     int64(1000),
				"duration":  int64(100),
				"error":     int32(0),
			},
		},
	})

	traces, err := DecodeV04(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	s := traces[0].Spans[0]
	if s.Attributes != nil && len(s.Attributes) > 0 {
		// Nil or empty is fine
	}
	if s.Name != "bare" {
		t.Errorf("expected name 'bare', got %s", s.Name)
	}
}

func TestDecodeV04_SkipsUnknownKeys(t *testing.T) {
	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name":        "op",
				"service":     "svc",
				"resource":    "res",
				"type":        "",
				"trace_id":    uint64(1),
				"span_id":     uint64(2),
				"parent_id":   uint64(0),
				"start":       int64(1000),
				"duration":    int64(100),
				"error":       int32(0),
				"future_key":  "future_value",
				"another_new": int64(42),
			},
		},
	})

	traces, err := DecodeV04(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error decoding with unknown keys: %v", err)
	}
	if len(traces) != 1 || len(traces[0].Spans) != 1 {
		t.Fatalf("expected 1 trace with 1 span")
	}
	if traces[0].Spans[0].Name != "op" {
		t.Errorf("expected name 'op', got %s", traces[0].Spans[0].Name)
	}
}

func TestDecodeV04_MultipleTraces(t *testing.T) {
	payload := encodeV04Payload([][]map[string]any{
		{
			{
				"name": "op1", "service": "svc", "resource": "r",
				"type": "", "trace_id": uint64(100), "span_id": uint64(1),
				"parent_id": uint64(0), "start": int64(1000), "duration": int64(100),
				"error": int32(0),
			},
		},
		{
			{
				"name": "op2", "service": "svc", "resource": "r",
				"type": "", "trace_id": uint64(200), "span_id": uint64(2),
				"parent_id": uint64(0), "start": int64(2000), "duration": int64(200),
				"error": int32(0),
			},
		},
	})

	traces, err := DecodeV04(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(traces) != 2 {
		t.Fatalf("expected 2 traces, got %d", len(traces))
	}
	if traces[0].TraceID.Low != 100 {
		t.Errorf("expected first trace ID low 100, got %d", traces[0].TraceID.Low)
	}
	if traces[1].TraceID.Low != 200 {
		t.Errorf("expected second trace ID low 200, got %d", traces[1].TraceID.Low)
	}
}
