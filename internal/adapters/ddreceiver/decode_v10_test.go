package ddreceiver

import (
	"bytes"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

// encodeV10Payload encodes a v1.0 TracerPayload with integer keys.
func encodeV10Payload(fields map[int]any) []byte {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	_ = enc.EncodeMapLen(len(fields))
	for k, v := range fields {
		_ = enc.EncodeInt(int64(k))
		_ = enc.Encode(v)
	}
	return buf.Bytes()
}

// encodeV10Chunk encodes a trace chunk with integer keys.
func encodeV10Chunk(fields map[int]any) []byte {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	_ = enc.EncodeMapLen(len(fields))
	for k, v := range fields {
		_ = enc.EncodeInt(int64(k))
		_ = enc.Encode(v)
	}
	return buf.Bytes()
}

// encodeSpanRaw encodes a single span as raw msgpack bytes for embedding in chunks.
func encodeSpanRaw(span map[string]any) []byte {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	_ = enc.EncodeMapLen(len(span))
	for k, v := range span {
		_ = enc.EncodeString(k)
		_ = enc.Encode(v)
	}
	return buf.Bytes()
}

// buildV10PayloadBytes builds a full v1.0 payload with proper nested msgpack encoding.
func buildV10PayloadBytes(t *testing.T, meta map[int]any, chunks []map[int]any) []byte {
	t.Helper()

	// Encode chunks array
	var chunksBuf bytes.Buffer
	chunkEnc := msgpack.NewEncoder(&chunksBuf)
	_ = chunkEnc.EncodeArrayLen(len(chunks))
	for _, chunk := range chunks {
		_ = chunkEnc.EncodeMapLen(len(chunk))
		for k, v := range chunk {
			_ = chunkEnc.EncodeInt(int64(k))
			switch val := v.(type) {
			case []map[string]any:
				// spans array
				_ = chunkEnc.EncodeArrayLen(len(val))
				for _, span := range val {
					_ = chunkEnc.EncodeMapLen(len(span))
					for sk, sv := range span {
						_ = chunkEnc.EncodeString(sk)
						_ = chunkEnc.Encode(sv)
					}
				}
			default:
				_ = chunkEnc.Encode(v)
			}
		}
	}

	// Now encode the full payload
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)

	totalKeys := len(meta) + 1 // +1 for chunks key (11)
	_ = enc.EncodeMapLen(totalKeys)

	for k, v := range meta {
		_ = enc.EncodeInt(int64(k))
		_ = enc.Encode(v)
	}

	// Write chunks key and raw bytes
	_ = enc.EncodeInt(11)
	buf.Write(chunksBuf.Bytes())

	return buf.Bytes()
}

func TestDecodeV10_FullPayload(t *testing.T) {
	payload := buildV10PayloadBytes(t,
		map[int]any{
			2: "container-123",
			3: "go",
			4: "1.22.0",
			5: "v2.7.1",
			6: "runtime-uuid",
			7: "production",
			8: "my-host",
			9: "1.0.0",
		},
		[]map[int]any{
			{
				1: []map[string]any{
					{
						"name": "http.request", "service": "web-app",
						"resource": "/api/users", "type": "web",
						"trace_id": uint64(12345), "span_id": uint64(67890),
						"parent_id": uint64(0), "start": int64(1700000000000000000),
						"duration": int64(50000000), "error": int32(0),
						"meta":    map[string]string{"http.method": "GET"},
						"metrics": map[string]float64{},
					},
				},
				2: int32(1),
				3: "synthetics",
			},
		},
	)

	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Check tracer metadata
	if batch.ContainerID != "container-123" {
		t.Errorf("expected container-123, got %s", batch.ContainerID)
	}
	if batch.TracerLanguage != "go" {
		t.Errorf("expected go, got %s", batch.TracerLanguage)
	}
	if batch.LanguageVersion != "1.22.0" {
		t.Errorf("expected 1.22.0, got %s", batch.LanguageVersion)
	}
	if batch.TracerVersion != "v2.7.1" {
		t.Errorf("expected v2.7.1, got %s", batch.TracerVersion)
	}
	if batch.RuntimeID != "runtime-uuid" {
		t.Errorf("expected runtime-uuid, got %s", batch.RuntimeID)
	}
	if batch.Env != "production" {
		t.Errorf("expected production, got %s", batch.Env)
	}
	if batch.Hostname != "my-host" {
		t.Errorf("expected my-host, got %s", batch.Hostname)
	}
	if batch.AppVersion != "1.0.0" {
		t.Errorf("expected 1.0.0, got %s", batch.AppVersion)
	}

	// Check traces
	if len(batch.Traces) != 1 {
		t.Fatalf("expected 1 trace, got %d", len(batch.Traces))
	}
	tr := batch.Traces[0]
	if tr.Priority != 1 {
		t.Errorf("expected priority 1, got %d", tr.Priority)
	}
	if tr.Origin != "synthetics" {
		t.Errorf("expected origin 'synthetics', got %s", tr.Origin)
	}
	if len(tr.Spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(tr.Spans))
	}
	if tr.Spans[0].Name != "http.request" {
		t.Errorf("expected span name http.request, got %s", tr.Spans[0].Name)
	}
}

func TestDecodeV10_MissingOptionalFields(t *testing.T) {
	// Minimal payload: only language and one chunk with a span
	payload := buildV10PayloadBytes(t,
		map[int]any{
			3: "go",
		},
		[]map[int]any{
			{
				1: []map[string]any{
					{
						"name": "op", "service": "svc", "resource": "r",
						"type": "", "trace_id": uint64(1), "span_id": uint64(2),
						"parent_id": uint64(0), "start": int64(1000),
						"duration": int64(100), "error": int32(0),
					},
				},
			},
		},
	)

	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if batch.TracerLanguage != "go" {
		t.Errorf("expected go, got %s", batch.TracerLanguage)
	}
	if batch.ContainerID != "" {
		t.Errorf("expected empty container ID, got %s", batch.ContainerID)
	}
	if len(batch.Traces) != 1 {
		t.Fatalf("expected 1 trace, got %d", len(batch.Traces))
	}
	if batch.Traces[0].Priority != 0 {
		t.Errorf("expected default priority 0, got %d", batch.Traces[0].Priority)
	}
}

func TestDecodeV10_MultipleChunks(t *testing.T) {
	payload := buildV10PayloadBytes(t,
		map[int]any{
			3: "go",
		},
		[]map[int]any{
			{
				1: []map[string]any{
					{
						"name": "op1", "service": "svc", "resource": "r",
						"type": "", "trace_id": uint64(100), "span_id": uint64(1),
						"parent_id": uint64(0), "start": int64(1000),
						"duration": int64(100), "error": int32(0),
					},
				},
				2: int32(1),
			},
			{
				1: []map[string]any{
					{
						"name": "op2", "service": "svc", "resource": "r",
						"type": "", "trace_id": uint64(200), "span_id": uint64(2),
						"parent_id": uint64(0), "start": int64(2000),
						"duration": int64(200), "error": int32(0),
					},
				},
				2: int32(2),
			},
		},
	)

	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(batch.Traces) != 2 {
		t.Fatalf("expected 2 traces, got %d", len(batch.Traces))
	}
	if batch.Traces[0].TraceID.Low != 100 {
		t.Errorf("expected first trace ID low 100, got %d", batch.Traces[0].TraceID.Low)
	}
	if batch.Traces[1].TraceID.Low != 200 {
		t.Errorf("expected second trace ID low 200, got %d", batch.Traces[1].TraceID.Low)
	}
	if batch.Traces[1].Priority != 2 {
		t.Errorf("expected second chunk priority 2, got %d", batch.Traces[1].Priority)
	}
}
