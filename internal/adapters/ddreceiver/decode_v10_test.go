package ddreceiver

import (
	"bytes"
	"encoding/binary"
	"testing"

	"prism/internal/domain"

	"github.com/vmihailenco/msgpack/v5"
)

// ----------------------------------------------------------------------------
// Test helpers that emit v1.0 TracerPayload msgpack using the actual
// streaming-string wire format (inline strings only — no index references
// by default; use testV10Ref for an explicit index reference).
// ----------------------------------------------------------------------------

// testV10Ref is a uint32 index into the shared string table.
// Encoding it as a uint32 in a streaming-string slot produces a back-reference.
type testV10Ref uint32

type testV10AnyValue struct {
	Type  int
	Str   string
	Bool  bool
	Float float64
	Int   int64
	Bytes []byte
}

type testV10Span struct {
	Service    string
	Name       string
	Resource   string
	SpanID     uint64
	ParentID   uint64
	Start      int64
	Duration   int64
	Error      bool
	Attributes map[string]testV10AnyValue
	Type       string
	Env        string
	Version    string
	Component  string
	Kind       uint32 // 0 = omit, 1..5 = internal/server/client/producer/consumer
}

type testV10Chunk struct {
	Priority      int32
	HasPriority   bool
	Origin        string
	HasOrigin     bool
	Spans         []testV10Span
	TraceIDHigh   uint64
	TraceIDLow    uint64
	HasTraceID    bool
}

type testV10Payload struct {
	ContainerID     string
	LanguageName    string
	LanguageVersion string
	TracerVersion   string
	RuntimeID       string
	Env             string
	Hostname        string
	AppVersion      string
	Chunks          []testV10Chunk
	// StringTable: optional pre-populated strings (field 1 on the wire).
	StringTable []string
}

// encodeV10 encodes a testV10Payload as a proper v1.0 msgpack payload.
func encodeV10(t *testing.T, in testV10Payload) []byte {
	p := &in
	t.Helper()

	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)

	// Count non-empty top-level fields.
	fieldCount := 0
	if len(p.StringTable) > 0 {
		fieldCount++
	}
	if p.ContainerID != "" {
		fieldCount++
	}
	if p.LanguageName != "" {
		fieldCount++
	}
	if p.LanguageVersion != "" {
		fieldCount++
	}
	if p.TracerVersion != "" {
		fieldCount++
	}
	if p.RuntimeID != "" {
		fieldCount++
	}
	if p.Env != "" {
		fieldCount++
	}
	if p.Hostname != "" {
		fieldCount++
	}
	if p.AppVersion != "" {
		fieldCount++
	}
	if len(p.Chunks) > 0 {
		fieldCount++
	}

	if err := enc.EncodeMapLen(fieldCount); err != nil {
		t.Fatalf("encode map len: %v", err)
	}

	if len(p.StringTable) > 0 {
		mustEncodeUint32(t, enc, v10KeyStrings)
		mustEncodeArrayLen(t, enc, len(p.StringTable))
		for _, s := range p.StringTable {
			mustEncodeString(t, enc, s)
		}
	}
	if p.ContainerID != "" {
		encodeV10Field(t, enc, v10KeyContainerID, p.ContainerID)
	}
	if p.LanguageName != "" {
		encodeV10Field(t, enc, v10KeyLanguageName, p.LanguageName)
	}
	if p.LanguageVersion != "" {
		encodeV10Field(t, enc, v10KeyLanguageVersion, p.LanguageVersion)
	}
	if p.TracerVersion != "" {
		encodeV10Field(t, enc, v10KeyTracerVersion, p.TracerVersion)
	}
	if p.RuntimeID != "" {
		encodeV10Field(t, enc, v10KeyRuntimeID, p.RuntimeID)
	}
	if p.Env != "" {
		encodeV10Field(t, enc, v10KeyEnv, p.Env)
	}
	if p.Hostname != "" {
		encodeV10Field(t, enc, v10KeyHostname, p.Hostname)
	}
	if p.AppVersion != "" {
		encodeV10Field(t, enc, v10KeyAppVersion, p.AppVersion)
	}
	if len(p.Chunks) > 0 {
		mustEncodeUint32(t, enc, v10KeyChunks)
		encodeV10Chunks(t, enc, p.Chunks)
	}

	return buf.Bytes()
}

func encodeV10Field(t *testing.T, enc *msgpack.Encoder, key uint32, value any) {
	t.Helper()
	mustEncodeUint32(t, enc, key)
	switch v := value.(type) {
	case string:
		mustEncodeString(t, enc, v)
	case testV10Ref:
		mustEncodeUint32(t, enc, uint32(v))
	default:
		t.Fatalf("unsupported test field value type %T", value)
	}
}

func encodeV10Chunks(t *testing.T, enc *msgpack.Encoder, chunks []testV10Chunk) {
	t.Helper()
	mustEncodeArrayLen(t, enc, len(chunks))
	for _, c := range chunks {
		// Count chunk fields that are populated.
		fields := 1 // spans (always present for tests)
		if c.HasPriority {
			fields++
		}
		if c.HasOrigin {
			fields++
		}
		if c.HasTraceID {
			fields++
		}
		mustEncodeMapLen(t, enc, fields)

		if c.HasPriority {
			mustEncodeUint32(t, enc, v10ChunkKeyPriority)
			if err := enc.EncodeInt32(c.Priority); err != nil {
				t.Fatalf("encode priority: %v", err)
			}
		}
		if c.HasOrigin {
			mustEncodeUint32(t, enc, v10ChunkKeyOrigin)
			mustEncodeString(t, enc, c.Origin)
		}
		mustEncodeUint32(t, enc, v10ChunkKeySpans)
		encodeV10Spans(t, enc, c.Spans)
		if c.HasTraceID {
			mustEncodeUint32(t, enc, v10ChunkKeyTraceID)
			var tid [16]byte
			binary.BigEndian.PutUint64(tid[:8], c.TraceIDHigh)
			binary.BigEndian.PutUint64(tid[8:], c.TraceIDLow)
			if err := enc.EncodeBytes(tid[:]); err != nil {
				t.Fatalf("encode traceID: %v", err)
			}
		}
	}
}

func encodeV10Spans(t *testing.T, enc *msgpack.Encoder, spans []testV10Span) {
	t.Helper()
	mustEncodeArrayLen(t, enc, len(spans))
	for i := range spans {
		s := &spans[i]
		// 9 core fields; optional fields conditionally included.
		// service, name, resource, spanID, parentID, start, duration, error, attrs = 9
		fields := 9
		if s.Type != "" {
			fields++
		}
		if s.Env != "" {
			fields++
		}
		if s.Version != "" {
			fields++
		}
		if s.Component != "" {
			fields++
		}
		if s.Kind != 0 {
			fields++
		}
		mustEncodeMapLen(t, enc, fields)

		encodeV10SpanField(t, enc, v10SpanKeyService, s.Service)
		encodeV10SpanField(t, enc, v10SpanKeyName, s.Name)
		encodeV10SpanField(t, enc, v10SpanKeyResource, s.Resource)

		mustEncodeUint32(t, enc, v10SpanKeySpanID)
		if err := enc.EncodeUint64(s.SpanID); err != nil {
			t.Fatalf("encode spanID: %v", err)
		}
		mustEncodeUint32(t, enc, v10SpanKeyParentID)
		if err := enc.EncodeUint64(s.ParentID); err != nil {
			t.Fatalf("encode parentID: %v", err)
		}
		mustEncodeUint32(t, enc, v10SpanKeyStart)
		if err := enc.EncodeInt64(s.Start); err != nil {
			t.Fatalf("encode start: %v", err)
		}
		mustEncodeUint32(t, enc, v10SpanKeyDuration)
		if err := enc.EncodeInt64(s.Duration); err != nil {
			t.Fatalf("encode duration: %v", err)
		}
		mustEncodeUint32(t, enc, v10SpanKeyError)
		if err := enc.EncodeBool(s.Error); err != nil {
			t.Fatalf("encode error: %v", err)
		}

		mustEncodeUint32(t, enc, v10SpanKeyAttrs)
		encodeV10AttrsArray(t, enc, s.Attributes)

		if s.Type != "" {
			encodeV10SpanField(t, enc, v10SpanKeyType, s.Type)
		}
		if s.Env != "" {
			encodeV10SpanField(t, enc, v10SpanKeyEnv, s.Env)
		}
		if s.Version != "" {
			encodeV10SpanField(t, enc, v10SpanKeyVersion, s.Version)
		}
		if s.Component != "" {
			encodeV10SpanField(t, enc, v10SpanKeyComponent, s.Component)
		}
		if s.Kind != 0 {
			mustEncodeUint32(t, enc, v10SpanKeyKind)
			if err := enc.EncodeUint32(s.Kind); err != nil {
				t.Fatalf("encode kind: %v", err)
			}
		}
	}
}

func encodeV10SpanField(t *testing.T, enc *msgpack.Encoder, key uint32, value string) {
	t.Helper()
	mustEncodeUint32(t, enc, key)
	mustEncodeString(t, enc, value)
}

func encodeV10AttrsArray(t *testing.T, enc *msgpack.Encoder, attrs map[string]testV10AnyValue) {
	t.Helper()
	mustEncodeArrayLen(t, enc, len(attrs)*3)
	for k, v := range attrs {
		mustEncodeString(t, enc, k)
		if err := enc.EncodeInt32(int32(v.Type)); err != nil {
			t.Fatalf("encode attr type: %v", err)
		}
		switch v.Type {
		case v10TypeString:
			mustEncodeString(t, enc, v.Str)
		case v10TypeBool:
			if err := enc.EncodeBool(v.Bool); err != nil {
				t.Fatalf("encode attr bool: %v", err)
			}
		case v10TypeFloat:
			if err := enc.EncodeFloat64(v.Float); err != nil {
				t.Fatalf("encode attr float: %v", err)
			}
		case v10TypeInt:
			if err := enc.EncodeInt64(v.Int); err != nil {
				t.Fatalf("encode attr int: %v", err)
			}
		case v10TypeBytes:
			if err := enc.EncodeBytes(v.Bytes); err != nil {
				t.Fatalf("encode attr bytes: %v", err)
			}
		default:
			t.Fatalf("unsupported attr type %d", v.Type)
		}
	}
}

func mustEncodeUint32(t *testing.T, enc *msgpack.Encoder, v uint32) {
	t.Helper()
	if err := enc.EncodeUint32(v); err != nil {
		t.Fatalf("encode uint32: %v", err)
	}
}

func mustEncodeString(t *testing.T, enc *msgpack.Encoder, s string) {
	t.Helper()
	if err := enc.EncodeString(s); err != nil {
		t.Fatalf("encode string: %v", err)
	}
}

func mustEncodeArrayLen(t *testing.T, enc *msgpack.Encoder, n int) {
	t.Helper()
	if err := enc.EncodeArrayLen(n); err != nil {
		t.Fatalf("encode array len: %v", err)
	}
}

func mustEncodeMapLen(t *testing.T, enc *msgpack.Encoder, n int) {
	t.Helper()
	if err := enc.EncodeMapLen(n); err != nil {
		t.Fatalf("encode map len: %v", err)
	}
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------

func TestDecodeV10_FullPayload(t *testing.T) {
	payload := encodeV10(t, testV10Payload{
		ContainerID:     "container-123",
		LanguageName:    "go",
		LanguageVersion: "1.22.0",
		TracerVersion:   "v2.7.1",
		RuntimeID:       "runtime-uuid",
		Env:             "production",
		Hostname:        "my-host",
		AppVersion:      "1.0.0",
		Chunks: []testV10Chunk{
			{
				HasPriority: true, Priority: 1,
				HasOrigin: true, Origin: "synthetics",
				HasTraceID: true, TraceIDHigh: 0, TraceIDLow: 12345,
				Spans: []testV10Span{
					{
						Service:  "web-app",
						Name:     "http.request",
						Resource: "/api/users",
						Type:     "web",
						SpanID:   67890,
						ParentID: 0,
						Start:    1700000000000000000,
						Duration: 50000000,
						Attributes: map[string]testV10AnyValue{
							"http.method": {Type: v10TypeString, Str: "GET"},
						},
					},
				},
			},
		},
	})

	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if batch.ContainerID != "container-123" {
		t.Errorf("ContainerID = %q", batch.ContainerID)
	}
	if batch.TracerLanguage != "go" {
		t.Errorf("TracerLanguage = %q", batch.TracerLanguage)
	}
	if batch.LanguageVersion != "1.22.0" {
		t.Errorf("LanguageVersion = %q", batch.LanguageVersion)
	}
	if batch.TracerVersion != "v2.7.1" {
		t.Errorf("TracerVersion = %q", batch.TracerVersion)
	}
	if batch.RuntimeID != "runtime-uuid" {
		t.Errorf("RuntimeID = %q", batch.RuntimeID)
	}
	if batch.Env != "production" {
		t.Errorf("Env = %q", batch.Env)
	}
	if batch.Hostname != "my-host" {
		t.Errorf("Hostname = %q", batch.Hostname)
	}
	if batch.AppVersion != "1.0.0" {
		t.Errorf("AppVersion = %q", batch.AppVersion)
	}

	if len(batch.Traces) != 1 {
		t.Fatalf("len(Traces) = %d, want 1", len(batch.Traces))
	}
	tr := batch.Traces[0]
	if tr.Priority != 1 {
		t.Errorf("Priority = %d, want 1", tr.Priority)
	}
	if tr.Origin != "synthetics" {
		t.Errorf("Origin = %q", tr.Origin)
	}
	if tr.TraceID.Low != 12345 {
		t.Errorf("TraceID.Low = %d, want 12345", tr.TraceID.Low)
	}
	if len(tr.Spans) != 1 {
		t.Fatalf("len(Spans) = %d, want 1", len(tr.Spans))
	}
	s := tr.Spans[0]
	if s.Name != "http.request" {
		t.Errorf("Name = %q", s.Name)
	}
	if s.Service != "web-app" {
		t.Errorf("Service = %q", s.Service)
	}
	if s.Resource != "/api/users" {
		t.Errorf("Resource = %q", s.Resource)
	}
	if s.Attributes["http.method"] != "GET" {
		t.Errorf("Attributes[http.method] = %q", s.Attributes["http.method"])
	}
	if s.TraceID.Low != 12345 {
		t.Errorf("span.TraceID.Low = %d, want 12345 (back-filled from chunk)", s.TraceID.Low)
	}
}

func TestDecodeV10_MinimalPayload(t *testing.T) {
	payload := encodeV10(t, testV10Payload{
		LanguageName: "go",
		Chunks: []testV10Chunk{
			{
				Spans: []testV10Span{
					{
						Service:  "svc",
						Name:     "op",
						Resource: "r",
						SpanID:   2,
						Start:    1000,
						Duration: 100,
					},
				},
			},
		},
	})

	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if batch.TracerLanguage != "go" {
		t.Errorf("TracerLanguage = %q", batch.TracerLanguage)
	}
	if batch.ContainerID != "" {
		t.Errorf("ContainerID = %q, want empty", batch.ContainerID)
	}
	if len(batch.Traces) != 1 || len(batch.Traces[0].Spans) != 1 {
		t.Fatalf("got %d traces, want 1 with 1 span", len(batch.Traces))
	}
	if batch.Traces[0].Priority != 0 {
		t.Errorf("Priority = %d, want 0", batch.Traces[0].Priority)
	}
}

func TestDecodeV10_MultipleChunks(t *testing.T) {
	payload := encodeV10(t, testV10Payload{
		LanguageName: "go",
		Chunks: []testV10Chunk{
			{
				HasPriority: true, Priority: 1,
				HasTraceID: true, TraceIDLow: 100,
				Spans: []testV10Span{
					{Service: "svc", Name: "op1", Resource: "r", SpanID: 1, Start: 1000, Duration: 100},
				},
			},
			{
				HasPriority: true, Priority: 2,
				HasTraceID: true, TraceIDLow: 200,
				Spans: []testV10Span{
					{Service: "svc", Name: "op2", Resource: "r", SpanID: 2, Start: 2000, Duration: 200},
				},
			},
		},
	})

	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(batch.Traces) != 2 {
		t.Fatalf("len(Traces) = %d, want 2", len(batch.Traces))
	}
	if batch.Traces[0].TraceID.Low != 100 {
		t.Errorf("Traces[0].TraceID.Low = %d, want 100", batch.Traces[0].TraceID.Low)
	}
	if batch.Traces[1].TraceID.Low != 200 {
		t.Errorf("Traces[1].TraceID.Low = %d, want 200", batch.Traces[1].TraceID.Low)
	}
	if batch.Traces[1].Priority != 2 {
		t.Errorf("Traces[1].Priority = %d, want 2", batch.Traces[1].Priority)
	}
}

// TestDecodeV10_StringTableFieldFirst verifies we honor an explicit
// pre-populated string table (field 1) even though dd-trace-go's client
// encoder doesn't emit one — datadog-agent may re-encode with one.
func TestDecodeV10_StringTableFieldFirst(t *testing.T) {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	// Map with strings table (1) and chunks (11).
	mustEncodeMapLen(t, enc, 2)
	mustEncodeUint32(t, enc, v10KeyStrings)
	mustEncodeArrayLen(t, enc, 3)
	mustEncodeString(t, enc, "svc")
	mustEncodeString(t, enc, "op")
	mustEncodeString(t, enc, "r")

	mustEncodeUint32(t, enc, v10KeyChunks)
	mustEncodeArrayLen(t, enc, 1)
	mustEncodeMapLen(t, enc, 1)
	mustEncodeUint32(t, enc, v10ChunkKeySpans)
	mustEncodeArrayLen(t, enc, 1)

	// Span references strings by index: service=1(svc), name=2(op), resource=3(r).
	mustEncodeMapLen(t, enc, 9)
	mustEncodeUint32(t, enc, v10SpanKeyService)
	mustEncodeUint32(t, enc, 1)
	mustEncodeUint32(t, enc, v10SpanKeyName)
	mustEncodeUint32(t, enc, 2)
	mustEncodeUint32(t, enc, v10SpanKeyResource)
	mustEncodeUint32(t, enc, 3)
	mustEncodeUint32(t, enc, v10SpanKeySpanID)
	_ = enc.EncodeUint64(42)
	mustEncodeUint32(t, enc, v10SpanKeyParentID)
	_ = enc.EncodeUint64(0)
	mustEncodeUint32(t, enc, v10SpanKeyStart)
	_ = enc.EncodeInt64(1000)
	mustEncodeUint32(t, enc, v10SpanKeyDuration)
	_ = enc.EncodeInt64(100)
	mustEncodeUint32(t, enc, v10SpanKeyError)
	_ = enc.EncodeBool(false)
	mustEncodeUint32(t, enc, v10SpanKeyAttrs)
	mustEncodeArrayLen(t, enc, 0)

	batch, err := DecodeV10(&buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(batch.Traces) != 1 || len(batch.Traces[0].Spans) != 1 {
		t.Fatalf("expected 1 trace with 1 span, got %+v", batch)
	}
	s := batch.Traces[0].Spans[0]
	if s.Service != "svc" || s.Name != "op" || s.Resource != "r" {
		t.Errorf("index lookups failed: service=%q name=%q resource=%q", s.Service, s.Name, s.Resource)
	}
}

// TestDecodeV10_StreamingIndexReference verifies that a string emitted inline
// once (first occurrence) and then referenced by uint32 index (second
// occurrence) is correctly resolved.
func TestDecodeV10_StreamingIndexReference(t *testing.T) {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)

	mustEncodeMapLen(t, enc, 2)

	// Language name (field 3) — emit "go" inline (goes to table index 1).
	mustEncodeUint32(t, enc, v10KeyLanguageName)
	mustEncodeString(t, enc, "go")

	// Chunks with a span whose service is emitted inline ("svc" → index 2),
	// and whose name references the previous inline string "go" by index 1.
	mustEncodeUint32(t, enc, v10KeyChunks)
	mustEncodeArrayLen(t, enc, 1)
	mustEncodeMapLen(t, enc, 1)
	mustEncodeUint32(t, enc, v10ChunkKeySpans)
	mustEncodeArrayLen(t, enc, 1)

	mustEncodeMapLen(t, enc, 9)
	mustEncodeUint32(t, enc, v10SpanKeyService)
	mustEncodeString(t, enc, "svc")
	mustEncodeUint32(t, enc, v10SpanKeyName)
	mustEncodeUint32(t, enc, 1) // index reference to "go"
	mustEncodeUint32(t, enc, v10SpanKeyResource)
	mustEncodeUint32(t, enc, 2) // index reference to "svc"
	mustEncodeUint32(t, enc, v10SpanKeySpanID)
	_ = enc.EncodeUint64(1)
	mustEncodeUint32(t, enc, v10SpanKeyParentID)
	_ = enc.EncodeUint64(0)
	mustEncodeUint32(t, enc, v10SpanKeyStart)
	_ = enc.EncodeInt64(1)
	mustEncodeUint32(t, enc, v10SpanKeyDuration)
	_ = enc.EncodeInt64(1)
	mustEncodeUint32(t, enc, v10SpanKeyError)
	_ = enc.EncodeBool(false)
	mustEncodeUint32(t, enc, v10SpanKeyAttrs)
	mustEncodeArrayLen(t, enc, 0)

	batch, err := DecodeV10(&buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s := batch.Traces[0].Spans[0]
	if s.Service != "svc" {
		t.Errorf("Service = %q, want svc", s.Service)
	}
	if s.Name != "go" {
		t.Errorf("Name = %q, want go (via index reference)", s.Name)
	}
	if s.Resource != "svc" {
		t.Errorf("Resource = %q, want svc (via index reference)", s.Resource)
	}
}

func TestDecodeV10_SpanAttributesTypedValues(t *testing.T) {
	payload := encodeV10(t, testV10Payload{
		LanguageName: "go",
		Chunks: []testV10Chunk{
			{
				Spans: []testV10Span{
					{
						Service: "svc", Name: "op", Resource: "r",
						SpanID: 1, Start: 1, Duration: 1,
						Attributes: map[string]testV10AnyValue{
							"str.key":   {Type: v10TypeString, Str: "hello"},
							"bool.key":  {Type: v10TypeBool, Bool: true},
							"int.key":   {Type: v10TypeInt, Int: 42},
							"float.key": {Type: v10TypeFloat, Float: 3.14},
						},
					},
				},
			},
		},
	})
	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s := batch.Traces[0].Spans[0]
	if s.Attributes["str.key"] != "hello" {
		t.Errorf("string attr = %q", s.Attributes["str.key"])
	}
	if s.Attributes["bool.key"] != "true" {
		t.Errorf("bool attr = %q", s.Attributes["bool.key"])
	}
	if got := s.NumericAttributes["int.key"]; got != 42 {
		t.Errorf("int attr = %v", got)
	}
	if got := s.NumericAttributes["float.key"]; got != 3.14 {
		t.Errorf("float attr = %v", got)
	}
}

func TestDecodeV10_ErrorFlagAndSpanKind(t *testing.T) {
	payload := encodeV10(t, testV10Payload{
		LanguageName: "go",
		Chunks: []testV10Chunk{
			{
				Spans: []testV10Span{
					{
						Service: "svc", Name: "op", Resource: "r",
						SpanID: 1, Start: 1, Duration: 1,
						Error: true,
						Kind:  v10SpanKindServer,
						Attributes: map[string]testV10AnyValue{
							domain.DDMetaErrorMsg: {Type: v10TypeString, Str: "boom"},
						},
					},
				},
			},
		},
	})
	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s := batch.Traces[0].Spans[0]
	if s.Status.Code != domain.StatusCodeError {
		t.Errorf("Status.Code = %v, want Error", s.Status.Code)
	}
	if s.Status.Message != "boom" {
		t.Errorf("Status.Message = %q", s.Status.Message)
	}
	if s.Kind != domain.SpanKindServer {
		t.Errorf("Kind = %v, want Server", s.Kind)
	}
}

func TestDecodeV10_DedicatedFieldsPromotedToAttributes(t *testing.T) {
	payload := encodeV10(t, testV10Payload{
		LanguageName: "go",
		Chunks: []testV10Chunk{
			{
				Spans: []testV10Span{
					{
						Service: "svc", Name: "op", Resource: "r",
						SpanID: 1, Start: 1, Duration: 1,
						Env:       "staging",
						Version:   "1.2.3",
						Component: "net/http",
					},
				},
			},
		},
	})
	batch, err := DecodeV10(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s := batch.Traces[0].Spans[0]
	if s.Attributes[domain.DDMetaEnv] != "staging" {
		t.Errorf("env attr = %q", s.Attributes[domain.DDMetaEnv])
	}
	if s.Attributes[domain.DDMetaVersion] != "1.2.3" {
		t.Errorf("version attr = %q", s.Attributes[domain.DDMetaVersion])
	}
	if s.Attributes[domain.DDMetaComponent] != "net/http" {
		t.Errorf("component attr = %q", s.Attributes[domain.DDMetaComponent])
	}
}
