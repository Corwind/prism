package otlp

import (
	"testing"

	"prism/internal/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestTraceIDToBytes_128Bit(t *testing.T) {
	tid := domain.TraceID{High: 0x0102030405060708, Low: 0x090a0b0c0d0e0f10}
	got := traceIDToBytes(tid)

	if len(got) != 16 {
		t.Fatalf("expected 16 bytes, got %d", len(got))
	}

	wantHigh := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	wantLow := []byte{0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}

	for i := 0; i < 8; i++ {
		if got[i] != wantHigh[i] {
			t.Errorf("high byte[%d] = %#02x, want %#02x", i, got[i], wantHigh[i])
		}
	}
	for i := 0; i < 8; i++ {
		if got[8+i] != wantLow[i] {
			t.Errorf("low byte[%d] = %#02x, want %#02x", i, got[8+i], wantLow[i])
		}
	}
}

func TestTraceIDToBytes_64BitOnly(t *testing.T) {
	tid := domain.TraceID{High: 0, Low: 0xdeadbeefcafebabe}
	got := traceIDToBytes(tid)

	if len(got) != 16 {
		t.Fatalf("expected 16 bytes, got %d", len(got))
	}

	for i := 0; i < 8; i++ {
		if got[i] != 0 {
			t.Errorf("high byte[%d] = %#02x, want 0x00", i, got[i])
		}
	}

	wantLow := []byte{0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe}
	for i := 0; i < 8; i++ {
		if got[8+i] != wantLow[i] {
			t.Errorf("low byte[%d] = %#02x, want %#02x", i, got[8+i], wantLow[i])
		}
	}
}

func TestSpanIDToBytes(t *testing.T) {
	sid := domain.SpanID(0x0102030405060708)
	got := spanIDToBytes(sid)

	if len(got) != 8 {
		t.Fatalf("expected 8 bytes, got %d", len(got))
	}

	want := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	for i := 0; i < 8; i++ {
		if got[i] != want[i] {
			t.Errorf("byte[%d] = %#02x, want %#02x", i, got[i], want[i])
		}
	}
}

func TestZeroParentSpanID(t *testing.T) {
	span := domain.Span{
		TraceID:           domain.TraceID{Low: 1},
		SpanID:            1,
		ParentSpanID:      0,
		Name:              "test",
		Service:           "svc",
		StartTimeUnixNano: 1000,
		EndTimeUnixNano:   2000,
	}

	batch := domain.TraceBatch{
		Traces: []domain.Trace{
			{TraceID: span.TraceID, Spans: []domain.Span{span}},
		},
	}

	td := ConvertBatch(batch)

	if len(td.ResourceSpans) == 0 {
		t.Fatal("expected at least one ResourceSpans")
	}
	otlpSpan := td.ResourceSpans[0].ScopeSpans[0].Spans[0]
	if len(otlpSpan.ParentSpanId) != 0 {
		t.Errorf("expected empty ParentSpanId for zero parent, got %v", otlpSpan.ParentSpanId)
	}
}

func TestNonZeroParentSpanID(t *testing.T) {
	span := domain.Span{
		TraceID:           domain.TraceID{Low: 1},
		SpanID:            1,
		ParentSpanID:      0x0102030405060708,
		Name:              "test",
		Service:           "svc",
		StartTimeUnixNano: 1000,
		EndTimeUnixNano:   2000,
	}

	batch := domain.TraceBatch{
		Traces: []domain.Trace{
			{TraceID: span.TraceID, Spans: []domain.Span{span}},
		},
	}

	td := ConvertBatch(batch)
	otlpSpan := td.ResourceSpans[0].ScopeSpans[0].Spans[0]

	if len(otlpSpan.ParentSpanId) != 8 {
		t.Fatalf("expected 8-byte ParentSpanId, got %d bytes", len(otlpSpan.ParentSpanId))
	}

	want := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	for i := 0; i < 8; i++ {
		if otlpSpan.ParentSpanId[i] != want[i] {
			t.Errorf("ParentSpanId byte[%d] = %#02x, want %#02x", i, otlpSpan.ParentSpanId[i], want[i])
		}
	}
}

func TestAttributeMapping(t *testing.T) {
	span := domain.Span{
		TraceID:  domain.TraceID{Low: 1},
		SpanID:   1,
		Name:     "test",
		Service:  "svc",
		Resource: "GET /api",
		Type:     "web",
		Attributes: map[string]string{
			"http.method": "GET",
			"http.url":    "http://example.com/api",
			"custom.tag":  "value",
			"_dd.p.tid":   "662d65a500000000",
			"span.kind":   "server",
		},
		NumericAttributes: map[string]float64{
			"http.status_code":      200,
			"_sampling_priority_v1": 1,
			"_top_level":            1,
		},
		StartTimeUnixNano: 1000,
		EndTimeUnixNano:   2000,
	}

	batch := domain.TraceBatch{
		Traces: []domain.Trace{
			{TraceID: span.TraceID, Spans: []domain.Span{span}},
		},
	}

	td := ConvertBatch(batch)
	otlpSpan := td.ResourceSpans[0].ScopeSpans[0].Spans[0]

	attrs := make(map[string]*commonpb.AnyValue)
	for _, kv := range otlpSpan.Attributes {
		attrs[kv.Key] = kv.Value
	}

	assertStringAttr(t, attrs, "http.method", "GET")
	assertStringAttr(t, attrs, "http.url", "http://example.com/api")
	assertStringAttr(t, attrs, "custom.tag", "value")
	assertStringAttr(t, attrs, "dd.resource", "GET /api")
	assertStringAttr(t, attrs, "dd.type", "web")
	assertDoubleAttr(t, attrs, "http.status_code", 200)

	for _, excluded := range []string{"_dd.p.tid", "span.kind", "_sampling_priority_v1", "_top_level"} {
		if _, ok := attrs[excluded]; ok {
			t.Errorf("expected internal DD key %q to be excluded from attributes", excluded)
		}
	}
}

func TestSpanKindMapping(t *testing.T) {
	tests := []struct {
		domain domain.SpanKind
		want   tracepb.Span_SpanKind
	}{
		{domain.SpanKindUnspecified, tracepb.Span_SPAN_KIND_UNSPECIFIED},
		{domain.SpanKindInternal, tracepb.Span_SPAN_KIND_INTERNAL},
		{domain.SpanKindServer, tracepb.Span_SPAN_KIND_SERVER},
		{domain.SpanKindClient, tracepb.Span_SPAN_KIND_CLIENT},
		{domain.SpanKindProducer, tracepb.Span_SPAN_KIND_PRODUCER},
		{domain.SpanKindConsumer, tracepb.Span_SPAN_KIND_CONSUMER},
	}

	for _, tt := range tests {
		got := convertSpanKind(tt.domain)
		if got != tt.want {
			t.Errorf("convertSpanKind(%d) = %v, want %v", tt.domain, got, tt.want)
		}
	}
}

func TestStatusCodeMapping(t *testing.T) {
	t.Run("unset", func(t *testing.T) {
		status := convertStatus(domain.SpanStatus{Code: domain.StatusCodeUnset})
		if status.Code != tracepb.Status_STATUS_CODE_UNSET {
			t.Errorf("expected UNSET, got %v", status.Code)
		}
	})

	t.Run("ok", func(t *testing.T) {
		status := convertStatus(domain.SpanStatus{Code: domain.StatusCodeOK})
		if status.Code != tracepb.Status_STATUS_CODE_OK {
			t.Errorf("expected OK, got %v", status.Code)
		}
	})

	t.Run("error with message", func(t *testing.T) {
		status := convertStatus(domain.SpanStatus{
			Code:    domain.StatusCodeError,
			Message: "something went wrong",
		})
		if status.Code != tracepb.Status_STATUS_CODE_ERROR {
			t.Errorf("expected ERROR, got %v", status.Code)
		}
		if status.Message != "something went wrong" {
			t.Errorf("expected message 'something went wrong', got %q", status.Message)
		}
	})
}

func TestResourceGrouping(t *testing.T) {
	span1 := domain.Span{TraceID: domain.TraceID{Low: 1}, SpanID: 1, Name: "op1", Service: "service-a", StartTimeUnixNano: 1000, EndTimeUnixNano: 2000}
	span2 := domain.Span{TraceID: domain.TraceID{Low: 1}, SpanID: 2, Name: "op2", Service: "service-b", StartTimeUnixNano: 1000, EndTimeUnixNano: 2000}
	span3 := domain.Span{TraceID: domain.TraceID{Low: 2}, SpanID: 3, Name: "op3", Service: "service-a", StartTimeUnixNano: 1000, EndTimeUnixNano: 2000}

	batch := domain.TraceBatch{
		Traces: []domain.Trace{
			{TraceID: domain.TraceID{Low: 1}, Spans: []domain.Span{span1, span2}},
			{TraceID: domain.TraceID{Low: 2}, Spans: []domain.Span{span3}},
		},
	}

	td := ConvertBatch(batch)

	if len(td.ResourceSpans) != 2 {
		t.Fatalf("expected 2 ResourceSpans, got %d", len(td.ResourceSpans))
	}

	serviceSpans := make(map[string]int)
	for _, rs := range td.ResourceSpans {
		svcName := ""
		for _, attr := range rs.Resource.Attributes {
			if attr.Key == "service.name" {
				svcName = attr.Value.GetStringValue()
			}
		}
		for _, ss := range rs.ScopeSpans {
			serviceSpans[svcName] += len(ss.Spans)
		}
	}

	if serviceSpans["service-a"] != 2 {
		t.Errorf("expected 2 spans for service-a, got %d", serviceSpans["service-a"])
	}
	if serviceSpans["service-b"] != 1 {
		t.Errorf("expected 1 span for service-b, got %d", serviceSpans["service-b"])
	}
}

func TestResourceAttributes(t *testing.T) {
	batch := domain.TraceBatch{
		Traces: []domain.Trace{
			{
				TraceID: domain.TraceID{Low: 1},
				Spans: []domain.Span{
					{TraceID: domain.TraceID{Low: 1}, SpanID: 1, Name: "test", Service: "my-service", StartTimeUnixNano: 1000, EndTimeUnixNano: 2000},
				},
			},
		},
		AppVersion:      "1.2.3",
		Env:             "production",
		Hostname:        "host-01",
		TracerLanguage:  "go",
		TracerVersion:   "1.60.0",
		ContainerID:     "abc123",
		LanguageVersion: "1.22.0",
	}

	td := ConvertBatch(batch)

	if len(td.ResourceSpans) != 1 {
		t.Fatalf("expected 1 ResourceSpans, got %d", len(td.ResourceSpans))
	}

	attrs := make(map[string]string)
	for _, kv := range td.ResourceSpans[0].Resource.Attributes {
		attrs[kv.Key] = kv.Value.GetStringValue()
	}

	expected := map[string]string{
		"service.name":            "my-service",
		"service.version":         "1.2.3",
		"deployment.environment":  "production",
		"host.name":               "host-01",
		"telemetry.sdk.name":      "dd-trace-go",
		"telemetry.sdk.language":  "go",
		"telemetry.sdk.version":   "1.60.0",
		"container.id":            "abc123",
		"process.runtime.version": "1.22.0",
	}

	for key, want := range expected {
		got, ok := attrs[key]
		if !ok {
			t.Errorf("missing resource attribute %q", key)
			continue
		}
		if got != want {
			t.Errorf("resource attribute %q = %q, want %q", key, got, want)
		}
	}
}

func TestEmptyBatch(t *testing.T) {
	td := ConvertBatch(domain.TraceBatch{})
	if td == nil {
		t.Fatal("expected non-nil TracesData")
	}
	if len(td.ResourceSpans) != 0 {
		t.Errorf("expected empty ResourceSpans, got %d", len(td.ResourceSpans))
	}
}

func TestEventsConversion(t *testing.T) {
	span := domain.Span{
		TraceID: domain.TraceID{Low: 1}, SpanID: 1, Name: "test", Service: "svc",
		StartTimeUnixNano: 1000, EndTimeUnixNano: 2000,
		Events: []domain.SpanEvent{
			{Name: "exception", TimeUnixNano: 1500, Attributes: map[string]string{"exception.type": "RuntimeError", "exception.message": "oops"}},
		},
	}

	td := ConvertBatch(domain.TraceBatch{Traces: []domain.Trace{{TraceID: span.TraceID, Spans: []domain.Span{span}}}})
	otlpSpan := td.ResourceSpans[0].ScopeSpans[0].Spans[0]

	if len(otlpSpan.Events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(otlpSpan.Events))
	}
	ev := otlpSpan.Events[0]
	if ev.Name != "exception" {
		t.Errorf("event name = %q, want %q", ev.Name, "exception")
	}
	if ev.TimeUnixNano != 1500 {
		t.Errorf("event time = %d, want 1500", ev.TimeUnixNano)
	}
}

func TestLinksConversion(t *testing.T) {
	span := domain.Span{
		TraceID: domain.TraceID{Low: 1}, SpanID: 1, Name: "test", Service: "svc",
		StartTimeUnixNano: 1000, EndTimeUnixNano: 2000,
		Links: []domain.SpanLink{
			{TraceID: domain.TraceID{High: 0xaa, Low: 0xbb}, SpanID: 0xcc, TraceState: "vendor=opaque", Attributes: map[string]string{"link.tag": "val"}, Flags: 1},
		},
	}

	td := ConvertBatch(domain.TraceBatch{Traces: []domain.Trace{{TraceID: span.TraceID, Spans: []domain.Span{span}}}})
	otlpSpan := td.ResourceSpans[0].ScopeSpans[0].Spans[0]

	if len(otlpSpan.Links) != 1 {
		t.Fatalf("expected 1 link, got %d", len(otlpSpan.Links))
	}
	link := otlpSpan.Links[0]
	if link.TraceState != "vendor=opaque" {
		t.Errorf("link TraceState = %q, want %q", link.TraceState, "vendor=opaque")
	}
	if link.Flags != 1 {
		t.Errorf("link Flags = %d, want 1", link.Flags)
	}
}

func TestScopeInfo(t *testing.T) {
	batch := domain.TraceBatch{
		Traces: []domain.Trace{
			{TraceID: domain.TraceID{Low: 1}, Spans: []domain.Span{{TraceID: domain.TraceID{Low: 1}, SpanID: 1, Name: "test", Service: "svc", StartTimeUnixNano: 1000, EndTimeUnixNano: 2000}}},
		},
	}

	td := ConvertBatch(batch)
	scope := td.ResourceSpans[0].ScopeSpans[0].Scope
	if scope.Name != "prism" {
		t.Errorf("scope name = %q, want %q", scope.Name, "prism")
	}
	if scope.Version != "0.1.0" {
		t.Errorf("scope version = %q, want %q", scope.Version, "0.1.0")
	}
}

func TestSpanTimestamps(t *testing.T) {
	span := domain.Span{
		TraceID: domain.TraceID{Low: 1}, SpanID: 1, Name: "test", Service: "svc",
		StartTimeUnixNano: 1713200000000000000, EndTimeUnixNano: 1713200001000000000,
	}

	td := ConvertBatch(domain.TraceBatch{Traces: []domain.Trace{{TraceID: span.TraceID, Spans: []domain.Span{span}}}})
	otlpSpan := td.ResourceSpans[0].ScopeSpans[0].Spans[0]

	if otlpSpan.StartTimeUnixNano != 1713200000000000000 {
		t.Errorf("StartTimeUnixNano = %d, want 1713200000000000000", otlpSpan.StartTimeUnixNano)
	}
	if otlpSpan.EndTimeUnixNano != 1713200001000000000 {
		t.Errorf("EndTimeUnixNano = %d, want 1713200001000000000", otlpSpan.EndTimeUnixNano)
	}
}

func assertStringAttr(t *testing.T, attrs map[string]*commonpb.AnyValue, key, want string) {
	t.Helper()
	val, ok := attrs[key]
	if !ok {
		t.Errorf("missing attribute %q", key)
		return
	}
	if got := val.GetStringValue(); got != want {
		t.Errorf("attribute %q = %q, want %q", key, got, want)
	}
}

func assertDoubleAttr(t *testing.T, attrs map[string]*commonpb.AnyValue, key string, want float64) {
	t.Helper()
	val, ok := attrs[key]
	if !ok {
		t.Errorf("missing attribute %q", key)
		return
	}
	if got := val.GetDoubleValue(); got != want {
		t.Errorf("attribute %q = %f, want %f", key, got, want)
	}
}
