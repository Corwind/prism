package domain_test

import (
	"testing"

	"prism/internal/domain"
)

func TestTraceID_IsZero(t *testing.T) {
	t.Run("zero value", func(t *testing.T) {
		var tid domain.TraceID
		if !tid.IsZero() {
			t.Error("expected zero TraceID to be zero")
		}
	})

	t.Run("non-zero low", func(t *testing.T) {
		tid := domain.TraceID{Low: 1}
		if tid.IsZero() {
			t.Error("expected non-zero TraceID")
		}
	})

	t.Run("non-zero high", func(t *testing.T) {
		tid := domain.TraceID{High: 1}
		if tid.IsZero() {
			t.Error("expected non-zero TraceID")
		}
	})
}

func TestTraceBatch_TotalSpans(t *testing.T) {
	batch := domain.TraceBatch{
		Traces: []domain.Trace{
			{Spans: make([]domain.Span, 3)},
			{Spans: make([]domain.Span, 2)},
			{Spans: nil},
		},
	}
	if got := batch.TotalSpans(); got != 5 {
		t.Errorf("TotalSpans() = %d, want 5", got)
	}
}

func TestInferSpanKind(t *testing.T) {
	tests := []struct {
		name     string
		spanType string
		meta     map[string]string
		want     domain.SpanKind
	}{
		{
			name:     "explicit server from meta",
			spanType: "",
			meta:     map[string]string{"span.kind": "server"},
			want:     domain.SpanKindServer,
		},
		{
			name:     "explicit client from meta",
			spanType: "",
			meta:     map[string]string{"span.kind": "client"},
			want:     domain.SpanKindClient,
		},
		{
			name:     "explicit producer from meta",
			spanType: "",
			meta:     map[string]string{"span.kind": "producer"},
			want:     domain.SpanKindProducer,
		},
		{
			name:     "explicit consumer from meta",
			spanType: "",
			meta:     map[string]string{"span.kind": "consumer"},
			want:     domain.SpanKindConsumer,
		},
		{
			name:     "explicit internal from meta",
			spanType: "",
			meta:     map[string]string{"span.kind": "internal"},
			want:     domain.SpanKindInternal,
		},
		{
			name:     "web type infers server",
			spanType: "web",
			meta:     nil,
			want:     domain.SpanKindServer,
		},
		{
			name:     "http type infers client",
			spanType: "http",
			meta:     nil,
			want:     domain.SpanKindClient,
		},
		{
			name:     "unknown type infers internal",
			spanType: "cache",
			meta:     nil,
			want:     domain.SpanKindInternal,
		},
		{
			name:     "meta takes precedence over type",
			spanType: "web",
			meta:     map[string]string{"span.kind": "client"},
			want:     domain.SpanKindClient,
		},
		{
			name:     "case insensitive meta",
			spanType: "",
			meta:     map[string]string{"span.kind": "SERVER"},
			want:     domain.SpanKindServer,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := domain.InferSpanKind(tt.spanType, tt.meta)
			if got != tt.want {
				t.Errorf("InferSpanKind(%q, %v) = %d, want %d", tt.spanType, tt.meta, got, tt.want)
			}
		})
	}
}

func TestParseHexUint64(t *testing.T) {
	tests := []struct {
		input string
		want  uint64
	}{
		{"0", 0},
		{"1", 1},
		{"ff", 255},
		{"0xff", 255},
		{"662d65a500000000", 0x662d65a500000000},
		{"invalid", 0},
		{"", 0},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := domain.ParseHexUint64(tt.input)
			if got != tt.want {
				t.Errorf("ParseHexUint64(%q) = %d, want %d", tt.input, got, tt.want)
			}
		})
	}
}
