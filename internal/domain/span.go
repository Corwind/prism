// Package domain defines the core business types for trace processing.
// These types are decoupled from any wire format (Datadog msgpack, OTLP protobuf).
package domain

// TraceID supports 128-bit trace identifiers.
// High is the upper 64 bits (zero for 64-bit-only trace IDs).
// Low is the lower 64 bits.
type TraceID struct {
	High uint64
	Low  uint64
}

// IsZero reports whether the trace ID is the zero value.
func (t TraceID) IsZero() bool {
	return t.High == 0 && t.Low == 0
}

// SpanID is a 64-bit span identifier.
type SpanID uint64

// SpanKind classifies the relationship between the span, its parents, and its children.
type SpanKind int

const (
	SpanKindUnspecified SpanKind = iota
	SpanKindInternal
	SpanKindServer
	SpanKindClient
	SpanKindProducer
	SpanKindConsumer
)

// StatusCode represents the canonical status of a span.
type StatusCode int

const (
	StatusCodeUnset StatusCode = iota
	StatusCodeOK
	StatusCodeError
)

// SpanStatus carries the final status of a span.
type SpanStatus struct {
	Code    StatusCode
	Message string
}

// SpanEvent represents a time-stamped annotation on a span.
type SpanEvent struct {
	Name         string
	TimeUnixNano uint64
	Attributes   map[string]string
}

// SpanLink represents a causal relationship to another span.
type SpanLink struct {
	TraceID    TraceID
	SpanID     SpanID
	TraceState string
	Attributes map[string]string
	Flags      uint32
}

// Span is the core domain entity representing a single unit of work.
type Span struct {
	TraceID      TraceID
	SpanID       SpanID
	ParentSpanID SpanID

	Name     string // operation name (e.g., "http.request", "sql.query")
	Service  string // service name (e.g., "web-app", "postgres")
	Resource string // resource name (e.g., "/api/users", "SELECT * FROM users")
	Type     string // span type (e.g., "web", "sql", "cache")

	StartTimeUnixNano uint64
	EndTimeUnixNano   uint64

	Kind   SpanKind
	Status SpanStatus

	// String-valued attributes (from DD meta + synthesized keys).
	Attributes map[string]string

	// Numeric-valued attributes (from DD metrics).
	NumericAttributes map[string]float64

	// Structured metadata (from DD meta_struct).
	StructAttributes map[string]any

	Events []SpanEvent
	Links  []SpanLink
}

// Trace is an ordered collection of spans sharing the same trace ID.
type Trace struct {
	TraceID TraceID
	Spans   []Span

	// Priority sampling decision (-1 reject, 0 auto, 1 keep, 2 force keep).
	Priority int32

	// Origin tag (e.g., "synthetics", "rum").
	Origin string
}

// TraceBatch is the unit of ingestion: one or more traces received in a
// single request, plus metadata about the sending tracer.
type TraceBatch struct {
	Traces []Trace

	// Tracer metadata (populated from v1.0 payload or HTTP headers).
	TracerLanguage  string
	TracerVersion   string
	LanguageVersion string
	RuntimeID       string
	ContainerID     string
	Hostname        string
	Env             string
	AppVersion      string
}

// TotalSpans returns the total number of spans across all traces in the batch.
func (b TraceBatch) TotalSpans() int {
	n := 0
	for _, t := range b.Traces {
		n += len(t.Spans)
	}
	return n
}
