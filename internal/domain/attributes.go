package domain

import (
	"strconv"
	"strings"
)

// Well-known Datadog meta keys.
const (
	DDMetaEnv            = "env"
	DDMetaVersion        = "version"
	DDMetaComponent      = "component"
	DDMetaSpanKind       = "span.kind"
	DDMetaHTTPMethod     = "http.method"
	DDMetaHTTPURL        = "http.url"
	DDMetaHTTPStatusCode = "http.status_code"
	DDMetaErrorMsg       = "error.msg"
	DDMetaErrorType      = "error.type"
	DDMetaErrorStack     = "error.stack"
	DDMetaPTID           = "_dd.p.tid" // upper 64 bits of 128-bit trace ID
)

// Well-known Datadog numeric metric keys.
const (
	DDMetricSamplingPriority = "_sampling_priority_v1"
	DDMetricTopLevel         = "_top_level"
	DDMetricMeasured         = "_dd.measured"
)

// InferSpanKind derives the OTLP SpanKind from Datadog's meta["span.kind"]
// and span type fields. This is an imperfect but standard mapping.
func InferSpanKind(spanType string, meta map[string]string) SpanKind {
	if meta != nil {
		if kind, ok := meta[DDMetaSpanKind]; ok {
			switch strings.ToLower(kind) {
			case "server":
				return SpanKindServer
			case "client":
				return SpanKindClient
			case "producer":
				return SpanKindProducer
			case "consumer":
				return SpanKindConsumer
			case "internal":
				return SpanKindInternal
			}
		}
	}

	switch spanType {
	case "web":
		return SpanKindServer
	case "http":
		return SpanKindClient
	default:
		return SpanKindInternal
	}
}

// ParseHexUint64 parses a hex-encoded uint64 string. Returns 0 on error.
func ParseHexUint64(s string) uint64 {
	s = strings.TrimPrefix(s, "0x")
	v, err := strconv.ParseUint(s, 16, 64)
	if err != nil {
		return 0
	}
	return v
}
