// Package otlp provides conversion from domain trace types to OTLP protobuf.
// This package is shared by all OTLP-based outbound adapters (HTTP, gRPC).
package otlp

import (
	"encoding/binary"
	"sort"

	"prism/internal/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// excludedStringKeys are DD meta keys that should not appear in span attributes.
var excludedStringKeys = map[string]struct{}{
	"_dd.p.tid": {},
	"span.kind": {},
}

// excludedNumericKeys are DD metric keys that should not appear in span attributes.
var excludedNumericKeys = map[string]struct{}{
	"_sampling_priority_v1": {},
	"_top_level":            {},
}

// ConvertBatch converts a domain TraceBatch into OTLP TracesData.
// Spans are grouped by service name; each unique service becomes one ResourceSpans.
func ConvertBatch(batch domain.TraceBatch) *tracepb.TracesData {
	// Group all spans by service name.
	serviceSpans := make(map[string][]domain.Span)
	for _, trace := range batch.Traces {
		for _, span := range trace.Spans {
			serviceSpans[span.Service] = append(serviceSpans[span.Service], span)
		}
	}

	if len(serviceSpans) == 0 {
		return &tracepb.TracesData{}
	}

	// Sort service names for deterministic output.
	services := make([]string, 0, len(serviceSpans))
	for svc := range serviceSpans {
		services = append(services, svc)
	}
	sort.Strings(services)

	resourceSpans := make([]*tracepb.ResourceSpans, 0, len(services))
	for _, svc := range services {
		spans := serviceSpans[svc]

		rs := &tracepb.ResourceSpans{
			Resource: buildResource(svc, batch),
			ScopeSpans: []*tracepb.ScopeSpans{
				{
					Scope: &commonpb.InstrumentationScope{
						Name:    "prism",
						Version: "0.1.0",
					},
					Spans: convertSpans(spans),
				},
			},
		}
		resourceSpans = append(resourceSpans, rs)
	}

	return &tracepb.TracesData{ResourceSpans: resourceSpans}
}

func buildResource(service string, batch domain.TraceBatch) *resourcepb.Resource {
	attrs := []*commonpb.KeyValue{
		stringKV("service.name", service),
		stringKV("telemetry.sdk.name", "dd-trace-go"),
	}

	if batch.AppVersion != "" {
		attrs = append(attrs, stringKV("service.version", batch.AppVersion))
	}
	if batch.Env != "" {
		attrs = append(attrs, stringKV("deployment.environment", batch.Env))
	}
	if batch.Hostname != "" {
		attrs = append(attrs, stringKV("host.name", batch.Hostname))
	}
	if batch.TracerLanguage != "" {
		attrs = append(attrs, stringKV("telemetry.sdk.language", batch.TracerLanguage))
	}
	if batch.TracerVersion != "" {
		attrs = append(attrs, stringKV("telemetry.sdk.version", batch.TracerVersion))
	}
	if batch.ContainerID != "" {
		attrs = append(attrs, stringKV("container.id", batch.ContainerID))
	}
	if batch.LanguageVersion != "" {
		attrs = append(attrs, stringKV("process.runtime.version", batch.LanguageVersion))
	}

	return &resourcepb.Resource{Attributes: attrs}
}

func convertSpans(spans []domain.Span) []*tracepb.Span {
	out := make([]*tracepb.Span, len(spans))
	for i, s := range spans {
		out[i] = convertSpan(s)
	}
	return out
}

func convertSpan(s domain.Span) *tracepb.Span {
	otlpSpan := &tracepb.Span{
		TraceId:           traceIDToBytes(s.TraceID),
		SpanId:            spanIDToBytes(s.SpanID),
		Name:              s.Name,
		Kind:              convertSpanKind(s.Kind),
		StartTimeUnixNano: s.StartTimeUnixNano,
		EndTimeUnixNano:   s.EndTimeUnixNano,
		Status:            convertStatus(s.Status),
		Attributes:        buildSpanAttributes(s),
		Events:            convertEvents(s.Events),
		Links:             convertLinks(s.Links),
	}

	if s.ParentSpanID != 0 {
		otlpSpan.ParentSpanId = spanIDToBytes(s.ParentSpanID)
	}

	return otlpSpan
}

func buildSpanAttributes(s domain.Span) []*commonpb.KeyValue {
	var attrs []*commonpb.KeyValue

	// String attributes from meta, excluding internal DD keys.
	for k, v := range s.Attributes {
		if _, excluded := excludedStringKeys[k]; excluded {
			continue
		}
		attrs = append(attrs, stringKV(k, v))
	}

	// Numeric attributes from metrics, excluding internal DD keys.
	for k, v := range s.NumericAttributes {
		if _, excluded := excludedNumericKeys[k]; excluded {
			continue
		}
		attrs = append(attrs, doubleKV(k, v))
	}

	// Synthesized attributes.
	if s.Resource != "" {
		attrs = append(attrs, stringKV("dd.resource", s.Resource))
	}
	if s.Type != "" {
		attrs = append(attrs, stringKV("dd.type", s.Type))
	}

	return attrs
}

func convertEvents(events []domain.SpanEvent) []*tracepb.Span_Event {
	if len(events) == 0 {
		return nil
	}
	out := make([]*tracepb.Span_Event, len(events))
	for i, ev := range events {
		var attrs []*commonpb.KeyValue
		for k, v := range ev.Attributes {
			attrs = append(attrs, stringKV(k, v))
		}
		out[i] = &tracepb.Span_Event{
			Name:                   ev.Name,
			TimeUnixNano:           ev.TimeUnixNano,
			Attributes:             attrs,
			DroppedAttributesCount: 0,
		}
	}
	return out
}

func convertLinks(links []domain.SpanLink) []*tracepb.Span_Link {
	if len(links) == 0 {
		return nil
	}
	out := make([]*tracepb.Span_Link, len(links))
	for i, l := range links {
		var attrs []*commonpb.KeyValue
		for k, v := range l.Attributes {
			attrs = append(attrs, stringKV(k, v))
		}
		out[i] = &tracepb.Span_Link{
			TraceId:    traceIDToBytes(l.TraceID),
			SpanId:     spanIDToBytes(l.SpanID),
			TraceState: l.TraceState,
			Attributes: attrs,
			Flags:      l.Flags,
		}
	}
	return out
}

func traceIDToBytes(tid domain.TraceID) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint64(buf[0:8], tid.High)
	binary.BigEndian.PutUint64(buf[8:16], tid.Low)
	return buf
}

func spanIDToBytes(sid domain.SpanID) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(sid))
	return buf
}

func stringKV(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   key,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}},
	}
}

func doubleKV(key string, value float64) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   key,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: value}},
	}
}

func convertSpanKind(kind domain.SpanKind) tracepb.Span_SpanKind {
	switch kind {
	case domain.SpanKindInternal:
		return tracepb.Span_SPAN_KIND_INTERNAL
	case domain.SpanKindServer:
		return tracepb.Span_SPAN_KIND_SERVER
	case domain.SpanKindClient:
		return tracepb.Span_SPAN_KIND_CLIENT
	case domain.SpanKindProducer:
		return tracepb.Span_SPAN_KIND_PRODUCER
	case domain.SpanKindConsumer:
		return tracepb.Span_SPAN_KIND_CONSUMER
	default:
		return tracepb.Span_SPAN_KIND_UNSPECIFIED
	}
}

func convertStatus(status domain.SpanStatus) *tracepb.Status {
	s := &tracepb.Status{Message: status.Message}
	switch status.Code {
	case domain.StatusCodeOK:
		s.Code = tracepb.Status_STATUS_CODE_OK
	case domain.StatusCodeError:
		s.Code = tracepb.Status_STATUS_CODE_ERROR
	default:
		s.Code = tracepb.Status_STATUS_CODE_UNSET
	}
	return s
}
