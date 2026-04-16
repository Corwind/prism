package ddreceiver

import (
	"fmt"
	"io"

	"prism/internal/domain"

	"github.com/vmihailenco/msgpack/v5"
)

// DecodeV04 decodes a Datadog v0.4 trace payload from msgpack.
// The wire format is an array of traces, where each trace is an array of spans,
// and each span is a msgpack map with string keys.
func DecodeV04(body io.Reader) ([]domain.Trace, error) {
	dec := msgpack.NewDecoder(body)

	numTraces, err := dec.DecodeArrayLen()
	if err != nil {
		return nil, fmt.Errorf("decode traces array: %w", err)
	}

	traces := make([]domain.Trace, 0, numTraces)
	for i := 0; i < numTraces; i++ {
		spans, err := decodeSpanArray(dec)
		if err != nil {
			return nil, fmt.Errorf("decode trace %d: %w", i, err)
		}
		if len(spans) == 0 {
			continue
		}

		tr := domain.Trace{
			TraceID: spans[0].TraceID,
			Spans:   spans,
		}
		traces = append(traces, tr)
	}

	return traces, nil
}

func decodeSpanArray(dec *msgpack.Decoder) ([]domain.Span, error) {
	numSpans, err := dec.DecodeArrayLen()
	if err != nil {
		return nil, fmt.Errorf("decode spans array: %w", err)
	}

	spans := make([]domain.Span, 0, numSpans)
	for i := 0; i < numSpans; i++ {
		s, err := decodeSpan(dec)
		if err != nil {
			return nil, fmt.Errorf("decode span %d: %w", i, err)
		}
		spans = append(spans, s)
	}
	return spans, nil
}

func decodeSpan(dec *msgpack.Decoder) (domain.Span, error) {
	var s domain.Span

	mapLen, err := dec.DecodeMapLen()
	if err != nil {
		return s, fmt.Errorf("decode span map: %w", err)
	}

	var (
		traceIDLow uint64
		duration   int64
		errorCode  int32
		spanType   string
		meta       map[string]string
	)

	for i := 0; i < mapLen; i++ {
		key, err := dec.DecodeString()
		if err != nil {
			return s, fmt.Errorf("decode span key: %w", err)
		}

		switch key {
		case "name":
			s.Name, err = dec.DecodeString()
		case "service":
			s.Service, err = dec.DecodeString()
		case "resource":
			s.Resource, err = dec.DecodeString()
		case "type":
			spanType, err = dec.DecodeString()
			s.Type = spanType
		case "trace_id":
			traceIDLow, err = dec.DecodeUint64()
		case "span_id":
			var id uint64
			id, err = dec.DecodeUint64()
			s.SpanID = domain.SpanID(id)
		case "parent_id":
			var id uint64
			id, err = dec.DecodeUint64()
			s.ParentSpanID = domain.SpanID(id)
		case "start":
			var start int64
			start, err = dec.DecodeInt64()
			s.StartTimeUnixNano = uint64(start)
		case "duration":
			duration, err = dec.DecodeInt64()
		case "error":
			errorCode, err = dec.DecodeInt32()
		case "meta":
			meta, err = decodeStringMap(dec)
			s.Attributes = meta
		case "metrics":
			s.NumericAttributes, err = decodeFloat64Map(dec)
		case "meta_struct":
			s.StructAttributes, err = decodeAnyMap(dec)
		case "span_links":
			err = dec.Skip()
		case "span_events":
			err = dec.Skip()
		default:
			err = dec.Skip()
		}
		if err != nil {
			return s, fmt.Errorf("decode span field %q: %w", key, err)
		}
	}

	// Compute end time
	s.EndTimeUnixNano = s.StartTimeUnixNano + uint64(duration)

	// Build trace ID (128-bit support via _dd.p.tid)
	s.TraceID = domain.TraceID{Low: traceIDLow}
	if meta != nil {
		if ptid, ok := meta[domain.DDMetaPTID]; ok {
			s.TraceID.High = domain.ParseHexUint64(ptid)
		}
	}

	// Set error status
	if errorCode != 0 {
		s.Status.Code = domain.StatusCodeError
		if meta != nil {
			s.Status.Message = meta[domain.DDMetaErrorMsg]
		}
	}

	// Infer span kind
	s.Kind = domain.InferSpanKind(spanType, meta)

	return s, nil
}

func decodeStringMap(dec *msgpack.Decoder) (map[string]string, error) {
	n, err := dec.DecodeMapLen()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	m := make(map[string]string, n)
	for i := 0; i < n; i++ {
		k, err := dec.DecodeString()
		if err != nil {
			return nil, err
		}
		v, err := dec.DecodeString()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}

func decodeFloat64Map(dec *msgpack.Decoder) (map[string]float64, error) {
	n, err := dec.DecodeMapLen()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	m := make(map[string]float64, n)
	for i := 0; i < n; i++ {
		k, err := dec.DecodeString()
		if err != nil {
			return nil, err
		}
		v, err := dec.DecodeFloat64()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}

func decodeAnyMap(dec *msgpack.Decoder) (map[string]any, error) {
	n, err := dec.DecodeMapLen()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	m := make(map[string]any, n)
	for i := 0; i < n; i++ {
		k, err := dec.DecodeString()
		if err != nil {
			return nil, err
		}
		v, err := dec.DecodeInterface()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}
