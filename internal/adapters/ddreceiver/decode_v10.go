package ddreceiver

import (
	"encoding/binary"
	"fmt"
	"io"

	"prism/internal/domain"

	"github.com/vmihailenco/msgpack/v5"
)

// v1.0 TracerPayload field IDs (top-level msgpack map keys).
const (
	v10KeyStrings         = 1
	v10KeyContainerID     = 2
	v10KeyLanguageName    = 3
	v10KeyLanguageVersion = 4
	v10KeyTracerVersion   = 5
	v10KeyRuntimeID       = 6
	v10KeyEnv             = 7
	v10KeyHostname        = 8
	v10KeyAppVersion      = 9
	v10KeyAttributes      = 10
	v10KeyChunks          = 11
)

// v1.0 TraceChunk field IDs.
const (
	v10ChunkKeyPriority          = 1
	v10ChunkKeyOrigin            = 2
	v10ChunkKeyAttributes        = 3
	v10ChunkKeySpans             = 4
	v10ChunkKeyDroppedTrace      = 5
	v10ChunkKeyTraceID           = 6
	v10ChunkKeySamplingMechanism = 7
)

// v1.0 Span field IDs.
const (
	v10SpanKeyService   = 1
	v10SpanKeyName      = 2
	v10SpanKeyResource  = 3
	v10SpanKeySpanID    = 4
	v10SpanKeyParentID  = 5
	v10SpanKeyStart     = 6
	v10SpanKeyDuration  = 7
	v10SpanKeyError     = 8
	v10SpanKeyAttrs     = 9
	v10SpanKeyType      = 10
	v10SpanKeyLinks     = 11
	v10SpanKeyEvents    = 12
	v10SpanKeyEnv       = 13
	v10SpanKeyVersion   = 14
	v10SpanKeyComponent = 15
	v10SpanKeyKind      = 16
)

// v1.0 AnyValue type tags.
const (
	v10TypeString       = 1
	v10TypeBool         = 2
	v10TypeFloat        = 3
	v10TypeInt          = 4
	v10TypeBytes        = 5
	v10TypeArray        = 6
	v10TypeKeyValueList = 7
)

// v1.0 span kind enum (matches dd-trace-go's getSpanKindValue).
const (
	v10SpanKindInternal = 1
	v10SpanKindServer   = 2
	v10SpanKindClient   = 3
	v10SpanKindProducer = 4
	v10SpanKindConsumer = 5
)

// DecodeV10 decodes a Datadog v1.0 TracerPayload msgpack stream.
//
// The v1.0 format uses integer map keys and a streaming string
// deduplication scheme: the first occurrence of a string is encoded
// inline and implicitly appended to a shared string table; subsequent
// occurrences are encoded as uint32 indices into that table
// (index 0 is reserved for the empty string).
func DecodeV10(body io.Reader) (domain.TraceBatch, error) {
	dec := msgpack.NewDecoder(body)
	table := newV10StringTable()

	var batch domain.TraceBatch

	numFields, err := dec.DecodeMapLen()
	if err != nil {
		return batch, fmt.Errorf("decode v1.0 map header: %w", err)
	}

	for i := 0; i < numFields; i++ {
		key, err := dec.DecodeUint32()
		if err != nil {
			return batch, fmt.Errorf("decode v1.0 field key: %w", err)
		}
		switch key {
		case v10KeyStrings:
			err = decodeV10StringTable(dec, table)
		case v10KeyContainerID:
			batch.ContainerID, err = readV10StreamingString(dec, table)
		case v10KeyLanguageName:
			batch.TracerLanguage, err = readV10StreamingString(dec, table)
		case v10KeyLanguageVersion:
			batch.LanguageVersion, err = readV10StreamingString(dec, table)
		case v10KeyTracerVersion:
			batch.TracerVersion, err = readV10StreamingString(dec, table)
		case v10KeyRuntimeID:
			batch.RuntimeID, err = readV10StreamingString(dec, table)
		case v10KeyEnv:
			batch.Env, err = readV10StreamingString(dec, table)
		case v10KeyHostname:
			batch.Hostname, err = readV10StreamingString(dec, table)
		case v10KeyAppVersion:
			batch.AppVersion, err = readV10StreamingString(dec, table)
		case v10KeyAttributes:
			_, err = decodeV10Attributes(dec, table)
		case v10KeyChunks:
			batch.Traces, err = decodeV10Chunks(dec, table)
		default:
			err = dec.Skip()
		}
		if err != nil {
			return batch, fmt.Errorf("decode v1.0 field %d: %w", key, err)
		}
	}
	return batch, nil
}

// v10StringTable tracks strings emitted inline so far. Index 0 is reserved
// for the empty string; the Nth inline string is addressable at index N.
type v10StringTable struct {
	strings []string
}

func newV10StringTable() *v10StringTable {
	return &v10StringTable{strings: []string{""}}
}

func (t *v10StringTable) addInline(s string) {
	t.strings = append(t.strings, s)
}

func (t *v10StringTable) lookup(idx uint32) (string, error) {
	if int(idx) >= len(t.strings) {
		return "", fmt.Errorf("string index %d out of range (table size %d)", idx, len(t.strings))
	}
	return t.strings[idx], nil
}

// readV10StreamingString reads either an inline msgpack string (added to the
// table) or a uint32 index into the existing table.
func readV10StreamingString(dec *msgpack.Decoder, t *v10StringTable) (string, error) {
	code, err := dec.PeekCode()
	if err != nil {
		return "", err
	}
	switch {
	case isV10StringCode(code):
		s, err := dec.DecodeString()
		if err != nil {
			return "", err
		}
		t.addInline(s)
		return s, nil
	case isV10UintCode(code):
		idx, err := dec.DecodeUint32()
		if err != nil {
			return "", err
		}
		return t.lookup(idx)
	default:
		return "", fmt.Errorf("unexpected streaming-string code 0x%02x", code)
	}
}

// isV10StringCode reports whether the msgpack type byte indicates a string:
// fixstr (0xa0-0xbf) or str8/16/32 (0xd9/0xda/0xdb).
func isV10StringCode(c byte) bool {
	return c == 0xd9 || c == 0xda || c == 0xdb || (c&0xe0) == 0xa0
}

// isV10UintCode reports whether the msgpack type byte indicates an unsigned
// integer: positive fixint (0x00-0x7f) or uint8/16/32 (0xcc/0xcd/0xce).
func isV10UintCode(c byte) bool {
	return c == 0xcc || c == 0xcd || c == 0xce || (c&0x80) == 0
}

// decodeV10StringTable reads an explicit strings array (field 1) and appends
// each entry to the streaming table.
func decodeV10StringTable(dec *msgpack.Decoder, t *v10StringTable) error {
	n, err := dec.DecodeArrayLen()
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		s, err := dec.DecodeString()
		if err != nil {
			return fmt.Errorf("decode strings[%d]: %w", i, err)
		}
		t.addInline(s)
	}
	return nil
}

func decodeV10Chunks(dec *msgpack.Decoder, t *v10StringTable) ([]domain.Trace, error) {
	numChunks, err := dec.DecodeArrayLen()
	if err != nil {
		return nil, fmt.Errorf("decode chunks array: %w", err)
	}
	traces := make([]domain.Trace, 0, numChunks)
	for i := 0; i < numChunks; i++ {
		tr, err := decodeV10Chunk(dec, t)
		if err != nil {
			return nil, fmt.Errorf("decode chunk %d: %w", i, err)
		}
		traces = append(traces, tr)
	}
	return traces, nil
}

func decodeV10Chunk(dec *msgpack.Decoder, t *v10StringTable) (domain.Trace, error) {
	var tr domain.Trace
	var traceIDBytes []byte

	numFields, err := dec.DecodeMapLen()
	if err != nil {
		return tr, fmt.Errorf("decode chunk map: %w", err)
	}

	for i := 0; i < numFields; i++ {
		key, err := dec.DecodeUint32()
		if err != nil {
			return tr, fmt.Errorf("decode chunk key: %w", err)
		}
		switch key {
		case v10ChunkKeyPriority:
			tr.Priority, err = dec.DecodeInt32()
		case v10ChunkKeyOrigin:
			tr.Origin, err = readV10StreamingString(dec, t)
		case v10ChunkKeyAttributes:
			_, err = decodeV10Attributes(dec, t)
		case v10ChunkKeySpans:
			tr.Spans, err = decodeV10Spans(dec, t)
		case v10ChunkKeyDroppedTrace:
			_, err = dec.DecodeBool()
		case v10ChunkKeyTraceID:
			traceIDBytes, err = dec.DecodeBytes()
		case v10ChunkKeySamplingMechanism:
			_, err = dec.DecodeUint32()
		default:
			err = dec.Skip()
		}
		if err != nil {
			return tr, fmt.Errorf("decode chunk field %d: %w", key, err)
		}
	}

	// Derive trace ID: prefer the chunk-level bytes field, then fall back
	// to the first span's trace ID if the field is missing.
	switch {
	case len(traceIDBytes) >= 16:
		tr.TraceID = domain.TraceID{
			High: binary.BigEndian.Uint64(traceIDBytes[:8]),
			Low:  binary.BigEndian.Uint64(traceIDBytes[8:16]),
		}
	case len(traceIDBytes) >= 8:
		tr.TraceID = domain.TraceID{Low: binary.BigEndian.Uint64(traceIDBytes[:8])}
	case len(tr.Spans) > 0:
		tr.TraceID = tr.Spans[0].TraceID
	}

	// v1.0 spans don't carry their own trace ID — back-fill from the chunk.
	for i := range tr.Spans {
		if tr.Spans[i].TraceID.IsZero() {
			tr.Spans[i].TraceID = tr.TraceID
		}
	}

	return tr, nil
}

func decodeV10Spans(dec *msgpack.Decoder, t *v10StringTable) ([]domain.Span, error) {
	numSpans, err := dec.DecodeArrayLen()
	if err != nil {
		return nil, fmt.Errorf("decode spans array: %w", err)
	}
	spans := make([]domain.Span, 0, numSpans)
	for i := 0; i < numSpans; i++ {
		s, err := decodeV10Span(dec, t)
		if err != nil {
			return nil, fmt.Errorf("decode span %d: %w", i, err)
		}
		spans = append(spans, s)
	}
	return spans, nil
}

func decodeV10Span(dec *msgpack.Decoder, t *v10StringTable) (domain.Span, error) {
	var s domain.Span
	var duration int64
	var env, version, component string
	var kindNum uint32
	hasKind := false

	numFields, err := dec.DecodeMapLen()
	if err != nil {
		return s, fmt.Errorf("decode span map: %w", err)
	}

	for i := 0; i < numFields; i++ {
		key, err := dec.DecodeUint32()
		if err != nil {
			return s, fmt.Errorf("decode span key: %w", err)
		}
		switch key {
		case v10SpanKeyService:
			s.Service, err = readV10StreamingString(dec, t)
		case v10SpanKeyName:
			s.Name, err = readV10StreamingString(dec, t)
		case v10SpanKeyResource:
			s.Resource, err = readV10StreamingString(dec, t)
		case v10SpanKeySpanID:
			var id uint64
			id, err = dec.DecodeUint64()
			s.SpanID = domain.SpanID(id)
		case v10SpanKeyParentID:
			var id uint64
			id, err = dec.DecodeUint64()
			s.ParentSpanID = domain.SpanID(id)
		case v10SpanKeyStart:
			var start int64
			start, err = dec.DecodeInt64()
			s.StartTimeUnixNano = uint64(start)
		case v10SpanKeyDuration:
			duration, err = dec.DecodeInt64()
		case v10SpanKeyError:
			var errVal bool
			errVal, err = dec.DecodeBool()
			if errVal {
				s.Status.Code = domain.StatusCodeError
			}
		case v10SpanKeyAttrs:
			var attrs map[string]v10AnyValue
			attrs, err = decodeV10Attributes(dec, t)
			if err == nil {
				applyV10Attributes(&s, attrs)
			}
		case v10SpanKeyType:
			s.Type, err = readV10StreamingString(dec, t)
		case v10SpanKeyLinks:
			err = skipV10SpanLinks(dec, t)
		case v10SpanKeyEvents:
			err = skipV10SpanEvents(dec, t)
		case v10SpanKeyEnv:
			env, err = readV10StreamingString(dec, t)
		case v10SpanKeyVersion:
			version, err = readV10StreamingString(dec, t)
		case v10SpanKeyComponent:
			component, err = readV10StreamingString(dec, t)
		case v10SpanKeyKind:
			kindNum, err = dec.DecodeUint32()
			hasKind = true
		default:
			err = dec.Skip()
		}
		if err != nil {
			return s, fmt.Errorf("decode span field %d: %w", key, err)
		}
	}

	s.EndTimeUnixNano = s.StartTimeUnixNano + uint64(duration)

	// Promote dedicated string fields into meta attributes so downstream
	// OTLP conversion sees them alongside attribute-map values.
	if env != "" {
		ensureSpanAttributes(&s)[domain.DDMetaEnv] = env
	}
	if version != "" {
		ensureSpanAttributes(&s)[domain.DDMetaVersion] = version
	}
	if component != "" {
		ensureSpanAttributes(&s)[domain.DDMetaComponent] = component
	}

	if s.Status.Code == domain.StatusCodeError && s.Attributes != nil {
		s.Status.Message = s.Attributes[domain.DDMetaErrorMsg]
	}

	// 128-bit trace ID: _dd.p.tid meta carries the upper 64 bits.
	if s.Attributes != nil {
		if ptid, ok := s.Attributes[domain.DDMetaPTID]; ok {
			s.TraceID.High = domain.ParseHexUint64(ptid)
		}
	}

	if hasKind {
		s.Kind = v10KindToDomain(kindNum)
	} else {
		s.Kind = domain.InferSpanKind(s.Type, s.Attributes)
	}

	return s, nil
}

func v10KindToDomain(k uint32) domain.SpanKind {
	switch k {
	case v10SpanKindServer:
		return domain.SpanKindServer
	case v10SpanKindClient:
		return domain.SpanKindClient
	case v10SpanKindProducer:
		return domain.SpanKindProducer
	case v10SpanKindConsumer:
		return domain.SpanKindConsumer
	default:
		return domain.SpanKindInternal
	}
}

// v10AnyValue is the decoded form of a v1.0 typed attribute value.
type v10AnyValue struct {
	Type  int
	Str   string
	Bool  bool
	Float float64
	Int   int64
	Bytes []byte
}

// decodeV10Attributes decodes an attribute map encoded as an array of
// (key, type, value) triplets. The msgpack array length is 3 × #attributes.
func decodeV10Attributes(dec *msgpack.Decoder, t *v10StringTable) (map[string]v10AnyValue, error) {
	n, err := dec.DecodeArrayLen()
	if err != nil {
		return nil, fmt.Errorf("decode attributes array: %w", err)
	}
	if n%3 != 0 {
		return nil, fmt.Errorf("attributes array length %d is not a multiple of 3", n)
	}
	numAttrs := n / 3
	attrs := make(map[string]v10AnyValue, numAttrs)
	for i := 0; i < numAttrs; i++ {
		key, err := readV10StreamingString(dec, t)
		if err != nil {
			return nil, fmt.Errorf("decode attribute %d key: %w", i, err)
		}
		val, err := decodeV10AnyValue(dec, t)
		if err != nil {
			return nil, fmt.Errorf("decode attribute %q value: %w", key, err)
		}
		attrs[key] = val
	}
	return attrs, nil
}

func decodeV10AnyValue(dec *msgpack.Decoder, t *v10StringTable) (v10AnyValue, error) {
	vType, err := dec.DecodeInt32()
	if err != nil {
		return v10AnyValue{}, fmt.Errorf("decode value type: %w", err)
	}
	v := v10AnyValue{Type: int(vType)}
	switch vType {
	case v10TypeString:
		v.Str, err = readV10StreamingString(dec, t)
	case v10TypeBool:
		v.Bool, err = dec.DecodeBool()
	case v10TypeFloat:
		v.Float, err = dec.DecodeFloat64()
	case v10TypeInt:
		v.Int, err = dec.DecodeInt64()
	case v10TypeBytes:
		v.Bytes, err = dec.DecodeBytes()
	case v10TypeArray:
		arrLen, aerr := dec.DecodeArrayLen()
		if aerr != nil {
			return v, fmt.Errorf("decode array header: %w", aerr)
		}
		// Array elements encode pairs of (type, value); array length is 2·N.
		for j := 0; j < arrLen/2; j++ {
			if _, serr := decodeV10AnyValue(dec, t); serr != nil {
				return v, fmt.Errorf("decode array element %d: %w", j, serr)
			}
		}
	case v10TypeKeyValueList:
		kvLen, kerr := dec.DecodeMapLen()
		if kerr != nil {
			return v, fmt.Errorf("decode kvlist header: %w", kerr)
		}
		for j := 0; j < kvLen; j++ {
			if _, serr := readV10StreamingString(dec, t); serr != nil {
				return v, fmt.Errorf("decode kvlist %d key: %w", j, serr)
			}
			if _, serr := decodeV10AnyValue(dec, t); serr != nil {
				return v, fmt.Errorf("decode kvlist %d value: %w", j, serr)
			}
		}
	default:
		return v, fmt.Errorf("unsupported value type %d", vType)
	}
	return v, err
}

// applyV10Attributes routes decoded attribute values onto the right domain
// map: strings/bools into Attributes, numerics into NumericAttributes.
func applyV10Attributes(s *domain.Span, attrs map[string]v10AnyValue) {
	for k, v := range attrs {
		switch v.Type {
		case v10TypeString:
			ensureSpanAttributes(s)[k] = v.Str
		case v10TypeBool:
			if v.Bool {
				ensureSpanAttributes(s)[k] = "true"
			} else {
				ensureSpanAttributes(s)[k] = "false"
			}
		case v10TypeFloat:
			ensureSpanNumericAttributes(s)[k] = v.Float
		case v10TypeInt:
			ensureSpanNumericAttributes(s)[k] = float64(v.Int)
		case v10TypeBytes:
			ensureSpanStructAttributes(s)[k] = v.Bytes
		}
	}
}

func ensureSpanAttributes(s *domain.Span) map[string]string {
	if s.Attributes == nil {
		s.Attributes = make(map[string]string)
	}
	return s.Attributes
}

func ensureSpanNumericAttributes(s *domain.Span) map[string]float64 {
	if s.NumericAttributes == nil {
		s.NumericAttributes = make(map[string]float64)
	}
	return s.NumericAttributes
}

func ensureSpanStructAttributes(s *domain.Span) map[string]any {
	if s.StructAttributes == nil {
		s.StructAttributes = make(map[string]any)
	}
	return s.StructAttributes
}

// skipV10SpanLinks advances the decoder past an array of span-link maps.
// The fields are still parsed so any inline strings land in the table for
// later uint32-index references.
func skipV10SpanLinks(dec *msgpack.Decoder, t *v10StringTable) error {
	n, err := dec.DecodeArrayLen()
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		if err := skipV10SpanLink(dec, t); err != nil {
			return err
		}
	}
	return nil
}

func skipV10SpanLink(dec *msgpack.Decoder, t *v10StringTable) error {
	numFields, err := dec.DecodeMapLen()
	if err != nil {
		return err
	}
	for i := 0; i < numFields; i++ {
		key, err := dec.DecodeUint32()
		if err != nil {
			return err
		}
		switch key {
		case 1: // traceID (bytes)
			_, err = dec.DecodeBytes()
		case 2: // spanID (uint64)
			_, err = dec.DecodeUint64()
		case 3: // attributes (array triplets)
			_, err = decodeV10Attributes(dec, t)
		case 4: // tracestate (streaming string)
			_, err = readV10StreamingString(dec, t)
		case 5: // flags (uint32)
			_, err = dec.DecodeUint32()
		default:
			err = dec.Skip()
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func skipV10SpanEvents(dec *msgpack.Decoder, t *v10StringTable) error {
	n, err := dec.DecodeArrayLen()
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		if err := skipV10SpanEvent(dec, t); err != nil {
			return err
		}
	}
	return nil
}

func skipV10SpanEvent(dec *msgpack.Decoder, t *v10StringTable) error {
	numFields, err := dec.DecodeMapLen()
	if err != nil {
		return err
	}
	for i := 0; i < numFields; i++ {
		key, err := dec.DecodeUint32()
		if err != nil {
			return err
		}
		switch key {
		case 1: // timeUnixNano (uint64)
			_, err = dec.DecodeUint64()
		case 2: // name (streaming string)
			_, err = readV10StreamingString(dec, t)
		case 3: // attributes (array triplets)
			_, err = decodeV10Attributes(dec, t)
		default:
			err = dec.Skip()
		}
		if err != nil {
			return err
		}
	}
	return nil
}
