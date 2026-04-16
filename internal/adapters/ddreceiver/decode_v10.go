package ddreceiver

import (
	"fmt"
	"io"

	"prism/internal/domain"

	"github.com/vmihailenco/msgpack/v5"
)

// v1.0 TracerPayload integer keys.
const (
	v10KeyContainerID    = 2
	v10KeyLanguageName   = 3
	v10KeyLanguageVer    = 4
	v10KeyTracerVersion  = 5
	v10KeyRuntimeID      = 6
	v10KeyEnv            = 7
	v10KeyHostname       = 8
	v10KeyAppVersion     = 9
	v10KeyChunks         = 11
)

// v1.0 TraceChunk integer keys.
const (
	v10ChunkKeySpans    = 1
	v10ChunkKeyPriority = 2
	v10ChunkKeyOrigin   = 3
)

// DecodeV10 decodes a Datadog v1.0 trace payload from msgpack.
// The wire format is a map with integer keys containing tracer metadata and trace chunks.
func DecodeV10(body io.Reader) (domain.TraceBatch, error) {
	dec := msgpack.NewDecoder(body)
	var batch domain.TraceBatch

	mapLen, err := dec.DecodeMapLen()
	if err != nil {
		return batch, fmt.Errorf("decode v1.0 payload map: %w", err)
	}

	for i := 0; i < mapLen; i++ {
		key, err := dec.DecodeInt()
		if err != nil {
			return batch, fmt.Errorf("decode v1.0 key: %w", err)
		}

		switch key {
		case v10KeyContainerID:
			batch.ContainerID, err = dec.DecodeString()
		case v10KeyLanguageName:
			batch.TracerLanguage, err = dec.DecodeString()
		case v10KeyLanguageVer:
			batch.LanguageVersion, err = dec.DecodeString()
		case v10KeyTracerVersion:
			batch.TracerVersion, err = dec.DecodeString()
		case v10KeyRuntimeID:
			batch.RuntimeID, err = dec.DecodeString()
		case v10KeyEnv:
			batch.Env, err = dec.DecodeString()
		case v10KeyHostname:
			batch.Hostname, err = dec.DecodeString()
		case v10KeyAppVersion:
			batch.AppVersion, err = dec.DecodeString()
		case v10KeyChunks:
			batch.Traces, err = decodeChunks(dec)
		default:
			err = dec.Skip()
		}
		if err != nil {
			return batch, fmt.Errorf("decode v1.0 field %d: %w", key, err)
		}
	}

	return batch, nil
}

func decodeChunks(dec *msgpack.Decoder) ([]domain.Trace, error) {
	numChunks, err := dec.DecodeArrayLen()
	if err != nil {
		return nil, fmt.Errorf("decode chunks array: %w", err)
	}

	traces := make([]domain.Trace, 0, numChunks)
	for i := 0; i < numChunks; i++ {
		tr, err := decodeChunk(dec)
		if err != nil {
			return nil, fmt.Errorf("decode chunk %d: %w", i, err)
		}
		traces = append(traces, tr)
	}
	return traces, nil
}

func decodeChunk(dec *msgpack.Decoder) (domain.Trace, error) {
	var tr domain.Trace

	mapLen, err := dec.DecodeMapLen()
	if err != nil {
		return tr, fmt.Errorf("decode chunk map: %w", err)
	}

	for i := 0; i < mapLen; i++ {
		key, err := dec.DecodeInt()
		if err != nil {
			return tr, fmt.Errorf("decode chunk key: %w", err)
		}

		switch key {
		case v10ChunkKeySpans:
			tr.Spans, err = decodeSpanArray(dec)
			if len(tr.Spans) > 0 {
				tr.TraceID = tr.Spans[0].TraceID
			}
		case v10ChunkKeyPriority:
			var p int32
			p, err = dec.DecodeInt32()
			tr.Priority = p
		case v10ChunkKeyOrigin:
			tr.Origin, err = dec.DecodeString()
		default:
			err = dec.Skip()
		}
		if err != nil {
			return tr, fmt.Errorf("decode chunk field %d: %w", key, err)
		}
	}

	return tr, nil
}
