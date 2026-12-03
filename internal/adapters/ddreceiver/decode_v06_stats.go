package ddreceiver

import (
	"fmt"
	"io"

	"prism/internal/domain"

	"github.com/vmihailenco/msgpack/v5"
)

// wireClientStatsPayload mirrors Datadog's v0.6 ClientStatsPayload msgpack schema.
type wireClientStatsPayload struct {
	Hostname      string                  `msgpack:"Hostname"`
	Env           string                  `msgpack:"Env"`
	Version       string                  `msgpack:"Version"`
	Stats         []wireClientStatsBucket `msgpack:"Stats"`
	Lang          string                  `msgpack:"Lang"`
	TracerVersion string                  `msgpack:"TracerVersion"`
	RuntimeID     string                  `msgpack:"RuntimeID"`
	Service       string                  `msgpack:"Service"`
	ContainerID   string                  `msgpack:"ContainerID"`
	Tags          []string                `msgpack:"Tags"`
}

type wireClientStatsBucket struct {
	Start    uint64                   `msgpack:"Start"`
	Duration uint64                   `msgpack:"Duration"`
	Stats    []wireClientGroupedStats `msgpack:"Stats"`
}

type wireClientGroupedStats struct {
	Service        string   `msgpack:"Service"`
	Name           string   `msgpack:"Name"`
	Resource       string   `msgpack:"Resource"`
	HTTPStatusCode uint32   `msgpack:"HTTP_status_code"`
	Type           string   `msgpack:"Type"`
	DBType         string   `msgpack:"DB_type"`
	Hits           uint64   `msgpack:"Hits"`
	Errors         uint64   `msgpack:"Errors"`
	Duration       uint64   `msgpack:"Duration"`
	OkSummary      []byte   `msgpack:"OkSummary"`
	ErrorSummary   []byte   `msgpack:"ErrorSummary"`
	Synthetics     bool     `msgpack:"Synthetics"`
	TopLevelHits   uint64   `msgpack:"TopLevelHits"`
	SpanKind       string   `msgpack:"SpanKind"`
	PeerTags       []string `msgpack:"PeerTags"`
	GRPCStatusCode string   `msgpack:"GRPCStatusCode"`
	HTTPMethod     string   `msgpack:"HTTPMethod"`
	HTTPEndpoint   string   `msgpack:"HTTPEndpoint"`
}

// DecodeV06Stats decodes a Datadog v0.6 msgpack ClientStatsPayload into a domain.StatsPayload.
func DecodeV06Stats(body io.Reader) (domain.StatsPayload, error) {
	var wire wireClientStatsPayload
	dec := msgpack.NewDecoder(body)
	if err := dec.Decode(&wire); err != nil {
		return domain.StatsPayload{}, fmt.Errorf("decode v0.6 stats payload: %w", err)
	}

	payload := domain.StatsPayload{
		Hostname:      wire.Hostname,
		Env:           wire.Env,
		Version:       wire.Version,
		Lang:          wire.Lang,
		TracerVersion: wire.TracerVersion,
		RuntimeID:     wire.RuntimeID,
		ContainerID:   wire.ContainerID,
		Service:       wire.Service,
		Tags:          wire.Tags,
		Buckets:       make([]domain.StatsBucket, 0, len(wire.Stats)),
	}

	for bi, wb := range wire.Stats {
		bucket := domain.StatsBucket{
			StartUnixNano:    wb.Start,
			DurationUnixNano: wb.Duration,
			Groups:           make([]domain.GroupedStats, 0, len(wb.Stats)),
		}

		for gi, wg := range wb.Stats {
			okLat, err := DecodeDDSketch(wg.OkSummary, domain.DefaultLatencyBounds)
			if err != nil {
				return domain.StatsPayload{}, fmt.Errorf("bucket %d group %d ok_summary: %w", bi, gi, err)
			}
			errLat, err := DecodeDDSketch(wg.ErrorSummary, domain.DefaultLatencyBounds)
			if err != nil {
				return domain.StatsPayload{}, fmt.Errorf("bucket %d group %d error_summary: %w", bi, gi, err)
			}

			bucket.Groups = append(bucket.Groups, domain.GroupedStats{
				Service:        wg.Service,
				Name:           wg.Name,
				Resource:       wg.Resource,
				Type:           wg.Type,
				DBType:         wg.DBType,
				HTTPStatusCode: wg.HTTPStatusCode,
				HTTPMethod:     wg.HTTPMethod,
				HTTPEndpoint:   wg.HTTPEndpoint,
				GRPCStatusCode: wg.GRPCStatusCode,
				SpanKind:       wg.SpanKind,
				PeerTags:       wg.PeerTags,
				Synthetics:     wg.Synthetics,
				Hits:           wg.Hits,
				TopLevelHits:   wg.TopLevelHits,
				Errors:         wg.Errors,
				DurationNs:     wg.Duration,
				OkLatency:      okLat,
				ErrorLatency:   errLat,
			})
		}

		payload.Buckets = append(payload.Buckets, bucket)
	}

	return payload, nil
}
