package ddreceiver

import (
	"bytes"
	"math"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

func TestDecodeV06Stats_FullPayload(t *testing.T) {
	gamma := 1.015625
	idx25ms := int32(math.Floor(math.Log(25_000_000) / math.Log(gamma)))
	okSketch := encodeTestDDSketch(gamma, 0, 0, map[int32]float64{idx25ms: 4}, 0, nil)
	errSketch := encodeTestDDSketch(gamma, 0, 0, map[int32]float64{idx25ms: 1}, 0, nil)

	wire := map[string]any{
		"Hostname":      "web-1",
		"Env":           "prod",
		"Version":       "1.2.3",
		"Lang":          "go",
		"TracerVersion": "v1.68.0",
		"RuntimeID":     "rt-123",
		"ContainerID":   "ctr-456",
		"Service":       "api",
		"Stats": []map[string]any{
			{
				"Start":    uint64(1700000000_000_000_000),
				"Duration": uint64(10_000_000_000),
				"Stats": []map[string]any{
					{
						"Service":          "api",
						"Name":             "http.request",
						"Resource":         "GET /users",
						"HTTP_status_code": uint32(200),
						"Type":             "web",
						"DB_type":          "",
						"Hits":             uint64(5),
						"TopLevelHits":     uint64(5),
						"Errors":           uint64(1),
						"Duration":         uint64(125_000_000),
						"OkSummary":        okSketch,
						"ErrorSummary":     errSketch,
						"SpanKind":         "server",
						"PeerTags":         []string{"peer.service:auth"},
						"HTTPMethod":       "GET",
						"HTTPEndpoint":     "/users",
					},
				},
			},
		},
	}

	raw, err := msgpack.Marshal(wire)
	if err != nil {
		t.Fatalf("marshal msgpack: %v", err)
	}

	payload, err := DecodeV06Stats(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("DecodeV06Stats: %v", err)
	}

	if payload.Hostname != "web-1" || payload.Env != "prod" || payload.Version != "1.2.3" {
		t.Errorf("unexpected metadata: %+v", payload)
	}
	if len(payload.Buckets) != 1 {
		t.Fatalf("expected 1 bucket, got %d", len(payload.Buckets))
	}
	b := payload.Buckets[0]
	if b.StartUnixNano != 1700000000_000_000_000 || b.DurationUnixNano != 10_000_000_000 {
		t.Errorf("unexpected bucket timestamps: start=%d dur=%d", b.StartUnixNano, b.DurationUnixNano)
	}
	if len(b.Groups) != 1 {
		t.Fatalf("expected 1 group, got %d", len(b.Groups))
	}
	g := b.Groups[0]
	if g.Service != "api" || g.Name != "http.request" || g.Resource != "GET /users" {
		t.Errorf("unexpected group identity: %+v", g)
	}
	if g.HTTPStatusCode != 200 || g.Hits != 5 || g.TopLevelHits != 5 || g.Errors != 1 || g.DurationNs != 125_000_000 {
		t.Errorf("unexpected group counters: %+v", g)
	}
	if g.OkLatency == nil || g.OkLatency.Count != 4 {
		t.Errorf("unexpected OkLatency: %+v", g.OkLatency)
	}
	if g.ErrorLatency == nil || g.ErrorLatency.Count != 1 {
		t.Errorf("unexpected ErrorLatency: %+v", g.ErrorLatency)
	}
}

func TestDecodeV06Stats_InvalidMsgpack(t *testing.T) {
	_, err := DecodeV06Stats(bytes.NewReader([]byte{0xc1}))
	if err == nil {
		t.Error("expected error for invalid msgpack")
	}
}
