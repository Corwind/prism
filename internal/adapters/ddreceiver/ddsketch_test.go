package ddreceiver

import (
	"math"
	"testing"

	"prism/internal/domain"

	"google.golang.org/protobuf/encoding/protowire"
)

// encodeTestDDSketch builds a valid DDSketch protobuf message for testing.
func encodeTestDDSketch(gamma, offset, zeroCount float64, sparse map[int32]float64, contiguousOffset int32, contiguous []float64) []byte {
	var out []byte

	// Field 1: IndexMapping
	var mapping []byte
	mapping = protowire.AppendTag(mapping, 1, protowire.Fixed64Type)
	mapping = protowire.AppendFixed64(mapping, math.Float64bits(gamma))
	if offset != 0 {
		mapping = protowire.AppendTag(mapping, 2, protowire.Fixed64Type)
		mapping = protowire.AppendFixed64(mapping, math.Float64bits(offset))
	}
	out = protowire.AppendTag(out, 1, protowire.BytesType)
	out = protowire.AppendBytes(out, mapping)

	// Field 2: positiveValues Store
	if len(sparse) > 0 || len(contiguous) > 0 {
		var store []byte
		for k, v := range sparse {
			var entry []byte
			entry = protowire.AppendTag(entry, 1, protowire.VarintType)
			entry = protowire.AppendVarint(entry, protowire.EncodeZigZag(int64(k)))
			entry = protowire.AppendTag(entry, 2, protowire.Fixed64Type)
			entry = protowire.AppendFixed64(entry, math.Float64bits(v))
			store = protowire.AppendTag(store, 1, protowire.BytesType)
			store = protowire.AppendBytes(store, entry)
		}
		if len(contiguous) > 0 {
			var packed []byte
			for _, v := range contiguous {
				packed = protowire.AppendFixed64(packed, math.Float64bits(v))
			}
			store = protowire.AppendTag(store, 2, protowire.BytesType)
			store = protowire.AppendBytes(store, packed)
			store = protowire.AppendTag(store, 3, protowire.VarintType)
			store = protowire.AppendVarint(store, protowire.EncodeZigZag(int64(contiguousOffset)))
		}
		out = protowire.AppendTag(out, 2, protowire.BytesType)
		out = protowire.AppendBytes(out, store)
	}

	// Field 4: zeroCount
	if zeroCount != 0 {
		out = protowire.AppendTag(out, 4, protowire.Fixed64Type)
		out = protowire.AppendFixed64(out, math.Float64bits(zeroCount))
	}

	return out
}

func TestDecodeDDSketch_Empty(t *testing.T) {
	dist, err := DecodeDDSketch(nil, domain.DefaultLatencyBounds)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if dist != nil {
		t.Errorf("expected nil dist for empty input, got %+v", dist)
	}
}

func TestDecodeDDSketch_ContiguousAndZero(t *testing.T) {
	gamma := 1.015625
	// Choose index for ~50ms = 50_000_000 ns -> log(5e7)/log(1.015625) ≈ 1144.6
	idx50ms := int32(math.Floor(math.Log(50_000_000) / math.Log(gamma)))
	raw := encodeTestDDSketch(gamma, 0, 2, nil, idx50ms, []float64{3, 0, 1})

	dist, err := DecodeDDSketch(raw, domain.DefaultLatencyBounds)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if dist == nil {
		t.Fatal("expected non-nil dist")
	}
	if dist.Count != 6 {
		t.Errorf("Count = %d, want 6", dist.Count)
	}
	if len(dist.BucketCounts) != len(domain.DefaultLatencyBounds)+1 {
		t.Fatalf("BucketCounts len = %d, want %d", len(dist.BucketCounts), len(domain.DefaultLatencyBounds)+1)
	}
	// zeroCount=2 should land in bucket 0 (<= 0.001s)
	if dist.BucketCounts[0] != 2 {
		t.Errorf("BucketCounts[0] = %d, want 2", dist.BucketCounts[0])
	}
	// ~50ms samples (4 total) should land around 0.05s or 0.1s bucket
	var sumBuckets uint64
	for _, c := range dist.BucketCounts {
		sumBuckets += c
	}
	if sumBuckets != 6 {
		t.Errorf("sum of BucketCounts = %d, want 6", sumBuckets)
	}
	if !dist.HasMinMax || dist.MinSeconds != 0 || dist.MaxSeconds < 0.04 || dist.MaxSeconds > 0.07 {
		t.Errorf("unexpected Min/Max: min=%v max=%v", dist.MinSeconds, dist.MaxSeconds)
	}
}

func TestDecodeDDSketch_SparseBins(t *testing.T) {
	gamma := 1.015625
	idx10ms := int32(math.Floor(math.Log(10_000_000) / math.Log(gamma)))
	idx2s := int32(math.Floor(math.Log(2_000_000_000) / math.Log(gamma)))
	raw := encodeTestDDSketch(gamma, 0, 0, map[int32]float64{
		idx10ms: 5,
		idx2s:   2,
	}, 0, nil)

	dist, err := DecodeDDSketch(raw, domain.DefaultLatencyBounds)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if dist == nil {
		t.Fatal("expected non-nil dist")
	}
	if dist.Count != 7 {
		t.Errorf("Count = %d, want 7", dist.Count)
	}
	// Expected sum ≈ 5*0.01 + 2*2.0 = 4.05s
	if math.Abs(dist.SumSeconds-4.05) > 0.2 {
		t.Errorf("SumSeconds = %v, expected ~4.05", dist.SumSeconds)
	}
}

func TestDecodeDDSketch_InvalidGamma(t *testing.T) {
	raw := encodeTestDDSketch(1.0, 0, 0, map[int32]float64{10: 1}, 0, nil)
	_, err := DecodeDDSketch(raw, domain.DefaultLatencyBounds)
	if err == nil {
		t.Error("expected error for gamma <= 1.0")
	}
}

func TestDecodeDDSketch_CorruptBytes(t *testing.T) {
	_, err := DecodeDDSketch([]byte{0xff, 0xff, 0xff}, domain.DefaultLatencyBounds)
	if err == nil {
		t.Error("expected error for corrupt protobuf")
	}
}
