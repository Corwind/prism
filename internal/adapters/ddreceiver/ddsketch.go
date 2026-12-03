package ddreceiver

import (
	"fmt"
	"math"
	"sort"

	"prism/internal/domain"

	"google.golang.org/protobuf/encoding/protowire"
)

// ddsketchData is the decoded form of a Datadog DDSketch protobuf message.
type ddsketchData struct {
	gamma       float64
	indexOffset float64
	zeroCount   float64
	posBins     map[int32]float64
}

// DecodeDDSketch decodes a protobuf-encoded Datadog DDSketch (containing span
// durations in nanoseconds) into a domain.LatencyDistribution bucketed by
// bounds (in seconds). If raw is empty or has zero observations, it returns nil, nil.
func DecodeDDSketch(raw []byte, bounds []float64) (*domain.LatencyDistribution, error) {
	if len(raw) == 0 {
		return nil, nil
	}

	sk, err := parseDDSketchProto(raw)
	if err != nil {
		return nil, fmt.Errorf("parse ddsketch: %w", err)
	}

	if sk.zeroCount == 0 && len(sk.posBins) == 0 {
		return nil, nil
	}

	if len(sk.posBins) > 0 && (sk.gamma <= 1.0 || math.IsNaN(sk.gamma) || math.IsInf(sk.gamma, 0)) {
		return nil, fmt.Errorf("invalid ddsketch gamma: %v", sk.gamma)
	}

	distBounds := make([]float64, len(bounds))
	copy(distBounds, bounds)
	dist := &domain.LatencyDistribution{
		Bounds:       distBounds,
		BucketCounts: make([]uint64, len(bounds)+1),
	}

	if sk.zeroCount > 0 {
		n := uint64(math.Round(sk.zeroCount))
		if n > 0 {
			dist.Count += n
			dist.BucketCounts[0] += n
			dist.MinSeconds = 0
			dist.MaxSeconds = 0
			dist.HasMinMax = true
		}
	}

	midFactor := (1.0 + sk.gamma) / 2.0
	for idx, rawCount := range sk.posBins {
		if rawCount <= 0 || math.IsNaN(rawCount) || math.IsInf(rawCount, 0) {
			continue
		}
		n := uint64(math.Round(rawCount))
		if n == 0 {
			continue
		}

		// Representative value in nanoseconds for bin idx, converted to seconds.
		valNs := math.Pow(sk.gamma, float64(idx)-sk.indexOffset) * midFactor
		if math.IsNaN(valNs) || math.IsInf(valNs, 0) || valNs < 0 {
			continue
		}
		valSec := valNs / 1e9

		bucketIdx := sort.SearchFloat64s(dist.Bounds, valSec)
		dist.BucketCounts[bucketIdx] += n
		dist.Count += n
		dist.SumSeconds += valSec * float64(n)

		if !dist.HasMinMax {
			dist.MinSeconds = valSec
			dist.MaxSeconds = valSec
			dist.HasMinMax = true
		} else {
			if valSec < dist.MinSeconds {
				dist.MinSeconds = valSec
			}
			if valSec > dist.MaxSeconds {
				dist.MaxSeconds = valSec
			}
		}
	}

	if dist.Count == 0 {
		return nil, nil
	}
	return dist, nil
}

func parseDDSketchProto(b []byte) (ddsketchData, error) {
	var sk ddsketchData

	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return sk, protowire.ParseError(n)
		}
		b = b[n:]

		switch num {
		case 1: // mapping (IndexMapping)
			if typ != protowire.BytesType {
				return sk, fmt.Errorf("unexpected wire type %d for mapping", typ)
			}
			msg, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return sk, protowire.ParseError(m)
			}
			b = b[m:]
			if err := parseIndexMapping(msg, &sk); err != nil {
				return sk, err
			}
		case 2: // positiveValues (Store)
			if typ != protowire.BytesType {
				return sk, fmt.Errorf("unexpected wire type %d for positiveValues", typ)
			}
			msg, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return sk, protowire.ParseError(m)
			}
			b = b[m:]
			if err := parseStore(msg, &sk); err != nil {
				return sk, err
			}
		case 4: // zeroCount (double)
			if typ != protowire.Fixed64Type {
				return sk, fmt.Errorf("unexpected wire type %d for zeroCount", typ)
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return sk, protowire.ParseError(m)
			}
			b = b[m:]
			sk.zeroCount = math.Float64frombits(v)
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return sk, protowire.ParseError(m)
			}
			b = b[m:]
		}
	}

	return sk, nil
}

func parseIndexMapping(b []byte, sk *ddsketchData) error {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]

		switch num {
		case 1: // gamma (double)
			if typ != protowire.Fixed64Type {
				return fmt.Errorf("unexpected wire type %d for gamma", typ)
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
			sk.gamma = math.Float64frombits(v)
		case 2: // indexOffset (double)
			if typ != protowire.Fixed64Type {
				return fmt.Errorf("unexpected wire type %d for indexOffset", typ)
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
			sk.indexOffset = math.Float64frombits(v)
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

func parseStore(b []byte, sk *ddsketchData) error {
	var (
		contiguousCounts []float64
		contiguousOffset int32
	)

	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]

		switch num {
		case 1: // map<sint32, double> binCounts
			if typ != protowire.BytesType {
				return fmt.Errorf("unexpected wire type %d for binCounts entry", typ)
			}
			entry, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
			k, v, err := parseBinCountEntry(entry)
			if err != nil {
				return err
			}
			if sk.posBins == nil {
				sk.posBins = make(map[int32]float64)
			}
			sk.posBins[k] += v
		case 2: // repeated double contiguousBinCounts (packed or unpacked)
			switch typ {
			case protowire.BytesType:
				packed, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				for len(packed) > 0 {
					v, k := protowire.ConsumeFixed64(packed)
					if k < 0 {
						return protowire.ParseError(k)
					}
					packed = packed[k:]
					contiguousCounts = append(contiguousCounts, math.Float64frombits(v))
				}
			case protowire.Fixed64Type:
				v, m := protowire.ConsumeFixed64(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				contiguousCounts = append(contiguousCounts, math.Float64frombits(v))
			default:
				return fmt.Errorf("unexpected wire type %d for contiguousBinCounts", typ)
			}
		case 3: // sint32 contiguousBinIndexOffset
			if typ != protowire.VarintType {
				return fmt.Errorf("unexpected wire type %d for contiguousBinIndexOffset", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
			contiguousOffset = int32(protowire.DecodeZigZag(v))
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}

	if len(contiguousCounts) > 0 {
		if sk.posBins == nil {
			sk.posBins = make(map[int32]float64, len(contiguousCounts))
		}
		for i, c := range contiguousCounts {
			if c > 0 {
				sk.posBins[contiguousOffset+int32(i)] += c
			}
		}
	}

	return nil
}

func parseBinCountEntry(b []byte) (int32, float64, error) {
	var (
		key int32
		val float64
	)
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, 0, protowire.ParseError(n)
		}
		b = b[n:]

		switch num {
		case 1: // sint32 key
			if typ != protowire.VarintType {
				return 0, 0, fmt.Errorf("unexpected wire type %d for binCounts key", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, 0, protowire.ParseError(m)
			}
			b = b[m:]
			key = int32(protowire.DecodeZigZag(v))
		case 2: // double value
			if typ != protowire.Fixed64Type {
				return 0, 0, fmt.Errorf("unexpected wire type %d for binCounts value", typ)
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return 0, 0, protowire.ParseError(m)
			}
			b = b[m:]
			val = math.Float64frombits(v)
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return 0, 0, protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return key, val, nil
}
