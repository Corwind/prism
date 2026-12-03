package domain

// DefaultLatencyBounds defines explicit histogram bucket upper bounds (in seconds)
// used when converting DDSketch latency summaries into OTLP explicit histograms.
var DefaultLatencyBounds = []float64{
	0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
	0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
}

// StatsPayload represents a decoded Datadog v0.6 client stats payload.
type StatsPayload struct {
	Hostname      string
	Env           string
	Version       string
	Lang          string
	TracerVersion string
	RuntimeID     string
	ContainerID   string
	Service       string
	Tags          []string
	Buckets       []StatsBucket
}

// TotalGroups returns the total number of GroupedStats entries across all buckets.
func (p StatsPayload) TotalGroups() int {
	total := 0
	for _, b := range p.Buckets {
		total += len(b.Groups)
	}
	return total
}

// StatsBucket is a time-windowed aggregation of span stats (delta values).
type StatsBucket struct {
	StartUnixNano    uint64
	DurationUnixNano uint64
	Groups           []GroupedStats
}

// GroupedStats holds delta RED metrics for a single span aggregation group.
type GroupedStats struct {
	Service        string
	Name           string
	Resource       string
	Type           string
	DBType         string
	HTTPStatusCode uint32
	HTTPMethod     string
	HTTPEndpoint   string
	GRPCStatusCode string
	SpanKind       string
	PeerTags       []string
	Synthetics     bool
	Hits           uint64
	TopLevelHits   uint64
	Errors         uint64
	DurationNs     uint64
	OkLatency      *LatencyDistribution
	ErrorLatency   *LatencyDistribution
}

// LatencyDistribution holds latency counts bucketed into explicit upper bounds (in seconds).
type LatencyDistribution struct {
	Count        uint64
	SumSeconds   float64
	MinSeconds   float64
	MaxSeconds   float64
	HasMinMax    bool
	Bounds       []float64
	BucketCounts []uint64 // len == len(Bounds) + 1
}

// Clone returns a deep copy of the LatencyDistribution.
func (d *LatencyDistribution) Clone() *LatencyDistribution {
	if d == nil {
		return nil
	}
	bounds := make([]float64, len(d.Bounds))
	copy(bounds, d.Bounds)
	counts := make([]uint64, len(d.BucketCounts))
	copy(counts, d.BucketCounts)
	return &LatencyDistribution{
		Count:        d.Count,
		SumSeconds:   d.SumSeconds,
		MinSeconds:   d.MinSeconds,
		MaxSeconds:   d.MaxSeconds,
		HasMinMax:    d.HasMinMax,
		Bounds:       bounds,
		BucketCounts: counts,
	}
}

// Merge adds another LatencyDistribution with matching bounds into d.
func (d *LatencyDistribution) Merge(other *LatencyDistribution) {
	if other == nil || other.Count == 0 {
		return
	}
	d.Count += other.Count
	d.SumSeconds += other.SumSeconds
	if other.HasMinMax {
		if !d.HasMinMax {
			d.MinSeconds = other.MinSeconds
			d.MaxSeconds = other.MaxSeconds
			d.HasMinMax = true
		} else {
			if other.MinSeconds < d.MinSeconds {
				d.MinSeconds = other.MinSeconds
			}
			if other.MaxSeconds > d.MaxSeconds {
				d.MaxSeconds = other.MaxSeconds
			}
		}
	}
	for i := 0; i < len(d.BucketCounts) && i < len(other.BucketCounts); i++ {
		d.BucketCounts[i] += other.BucketCounts[i]
	}
}

// CumulativeStatsSeries represents a single cumulative metric series ready for OTLP export.
type CumulativeStatsSeries struct {
	// Resource metadata.
	Service       string
	Env           string
	Version       string
	Hostname      string
	Lang          string
	TracerVersion string
	ContainerID   string

	// Group dimensions.
	Name           string
	Resource       string
	Type           string
	DBType         string
	HTTPStatusCode uint32
	HTTPMethod     string
	HTTPEndpoint   string
	GRPCStatusCode string
	SpanKind       string
	PeerTags       []string
	Synthetics     bool

	// Timestamps.
	StartTimeUnixNano uint64
	TimeUnixNano      uint64

	// Cumulative values.
	Hits         uint64
	TopLevelHits uint64
	Errors       uint64
	DurationNs   uint64
	OkLatency    *LatencyDistribution
	ErrorLatency *LatencyDistribution
}

// CumulativeStatsBatch is a snapshot of updated cumulative stats series to export as OTLP metrics.
type CumulativeStatsBatch struct {
	Series []CumulativeStatsSeries
}
