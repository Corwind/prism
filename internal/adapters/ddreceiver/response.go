package ddreceiver

// TraceResponse is returned after accepting traces, containing sampling rate directives.
type TraceResponse struct {
	RateByService map[string]float64 `json:"rate_by_service"`
}

// DefaultTraceResponse returns a response that instructs the tracer to keep all traces.
func DefaultTraceResponse() TraceResponse {
	return TraceResponse{
		RateByService: map[string]float64{
			"service:,env:": 1.0,
		},
	}
}
