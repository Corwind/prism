package ddreceiver

// InfoResponse is returned by the /info endpoint to advertise server capabilities
// to dd-trace-go tracers during protocol negotiation at startup.
type InfoResponse struct {
	Endpoints          []string    `json:"endpoints"`
	ClientDropP0s      bool        `json:"client_drop_p0s"`
	FeatureFlags       []string    `json:"feature_flags,omitempty"`
	PeerTags           []string    `json:"peer_tags,omitempty"`
	SpanMetaStructs    bool        `json:"span_meta_structs"`
	ObfuscationVersion int         `json:"obfuscation_version"`
	SpanEvents         bool        `json:"span_events"`
	Config             *InfoConfig `json:"config,omitempty"`
}

// InfoConfig holds agent configuration values exposed to tracers.
type InfoConfig struct {
	StatsdPort int    `json:"statsd_port,omitempty"`
	DefaultEnv string `json:"default_env,omitempty"`
}

// DefaultInfoResponse returns the info response for this server.
func DefaultInfoResponse() InfoResponse {
	return InfoResponse{
		Endpoints: []string{
			"/v0.4/traces",
			"/v0.6/stats",
			"/v1.0/traces",
		},
		ClientDropP0s:      true,
		SpanMetaStructs:    true,
		ObfuscationVersion: 1,
		SpanEvents:         true,
	}
}
