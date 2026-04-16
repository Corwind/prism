// Package config handles loading application configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds all configuration for prism.
type Config struct {
	// Receiver settings.
	ReceiverAddr string
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	MaxBodySize  int64

	// Exporter settings.
	OTLPEndpoint  string
	OTLPProtocol  string // "http" (default) or "grpc"
	OTLPInsecure  bool
	ExportTimeout time.Duration

	// Logging.
	LogLevel  string
	LogFormat string

	// Metrics.
	MetricsAddr string
}

// Load reads configuration from environment variables with sensible defaults.
func Load() (Config, error) {
	cfg := Config{
		ReceiverAddr:  envOrDefault("PRISM_RECEIVER_ADDR", ":8126"),
		ReadTimeout:   envDurationOrDefault("PRISM_READ_TIMEOUT", 30*time.Second),
		WriteTimeout:  envDurationOrDefault("PRISM_WRITE_TIMEOUT", 30*time.Second),
		MaxBodySize:   envInt64OrDefault("PRISM_MAX_BODY_SIZE", 10*1024*1024),
		OTLPEndpoint:  os.Getenv("PRISM_OTLP_ENDPOINT"),
		OTLPProtocol:  envOrDefault("PRISM_OTLP_PROTOCOL", "http"),
		OTLPInsecure:  envBoolOrDefault("PRISM_OTLP_INSECURE", true),
		ExportTimeout: envDurationOrDefault("PRISM_EXPORT_TIMEOUT", 30*time.Second),
		LogLevel:      envOrDefault("PRISM_LOG_LEVEL", "info"),
		LogFormat:     envOrDefault("PRISM_LOG_FORMAT", "json"),
		MetricsAddr:   envOrDefault("PRISM_METRICS_ADDR", ":9090"),
	}

	if cfg.OTLPEndpoint == "" {
		return cfg, fmt.Errorf("PRISM_OTLP_ENDPOINT is required")
	}
	if cfg.OTLPProtocol != "http" && cfg.OTLPProtocol != "grpc" {
		return cfg, fmt.Errorf("PRISM_OTLP_PROTOCOL must be \"http\" or \"grpc\", got %q", cfg.OTLPProtocol)
	}

	return cfg, nil
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envDurationOrDefault(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func envInt64OrDefault(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}

func envBoolOrDefault(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}
