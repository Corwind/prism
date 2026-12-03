package config_test

import (
	"os"
	"testing"

	"prism/internal/config"
)

func TestLoad_RequiresOTLPEndpoint(t *testing.T) {
	if err := os.Unsetenv("PRISM_OTLP_ENDPOINT"); err != nil {
		t.Fatalf("unsetenv: %v", err)
	}
	_, err := config.Load()
	if err == nil {
		t.Error("expected error when PRISM_OTLP_ENDPOINT is not set")
	}
}

func TestLoad_InvalidProtocol(t *testing.T) {
	t.Setenv("PRISM_OTLP_ENDPOINT", "http://localhost:4318/v1/traces")
	t.Setenv("PRISM_OTLP_PROTOCOL", "websocket")

	_, err := config.Load()
	if err == nil {
		t.Error("expected error for invalid PRISM_OTLP_PROTOCOL")
	}
}

func TestLoad_GRPCProtocol(t *testing.T) {
	t.Setenv("PRISM_OTLP_ENDPOINT", "localhost:4317")
	t.Setenv("PRISM_OTLP_PROTOCOL", "grpc")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.OTLPProtocol != "grpc" {
		t.Errorf("OTLPProtocol = %q, want %q", cfg.OTLPProtocol, "grpc")
	}
}

func TestLoad_Defaults(t *testing.T) {
	t.Setenv("PRISM_OTLP_ENDPOINT", "http://localhost:4318/v1/traces")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.OTLPProtocol != "http" {
		t.Errorf("OTLPProtocol = %q, want %q", cfg.OTLPProtocol, "http")
	}
	if cfg.ReceiverAddr != ":8126" {
		t.Errorf("ReceiverAddr = %q, want %q", cfg.ReceiverAddr, ":8126")
	}
	if cfg.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "info")
	}
	if cfg.LogFormat != "json" {
		t.Errorf("LogFormat = %q, want %q", cfg.LogFormat, "json")
	}
	if cfg.MetricsAddr != ":9090" {
		t.Errorf("MetricsAddr = %q, want %q", cfg.MetricsAddr, ":9090")
	}
	if cfg.MaxBodySize != 10*1024*1024 {
		t.Errorf("MaxBodySize = %d, want %d", cfg.MaxBodySize, 10*1024*1024)
	}
	if cfg.OTLPEndpoint != "http://localhost:4318/v1/traces" {
		t.Errorf("OTLPEndpoint = %q, want %q", cfg.OTLPEndpoint, "http://localhost:4318/v1/traces")
	}
}

func TestLoad_CustomValues(t *testing.T) {
	t.Setenv("PRISM_OTLP_ENDPOINT", "http://custom:4318/v1/traces")
	t.Setenv("PRISM_RECEIVER_ADDR", ":9999")
	t.Setenv("PRISM_LOG_LEVEL", "debug")
	t.Setenv("PRISM_LOG_FORMAT", "text")
	t.Setenv("PRISM_MAX_BODY_SIZE", "5242880")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.ReceiverAddr != ":9999" {
		t.Errorf("ReceiverAddr = %q, want %q", cfg.ReceiverAddr, ":9999")
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "debug")
	}
	if cfg.LogFormat != "text" {
		t.Errorf("LogFormat = %q, want %q", cfg.LogFormat, "text")
	}
	if cfg.MaxBodySize != 5242880 {
		t.Errorf("MaxBodySize = %d, want %d", cfg.MaxBodySize, 5242880)
	}
}

func TestLoad_MetricsEndpointDerivation(t *testing.T) {
	t.Run("http derives /v1/metrics from /v1/traces", func(t *testing.T) {
		t.Setenv("PRISM_OTLP_ENDPOINT", "http://localhost:4318/v1/traces")
		cfg, err := config.Load()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.OTLPMetricsEndpoint != "http://localhost:4318/v1/metrics" {
			t.Errorf("OTLPMetricsEndpoint = %q, want http://localhost:4318/v1/metrics", cfg.OTLPMetricsEndpoint)
		}
	})

	t.Run("grpc reuses OTLPEndpoint", func(t *testing.T) {
		t.Setenv("PRISM_OTLP_PROTOCOL", "grpc")
		t.Setenv("PRISM_OTLP_ENDPOINT", "otel-collector:4317")
		cfg, err := config.Load()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.OTLPMetricsEndpoint != "otel-collector:4317" {
			t.Errorf("OTLPMetricsEndpoint = %q, want otel-collector:4317", cfg.OTLPMetricsEndpoint)
		}
	})

	t.Run("explicit override wins", func(t *testing.T) {
		t.Setenv("PRISM_OTLP_ENDPOINT", "http://localhost:4318/v1/traces")
		t.Setenv("PRISM_OTLP_METRICS_ENDPOINT", "http://metrics-host:4318/v1/metrics")
		cfg, err := config.Load()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.OTLPMetricsEndpoint != "http://metrics-host:4318/v1/metrics" {
			t.Errorf("OTLPMetricsEndpoint = %q, want http://metrics-host:4318/v1/metrics", cfg.OTLPMetricsEndpoint)
		}
	})
}
