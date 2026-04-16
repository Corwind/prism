// Package main is the composition root for prism.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"prism/internal/adapters/ddreceiver"
	"prism/internal/adapters/otlpexporter"
	"prism/internal/adapters/otlpgrpcexporter"
	"prism/internal/app"
	"prism/internal/config"
	"prism/internal/ports"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		os.Exit(1)
	}

	logger := setupLogger(cfg.LogLevel, cfg.LogFormat)

	// Outbound adapter: OTLP exporter → ClickHouse / OTel Collector.
	exporter, err := newExporter(cfg, logger)
	if err != nil {
		logger.Error("failed to create exporter", "error", err)
		os.Exit(1)
	}

	// Application service: processing pipeline.
	pipeline := app.NewTracePipeline(exporter, logger)

	// Inbound adapter: Datadog Agent API receiver.
	receiver := ddreceiver.New(cfg.ReceiverAddr, pipeline, logger,
		ddreceiver.WithReadTimeout(cfg.ReadTimeout),
		ddreceiver.WithWriteTimeout(cfg.WriteTimeout),
	)

	// Prometheus metrics server.
	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", promhttp.Handler())
	metricsServer := &http.Server{
		Addr:         cfg.MetricsAddr,
		Handler:      metricsMux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}
	go func() {
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server error", "error", err)
		}
	}()

	// Start receiver.
	if err := receiver.Start(); err != nil {
		logger.Error("failed to start receiver", "error", err)
		os.Exit(1)
	}

	logger.Info("prism started",
		"receiver", cfg.ReceiverAddr,
		"otlp_endpoint", cfg.OTLPEndpoint,
		"metrics", cfg.MetricsAddr,
	)

	// Block until shutdown signal.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	logger.Info("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Shutdown order: stop receiving → flush metrics → flush exports.
	if err := receiver.Shutdown(shutdownCtx); err != nil {
		logger.Error("receiver shutdown error", "error", err)
	}
	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("metrics shutdown error", "error", err)
	}
	if err := exporter.Shutdown(shutdownCtx); err != nil {
		logger.Error("exporter shutdown error", "error", err)
	}

	logger.Info("shutdown complete")
}

func newExporter(cfg config.Config, logger *slog.Logger) (ports.TraceExporter, error) {
	switch cfg.OTLPProtocol {
	case "grpc":
		var opts []otlpgrpcexporter.Option
		if cfg.OTLPInsecure {
			opts = append(opts, otlpgrpcexporter.WithInsecure())
		}
		return otlpgrpcexporter.New(cfg.OTLPEndpoint, logger, opts...)
	default:
		return otlpexporter.New(cfg.OTLPEndpoint, logger,
			otlpexporter.WithTimeout(cfg.ExportTimeout),
		), nil
	}
}

func setupLogger(level, format string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: lvl}

	var handler slog.Handler
	if format == "text" {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}

	return slog.New(handler)
}
