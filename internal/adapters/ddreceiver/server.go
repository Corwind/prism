package ddreceiver

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"prism/internal/domain"
	"prism/internal/ports"
)

// MaxBodySize is the maximum allowed request body size (10 MB).
const MaxBodySize = 10 * 1024 * 1024

// Option configures the Server.
type Option func(*Server)

// WithReadTimeout sets the HTTP server read timeout.
func WithReadTimeout(d time.Duration) Option {
	return func(s *Server) { s.readTimeout = d }
}

// WithWriteTimeout sets the HTTP server write timeout.
func WithWriteTimeout(d time.Duration) Option {
	return func(s *Server) { s.writeTimeout = d }
}

// WithStatsIngester configures the handler for Datadog v0.6 client stats.
func WithStatsIngester(ingester ports.StatsIngester) Option {
	return func(s *Server) { s.statsIngester = ingester }
}

// Server is the HTTP server that receives Datadog trace payloads.
type Server struct {
	addr          string
	ingester      ports.TraceIngester
	statsIngester ports.StatsIngester
	logger        *slog.Logger
	server        *http.Server
	readTimeout   time.Duration
	writeTimeout  time.Duration
}

// New creates a new Server with the given address, ingester, logger, and options.
func New(addr string, ingester ports.TraceIngester, logger *slog.Logger, opts ...Option) *Server {
	s := &Server{
		addr:     addr,
		ingester: ingester,
		logger:   logger,
	}

	for _, opt := range opts {
		opt(s)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /info", s.handleInfo)
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("PUT /v0.4/traces", s.handleV04Traces)
	mux.HandleFunc("POST /v0.4/traces", s.handleV04Traces)
	mux.HandleFunc("PUT /v1.0/traces", s.handleV10Traces)
	mux.HandleFunc("POST /v1.0/traces", s.handleV10Traces)
	mux.HandleFunc("PUT /v0.6/stats", s.handleStats)
	mux.HandleFunc("POST /v0.6/stats", s.handleStats)
	// Remote Configuration: tracers poll this endpoint for dynamic config
	// updates. We don't serve remote config, so respond with a well-formed
	// empty payload rather than 404 (which makes tracers log errors).
	mux.HandleFunc("GET /v0.7/config", s.handleRemoteConfig)
	mux.HandleFunc("POST /v0.7/config", s.handleRemoteConfig)

	s.server = &http.Server{
		Addr:         addr,
		Handler:      loggingMiddleware(logger, mux),
		ReadTimeout:  s.readTimeout,
		WriteTimeout: s.writeTimeout,
	}

	return s
}

// Start begins listening in a background goroutine.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.logger.Info("ddreceiver listening", "addr", ln.Addr().String())

	go func() {
		if err := s.server.Serve(ln); err != nil && err != http.ErrServerClosed {
			s.logger.Error("server error", "error", err)
		}
	}()
	return nil
}

// Shutdown gracefully shuts down the server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.server.Shutdown(ctx)
}

// logClose closes c and logs any error at warn level. Close errors on
// already-consumed HTTP bodies are usually benign but can flag resource leaks.
func (s *Server) logClose(resource string, c io.Closer) {
	if err := c.Close(); err != nil {
		s.logger.Warn("close failed", "resource", resource, "error", err)
	}
}

func (s *Server) handleInfo(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(DefaultInfoResponse()); err != nil {
		s.logger.Warn("write /info response failed", "error", err)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// decompressBody returns a reader that transparently decompresses gzip
// bodies based on the Content-Encoding header.
func decompressBody(r *http.Request, body io.Reader) (io.ReadCloser, error) {
	if r.Header.Get("Content-Encoding") == "gzip" {
		gz, err := gzip.NewReader(body)
		if err != nil {
			return nil, err
		}
		return gz, nil
	}
	return io.NopCloser(body), nil
}

func (s *Server) handleV04Traces(w http.ResponseWriter, r *http.Request) {
	body := http.MaxBytesReader(w, r.Body, MaxBodySize)
	defer s.logClose("request body", body)

	reader, err := decompressBody(r, body)
	if err != nil {
		DecodeErrorsTotal.WithLabelValues("v0.4").Inc()
		http.Error(w, "gzip decompress error: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer s.logClose("decompress reader", reader)

	traces, err := DecodeV04(reader)
	if err != nil {
		DecodeErrorsTotal.WithLabelValues("v0.4").Inc()
		http.Error(w, "decode error: "+err.Error(), http.StatusBadRequest)
		return
	}

	batch := domain.TraceBatch{
		Traces:          traces,
		TracerLanguage:  r.Header.Get("Datadog-Meta-Lang"),
		TracerVersion:   r.Header.Get("Datadog-Meta-Tracer-Version"),
		LanguageVersion: r.Header.Get("Datadog-Meta-Lang-Version"),
		RuntimeID:       r.Header.Get("Datadog-Meta-Lang-Interpreter"),
		ContainerID:     r.Header.Get("Datadog-Container-ID"),
		Hostname:        r.Header.Get("Datadog-Meta-Hostname"),
	}

	TracesReceivedTotal.WithLabelValues("v0.4").Add(float64(len(traces)))
	SpansReceivedTotal.Add(float64(batch.TotalSpans()))

	if err := s.ingester.Ingest(r.Context(), batch); err != nil {
		s.logger.Error("ingest error", "error", err)
		http.Error(w, "ingest error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(DefaultTraceResponse()); err != nil {
		s.logger.Warn("write v0.4 trace response failed", "error", err)
	}
}

func (s *Server) handleV10Traces(w http.ResponseWriter, r *http.Request) {
	body := http.MaxBytesReader(w, r.Body, MaxBodySize)
	defer s.logClose("request body", body)

	reader, err := decompressBody(r, body)
	if err != nil {
		DecodeErrorsTotal.WithLabelValues("v1.0").Inc()
		http.Error(w, "gzip decompress error: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer s.logClose("decompress reader", reader)

	batch, err := DecodeV10(reader)
	if err != nil {
		DecodeErrorsTotal.WithLabelValues("v1.0").Inc()
		http.Error(w, "decode error: "+err.Error(), http.StatusBadRequest)
		return
	}

	// Supplement from headers if v1.0 payload fields are empty
	if batch.TracerLanguage == "" {
		batch.TracerLanguage = r.Header.Get("Datadog-Meta-Lang")
	}
	if batch.TracerVersion == "" {
		batch.TracerVersion = r.Header.Get("Datadog-Meta-Tracer-Version")
	}

	TracesReceivedTotal.WithLabelValues("v1.0").Add(float64(len(batch.Traces)))
	SpansReceivedTotal.Add(float64(batch.TotalSpans()))

	if err := s.ingester.Ingest(r.Context(), batch); err != nil {
		s.logger.Error("ingest error", "error", err)
		http.Error(w, "ingest error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(DefaultTraceResponse()); err != nil {
		s.logger.Warn("write v1.0 trace response failed", "error", err)
	}
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	body := http.MaxBytesReader(w, r.Body, MaxBodySize)
	defer s.logClose("stats body", body)

	if s.statsIngester == nil {
		_, _ = io.Copy(io.Discard, body)
		w.WriteHeader(http.StatusOK)
		return
	}

	reader, err := decompressBody(r, body)
	if err != nil {
		DecodeErrorsTotal.WithLabelValues("v0.6").Inc()
		http.Error(w, "gzip decompress error: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer s.logClose("stats decompress reader", reader)

	payload, err := DecodeV06Stats(reader)
	if err != nil {
		DecodeErrorsTotal.WithLabelValues("v0.6").Inc()
		http.Error(w, "decode error: "+err.Error(), http.StatusBadRequest)
		return
	}

	// Supplement metadata from headers when payload fields are empty.
	if payload.Lang == "" {
		payload.Lang = r.Header.Get("Datadog-Meta-Lang")
	}
	if payload.TracerVersion == "" {
		payload.TracerVersion = r.Header.Get("Datadog-Meta-Tracer-Version")
	}
	if payload.ContainerID == "" {
		payload.ContainerID = r.Header.Get("Datadog-Container-ID")
	}
	if payload.Hostname == "" {
		payload.Hostname = r.Header.Get("Datadog-Meta-Hostname")
	}

	StatsBucketsReceivedTotal.Add(float64(len(payload.Buckets)))
	StatsGroupsReceivedTotal.Add(float64(payload.TotalGroups()))

	if err := s.statsIngester.IngestStats(r.Context(), payload); err != nil {
		s.logger.Error("stats ingest error", "error", err)
		http.Error(w, "ingest error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

// handleRemoteConfig responds to the Remote Configuration polling endpoint.
// Prism does not serve dynamic configuration, so we reply with a well-formed
// empty payload that tracers accept as "no updates available".
func (s *Server) handleRemoteConfig(w http.ResponseWriter, r *http.Request) {
	// Drain the body (tracers POST a client-state payload here) without parsing it.
	body := http.MaxBytesReader(w, r.Body, MaxBodySize)
	_, _ = io.Copy(io.Discard, body)
	defer s.logClose("remote config body", body)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte(`{"targets":"","target_files":[],"client_configs":[]}`)); err != nil {
		s.logger.Warn("write /v0.7/config response failed", "error", err)
	}
}
