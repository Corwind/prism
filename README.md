# Prism

Prism is a lightweight trace format converter that receives traces from Datadog-instrumented applications and exports them in [OpenTelemetry (OTLP)](https://opentelemetry.io/docs/specs/otlp/) format. It acts as a drop-in replacement for the Datadog Agent's trace intake, letting you keep your existing Datadog instrumentation while routing traces to any OTLP-compatible backend.

## Why Prism exists

Datadog's APM tracing libraries (`dd-trace-go`, `dd-trace-py`, etc.) speak a proprietary protocol based on MessagePack. If you want to move your trace storage to an open standard backend -- an OpenTelemetry Collector, ClickHouse, Jaeger, Grafana Tempo, or anything else that speaks OTLP -- you typically have to re-instrument your entire codebase.

Prism removes that barrier. Point your Datadog tracers at Prism instead of the Datadog Agent, and your traces flow to any OTLP backend with zero code changes.

```
Your Application                 Prism                     OTLP Backend
(dd-trace-*)        ──────►   Decode ► Convert ► Export   ──────►   OTel Collector
                    msgpack     Datadog → Domain → OTLP            ClickHouse
                    v0.4/v1.0                                      Jaeger / Tempo
                                                                   ...
```

## Features

- **Full Datadog protocol support** -- v0.4 (array-of-traces) and v1.0 (map with metadata/chunks) wire formats
- **OTLP export over HTTP or gRPC** -- choose the transport that fits your backend
- **128-bit trace ID support** -- reconstructs full W3C-compatible trace IDs from Datadog's `_dd.p.tid` field
- **Automatic span kind inference** -- maps Datadog span types (`web`, `http`, `sql`, `grpc`, ...) to OTLP span kinds
- **Prometheus metrics** -- built-in observability for received traces, export latency, errors, and pipeline health
- **Retry with exponential backoff** -- HTTP exporter retries on transient failures with jitter and `Retry-After` support
- **Graceful shutdown** -- ordered drain of receiver, metrics, and exporter on SIGINT/SIGTERM
- **Minimal footprint** -- single static binary, ~15 MB Docker image, no runtime dependencies

## Getting started

### Prerequisites

- [Go 1.26+](https://go.dev/dl/) (for building from source)
- An OTLP-compatible backend (e.g. [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/), [ClickHouse](https://clickhouse.com/), [Jaeger](https://www.jaegertracing.io/))

### Build from source

```bash
git clone https://github.com/Corwind/prism.git
cd prism
make build
```

The binary is written to `bin/prism`.

### Run

```bash
# Minimal -- export to a local OTel Collector over HTTP
PRISM_OTLP_ENDPOINT=http://localhost:4318/v1/traces ./bin/prism

# Export over gRPC
PRISM_OTLP_ENDPOINT=localhost:4317 PRISM_OTLP_PROTOCOL=grpc ./bin/prism
```

### Docker

```bash
# Build the image
make docker

# Run
docker run -p 8126:8126 -p 9090:9090 \
  -e PRISM_OTLP_ENDPOINT=http://otel-collector:4318/v1/traces \
  prism:latest
```

### Point your Datadog tracer at Prism

Configure the tracer to send traces to Prism instead of the Datadog Agent. For example, with `dd-trace-go`:

```go
import "gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"

tracer.Start(
    tracer.WithAgentAddr("localhost:8126"),
)
defer tracer.Stop()
```

Or via environment variable (works with any Datadog tracer):

```bash
export DD_AGENT_HOST=localhost
export DD_TRACE_AGENT_PORT=8126
```

## Configuration

All configuration is through environment variables.

### Receiver

| Variable | Default | Description |
|---|---|---|
| `PRISM_RECEIVER_ADDR` | `:8126` | Address for the Datadog trace receiver |
| `PRISM_READ_TIMEOUT` | `30s` | HTTP read timeout |
| `PRISM_WRITE_TIMEOUT` | `30s` | HTTP write timeout |
| `PRISM_MAX_BODY_SIZE` | `10485760` (10 MB) | Maximum request body size in bytes |

### Exporter

| Variable | Default | Description |
|---|---|---|
| `PRISM_OTLP_ENDPOINT` | *(required)* | OTLP endpoint URL |
| `PRISM_OTLP_PROTOCOL` | `http` | Transport protocol: `http` or `grpc` |
| `PRISM_OTLP_INSECURE` | `true` | Disable TLS verification (gRPC only) |
| `PRISM_EXPORT_TIMEOUT` | `30s` | Export request timeout (HTTP only) |

### Logging

| Variable | Default | Description |
|---|---|---|
| `PRISM_LOG_LEVEL` | `info` | Log level: `debug`, `info`, `warn`, `error` |
| `PRISM_LOG_FORMAT` | `json` | Log format: `json` or `text` |

### Metrics

| Variable | Default | Description |
|---|---|---|
| `PRISM_METRICS_ADDR` | `:9090` | Address for the Prometheus metrics endpoint |

Metrics are available at `GET /metrics` on the metrics port.

## Architecture

Prism follows hexagonal architecture (ports and adapters):

```
┌──────────────────────────────────────────────────────────┐
│                       Prism                              │
│                                                          │
│  ┌────────────┐    ┌──────────┐    ┌─────────────────┐   │
│  │  Inbound   │    │          │    │    Outbound      │   │
│  │  Adapter   │───►│ Pipeline │───►│    Adapter       │   │
│  │            │    │          │    │                   │   │
│  │ ddreceiver │    │ process  │    │ otlpexporter     │   │
│  │ (HTTP)     │    │ convert  │    │ otlpgrpcexporter │   │
│  └────────────┘    └──────────┘    └─────────────────┘   │
│                                                          │
│  Ports:                                                  │
│  - TraceIngester (inbound)                               │
│  - TraceExporter (outbound)                              │
│                                                          │
│  Domain:                                                 │
│  - Span, Trace, TraceBatch                               │
└──────────────────────────────────────────────────────────┘
```

**Inbound adapter** (`internal/adapters/ddreceiver`) -- HTTP server that accepts Datadog v0.4 and v1.0 trace payloads, decodes MessagePack, extracts tracer metadata from headers, and produces domain-model `TraceBatch` objects.

**Domain** (`internal/domain`) -- Protocol-agnostic trace model: `Span`, `Trace`, `TraceBatch` with typed attributes, 128-bit trace IDs, span kinds, and status codes.

**Pipeline** (`internal/app`) -- Chains processors and exports the result. Supports pluggable processors for filtering or enrichment, and a multi-exporter for fanning out to multiple backends.

**OTLP conversion** (`internal/otlp`) -- Converts the domain model to OTLP protobuf, grouping spans by service into `ResourceSpans` with proper OpenTelemetry semantic conventions.

**Outbound adapters** (`internal/adapters/otlpexporter`, `internal/adapters/otlpgrpcexporter`) -- Export OTLP protobuf over HTTP (with retry/backoff) or gRPC.

## API endpoints

Prism exposes the same API surface as the Datadog Agent trace intake:

| Method | Path | Description |
|---|---|---|
| `GET` | `/info` | Protocol capabilities (for tracer negotiation) |
| `GET` | `/health` | Health check |
| `POST/PUT` | `/v0.4/traces` | Datadog v0.4 trace intake |
| `POST/PUT` | `/v1.0/traces` | Datadog v1.0 trace intake |
| `POST/PUT` | `/v0.6/stats` | Stats intake (accepted, discarded) |

## Prometheus metrics

| Metric | Type | Labels | Description |
|---|---|---|---|
| `prism_http_requests_total` | Counter | method, path, status | Total HTTP requests received |
| `prism_http_request_duration_seconds` | Histogram | method, path | Request processing duration |
| `prism_traces_received_total` | Counter | version | Traces decoded by protocol version |
| `prism_spans_received_total` | Counter | | Total spans received |
| `prism_decode_errors_total` | Counter | version | Decode failures by protocol version |
| `prism_pipeline_batches_processed_total` | Counter | | Batches processed by the pipeline |
| `prism_pipeline_processing_errors_total` | Counter | | Pipeline processing errors |
| `prism_pipeline_processing_duration_seconds` | Histogram | | Pipeline processing duration |
| `prism_export_duration_seconds` | Histogram | | HTTP export duration |
| `prism_export_errors_total` | Counter | | HTTP export errors |
| `prism_spans_exported_total` | Counter | | Spans exported over HTTP |
| `prism_grpc_export_duration_seconds` | Histogram | | gRPC export duration |
| `prism_grpc_export_errors_total` | Counter | | gRPC export errors |
| `prism_grpc_spans_exported_total` | Counter | | Spans exported over gRPC |

## Development

### Prerequisites

- Go 1.26+
- [golangci-lint](https://golangci-lint.run/) (for linting)

### Common commands

```bash
make test          # Run tests with race detector and coverage
make test-short    # Run short tests only
make coverage      # Generate HTML coverage report
make lint          # Run linters
make fmt           # Format code
make vet           # Run go vet
make all           # fmt + vet + test + build
```

### Project layout

```
cmd/prism/              Entry point (composition root)
internal/
  adapters/
    ddreceiver/         Datadog trace receiver (HTTP, msgpack decoding)
    otlpexporter/       OTLP HTTP exporter (protobuf, retry logic)
    otlpgrpcexporter/   OTLP gRPC exporter
  app/                  Application services (pipeline, processors, multi-exporter)
  config/               Environment-based configuration
  domain/               Core domain model (Span, Trace, TraceBatch)
  otlp/                 Domain-to-OTLP protobuf conversion
  ports/                Interface definitions (TraceIngester, TraceExporter)
```

## Contributing

Contributions are welcome! Here's how to get started:

1. **Fork and clone** the repository
2. **Create a branch** for your change: `git checkout -b my-feature`
3. **Write tests first** -- Prism follows a test-driven workflow. Add or update tests in `*_test.go` files alongside the code you're changing.
4. **Make your changes** -- follow the existing patterns:
   - Domain logic goes in `internal/domain/`
   - New inbound/outbound integrations go in `internal/adapters/`
   - Keep the ports (interfaces) in `internal/ports/` minimal
5. **Run the full check suite**:
   ```bash
   make all    # fmt + vet + test + build
   make lint   # linter checks
   ```
6. **Commit** with a clear message describing the *why*, not just the *what*
7. **Open a pull request** against `main`

### Guidelines

- Follow [hexagonal architecture](https://alistair.cockburn.us/hexagonal-architecture/) -- domain types should never import adapter packages
- Keep dependencies minimal -- the project intentionally avoids heavy frameworks
- All new code should have tests. Aim for table-driven tests where appropriate
- Use the existing Prometheus metrics patterns when adding observability to new components
- Errors should be wrapped with context (`fmt.Errorf("doing X: %w", err)`)

### Ideas for contribution

- Additional outbound adapters (e.g. Kafka, file-based)
- Processor plugins (sampling, filtering, enrichment)
- Support for additional Datadog protocol versions
- Helm chart for Kubernetes deployment
- End-to-end integration tests with a real OTel Collector

## License

MIT License -- see [LICENSE](LICENSE) for details.
