# AGENTS.md - OpenCost AI Agent Guide

This document provides guidance for AI assistants working with the OpenCost codebase.

## AI Assistant Behaviour

- Never include AI assistant session links or URLs (e.g. claude.ai) in commit messages or pull request bodies.

## Project Overview

OpenCost is an open source Kubernetes cost monitoring tool maintained by the Cloud Native Computing Foundation (CNCF). It provides real-time cost allocation, asset tracking, and cloud cost monitoring for Kubernetes clusters across multiple cloud providers.

**Key Features:**
- Real-time cost allocation by namespace, pod, controller, service, etc.
- Multi-cloud cost monitoring (AWS, Azure, GCP, Alibaba, Oracle, OTC, DigitalOcean, Scaleway)
- Dynamic on-demand pricing via cloud provider APIs
- CSV-based custom pricing for on-prem clusters
- MCP (Model Context Protocol) server for AI agent integration
- Prometheus metrics export

## Repository Structure

```
opencost/
├── cmd/costmodel/          # Main entry point (main.go)
├── core/                   # Core module (shared libraries)
│   └── pkg/
│       ├── clusters/       # Cluster management
│       ├── env/            # Environment variable utilities
│       ├── filter/         # Query filter implementations
│       ├── log/            # Structured logging
│       ├── model/          # Core data models
│       ├── opencost/       # OpenCost domain types (Allocation, Asset, CloudCost)
│       ├── storage/        # Storage abstractions
│       └── util/           # Utility packages
├── modules/
│   ├── collector-source/   # Custom metrics collector (alternative to Prometheus)
│   └── prometheus-source/  # Prometheus data source implementation
├── pkg/
│   ├── cloud/              # Cloud provider implementations
│   │   ├── aws/
│   │   ├── azure/
│   │   ├── gcp/
│   │   ├── alibaba/
│   │   ├── oracle/
│   │   ├── digitalocean/
│   │   ├── scaleway/
│   │   └── otc/            # Open Telekom Cloud
│   ├── cloudcost/          # Cloud cost processing pipeline
│   ├── clustercache/       # Kubernetes cluster caching
│   ├── cmd/costmodel/      # Cost model command implementation
│   ├── config/             # Configuration management
│   ├── costmodel/          # Core cost model logic and API handlers
│   ├── customcost/         # Custom cost plugin support
│   ├── env/                # Environment variable definitions
│   ├── mcp/                # MCP server implementation
│   └── metrics/            # Prometheus metrics
├── configs/                # Default pricing configurations
├── kubernetes/             # Kubernetes manifests (deprecated - use Helm)
├── protos/                 # Protocol buffer definitions
├── spec/                   # OpenCost specification
└── ui/                     # UI components (main UI in opencost/opencost-ui repo)
```

## Development Setup

### Prerequisites

- Go (see go.mod for the required version)
- Docker with `buildx` support, or Podman
- [just](https://github.com/casey/just) - command runner
- [Tilt](https://tilt.dev/) - for local Kubernetes development
- Kubernetes cluster (local, e.g. kind, or remote)
- Prometheus instance, unless using the Collector data source (see [Testing Collector Source on kind](#testing-collector-source-on-kind))

### Quick Start Commands

```bash
# Run all unit tests
just test

# Run tests for specific module
just test-core
just test-opencost
just test-prometheus-source
just test-collector-source

# Build local binary
just build-local

# Run locally with the Prometheus data source (requires Prometheus and optionally Kubernetes access)
PROMETHEUS_SERVER_ENDPOINT="http://127.0.0.1:9080" go run ./cmd/costmodel/main.go

# Start development environment with Tilt
tilt up
```

### Running Locally Without Kubernetes

With the Prometheus data source, set `PROMETHEUS_SERVER_ENDPOINT` to your Prometheus URL:

```bash
# Port-forward to Prometheus in your cluster
kubectl port-forward svc/prometheus-server 9080:80

# Run OpenCost
PROMETHEUS_SERVER_ENDPOINT="http://127.0.0.1:9080" go run ./cmd/costmodel/main.go
```

### Running Integration Tests

```bash
INTEGRATION=true just test-integration
```

### Testing Collector Source on kind

Use this to run a locally built image end to end with the Collector data source, with no Prometheus needed:

```bash
kind create cluster --name opencost-dev   # podman: export KIND_EXPERIMENTAL_PROVIDER=podman

# Build for the node's architecture (`docker info` / `podman info` shows it).
# Dockerfile.cross wraps a prebuilt binary.
(cd cmd/costmodel && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o costmodel-arm64 .)
docker build -f Dockerfile.cross --build-arg binarypath=./cmd/costmodel/costmodel-arm64 -t localhost/opencost:dev .

# Side-load the image instead of pushing it. With podman, use `podman save -o opencost.tar ...`
# and `kind load image-archive opencost.tar --name opencost-dev`.
kind load docker-image localhost/opencost:dev --name opencost-dev

cat > values.yaml <<'EOF'
opencost:
  exporter:
    image:
      fullImageName: localhost/opencost:dev
      pullPolicy: Never           # use the side-loaded image
    collectorDataSource:
      enabled: true
  prometheus:
    internal:
      enabled: false
EOF
helm install opencost opencost --repo https://opencost.github.io/opencost-helm-chart \
  -n opencost --create-namespace -f values.yaml
kubectl -n opencost logs deploy/opencost -f
```

Notes:

- Without persistence, these startup warnings are expected: `/var/configs permission denied` (falls back to in-memory), `failed to resolve path`, and `localhost:9003 connection refused`.
- Rebuild, `kind load`, then `kubectl -n opencost rollout restart deploy/opencost` to pick up a new image under the same tag.

## Build Commands

```bash
# Build local binary
just build-local

# Build multi-arch binaries
just build-binary <version>

# Build and push Docker image
just build <image-tag> <release-version>

# Validate protobuf definitions
just validate-protobuf
```

## Key Environment Variables

### Core Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `PROMETHEUS_SERVER_ENDPOINT` | (required) | Prometheus server URL |
| `API_PORT` | `9003` | OpenCost API port |
| `CLUSTER_ID` | auto-detected | Cluster identifier |
| `CONFIG_PATH` | `/var/configs` | Configuration directory |

### MCP Server

| Variable | Default | Description |
|----------|---------|-------------|
| `MCP_SERVER_ENABLED` | `false` | Enable MCP server |
| `MCP_HTTP_PORT` | `8081` | MCP server HTTP port |

### Admin Auth

| Variable | Default | Description |
|----------|---------|-------------|
| `ADMIN_TOKEN` | (unset) | Bearer token for admin endpoints. If unset, those endpoints return HTTP 503. |

Admin-protected endpoints. State-changing operations accept only the method shown; the old `GET` forms were removed with no alias:

- `POST /refreshPricing`
- `POST /serviceKey`
- `POST /logs/level`, `POST /logs/exclude` (the matching `GET` reads stay open)
- `GET /helmValues`
- `POST /cloudCost/rebuild`, `POST /cloudCost/repair`
- `GET /cloud/config/export`, `POST /cloud/config/enable`, `POST /cloud/config/disable`, `DELETE /cloud/config/delete`

Query parameters are unchanged, for example `POST /cloudCost/rebuild?commit=true` or `POST /cloud/config/enable?integrationKey=...&source=...`.

Admin responses carry `Cache-Control: no-store` and `Pragma: no-cache`. A missing or non-Bearer `Authorization` header returns 401 with `WWW-Authenticate: Bearer`, a wrong token returns 403, and an unset `ADMIN_TOKEN` returns 503. The token is compared by SHA-256 digest in constant time and is never logged.

**Breaking change:** deployments without `ADMIN_TOKEN` can no longer call these endpoints, and callers must use the methods above. Set `ADMIN_TOKEN` (for example via [opencost-helm-chart](https://github.com/opencost/opencost-helm-chart) `opencost.exporter.adminToken`) before using admin APIs.

### API Hardening

| Variable | Default | Description |
|----------|---------|-------------|
| `CORS_ALLOWED_ORIGINS` | (unset) | Comma-separated exact origins (for example `https://ui.example.com`) allowed to call the API from a browser. Unset sends no CORS headers. Wildcard entries are ignored. Responses carry `Vary: Origin`. |
| `MAX_QUERY_WINDOW` | `366d` | Longest window a query may span (allocation, assets, cloudCost, customCost, inferenceCost, kubemodel, autocomplete, MCP). Longer windows get HTTP 400. Accepts `h`, `d`, `w` units. |
| `MAX_QUERY_STEPS` | `9000` | Most steps (window / step, or the accumulate interval) one allocation query may produce. Over the limit gets HTTP 400. A single step longer than `MAX_QUERY_WINDOW` is refused too, because the last step is computed in full. Rounding a window out to calendar boundaries for `accumulate` is not counted. |
| `EMIT_DAEMONSET_ANNOTATIONS_METRIC` | `false` | Emit the `daemonset_annotations` metric on `/metrics` (and scrape it with the collector data source). It was emitted by default on the Prometheus path before. |
| `EMIT_DAEMONSET_ARGUMENTS_METRIC` | `false` | Emit the `daemonset_arguments` metric on `/metrics`, and scrape it when the collector data source is used. Container arguments can contain credentials, so enable it only if you need DaemonSet arguments in queries. |

The HTTP server sets `ReadHeaderTimeout` (10s), `ReadTimeout` (5m), `WriteTimeout` (15m), `IdleTimeout` (2m) and a 128 KiB request line and header limit. Request bodies on `POST` handlers are capped at 1 MiB. Filter expressions are limited to 32 KiB and 32 levels of parenthesis nesting. HTTP metrics (`kubecost_http_*`) label the `handler` by registered route (unknown paths share `unmatched`), not by raw URL path. Errors returned by `/refreshPricing` and similar responses have credential-looking text (private keys, client secrets, account keys, SAS signatures, bearer tokens, AWS keys) replaced by `REDACTED`.

### Cloud Providers

| Variable | Description |
|----------|-------------|
| `AWS_ACCESS_KEY_ID` | AWS authentication |
| `AWS_SECRET_ACCESS_KEY` | AWS authentication |
| `AWS_PRICING_CACHE_ENABLED` | Cache the AWS offer file on disk and revalidate it with a conditional request. Default `false` |
| `AWS_PRICING_CACHE_DIR` | Directory for the cached offer file. Default: a private `0700` directory under `os.TempDir()` |
| `AZURE_OFFER_ID` | Azure pricing offer ID |
| `AZURE_BILLING_ACCOUNT` | Azure billing account |
| `CLOUD_PROVIDER` | Force cloud provider (aws, azure, gcp, etc.) |
| `USE_CSV_PROVIDER` | Enable CSV-based custom pricing |
| `CSV_PATH` | Path to CSV pricing file |

#### AWS pricing offer file cache

`DownloadPricingData` re-fetches the region's offer file on every refresh. With
`AWS_PRICING_CACHE_ENABLED=true` the file is stored and revalidated with `If-None-Match`,
so an unchanged file costs one conditional request instead of a few hundred MB.

It is off by default because it needs local storage, which counts against the pod's
`ephemeral-storage` unless `AWS_PRICING_CACHE_DIR` is on a volume. Allow for two copies of
the offer file, because the old one is kept until its replacement has downloaded: about
1 GB for a single region. If the file does not fit, it is downloaded again without being
cached and caching is retried after an hour.

When OpenCost chooses the URL itself, it requests the all-region offer file (around 9 GB)
if nodes span regions, if a node is missing its region label, or at startup before the
cluster cache is populated. That file is never cached. A file set with `AWS_PRICING_URL` is
cached whatever its size, so a single-region cluster should set it to that region's offer
file, and a cluster that does want the all-region file cached can set it to that one and
allow about 20 GB.

Give each OpenCost instance its own cache directory. Two instances writing to the same one
can leave the wrong ETag beside a file, and stale pricing in use until the offer file next
changes. If the directory is on a persistent volume, use the `Recreate` deployment strategy
so that the old and new pods do not overlap during a rollout.

### Prometheus Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `PROMETHEUS_QUERY_TIMEOUT` | `120s` | Query timeout |
| `PROMETHEUS_QUERY_RESOLUTION_SECONDS` | `300` | Query resolution |
| `MAX_QUERY_CONCURRENCY` | `5` | Concurrent queries |
| `PROM_CLUSTER_ID_LABEL` | `cluster_id` | Cluster ID label name |

### Feature Flags

| Variable | Default | Description |
|----------|---------|-------------|
| `CLOUD_COST_ENABLED` | `false` | Enable cloud cost ingestion |
| `CARBON_ESTIMATES_ENABLED` | `false` | Enable carbon estimation |
| `COLLECTOR_DATA_SOURCE_ENABLED` | `false` | Use collector instead of Prometheus |

## API Endpoints

Main API runs on port 9003 by default:

| Endpoint | Description |
|----------|-------------|
| `GET /allocation` | Cost allocation data |
| `GET /allocation/summary` | Summarized allocation |
| `GET /assets` | Asset cost data |
| `GET /assets/carbon` | Asset carbon estimates |
| `GET /cloudCost` | Cloud cost data |
| `GET /customCost/status` | Custom cost status |
| `GET /metrics` | Prometheus metrics |

## Code Conventions

### Go Style

- Use structured logging via `github.com/opencost/opencost/core/pkg/log`
- Environment variables accessed through `pkg/env` or `core/pkg/env`
- Errors should be wrapped with context

**Before committing, always run:**
```bash
go fmt ./...
go vet ./...
```

### Module Structure

OpenCost uses Go workspace with multiple modules:
- `github.com/opencost/opencost` - Main module
- `github.com/opencost/opencost/core` - Core shared library
- `github.com/opencost/opencost/modules/prometheus-source` - Prometheus integration
- `github.com/opencost/opencost/modules/collector-source` - Metrics collector

When adding dependencies, ensure they're added to the correct module.

### Testing

- Unit tests use standard Go testing (`*_test.go` files)
- Integration tests require `INTEGRATION=true` environment variable
- Use mocks for external dependencies
- Test files should be co-located with implementation

### Logging

```go
import "github.com/opencost/opencost/core/pkg/log"

log.Infof("Processing allocation for window: %s", window)
log.Errorf("Failed to query Prometheus: %v", err)
log.Warnf("Missing pricing data, using defaults")
log.Debugf("Detailed debug information")
```

## Pull Request Guidelines

1. Link related issues using: `Fixes #123`, `Closes #456`
2. Describe user-facing changes and breaking changes
3. Include test coverage for new functionality
4. Run `just test` before submitting
5. Use signed commits (`Signed-off-by` header required)

## Architecture Notes

### Data Flow

1. **Prometheus** collects Kubernetes metrics (CPU, memory, etc.)
2. **OpenCost** queries Prometheus for resource usage data
3. **Cloud Provider** APIs provide pricing information
4. **Cost Model** combines usage × pricing to compute costs
5. **API/MCP** exposes cost data to users and AI agents

### Key Types

- `Allocation` - Cost allocation for a workload over a time window
- `Asset` - Infrastructure asset (node, disk, load balancer)
- `CloudCost` - Cloud service costs from billing APIs
- `Window` - Time range for queries

### Cloud Provider Detection

OpenCost auto-detects the cloud provider from:
1. `CLOUD_PROVIDER` environment variable (explicit override)
2. Kubernetes node labels
3. Instance metadata services

## Common Tasks

### Adding a New Cloud Provider

1. Create package under `pkg/cloud/<provider>/`
2. Implement the `models.Provider` interface
3. Add environment variables in `pkg/env/costmodel.go`
4. Register in `pkg/cloud/provider/provider.go`
5. Add default pricing config in `configs/`

### Adding a New API Endpoint

1. Add handler method to `pkg/costmodel/router.go` or appropriate file
2. Register route in `pkg/cmd/costmodel/costmodel.go`
3. Add tests in corresponding `*_test.go` file

### Modifying Protobuf Definitions

1. Edit `.proto` files in `protos/`
2. Run `./generate.sh` to regenerate Go code
3. Run `just validate-protobuf` to verify

## Cost Model Concepts

Core formulas from the OpenCost Specification (`spec/opencost-specv01.md`):

- **Total Cluster Costs** = Cluster Asset Costs + Cluster Overhead Costs
- **Cluster Asset Costs** = Resource Allocation Costs + Resource Usage Costs
- **Workload Costs** = max(request, usage) for CPU/memory resources
- **Idle Costs** = Allocation costs not attributed to any workload

## Useful Links

- [OpenCost Documentation](https://www.opencost.io/docs/)
- [OpenCost Specification](spec/opencost-specv01.md)
- [Helm Chart](https://github.com/opencost/opencost-helm-chart)
- [UI Repository](https://github.com/opencost/opencost-ui)
- [Integration Tests](https://github.com/opencost/opencost-integration-tests)
- [Plugins](https://github.com/opencost/opencost-plugins)
- [CNCF Slack #opencost](https://cloud-native.slack.com/archives/C03D56FPD4G)
