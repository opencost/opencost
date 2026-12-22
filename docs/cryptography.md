# Cryptography in OpenCost

This document lists where OpenCost uses cryptography and the state of post-quantum (PQ) support for each part. It also sets out a migration plan and the project's FIPS 140-3 position.

Last reviewed: 13 December 2026. Statements marked **unverified** were not tested when this was written. `TODO(maintainer)` marks decisions and facts that the maintainers need to supply.

## Components

| Component | Language and crypto library | Image |
|-----------|-----------------------------|-------|
| OpenCost exporter (`cmd/costmodel`) | Go standard library (`crypto/tls`, `crypto/x509`). Built with `CGO_ENABLED=0` (`justfile`), so it does not use OpenSSL. | `Dockerfile.cross`: Alpine with `ca-certificates` |
| OpenCost UI ([opencost-ui](https://github.com/opencost/opencost-ui)) | nginx with OpenSSL at runtime, Node.js at build time | `nginx:alpine`; the builder stage is `node:20-alpine` |
| Parquet exporter ([opencost-parquet-exporter](https://github.com/opencost/opencost-parquet-exporter)) | Python `ssl` module, which uses the system OpenSSL | `python:3.11-bookworm` |
| Release signing | cosign keyless signing with Sigstore | GitHub Actions |

## Inventory: OpenCost exporter

All modules declare `go 1.27.3` (`go.mod`, `core/go.mod`, `modules/*/go.mod`). Release images are built with `actions/setup-go` and `go-version: stable` (`.github/actions/build-container`), so the toolchain is the latest stable Go at build time. It is at least 1.27.3. To see the Go version of a release binary, run `go version -m` on the binary in the image.

No OpenCost TLS configuration sets `CurvePreferences`, `CipherSuites` or `MaxVersion`. The TLS configurations that OpenCost builds itself, for the Prometheus, kubelet and storage clients, set `MinVersion` to TLS 1.2. Key exchange, cipher suites and signature algorithms therefore follow the Go defaults. The cloud SDKs listed below use the Go defaults too: a search of their module sources found no `CurvePreferences` setting.

### Outbound connections

Module versions are the ones the exporter build selects: `cmd/costmodel` is built in the root module, so run `go list -m <module>` from the repository root. `core/go.mod` can require older versions.

| Connection | Code | TLS and server verification | Client credentials |
|------------|------|-----------------------------|--------------------|
| Prometheus-compatible query API (Prometheus data source) | `modules/prometheus-source/pkg/prom/config.go`, `prom.go` | TLS 1.2 or later when `PROMETHEUS_SERVER_ENDPOINT` is `https`. System roots by default. With mTLS, the roots are `/etc/ssl/cert.pem` plus `PROM_MTLS_AUTH_CA_FILE`. With `KUBE_RBAC_PROXY_ENABLED`, the root is the service account's `service-ca.crt`. `INSECURE_SKIP_VERIFY=true` turns verification off (default `false`). | mTLS client certificate (`PROM_MTLS_AUTH_CRT_FILE`, `PROM_MTLS_AUTH_KEY_FILE`); basic auth (`DB_BASIC_AUTH_USERNAME`, `DB_BASIC_AUTH_PW`); bearer token (`DB_BEARER_TOKEN`); with `KUBE_RBAC_PROXY_ENABLED`, the in-cluster service account token |
| Kubelet `stats/summary` (Collector data source) | `pkg/costmodel/nodeclientconfig.go`, `core/pkg/nodestats/` | TLS 1.2 or later. The root is the service account's `ca.crt`. `NODESTATS_INSECURE=true` turns verification off (default `false`). Requests go directly to the node, or through the API server proxy (`NODESTATS_FORCE_KUBE_PROXY`). `NODESTATS_LOCAL_PROXY` replaces the API server URL for proxied requests, and its scheme decides whether they use TLS: `http://localhost:8001` is plain HTTP. | Service account bearer token, except when `NODESTATS_LOCAL_PROXY` is set: then no request carries a bearer token. Optional client certificate (`NODESTATS_CERT_FILE`, `NODESTATS_KEY_FILE`) |
| Kubernetes API server | `k8s.io/client-go` v0.36.0 | client-go defaults. In cluster, the root is the service account's `ca.crt`; otherwise the kubeconfig sets it. | Service account token or kubeconfig credentials |
| Cloud billing and pricing APIs | AWS: `aws-sdk-go` v1.55.8 and `aws-sdk-go-v2` v1.41.7. Azure: `azure-sdk-for-go` v68, `azcore`, `azidentity`. GCP: `google.golang.org/api`, `cloud.google.com/go/bigquery`, `golang.org/x/oauth2`. Also the Alibaba, Oracle, DigitalOcean and other provider packages under `pkg/cloud/`. | SDK defaults: TLS with system roots | Per provider: access keys, web identity or workload identity tokens, managed identity, service account keys |
| Bucket storage: S3 and Azure Blob | `core/pkg/storage/`: S3 (`minio-go` v7), Azure Blob (`azblob`) | `http_config.tls_config` sets `ca_file`, `server_name` and `insecure_skip_verify`; the minimum is TLS 1.2. Verification is off when either `http_config.insecure_skip_verify` or `http_config.tls_config.insecure_skip_verify` is `true` (both default `false`). For S3, `insecure: true` selects plain HTTP. | Per backend; optional client certificate (`cert_file`, `key_file`) |
| Bucket storage: GCS | `core/pkg/storage/gcsstorage.go`: `cloud.google.com/go/storage` v1.62.3 | No TLS settings: `GCSConfig` has only `bucket` and `service_account`. The client library's defaults apply: HTTPS to `storage.googleapis.com` over a copy of Go's `http.DefaultTransport` (`cloud.google.com/go/auth` v0.23.2), so system roots and the Go TLS defaults. The library's `STORAGE_EMULATOR_HOST` environment variable replaces the endpoint, and uses plain HTTP when it has no scheme. | Service account key JSON (`service_account`), otherwise Application Default Credentials |
| Cluster storage | `core/pkg/storage/clusterstorage.go` | `https` only when a TLS client configuration is set and verification is on. Otherwise `http`. | As configured |

### Inbound listeners

The API listener (`API_PORT`, default 9003) and the MCP HTTP listener (`MCP_HTTP_PORT`, default 8081) serve plain HTTP. #4331 tracks TLS for both listeners, configured with `TLS_CERT_FILE` and `TLS_KEY_FILE`, with a minimum of TLS 1.2. Once that is in place, these listeners use the Go server defaults described below.

The `agent` subcommand (`pkg/cmd/agent/agent.go`) serves `/metrics` and `/healthz` over plain HTTP on all interfaces. The port is the `--port` flag, or `KUBECOST_METRICS_PORT` (default 9005). It has no TLS option; #4331 covers only the API and MCP listeners.

### Image signing

`.github/actions/sign-image` signs release and `develop` images by digest. It uses cosign keyless signing (`sigstore/cosign-installer` v3.10.1) and GitHub Actions OIDC, and attests SLSA v1 provenance (`cosign attest --type slsaprovenance1`).

| Item | Algorithm | Source |
|------|-----------|--------|
| Signing key | Ephemeral ECDSA P-256, one per signature | Certificate in the v1.121.5 image signature |
| Fulcio certificate | Valid for 10 minutes, issued by `sigstore-intermediate`, signed with `ecdsa-with-SHA384` | Same |
| Fulcio root and intermediate | ECDSA P-384, expiring in 2031 | `trusted_root.json` in [sigstore/root-signing](https://github.com/sigstore/root-signing) |
| Rekor transparency log keys | ECDSA P-256 (`rekor.sigstore.dev`), Ed25519 (`log2025-1.rekor.sigstore.dev`) | Same |
| Certificate transparency log keys | ECDSA P-256 | Same |

## Post-quantum status

### Go: key exchange is hybrid by default

The local Go 1.27.3 source (`crypto/tls/defaults.go`) and the [Go GODEBUG history](https://go.dev/doc/godebug) show:

- Go 1.24 and later enable `X25519MLKEM768` by default (GODEBUG `tlsmlkem`). Go 1.26 and later also enable `SecP256r1MLKEM768` and `SecP384r1MLKEM1024` (GODEBUG `tlssecpmlkem`).
- The preference order in Go 1.27.3 is `X25519MLKEM768`, `SecP256r1MLKEM768`, `SecP384r1MLKEM1024`, `MLKEM1024`, `X25519`, P-256, P-384, P-521. `MLKEM1024` on its own is not enabled by default.
- The default TLS 1.3 signature algorithms list ML-DSA-44, ML-DSA-65 and ML-DSA-87 first. Go can therefore verify ML-DSA certificates, but the servers OpenCost connects to present RSA or ECDSA certificates (**unverified** for each endpoint).

Every TLS client in the exporter offers hybrid post-quantum key exchange, because none of them sets `CurvePreferences`. Whether a connection uses it depends on the server.

| Peer | Server-side hybrid key exchange |
|------|---------------------------------|
| Prometheus, Thanos, Mimir and other Go-based query endpoints | Expected when the server is built with Go 1.24 or later and does not restrict its curves. **Unverified.** |
| kube-rbac-proxy in front of Prometheus | Same as above. **Unverified.** |
| Kubernetes API server and kubelet | Expected for builds with Go 1.24 or later. Managed control planes may terminate TLS elsewhere. **Unverified.** |
| AWS, Azure, GCP and other cloud API endpoints | **Unverified.** `TODO(maintainer)`: probe the endpoints OpenCost uses, and link to each provider's statement. |
| S3-compatible, GCS and Azure Blob storage | **Unverified.** |

To check a connection, read `tls.ConnectionState().CurveID` from the Go client. Or run `openssl s_client -groups X25519MLKEM768 -connect <host>:443` with OpenSSL 3.5 or later. Run the probe from inside the cluster: a TLS-intercepting proxy on the path changes the result.

### Components outside Go

| Component | Version checked | Hybrid key exchange | How it was checked |
|-----------|-----------------|---------------------|--------------------|
| UI runtime: `nginx:alpine` (`sha256:15306c4d7466…`) | Alpine 3.24.4, nginx 1.31.11, libssl3/libcrypto3 3.5.10-r0 | Yes. The OpenSSL default groups start with `X25519MLKEM768`. | `strings` on `libssl` in the image |
| UI build: `node:20-alpine` (`sha256:fb4cd12c85ee…`, created 15 April 2026) | Node.js 20.20.2, bundled OpenSSL 3.0.19 | No. OpenSSL 3.0 has no ML-KEM. Node.js uses TLS here only to fetch packages at build time. | `strings` on the `node` binary |
| Newer Node.js images, for comparison: `node:22-alpine` (22.24.0), `node:24-alpine` (24.24.0), both created 9 December 2026 | Bundled OpenSSL whose default groups start with `X25519MLKEM768` | Yes | `strings` on the `node` binary |
| Parquet exporter: `python:3.11-bookworm` (`sha256:44a0a52367a6…`, created 4 December 2026) | Python 3.11.18, Debian 12 `libssl3` 3.0 | No. OpenSSL 3.0 has no ML-KEM. This covers the exporter's calls to the OpenCost API and to S3 (`boto3`), Azure Blob and GCS. | `dpkg` status in the image |
| For comparison: `python:3.11-slim-trixie` (created 24 November 2026) | Debian 13 OpenSSL 3.5.9 | Expected, because Python's `ssl` module keeps the OpenSSL default groups. **Unverified.** | `dpkg` status in the image |

The UI's nginx listens on plain HTTP and proxies to the exporter over `http://`, so today it does no TLS. Exporter TLS (#4331) alone does not change this. The UI's [nginx template](https://github.com/opencost/opencost-ui/blob/6f832194a6d6d360ae9e41981c907c3fa3ec6a47/default.nginx.conf.template) hard-codes `proxy_pass http://model/` and `proxy_pass http://model/inferenceCost/`, and `API_SERVER` (the chart's `opencost.ui.apiServer`) sets only the upstream host. An `https://` upstream needs a UI change as well. That change also needs `proxy_ssl_verify on` and `proxy_ssl_trusted_certificate`, because nginx does not verify upstream certificates by default. With both changes, both ends would support `X25519MLKEM768` (**unverified**).

## Migration plan

`TODO(maintainer)`: confirm the target dates and owners.

| Phase | Target | Work | Status |
|-------|--------|------|--------|
| 1. Hybrid key exchange in Go | Now | Keep the Go toolchain current, and leave `CurvePreferences` unset. Do not set `GODEBUG=tlsmlkem=0` or `tlssecpmlkem=0` in images or charts. | Done, through the Go defaults |
| 2. Hybrid key exchange outside Go | Proposed: 31 March 2027 | opencost-ui: move the builder image from `node:20-alpine` to `node:22-alpine` or `node:24-alpine`, and update `.nvmrc`. Parquet exporter: move to a Debian 13 based Python image, such as `python:3.11-slim-trixie`, or a newer Python. | Not started |
| 3. Check the servers | Proposed: 30 June 2027 | Probe Prometheus, the kubelet, the API server, the cloud APIs and storage endpoints as described above. Record the results in this document. | Not started |
| 4. Post-quantum signatures | When Sigstore supports ML-DSA | Image signing: move to ML-DSA keys and certificates once the Sigstore public-good instance (Fulcio, Rekor) and cosign support them. `TODO(maintainer)`: link the Sigstore tracking issue. TLS certificates: no OpenCost change is expected, because Go 1.27 already verifies ML-DSA. The cluster CA, cloud providers and public CAs must issue ML-DSA certificates first. | Waiting on Sigstore and certificate issuers |

Operators who want to require post-quantum key exchange can use the `tlskex` GODEBUG setting. Per the Go GODEBUG history, it was backported to Go 1.27.5. `GODEBUG=tlskex=pq` allows only post-quantum and hybrid key exchanges, and disables TLS 1.2. Connections to servers without hybrid support then fail, so this is not a default.

## FIPS 140-3

`TODO(maintainer)`: confirm the project's position. Suggested wording:

> OpenCost is not FIPS 140-3 validated. The Go native FIPS 140-3 module is usable by building OpenCost with `GOFIPS140`. The project does not build, test or publish such images.

Facts for that decision:

- `GOFIPS140` is a build-time setting, and it defaults to `off`. `GOFIPS140=latest` builds the Go Cryptographic Module from the toolchain's own source (`src/crypto/internal/fips140`), not from a frozen version. A version such as `v1.26.0`, or the alias `certified` or `inprocess`, selects a frozen version from `lib/fips140`; see [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140). In the Go 1.27.3 toolchain:
  - `lib/fips140/certified.txt` names `v1.0.0-c2097c7c`;
  - `lib/fips140/inprocess.txt` names `v1.26.0`.

  `TODO(maintainer)`: record the CMVP certificate number before citing it.
- At run time, `GODEBUG=fips140=on` or `fips140=only` selects FIPS 140-3 mode.
- In FIPS 140-3 mode, Go 1.27.3 still allows the hybrid key exchanges `X25519MLKEM768`, `SecP256r1MLKEM768` and `SecP384r1MLKEM1024` (`crypto/tls/defaults_fips140.go`).
- The Go GODEBUG history notes that `tlsauth=pq` panics with the v1.0.0 module, because that module has no ML-DSA.
- The exporter is built without cgo, so a FIPS build relies on the Go module alone and not on OpenSSL.
- If the project claims FIPS support, add a CI job that builds with `GOFIPS140` and runs the tests with `GODEBUG=fips140=only`.
