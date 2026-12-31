# Bingen output inventory

The regression harness validates persisted output, not a serialization of API responses or fixture expectations. The inventory below describes the production writer paths covered by the named matrix cases.

| Output | Production writer | Storage key | Agent configuration |
| --- | --- | --- | --- |
| `AllocationSet` | `NewComputePipelineExporter` through the allocation compute source | `federated/<cluster-name>/etl/bingen/allocations/<resolution>/<start-epoch>-<end-epoch>` | Legacy compute export is disabled by the agent's KubeModel pipeline configuration. |
| `AssetSet` | The same compute exporter through the asset compute source | `federated/<cluster-name>/etl/bingen/assets/<resolution>/<start-epoch>-<end-epoch>` | Legacy compute export is disabled by the agent's KubeModel pipeline configuration. |
| `NetworkInsightSet` | The same compute exporter through the network-insight compute source | `federated/<cluster-name>/etl/bingen/networkinsights/<resolution>/<start-epoch>-<end-epoch>` | Legacy compute export is disabled by the agent's KubeModel pipeline configuration. |
| `KubeModelSet` | The same compute exporter through the KubeModel compute source | `<application>/<cluster-uid>/kubemodel/<resolution>/<YYYY>/<MM>/<DD>/<YYYYMMDDhhmmss>` | Enabled by `EXPORT_KUBEMODEL=true`. |
| Collector `UpdateSet` | `Walinator` and `NewEventStorageExporter` | `<application>/<cluster-id>/collector/<YYYYMMDDhhmmss>.bingen` | Collector data source. |

Compute exporters use `NewBingenEncoder`, whose extension is empty. Their keys therefore have no `.bingen` suffix; a streaming configuration can instead add gzip compression. Collector uses `NewBingenFileEncoder` and writes `.bingen` files. The compute controller starts with the current window; a completed historical window requires an explicit harness invocation of the real compute source and production exporter. The harness must distinguish that invocation from the native agent pipeline.

Native KubeModel replay uses a separately built agent with the Collector's live scrape controller disabled at link time. This prevents live updates from overlapping the independently seeded telemetry; ordinary agent builds and the separate live acquisition and WAL restoration checks keep live scraping enabled. The native controller and production exporters are unchanged. Its hourly check waits for the UTC hour to close and for the controller to revisit it; the local and CI gate can therefore take over an hour per source. The fixture supplies simulated telemetry in advance, and only a window that has actually ended is eligible for validation.

The heartbeat exporter uses JSON and the diagnostics exporter uses gzipped JSON, not Bingen. Registered pipeline names alone do not establish that a production Bingen writer exists. The writer inventory is based on production encoder and exporter call sites, including extensionless keys; it must be updated when those sites change.

`go run ./tools/regression/cmd/verify-bingen --output <result directory> --decoder <bingen-inspect>` reads the four completed-day compute exports, checks them against the fixture's independently worked values and the API and CSV views, and requires each output to reject a truncated copy and a copy re-encoded with one wrong value. Its checks live in `internal/bingen`, together with the Collector WAL checks and the native KubeModel store and hour checks.
