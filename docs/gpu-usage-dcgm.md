# GPU Usage and DCGM Metrics

OpenCost prices NVIDIA GPUs from Kubernetes allocation and reports GPU usage from the NVIDIA DCGM exporter. This guide lists the DCGM series OpenCost currently reads, the labels those queries need, and how the Allocation API computes `gpuUsageAverage`, `gpuUsageMax`, `gpuEfficiency`, and `gpuCost`.

## Metrics OpenCost reads

OpenCost queries two DCGM exporter series:

| Metric | Role in OpenCost |
|--------|------------------|
| `DCGM_FI_PROF_GR_ENGINE_ACTIVE` | Container GPU utilization, as a 0–1 ratio. Source of `gpuUsageAverage` and `gpuUsageMax`. |
| `DCGM_FI_DEV_DEC_UTIL` | Device identity, container-to-GPU mapping, and device uptime. OpenCost uses the labels and timestamps. The decoder-utilization value is unused. |

Prometheus queries (`modules/prometheus-source/pkg/prom/metricsquerier.go`):

```promql
# gpuUsageAverage
avg(avg_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}[<window>]))
  by (container, pod, namespace, pod_uid, cluster_id)

# gpuUsageMax
max(max_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}[<window>]))
  by (container, pod, namespace, pod_uid, cluster_id)

# gpuAllocation device / model / UUID
avg(avg_over_time(DCGM_FI_DEV_DEC_UTIL{container!="", <clusterFilter>}[<window>]))
  by (container, pod, namespace, device, modelName, UUID, pod_uid, cluster_id)
```

KubeModel device queries use the same two series, grouped by `UUID` (and by `UUID`, `pod_uid`, `container` for per-device usage). The collector data source (`COLLECTOR_DATA_SOURCE_ENABLED=true`) scrapes the same names from DCGM exporter pods on port `9400`. Discovery matches pod labels `app`, `app.kubernetes.io/name`, or `app.kubernetes.io/component` against `dcgm-exporter`.

`<window>` is the allocation query duration. `cluster_id` is the default `PROM_CLUSTER_ID_LABEL`. `<clusterFilter>` is empty unless `CURRENT_CLUSTER_ID_FILTER_ENABLED=true`.

GPU **request** and **hours** come from Kubernetes and OpenCost metrics, separately from DCGM:

```promql
avg(avg_over_time(container_gpu_allocation{container!="", container!="POD", node!="", <clusterFilter>}[<window>]))
  by (container, pod, namespace, node, uid, cluster_id)

avg(avg_over_time(kube_pod_container_resource_requests{resource=~"nvidia_com_gpu|nvidia[.]com/gpu", container!="",container!="POD", node!="", <clusterFilter>}[<window>]))
  by (container, pod, namespace, node, uid, cluster_id)
```

If the `container_gpu_allocation` query returns any results for the window, OpenCost uses those values for GPU hours. Otherwise it uses the `kube_pod_container_resource_requests` GPU request query. Shared-GPU detection queries integer `kube_pod_container_resource_requests` and sets `gpuAllocation.isGPUShared` from `nvidia_com_gpu_shared` or `nvidia_com_gpu`.

## Allocation API fields

`GET /allocation` returns GPU usage under nested objects. `GET /allocation/summary` exposes `gpuUsageAverage` at the top level.

| JSON field | Location on `/allocation` | Meaning |
|------------|---------------------------|---------|
| `gpuUsageAverage` | `gpuAllocation.gpuUsageAverage` | Window average of `DCGM_FI_PROF_GR_ENGINE_ACTIVE` for the container. `null` when the series is missing. |
| `gpuUsageMax` | `rawAllocationOnly.gpuUsageMax` | Window maximum of the same series. Present on unaggregated allocations only. |
| `gpuRequestAverage` | `gpuAllocation.gpuRequestAverage` | Average GPU request (or `container_gpu_allocation`) over the window. |
| `gpuEfficiency` | top-level | Usage-to-request ratio. See formula below. |
| `gpuHours` | top-level | `gpuRequestAverage × (minutes / 60)`. |
| `gpuCount` | top-level | `gpuHours / (minutes / 60)`. |
| `gpuCost` | top-level | `gpuHours ×` node GPU hourly price (`node_gpu_hourly_cost`). |
| `gpuDevice`, `gpuModel`, `gpuUUID` | `gpuAllocation` | From `DCGM_FI_DEV_DEC_UTIL` labels. Device names containing `nvidia` are stored as `nvidia`. |

`gpuCost` follows reserved GPU time and the node price. `gpuUsageAverage` does not scale `gpuCost` on the Allocation API. Inference cost tracking can scale GPU cost by `gpuUsageAverage` when `cost_basis=usage`; see [AI Inference Cost Tracking](inference-cost-tracking.md).

### Formulas

From `core/pkg/opencost/allocation.go` and `pkg/costmodel/allocation_helpers.go`:

```
gpuUsageAverage = avg_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE)   # 0–1
gpuUsageMax     = max_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE)   # 0–1
gpuHours        = gpuRequestAverage × hours
gpuCost         = gpuHours × nodeGpuHourlyCost
```

`gpuEfficiency` (`Allocation.GPUEfficiency()`):

1. If `GPUAllocation`, `gpuRequestAverage`, or `gpuUsageAverage` is missing, efficiency is `0`.
2. If `gpuRequestAverage > 0` and `gpuUsageAverage > 0`, efficiency is `gpuUsageAverage / gpuRequestAverage`.
3. Else if `gpuUsageAverage == 0` or total GPU cost (`gpuCost + gpuCostAdjustment`) is `0`, efficiency is `0`.
4. Otherwise efficiency is `1`.

Without DCGM usage metrics, `gpuUsageAverage` stays `null` and `gpuEfficiency` stays `0`. GPU hours and `gpuCost` can still be present from the request/allocation queries.

When allocations are accumulated, `gpuUsageAverage` is a minutes-weighted average. `rawAllocationOnly` (and therefore `gpuUsageMax`) is cleared, because a max cannot be reconstructed from summed allocations. When OpenCost stitches query windows, `gpuUsageMax` keeps the larger of the two window maxima.

## Prerequisites

1. Run NVIDIA DCGM exporter on each GPU node and make its metrics available to OpenCost (Prometheus scrape, or the collector data source).
2. Enable Kubernetes mapping on the exporter (`--kubernetes` / `DCGM_EXPORTER_KUBERNETES=true`; the Helm chart turns this on). Mapping adds `pod`, `namespace`, and `container` from the kubelet pod-resources API. OpenCost GPU usage queries keep series with `container!=""`.
3. Keep `DCGM_FI_PROF_GR_ENGINE_ACTIVE` (or the 4.9+ equivalent name, exported under the name OpenCost queries) and `DCGM_FI_DEV_DEC_UTIL` in the exporter collector list. Both ship enabled in `default-counters.csv` before 4.9.0.
4. Profiling fields (`DCGM_FI_PROF_*`) need DCGM profiling support: NVIDIA datacenter Volta GPUs and newer, and `CAP_SYS_ADMIN` on the process that runs the DCGM host engine. NVIDIA’s container example uses `--cap-add SYS_ADMIN`. A remote host engine must itself have those privileges.
5. Confirm Prometheus (or the collector) stores `container`, `pod`, `namespace`, and preferably `pod_uid`. Device mapping also needs `device`, `modelName`, and `UUID`.

Useful checks:

```promql
DCGM_FI_PROF_GR_ENGINE_ACTIVE{container!=""}
DCGM_FI_DEV_DEC_UTIL{container!=""}
```

If those queries are empty, `gpuUsageAverage` stays `null` even when the pod requests `nvidia.com/gpu`.

### Default profiling counters

In dcgm-exporter `default-counters.csv` through 4.8.x, `DCGM_FI_PROF_GR_ENGINE_ACTIVE` is enabled. `DCGM_FI_PROF_SM_ACTIVE` and `DCGM_FI_PROF_SM_OCCUPANCY` are present as comments. OpenCost does not read the SM fields. Uncommenting them is optional for other dashboards and does not change OpenCost GPU usage.

## dcgm-exporter 4.9.0 metric names

dcgm-exporter 4.9.0 (2026-11-06) renamed default fields to the DCGM 4.7 names. OpenCost still queries the pre-4.9 names:

| Name OpenCost queries | Default name in dcgm-exporter 4.9.0+ |
|-----------------------|--------------------------------------|
| `DCGM_FI_PROF_GR_ENGINE_ACTIVE` | `DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO` |
| `DCGM_FI_DEV_DEC_UTIL` | `DCGM_FI_DEV_DEC_UTIL_RATIO` |

The graphics-engine field stays a 0–1 ratio under both names. With the 4.9.0 shipped collector list, Prometheus stores the new names, OpenCost usage queries return no series, and GPU device labels from `DCGM_FI_DEV_DEC_UTIL` disappear. Until OpenCost reads both names, keep the exporter on 4.8.x, or supply a custom counters file that still exports the names OpenCost queries.

4.9.0 also comments `DCGM_FI_PROF_SM_UTIL_RATIO` and `DCGM_FI_PROF_SM_OCCUPANCY_RATIO`, the renamed SM activity and occupancy fields.

## Known limitations

- **Engine activity vs SM occupancy.** DCGM defines graphics-engine activity as the fraction of time a graphics/compute context is bound and the graphics or compute pipe is busy. A value near `1` means the engine stayed busy. It does not report SM occupancy, tensor-pipe utilization, or framebuffer saturation. NVIDIA documents SM activity as the fraction of time at least one warp was active on a multiprocessor; that field is commented out of the default exporter list.
- **Window mean and max.** `avg_over_time` and `max_over_time` over the allocation window hide short idle gaps. A job that spikes and then sits idle can still show a moderate average and a high max.
- **Cost vs usage.** `gpuCost` follows reserved GPU hours and node price. Idle reserved GPUs still accrue `gpuCost`. Use `gpuUsageAverage` and `gpuEfficiency` to see utilization.
- **NVIDIA / DCGM only.** The usage path is implemented for the NVIDIA DCGM exporter. Other GPU vendors have no equivalent usage series in OpenCost today.
- **MIG.** Queries group by `UUID`, `device`, `container`, `pod`, and `namespace`. They do not group by MIG instance labels (`GPU_I_ID`, `GPU_I_PROFILE`). Treat MIG usage as best-effort until those labels are part of the query.
- **Shared GPUs.** `isGPUShared` comes from `nvidia_com_gpu_shared` requests. Usage is still the container’s `GR_ENGINE_ACTIVE` average.
- **Cluster filter.** GPU usage average/max queries group by the cluster label and currently omit the cluster filter used by most other allocation queries. Multi-cluster Prometheus installs should confirm series carry the expected cluster label.
- **Aggregation.** `gpuUsageMax` is available on raw container allocations. Aggregated `/allocation` responses drop `rawAllocationOnly`.

## Related

- Allocation formulas in `core/pkg/opencost/allocation.go` (`GPUEfficiency`, `GPUAllocation`, `RawAllocationOnlyData`)
- Query definitions in `modules/prometheus-source/pkg/prom/metricsquerier.go`
- Collector scrape list in `modules/collector-source/pkg/scrape/dcgm.go`
- [AI Inference Cost Tracking](inference-cost-tracking.md)
- [NVIDIA DCGM Exporter](https://docs.nvidia.com/datacenter/dcgm/latest/installation/install-dcgm-exporter.html)
- [DCGM profiling fields](https://docs.nvidia.com/datacenter/dcgm/latest/learn/modules/profiling.html)
