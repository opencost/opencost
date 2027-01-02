# OpenCost Data Sources - Collector

The OpenCost Collector is a data source implementation which provides OpenCost with the metrics and metadata required to calculate cost allocation. The collector is responsible for gathering data from various sources, such as Kubernetes, cloud providers, and other external systems, and transforming it into a format that can be consumed by the OpenCost API.

## GPU activity across a container's devices

Go callers can check whether their data source implements `collector.GPUActivityQuerier`
and call `QueryGPUActivity(start, end)` for one aligned Collector window, such as
10:00–10:10 UTC at the default 10-minute resolution. A scrape at 10:10 belongs
to the next window. Each result identifies a pod UID and container.

- `Complete` counts scrapes with one valid `DCGM_FI_PROF_GR_ENGINE_ACTIVE` reading
  per assigned GPU.
- `Quiet` counts complete scrapes where every reading is zero. If two GPUs
  alternate between 0 and 1 on four scrapes, the result is 0 of 4. If they
  rise and fall together, the result is 2 of 4.

The Collector needs a running container with an `nvidia.com/gpu` limit and
matching physical GPU UUIDs in Kubernetes `allocatedResourcesStatus` and DCGM.
The feature targets dedicated GPUs. Shared and MIG devices are unsupported.
When the assignment is unavailable or no scrape is complete, the container
has no result. Older data without these observations cannot be backfilled
from averages and peaks. The counts describe sampled engine activity only.
They do not measure idle duration or change allocation costs.
