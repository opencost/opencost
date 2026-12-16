#!/usr/bin/env python3
"""Generate simulated baseline telemetry for historical Prometheus replay."""

import argparse
import datetime
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--anchor", required=True, help="captured UTC midnight in RFC3339")
    parser.add_argument("--node-uid", required=True)
    parser.add_argument("--pod-uid", required=True)
    parser.add_argument("--namespace-uid", required=True)
    parser.add_argument("--cluster-uid", default="")
    parser.add_argument("--pv-uid", default="")
    parser.add_argument("--pvc-uid", default="")
    parser.add_argument("--container", required=True)
    parser.add_argument("--fixture", type=Path, default=Path(__file__).with_name("baseline.json"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    anchor = datetime.datetime.fromisoformat(args.anchor.replace("Z", "+00:00"))
    if anchor.utcoffset() != datetime.timedelta(0) or anchor.time() != datetime.time():
        parser.error("anchor must be UTC midnight")
    end = int(anchor.timestamp())
    start = end - 86400
    fixture = json.loads(args.fixture.read_text(encoding="utf-8"))
    inputs = fixture["inputs"]
    cadence = inputs.get("resolution_seconds", 300)
    if cadence not in (60, 300):
        raise ValueError("supported replay cadences are one and five minutes")
    active = fixture.get("active_window")
    if active:
        active_start = end - int(active["start_hours_before_T"]) * 3600
        active_end = end - int(active["end_hours_before_T"]) * 3600
        if not start <= active_start < active_end <= end:
            raise ValueError("active window must lie within the replay day")
    node = {
        "cluster_id": "pilot", "node": "node-000000", "uid": args.node_uid,
        "provider_id": "pilot-provider", "instance_type": "simulated",
    }
    pod = {
        "cluster_id": "pilot", "namespace": "default", "pod": "pod-000000",
        "node": "node-000000", "uid": args.pod_uid, "container": args.container,
        "provider_id": "pilot-provider",
    }
    series = [
        ("up", {"job": "fixture"}, 1, "gauge"),
        ("kube_node_status_capacity_cpu_cores", node, inputs["node_cpu_cores"], "gauge"),
        ("kube_node_status_allocatable_cpu_cores", node, inputs["node_cpu_cores"], "gauge"),
        ("kube_node_status_capacity_memory_bytes", node, inputs["node_memory_bytes"], "gauge"),
        ("kube_node_status_allocatable_memory_bytes", node, inputs["node_memory_bytes"], "gauge"),
        ("node_cpu_hourly_cost", node, inputs["cpu_price"], "gauge"),
        ("node_ram_hourly_cost", node, inputs["memory_price"], "gauge"),
        ("node_total_hourly_cost", node, 0.08017 + inputs.get("gpu", {}).get("count", 0) * inputs.get("gpu", {}).get("price_per_hour", 0), "gauge"),
        ("kube_node_labels", {**node, **{f"label_{key}": value for key, value in inputs.get("node_labels", {}).items()}}, 1, "gauge"),
        ("kube_pod_container_status_running", pod, 1, "gauge"),
        ("kube_pod_labels", {**pod, **{f"label_{key}": value for key, value in inputs["pod_labels"].items()}}, 1, "gauge"),
        ("container_cpu_allocation", pod, inputs["container_cpu_allocation_cores"], "gauge"),
        ("container_memory_allocation_bytes", pod, inputs["container_memory_allocation_bytes"], "gauge"),
        ("container_memory_working_set_bytes", pod, inputs["container_memory_usage_bytes"], "gauge"),
        ("container_cpu_usage_seconds_total", pod, None, "counter"),
        ("kube_pod_container_resource_requests", {**pod, "resource": "cpu", "unit": "core"}, inputs["container_cpu_request_cores"], "gauge"),
        ("kube_pod_container_resource_requests", {**pod, "resource": "memory", "unit": "byte"}, inputs["container_memory_request_bytes"], "gauge"),
        ("pod_info", {"cluster_id": "pilot", "uid": args.pod_uid, "pod": "pod-000000", "node_uid": args.node_uid, "namespace_uid": args.namespace_uid}, 1, "gauge"),
    ]
    if args.cluster_uid:
        series.extend([
            ("cluster_info", {"cluster_id": "pilot", "uid": args.cluster_uid, "provider": "custom", "region": "test-region", "kubemodel_version": "3"}, 1, "gauge"),
            ("namespace_info", {"cluster_id": "pilot", "namespace": "default", "uid": args.namespace_uid}, 1, "gauge"),
            ("node_info", node, 1, "gauge"),
            ("kube_node_status_capacity", {**node, "resource": "cpu", "unit": "core"}, inputs["node_cpu_cores"], "gauge"),
            ("kube_node_status_capacity", {**node, "resource": "memory", "unit": "byte"}, inputs["node_memory_bytes"], "gauge"),
            ("kube_node_status_allocatable", {**node, "resource": "cpu", "unit": "core"}, inputs["node_cpu_cores"], "gauge"),
            ("kube_node_status_allocatable", {**node, "resource": "memory", "unit": "byte"}, inputs["node_memory_bytes"], "gauge"),
        ])
    gpu = inputs.get("gpu")
    if gpu:
        request_index = next(i for i, entry in enumerate(series) if entry[0] == "pod_info")
        gpu_resource = "nvidia_com_gpu_shared" if gpu.get("shared") else "nvidia_com_gpu"
        series.insert(request_index, ("kube_pod_container_resource_requests", {**pod, "resource": gpu_resource, "unit": "integer"}, gpu["count"], "gauge"))
        series.extend([
            ("node_gpu_count", node, gpu["count"], "gauge"),
            ("node_gpu_hourly_cost", node, gpu["price_per_hour"], "gauge"),
            ("container_gpu_allocation", pod, gpu.get("allocation", gpu["count"]), "gauge"),
            ("DCGM_FI_PROF_GR_ENGINE_ACTIVE", {**pod, "pod_uid": args.pod_uid}, gpu["usage"], "gauge"),
        ])
    for direction in ("receive", "transmit"):
        rate = inputs.get(f"network_{direction}_bytes_per_second")
        if rate is not None:
            series.append((f"container_network_{direction}_bytes_total", {**pod, "interface": "eth0"}, ("rate", rate), "counter"))
        second_rate = inputs.get(f"network_second_{direction}_bytes_per_second")
        if second_rate is not None:
            series.append((f"container_network_{direction}_bytes_total", {**pod, "interface": "eth1"}, ("rate", second_rate), "counter"))
    if "network_egress_prices" in inputs:
        rate = inputs["network_egress_bytes_per_second"]
        for destination, internet, same_region in (("zone", "false", "true"), ("region", "false", "false"), ("internet", "true", "false")):
            labels = {**pod, "pod_name": "pod-000000", "internet": internet, "same_zone": "false", "same_region": same_region}
            if inputs.get("network_internet_service"):
                labels["service"] = inputs["network_internet_service"]
            series.append(("kubecost_pod_network_egress_bytes_total", labels, ("rate", rate), "counter"))
            if "network_ingress_bytes_per_second" in inputs:
                series.append(("kubecost_pod_network_ingress_bytes_total", labels, ("rate", inputs["network_ingress_bytes_per_second"]), "counter"))
        for destination, price in inputs["network_egress_prices"].items():
            series.append((f"kubecost_network_{destination}_egress_cost", {"cluster_id": "pilot"}, price, "gauge"))
    volume = inputs.get("volume")
    if volume:
        if not args.pv_uid or not args.pvc_uid:
            parser.error("the volume fixture requires the actual simulated PV and PVC UIDs")
        pv = {"cluster_id": "pilot", "persistentvolume": volume["pv_name"], "uid": args.pv_uid}
        pvc = {"cluster_id": "pilot", "namespace": "default", "persistentvolumeclaim": volume["pvc_name"], "uid": args.pvc_uid}
        series.extend([
            ("kube_persistentvolume_capacity_bytes", pv, volume["bytes"], "gauge"),
            ("pv_hourly_cost", {**pv, "volumename": volume["pv_name"], "provider_id": volume["provider_id"]}, volume["price_per_gib_hour"], "gauge"),
            ("kubecost_pv_info", {**pv, "provider_id": volume["provider_id"], "storageclass": volume["storage_class"]}, 1, "gauge"),
            ("kube_persistentvolumeclaim_info", {**pvc, "volumename": volume["pv_name"], "storageclass": volume["storage_class"]}, 1, "gauge"),
            ("kube_persistentvolumeclaim_resource_requests_storage_bytes", pvc, volume["requested_bytes"], "gauge"),
            ("kubelet_volume_stats_used_bytes", pvc, volume["used_bytes"], "gauge"),
            ("pod_pvc_allocation", {**pod, "persistentvolume": volume["pv_name"], "persistentvolumeclaim": volume["pvc_name"]}, volume["bytes"], "gauge"),
        ])
    if inputs.get("omit_requests"):
        series = [entry for entry in series if entry[0] != "kube_pod_container_resource_requests"]
    phase = inputs.get("pod_phase")
    if phase not in (None, "absent", "pending"):
        parser.error("pod_phase must be absent or pending")
    if phase:
        series = [entry for entry in series if not entry[0].startswith(("container_", "kube_pod_")) and entry[0] != "pod_info"]
    if phase == "pending":
        unscheduled = {"cluster_id": "pilot", "namespace": "default", "pod": "pod-000000", "uid": args.pod_uid}
        series.append(("kube_pod_labels", {**unscheduled, **{f"label_{key}": value for key, value in inputs["pod_labels"].items()}}, 1, "gauge"))
    if inputs.get("namespace_labels"):
        labels = {"cluster_id": "pilot", "namespace": "default", "uid": args.namespace_uid}
        labels.update({f"label_{key}": value for key, value in inputs["namespace_labels"].items()})
        series.append(("kube_namespace_labels", labels, 1, "gauge"))
    with args.output.open("w", encoding="utf-8") as output:
        declared = set()
        for name, labels, value, kind in series:
            base = name[:-6] if kind == "counter" and name.endswith("_total") else name
            if base not in declared:
                output.write(f"# TYPE {base} {kind}\n")
                declared.add(base)
            label_text = ",".join(f"{key}={json.dumps(val)}" for key, val in sorted(labels.items()))
            first = start - (3600 if name == "node_cpu_hourly_cost" else 600)
            stop = end + (86401 if name == "up" else 3601 if name == "node_cpu_hourly_cost" else 1)
            counter_start = start - 600
            if active and (name.startswith(("container_", "kube_pod_")) or name == "pod_info"):
                first, stop, counter_start = active_start, active_end + 1, active_start
            for timestamp in range(first, stop, cadence):
                if value is None:
                    reading = (timestamp - counter_start) * inputs["container_cpu_usage_cores"]
                elif isinstance(value, tuple):
                    reset = inputs.get("network_reset_hours_before_T") if name.startswith("container_network_") else None
                    origin = end - reset * 3600 if reset is not None and timestamp >= end - reset * 3600 else counter_start
                    reading = (timestamp - origin) * value[1]
                else:
                    reading = value
                output.write(f"{name}{{{label_text}}} {reading} {timestamp}\n")
        output.write("# EOF\n")


if __name__ == "__main__":
    main()
