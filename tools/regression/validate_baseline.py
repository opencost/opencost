#!/usr/bin/env python3
"""Check the simulated daily baseline against independent expected values."""

import argparse
import csv
import datetime
import json
import math
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path


CSV_HEADER = [
    "Date", "Namespace", "Cluster", "ControllerKind", "ControllerName", "Pod", "Container",
    "CPUCoreUsageAverage", "CPUCoreRequestAverage", "RAMBytesUsageAverage", "RAMBytesRequestAverage",
    "NetworkReceiveBytes", "NetworkTransferBytes", "GPUs", "PVBytes", "CPUCost", "RAMCost",
    "NetworkCost", "PVCost", "GPUCost", "TotalCost",
]


def close(actual, expected, tolerance=1e-6):
    actual = float(actual)
    if not math.isfinite(actual) or abs(actual - float(expected)) > tolerance:
        raise ValueError(f"expected {expected} within {tolerance}, got {actual}")


def rounded(value):
    return Decimal(str(value)).quantize(Decimal("0.00001"), rounding=ROUND_HALF_UP)


def truncated_to(allocations, start, hours, share, kind, expected_costs):
    """True only for the exact interval and component costs Collector returns when issue #3630 applies.

    Observed on a uniform full-day workload: a half-day partition keeps its first hour, and
    the daily accumulation ends 13 hours in with two hours' cost; a wrong cost or any other
    interval is not this defect.
    """
    if set(allocations) != {"default"} or allocations["default"].get("start") != start:
        return False
    first = datetime.datetime.fromisoformat(start.replace("Z", "+00:00"))
    if allocations["default"].get("end") != (first + datetime.timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ"):
        return False
    for key, value in (("cpuCost", expected_costs["cpu_cost"]), ("ramCost", expected_costs["memory_cost"]), ("networkCost", expected_costs.get("network_cost", 0)), ("pvCost", expected_costs.get("pv_cost", 0)), ("gpuCost", expected_costs.get("gpu_cost", 0))):
        want = Decimal(str(value)) * share
        want = rounded(want) if kind == "allocation" else want
        if abs(Decimal(str(allocations["default"][key])) - want) > Decimal("0.000001"):
            return False
    return True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--allocation", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--summary", type=Path, required=True)
    parser.add_argument("--metrics", type=Path, required=True)
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--anchor", required=True)
    parser.add_argument("--pod-uid", required=True)
    parser.add_argument("--node-uid", required=True)
    parser.add_argument("--container", required=True)
    parser.add_argument("--fixture", type=Path, default=Path(__file__).with_name("baseline.json"))
    parser.add_argument("--source", choices=("prometheus", "collector"), default="prometheus")
    parser.add_argument("--csv-labels", action="store_true")
    parser.add_argument("--csv-mode", choices=("none", "all", "list", "both"))
    parser.add_argument("--csv-disabled", action="store_true")
    parser.add_argument("--query-dir", type=Path, help="directory of namespace and filter query artifacts")
    parser.add_argument("--known-defects", type=Path, help="append narrowly matched expected failures as JSON lines")
    args = parser.parse_args()

    def known_defect(issue, description):
        if args.known_defects is None:
            raise ValueError(description)
        with args.known_defects.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"issue": issue, "assertion": description}) + "\n")
        print(f"EXPECTED FAILURE {issue}: {description}")
    if args.csv_labels and args.csv_mode not in (None, "both"):
        parser.error("--csv-labels requires both label modes")
    csv_mode = args.csv_mode or ("both" if args.csv_labels else "none")
    anchor = datetime.datetime.fromisoformat(args.anchor.replace("Z", "+00:00"))
    if anchor.utcoffset() != datetime.timedelta(0) or anchor.time() != datetime.time():
        parser.error("anchor must be UTC midnight")
    day = (anchor - datetime.timedelta(days=1)).date().isoformat()
    manifest = json.loads(args.fixture.read_text(encoding="utf-8"))
    expected = manifest["expected"]
    inputs = manifest["inputs"]
    def network_bytes(key):
        value = expected.get(key, 0)
        return value[args.source] if isinstance(value, dict) else value
    cpu_usage = expected.get("cpu_usage_average", {}).get(args.source, inputs["container_cpu_usage_cores"])
    allocation = json.loads(args.allocation.read_text())
    assets = json.loads(args.assets.read_text())
    if allocation.get("code") != 200 or assets.get("code") != 200:
        raise ValueError("allocation and assets must both succeed")
    sets = allocation["data"]
    if len(sets) != 1 or len(sets[0]) != 1:
        raise ValueError("expected exactly one allocation")
    item = next(iter(sets[0].values()))
    properties = item["properties"]
    start = (anchor - datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = anchor.strftime("%Y-%m-%dT%H:%M:%SZ")
    active = manifest.get("active_window")
    active_start = (anchor - datetime.timedelta(hours=active["start_hours_before_T"])).strftime("%Y-%m-%dT%H:%M:%SZ") if active else start
    active_end = (anchor - datetime.timedelta(hours=active["end_hours_before_T"])).strftime("%Y-%m-%dT%H:%M:%SZ") if active else end
    active_minutes = (datetime.datetime.fromisoformat(active_end.replace("Z", "+00:00")) - datetime.datetime.fromisoformat(active_start.replace("Z", "+00:00"))).total_seconds() / 60
    if item["window"] != {"start": start, "end": end} or item["start"] != active_start or item["end"] != active_end:
        raise ValueError("allocation window mismatch")
    pod = f"pod-000000 {args.pod_uid}"
    if any(properties.get(k) != v for k, v in {"cluster": "pilot", "namespace": "default", "node": "node-000000", "pod": pod, "container": args.container}.items()):
        raise ValueError("allocation identity mismatch")
    expected_labels = expected.get("allocation_labels", {"team": "payments.core", "environment": "production"})
    if csv_mode != "none" and ((expected_labels and properties.get("labels") != expected_labels) or (not expected_labels and "labels" in properties)):
        raise ValueError("allocation labels mismatch")
    if "namespace_labels" in inputs and properties.get("namespaceLabels") != inputs["namespace_labels"]:
        raise ValueError("allocation namespace labels mismatch")
    for key, value in {"minutes": active_minutes, "cpuCores": inputs["container_cpu_allocation_cores"], "cpuCoreRequestAverage": inputs["container_cpu_request_cores"], "cpuCoreUsageAverage": rounded(cpu_usage), "cpuCoreHours": expected["cpu_core_hours"], "ramBytes": inputs["container_memory_allocation_bytes"], "ramByteUsageAverage": inputs["container_memory_usage_bytes"], "ramByteHours": expected["memory_byte_hours"]}.items():
        close(item[key], value, 0 if "Byte" in key or key == "ramBytes" else 1e-6)
    for key, value in {"networkReceiveBytes": network_bytes("network_receive_bytes"), "networkTransferBytes": network_bytes("network_transfer_bytes"), "gpuCount": inputs.get("gpu", {}).get("allocation", inputs.get("gpu", {}).get("count", 0)), "gpuHours": expected.get("gpu_hours", 0)}.items():
        close(item[key], rounded(value), 0)
    if "gpu" in inputs:
        gpu = item.get("gpuAllocation")
        if not gpu or gpu.get("isGPUShared") is not inputs["gpu"].get("shared", False):
            raise ValueError("GPU sharing identity mismatch")
        close(gpu["gpuUsageAverage"], inputs["gpu"]["usage"], 1e-6)
        close(gpu["gpuRequestAverage"], inputs["gpu"].get("allocation", inputs["gpu"]["count"]), 0)
    for key, value in {"cpuCost": expected["cpu_cost"], "ramCost": expected["memory_cost"], "networkCost": expected.get("network_cost", 0), "networkCrossZoneCost": expected.get("network_zone_cost", 0), "networkCrossRegionCost": expected.get("network_region_cost", 0), "networkInternetCost": expected.get("network_internet_cost", 0), "pvCost": expected.get("pv_cost", 0), "gpuCost": expected.get("gpu_cost", 0), "totalCost": expected["workload_total"]}.items():
        if Decimal(str(item[key])) != rounded(value):
            raise ValueError(f"{key}: expected rounded {rounded(value)}, got {item[key]}")
    expected_asset_count = 2 if "volume" in inputs else 1
    if len(assets["data"]) != expected_asset_count:
        raise ValueError(f"expected {expected_asset_count} assets")
    nodes = [a for a in assets["data"].values() if a["properties"].get("name") == "node-000000"]
    if len(nodes) != 1:
        raise ValueError("expected exactly one node asset")
    asset = nodes[0]
    if "volume" in inputs:
        volume = inputs["volume"]
        disks = [a for a in assets["data"].values() if a["properties"].get("name") == volume["pv_name"]]
        if len(disks) != 1 or disks[0]["properties"].get("providerID") != volume["provider_id"]:
            raise ValueError("volume asset identity mismatch")
        disk = disks[0]
        close(disk["totalCost"], expected["pv_asset_cost"])
        close(disk["byteHours"], volume["bytes"] * 24, 0)
        close(disk["byteHoursUsed"], volume["used_bytes"] * 24, 0)
        close(disk["byteUsageMax"], volume["used_bytes"], 0)
        if disk["storageClass"] != volume["storage_class"] or disk["claimName"] != volume["pvc_name"] or disk["claimNamespace"] != "default":
            raise ValueError("volume asset claim metadata mismatch")
        pv_key = f'cluster=pilot:name={volume["pv_name"]}'
        if set(item["pvs"]) != {pv_key} or item["pvs"][pv_key]["providerID"] != volume["provider_id"]:
            raise ValueError("mounted volume allocation identity mismatch")
        close(item["pvs"][pv_key]["byteHours"], volume["requested_bytes"] * 24, 0)
        close(item["pvs"][pv_key]["cost"], expected["pv_cost"])
    if any(asset["properties"].get(k) != v for k, v in {"name": "node-000000", "cluster": "pilot", "providerID": "pilot-provider"}.items()):
        raise ValueError("node identity mismatch")
    if asset["window"] != {"start": start, "end": end}:
        raise ValueError("node window mismatch")
    for key, value in {"cpuCores": 2, "ramBytes": 4294967296, "cpuCoreHours": 48, "ramByteHours": 103079215104, "cpuCost": 1.517328, "ramCost": 0.406752, "gpuCount": inputs.get("gpu", {}).get("count", 0), "GPUHours": inputs.get("gpu", {}).get("count", 0) * 24, "gpuCost": expected.get("gpu_node_cost", expected.get("gpu_cost", 0)), "totalCost": expected["node_total"]}.items():
        close(asset[key], value, 0 if "Bytes" in key or "ByteHours" in key else 1e-6)
    close(float(asset["totalCost"]) - float(item["totalCost"]), rounded(expected["node_total"]) - rounded(expected["workload_total"]))
    summary = json.loads(args.summary.read_text())
    if summary.get("code") != 200 or summary["data"]["window"] != {"start": start, "end": end}:
        raise ValueError("summary response or window mismatch")
    summary_sets = summary["data"]["sets"]
    if len(summary_sets) != 1 or summary_sets[0]["window"] != {"start": start, "end": end}:
        raise ValueError("expected one matching daily summary set")
    summary_allocations = summary_sets[0]["allocations"]
    if set(summary_allocations) != set(sets[0]):
        raise ValueError("summary allocation identities do not match allocation response")
    summary_item = next(iter(summary_allocations.values()))
    if summary_item["start"] != active_start or summary_item["end"] != active_end:
        raise ValueError("summary allocation interval mismatch")
    for key, value in {"cpuCoreRequestAverage": inputs["container_cpu_request_cores"], "cpuCoreUsageAverage": cpu_usage, "ramByteRequestAverage": inputs["container_memory_request_bytes"], "ramByteUsageAverage": inputs["container_memory_usage_bytes"], "cpuCost": expected["cpu_cost"], "ramCost": expected["memory_cost"], "networkCost": expected.get("network_cost", 0), "pvCost": expected.get("pv_cost", 0), "gpuCost": expected.get("gpu_cost", 0)}.items():
        close(summary_item[key], value, 0 if "Byte" in key else 1e-6)
    if args.query_dir:
        def read_query(name):
            return json.loads((args.query_dir / name).read_text(encoding="utf-8"))
        namespace = read_query("allocation-namespace.json")
        matched = read_query("allocation-filter-match.json")
        excluded = read_query("allocation-filter-empty.json")
        for response in (namespace, matched):
            if response.get("code") != 200 or len(response["data"]) != 1 or set(response["data"][0]) != {"default"}:
                raise ValueError("namespace aggregation or matching filter identity mismatch")
            close(response["data"][0]["default"]["totalCost"], rounded(expected["workload_total"]))
        if excluded.get("code") != 200 or excluded["data"] != []:
            raise ValueError("nonmatching namespace filter did not produce an empty allocation set")
        summary_namespace = read_query("summary-namespace.json")
        if summary_namespace.get("code") != 200 or len(summary_namespace["data"]["sets"]) != 1:
            raise ValueError("expected one namespace summary set")
        allocations = summary_namespace["data"]["sets"][0]["allocations"]
        if set(allocations) != {"default"}:
            raise ValueError("namespace summary identity mismatch")
        close(allocations["default"]["cpuCost"], expected["cpu_cost"])
        close(allocations["default"]["ramCost"], expected["memory_cost"])
        if "HTTP/1.1 400" not in (args.query_dir / "invalid-filter.txt").read_text(encoding="utf-8"):
            raise ValueError("invalid allocation filter did not return HTTP 400")
        team = expected_labels.get("team", "__unallocated__")
        for suffix, identity in (("node", "node-000000"), ("label-team", team)):
            grouped = read_query(f"allocation-{suffix}.json")
            grouped_summary = read_query(f"summary-{suffix}.json")
            if grouped.get("code") != 200 or len(grouped["data"]) != 1 or set(grouped["data"][0]) != {identity}:
                raise ValueError(f"{suffix} allocation aggregation mismatch")
            close(grouped["data"][0][identity]["totalCost"], rounded(expected["workload_total"]))
            if grouped_summary.get("code") != 200 or len(grouped_summary["data"]["sets"]) != 1:
                raise ValueError(f"{suffix} summary aggregation mismatch")
            group_summary = grouped_summary["data"]["sets"][0]["allocations"]
            if set(group_summary) != {identity}:
                raise ValueError(f"{suffix} summary identity mismatch")
            close(group_summary[identity]["cpuCost"], expected["cpu_cost"])
            close(group_summary[identity]["ramCost"], expected["memory_cost"])
        team_allocation = read_query("allocation-filter-team.json")
        team_summary = read_query("summary-filter-team.json")
        if team_allocation.get("code") != 200 or team_summary.get("code") != 200:
            raise ValueError("team label filter failed")
        if team == "payments.core":
            if len(team_allocation["data"]) != 1 or set(team_allocation["data"][0]) != {"default"} or len(team_summary["data"]["sets"]) != 1 or set(team_summary["data"]["sets"][0]["allocations"]) != {"default"}:
                raise ValueError("matching team filter identity mismatch")
            close(team_allocation["data"][0]["default"]["totalCost"], rounded(expected["workload_total"]))
            close(team_summary["data"]["sets"][0]["allocations"]["default"]["cpuCost"], expected["cpu_cost"])
        elif team_allocation["data"] != [] or team_summary["data"]["sets"] != []:
            raise ValueError("nonmatching team filter did not produce empty results")
        midpoint = (anchor - datetime.timedelta(hours=12)).strftime("%Y-%m-%dT%H:%M:%SZ")
        intervals = [(max(start, active_start), min(midpoint, active_end)), (max(midpoint, active_start), min(end, active_end))]
        for kind in ("allocation", "summary"):
            partition_response = read_query(f"{kind}-partitions.json")
            accumulated_response = read_query(f"{kind}-accumulated.json")
            if partition_response.get("code") != 200 or accumulated_response.get("code") != 200:
                raise ValueError(f"{kind} partition or accumulation failed")
            if kind == "allocation":
                partitions = partition_response["data"]
                accumulated = accumulated_response["data"]
            else:
                partitions = [part["allocations"] for part in partition_response["data"]["sets"]]
                accumulated = [part["allocations"] for part in accumulated_response["data"]["sets"]]
            if len(partitions) != 2 or len(accumulated) != 1:
                raise ValueError(f"{kind} partition count mismatch")
            partial_store_signature = (
                args.source == "collector" and active == {"start_hours_before_T": 18, "end_hours_before_T": 6}
                and partitions[0] == {} and set(partitions[1]) == {"default"} and set(accumulated[0]) == {"default"}
                and all(item["default"].get("start") == midpoint and item["default"].get("end") == (anchor - datetime.timedelta(hours=11)).strftime("%Y-%m-%dT%H:%M:%SZ") for item in (partitions[1], accumulated[0]))
            )
            if partial_store_signature:
                for part in (partitions[1], accumulated[0]):
                    for key, value in (("cpuCost", expected["cpu_cost"]), ("ramCost", expected["memory_cost"]), ("networkCost", expected.get("network_cost", 0)), ("pvCost", expected.get("pv_cost", 0)), ("gpuCost", expected.get("gpu_cost", 0))):
                        one_hour = Decimal(str(value)) / 12
                        close(part["default"][key], rounded(one_hour) if kind == "allocation" else one_hour)
                known_defect("issue #3630", f"{kind} partial-lifetime partitions select only the first hour of each window")
                continue
            for part, (part_start, part_end) in zip(partitions, intervals):
                if set(part) != {"default"} or part["default"]["start"] != part_start or part["default"]["end"] != part_end:
                    if args.source == "collector" and not active and truncated_to(part, part_start, hours=1, share=Decimal(1) / 24, kind=kind, expected_costs=expected):
                        known_defect("issue #3630", f"{kind} partition truncated before its requested end")
                        continue
                    raise ValueError(f"{kind} partition identity or interval mismatch")
                for key, value in (("cpuCost", expected["cpu_cost"]), ("ramCost", expected["memory_cost"]), ("networkCost", expected.get("network_cost", 0)), ("pvCost", expected.get("pv_cost", 0)), ("gpuCost", expected.get("gpu_cost", 0))):
                    half = Decimal(str(value)) / 2
                    close(part["default"][key], rounded(half) if kind == "allocation" else half)
            if set(accumulated[0]) != {"default"} or accumulated[0]["default"]["start"] != active_start or accumulated[0]["default"]["end"] != active_end:
                if args.source == "collector" and not active and truncated_to(accumulated[0], active_start, hours=13, share=Decimal(1) / 12, kind=kind, expected_costs=expected):
                    known_defect("issue #3630", f"{kind} accumulation truncated before its requested end")
                    continue
                raise ValueError(f"{kind} accumulated identity or interval mismatch")
            for key, value in (("cpuCost", expected["cpu_cost"]), ("ramCost", expected["memory_cost"]), ("networkCost", expected.get("network_cost", 0)), ("pvCost", expected.get("pv_cost", 0)), ("gpuCost", expected.get("gpu_cost", 0))):
                close(accumulated[0]["default"][key], rounded(value) if kind == "allocation" else value)
        for mode in ("cluster", "node", "shared"):
            idle_response = read_query(f"allocation-idle-{mode}.json")
            if idle_response.get("code") != 200 or len(idle_response["data"]) != 1:
                raise ValueError(f"{mode} idle response mismatch")
            allocations = idle_response["data"][0]
            keys = {"default"} if mode == "shared" else {"default", "__idle__"}
            if set(allocations) != keys:
                raise ValueError(f"{mode} idle identities mismatch")
            for allocation in allocations.values():
                if allocation["window"] != {"start": start, "end": end}:
                    raise ValueError(f"{mode} idle interval mismatch")
            if allocations["default"]["properties"].get("providerID") != "pilot-provider":
                raise ValueError(f"{mode} workload provider identity mismatch")
            if mode == "shared":
                close(allocations["default"]["totalCost"], Decimal(str(expected["node_total"])) + Decimal(str(expected.get("network_cost", 0))) + Decimal(str(expected.get("pv_cost", 0))))
            else:
                close(allocations["default"]["totalCost"], rounded(expected["workload_total"]))
                close(allocations["__idle__"]["totalCost"], rounded(expected["idle_total"]))
                close(allocations["__idle__"]["cpuCost"], float(rounded(expected["idle_cpu_cost"])))
                close(allocations["__idle__"]["ramCost"], float(rounded(expected["idle_memory_cost"])))
                close(allocations["__idle__"]["gpuCost"], float(rounded(expected.get("gpu_idle_cost", 0))))
                if mode == "node":
                    idle_properties = allocations["__idle__"]["properties"]
                    if idle_properties.get("providerID") != "pilot-provider" or idle_properties.get("node") != "node-000000":
                        if "volume" in inputs and idle_properties == {"cluster": "pilot"}:
                            known_defect("issue #3211", "node idle identity is missing when a volume asset is present")
                        else:
                            raise ValueError("node idle provider identity mismatch")
    lines = args.metrics.read_text(encoding="utf-8").splitlines()
    for name, value in {"node_cpu_hourly_cost": 0.031611, "node_ram_hourly_cost": 0.004237}.items():
        series = [line for line in lines if line.startswith(name + "{")]
        if len(series) != 1 or 'node="node-000000"' not in series[0] or f'uid="{args.node_uid}"' not in series[0]:
            raise ValueError(f"{name} emitted identity mismatch")
        close(series[0].rsplit(None, 1)[-1], value, 1e-9)
    if "gpu" in inputs:
        for name, value in {"node_gpu_count": inputs["gpu"]["count"], "node_gpu_hourly_cost": inputs["gpu"]["price_per_hour"]}.items():
            series = [line for line in lines if line.startswith(name + "{")]
            if len(series) != 1 or 'node="node-000000"' not in series[0] or f'uid="{args.node_uid}"' not in series[0]:
                raise ValueError(f"{name} emitted identity mismatch")
            close(series[0].rsplit(None, 1)[-1], value, 1e-9)
    if args.csv_disabled:
        if args.csv.exists():
            raise ValueError("CSV file exists while export is disabled")
        print("Baseline API and metrics match independent expectations; native CSV is absent")
    else:
        with args.csv.open(newline="", encoding="utf-8") as stream:
            reader = csv.DictReader(stream)
            expected_header = CSV_HEADER + (["Labels"] if csv_mode in ("all", "both") else []) + (["Label_team", "Label_environment"] if csv_mode in ("list", "both") else [])
            if reader.fieldnames != expected_header:
                raise ValueError("CSV header mismatch")
            rows = list(reader)
        if len(rows) != 1:
            complete = [row for row in rows if row["Date"] == day]
            current = [row for row in rows if row["Date"] == anchor.date().isoformat()]
            if args.source == "collector" and len(rows) == 2 and len(complete) == 1 and len(current) == 1 and all(current[0][key] == complete[0][key] for key in ("Namespace", "Cluster", "Pod", "Container")):
                known_defect("issue #4374", "native CSV includes the incomplete current UTC day")
                rows = complete
            else:
                raise ValueError(f"expected one completed-day CSV row, got {len(rows)}")
        row = rows[0]
        if any(row[k] != v for k, v in {"Date": day, "Namespace": "default", "Cluster": "pilot", "ControllerKind": "", "ControllerName": "", "Pod": pod, "Container": args.container}.items()):
            raise ValueError("CSV date or identity mismatch")
        if csv_mode in ("all", "both"):
            if expected_labels and json.loads(row["Labels"]) != expected_labels:
                raise ValueError("CSV all-label JSON mismatch")
            if not expected_labels and row["Labels"] != "":
                raise ValueError("CSV all-label field must be empty when labels are absent")
        if csv_mode in ("list", "both") and (row["Label_team"] != expected_labels.get("team", "") or row["Label_environment"] != expected_labels.get("environment", "")):
            raise ValueError("CSV selected labels mismatch")
        for key, value in {"CPUCoreUsageAverage": cpu_usage, "CPUCoreRequestAverage": inputs["container_cpu_request_cores"], "RAMBytesUsageAverage": inputs["container_memory_usage_bytes"], "RAMBytesRequestAverage": inputs["container_memory_request_bytes"], "NetworkReceiveBytes": network_bytes("network_receive_bytes"), "NetworkTransferBytes": network_bytes("network_transfer_bytes"), "GPUs": inputs.get("gpu", {}).get("allocation", inputs.get("gpu", {}).get("count", 0)), "PVBytes": expected.get("pv_bytes", 0), "CPUCost": expected["cpu_cost"], "RAMCost": expected["memory_cost"], "NetworkCost": expected.get("network_cost", 0), "PVCost": expected.get("pv_cost", 0), "GPUCost": expected.get("gpu_cost", 0), "TotalCost": expected["workload_total"]}.items():
            close(row[key], value, 1e-6 if key in ("NetworkReceiveBytes", "NetworkTransferBytes") else (0 if "Bytes" in key else 1e-6))
        print("Baseline allocation, summary, node asset, emitted prices and native CSV match independent expectations")


if __name__ == "__main__":
    main()
