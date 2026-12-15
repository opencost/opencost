"""Independently check decoded completed-day allocation and node asset outputs."""

import math
from decimal import Decimal, ROUND_HALF_UP


def _equal(label, actual, expected):
    if actual != expected:
        raise ValueError(f"{label}: expected {expected!r}, got {actual!r}")


def _number(label, actual, expected, tolerance=1e-9):
    if type(actual) not in (int, float) or not math.isfinite(actual) or abs(actual - float(expected)) > tolerance:
        raise ValueError(f"{label}: expected {expected!r} within {tolerance}, got {actual!r}")


def _api_rounded(value):
    return float(Decimal(str(value)).quantize(Decimal("0.00001"), rounding=ROUND_HALF_UP))


def validate_independent_allocation_and_asset(decoded, fixture, scenario):
    inputs, expected = fixture["inputs"], fixture["expected"]
    source = scenario["source"]
    window = decoded["allocation"]["window"]
    _equal("asset window", decoded["asset"]["window"], window)
    pod = f'pod-000000 {scenario["podUid"]}'
    container = scenario["container"]
    raw = decoded["allocation"]["raw"]
    allocation_name = f"pilot/node-000000/default/{pod}/{container}"
    _equal("allocation keys", set(raw), {allocation_name})
    allocation = raw[allocation_name]
    _equal("allocation window", allocation["window"], window)
    _equal("allocation start", allocation["start"], window["start"])
    _equal("allocation end", allocation["end"], window["end"])
    properties = allocation["properties"]
    for key, value in {"cluster": "pilot", "node": "node-000000", "namespace": "default", "pod": pod, "container": container, "providerID": "pilot-provider", "labels": expected.get("allocation_labels", inputs["pod_labels"])}.items():
        _equal(f"allocation {key}", properties.get(key), value)
    cpu_usage = expected.get("cpu_usage_average", {}).get(source, inputs["container_cpu_usage_cores"])
    fields = {
        "cpuCoreHours": expected["cpu_core_hours"],
        "cpuCoreRequestAverage": inputs["container_cpu_request_cores"],
        "cpuCoreUsageAverage": cpu_usage,
        "ramByteHours": expected["memory_byte_hours"],
        "ramByteRequestAverage": inputs["container_memory_request_bytes"],
        "ramByteUsageAverage": inputs["container_memory_usage_bytes"],
        "cpuCost": expected["cpu_cost"], "ramCost": expected["memory_cost"],
        "networkCost": expected.get("network_cost", 0), "networkCrossZoneCost": expected.get("network_zone_cost", 0),
        "networkCrossRegionCost": expected.get("network_region_cost", 0), "networkInternetCost": expected.get("network_internet_cost", 0),
        "networkNatGatewayEgressCost": 0, "networkNatGatewayIngressCost": 0, "networkCostAdjustment": 0,
        "gpuCost": 0, "gpuCostAdjustment": 0, "cpuCostAdjustment": 0, "ramCostAdjustment": 0,
        "loadBalancerCost": 0, "loadBalancerCostAdjustment": 0, "pvCostAdjustment": 0,
        "externalCost": 0, "sharedCost": 0,
    }
    for key, value in fields.items():
        _number(f"allocation {key}", allocation[key], value, 0 if "Byte" in key else 1e-9)
    if allocation["pvs"]:
        raise ValueError(f"allocation volumes: expected none, got {allocation['pvs']!r}")
    assets = decoded["asset"]["raw"]
    _equal("node asset count", len(assets), 1)
    asset_key, asset = next(iter(assets.items()))
    _equal("asset type", decoded["asset"]["assets"][asset_key]["type"], "Node")
    _equal("node window", asset["Window"], window)
    _equal("node start", asset["Start"], window["start"])
    _equal("node end", asset["End"], window["end"])
    for key, value in {"cluster": "pilot", "name": "node-000000", "providerID": "pilot-provider"}.items():
        _equal(f"node {key}", asset["Properties"].get(key), value)
    _equal("node labels", asset["Labels"], inputs.get("node_labels", {}))
    for key, value in {"CPUCoreHours": inputs["node_cpu_cores"] * 24, "RAMByteHours": inputs["node_memory_bytes"] * 24,
                       "CPUCost": inputs["node_cpu_cores"] * 24 * inputs["cpu_price"],
                       "RAMCost": inputs["node_memory_bytes"] / 1073741824 * 24 * inputs["memory_price"],
                       "GPUHours": 0, "GPUCost": 0, "Adjustment": 0}.items():
        _number(f"node {key}", asset[key], value, 0 if "Byte" in key else 1e-9)
    workload = allocation["cpuCost"] + allocation["ramCost"]
    node_total = asset["CPUCost"] + asset["RAMCost"]
    _number("workload CPU and RAM total", workload, expected["cpu_cost"] + expected["memory_cost"])
    _number("node total", node_total, expected["node_total"])
    return window, allocation, asset_key, asset, properties, pod, container


def validate_allocation_and_asset(decoded, fixture, scenario, api_allocation, api_summary, api_assets, csv_row, api_idle):
    window, allocation, asset_key, asset, properties, pod, container = validate_independent_allocation_and_asset(decoded, fixture, scenario)
    _equal("idle API status", api_idle["code"], 200)
    _equal("idle API set count", len(api_idle["data"]), 1)
    idle = api_idle["data"][0]["__idle__"]
    _equal("idle API window", idle["window"], window)
    for component, raw in (("cpuCost", "CPUCost"), ("ramCost", "RAMCost")):
        _number(f"node {component} less workload equals idle", idle[component], _api_rounded(asset[raw] - allocation[component]), 1e-9)
    _equal("allocation API status", api_allocation["code"], 200)
    _equal("allocation API set count", len(api_allocation["data"]), 1)
    api_key = f"default/{pod}/{container}"
    _equal("allocation API keys", set(api_allocation["data"][0]), {api_key})
    api_row = api_allocation["data"][0][api_key]
    _equal("allocation API window", api_row["window"], window)
    for key in ("cluster", "node", "namespace", "pod", "container", "providerID", "labels"):
        _equal(f"allocation API {key}", api_row["properties"].get(key), properties.get(key))
    for key in ("cpuCost", "ramCost", "networkCost", "networkCrossZoneCost", "networkCrossRegionCost", "networkInternetCost", "cpuCoreHours", "ramByteHours", "cpuCoreUsageAverage", "ramByteUsageAverage"):
        _number(f"allocation API {key}", api_row[key], _api_rounded(allocation[key]), 1e-9)
    _equal("summary API status", api_summary["code"], 200)
    _equal("summary API window", api_summary["data"]["window"], window)
    summary_sets = api_summary["data"]["sets"]
    _equal("summary API set count", len(summary_sets), 1)
    _equal("summary API allocation keys", set(summary_sets[0]["allocations"]), {api_key})
    summary = summary_sets[0]["allocations"][api_key]
    for key in ("cpuCost", "ramCost", "networkCost", "cpuCoreUsageAverage", "ramByteUsageAverage"):
        _number(f"summary API {key}", summary[key], allocation[key])
    _equal("asset API status", api_assets["code"], 200)
    _equal("asset API keys", set(api_assets["data"]), {asset_key})
    api_node = api_assets["data"][asset_key]
    _equal("asset API identity", api_node["properties"], asset["Properties"])
    _equal("asset API labels", api_node["labels"], asset["Labels"])
    _equal("asset API window", api_node["window"], window)
    for api_field, raw_field in (("cpuCost", "CPUCost"), ("ramCost", "RAMCost"), ("cpuCoreHours", "CPUCoreHours"), ("ramByteHours", "RAMByteHours")):
        _number(f"asset API {api_field}", api_node[api_field], asset[raw_field], 1e-6)
    for csv_field, raw_field in (("CPUCost", "cpuCost"), ("RAMCost", "ramCost"), ("NetworkCost", "networkCost"), ("CPUCoreUsageAverage", "cpuCoreUsageAverage"), ("RAMBytesUsageAverage", "ramByteUsageAverage")):
        _number(f"CSV {csv_field}", float(csv_row[csv_field]), allocation[raw_field], 1e-6)
