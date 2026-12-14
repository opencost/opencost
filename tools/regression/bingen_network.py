"""Check persisted NetworkInsight data against independently seeded counters and rates."""

from bingen_baseline import _equal, _number


def validate_network(decoded, fixture, scenario):
    network = decoded["network-insight"]
    _equal("network window", network.get("window"), decoded["allocation"]["window"])
    inputs, expected = fixture["inputs"], fixture["expected"]
    insights = network.get("networkInsights") or {}
    if "network_egress_bytes_per_second" not in inputs:
        _equal("network workload keys", set(insights), set())
        return
    name = "pilot/default/pod-000000"
    _equal("network workload keys", set(insights), {name})
    item = insights[name]
    for key, value in {"cluster": "pilot", "namespace": "default", "pod": "pod-000000"}.items():
        _equal(f"network workload {key}", item.get(key), value)
    for key, expected_key in (("networkCost", "network_cost"), ("networkCrossZoneCost", "network_zone_cost"),
                              ("networkCrossRegionCost", "network_region_cost"), ("networkInternetCost", "network_internet_cost")):
        _number(f"network workload {key}", item[key], expected[expected_key])
    details = item["networkDetails"]
    rates = inputs["network_egress_prices"]
    endpoints = {"CrossZone": ("unknownService", rates["zone"]), "CrossRegion": ("unknownService", rates["region"]),
                 "Internet": (inputs["network_internet_service"], rates["internet"])}
    keys = {f"{endpoint}/{direction}/{kind}" for kind, (endpoint, _) in endpoints.items() for direction in ("Egress", "Ingress")}
    _equal("network detail keys", set(details), keys)
    for kind, (endpoint, rate) in endpoints.items():
        for direction in ("Egress", "Ingress"):
            detail = details[f"{endpoint}/{direction}/{kind}"]
            for key, value in {"endPoint": endpoint, "trafficDirection": direction, "trafficType": kind}.items():
                _equal(f"network {direction} {kind} {key}", detail[key], value)
            bytes_expected = inputs[f"network_{direction.lower()}_bytes_per_second"] * 86400
            charge = bytes_expected / 1073741824 * rate if direction == "Egress" else 0
            _number(f"network {direction} {kind} cost", detail["cost"], charge)
    mismatches = []
    for kind, (endpoint, _) in endpoints.items():
        for direction in ("Egress", "Ingress"):
            detail = details[f"{endpoint}/{direction}/{kind}"]
            bytes_expected = inputs[f"network_{direction.lower()}_bytes_per_second"] * 86400
            try:
                _number(f"network {direction} {kind} bytes", detail["bytes"], bytes_expected, 0)
            except ValueError as error:
                if detail["bytes"] != bytes_expected / 1073741824:
                    raise
                mismatches.append(str(error))
    if mismatches and len(mismatches) != len(keys):
        raise ValueError("network byte-unit mismatch is incomplete: " + "; ".join(mismatches))
    allocation = next(iter(decoded["allocation"]["raw"].values()))
    for allocation_field, insight_field in (("networkCost", "networkCost"), ("networkCrossZoneCost", "networkCrossZoneCost"),
                                             ("networkCrossRegionCost", "networkCrossRegionCost"), ("networkInternetCost", "networkInternetCost")):
        _number(f"allocation/network {allocation_field}", allocation[allocation_field], item[insight_field])
    if mismatches:
        raise ValueError("issue #4375: " + "; ".join(mismatches))


def validate_network_with_known_defect(decoded, fixture, scenario):
    try:
        validate_network(decoded, fixture, scenario)
    except ValueError as error:
        if not str(error).startswith("issue #4375: "):
            raise
        return {"issue": "issue #4375", "assertion": str(error)}
    return None
