#!/usr/bin/env python3
"""Check a multi-object world's allocation results against costs worked out from its inputs."""

import argparse
import csv
import datetime
import json
import math
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import world as worldlib
from validate_baseline import CSV_HEADER

ALLOWED_EXTRA = ("__idle__", "__unmounted__")
TOLERANCE = 1.5e-5


def timestamp(anchor, hours_before):
    return (anchor - datetime.timedelta(hours=hours_before)).strftime("%Y-%m-%dT%H:%M:%SZ")


def close(actual, expected, what, tolerance=TOLERANCE):
    actual = float(actual)
    if not math.isfinite(actual) or abs(actual - float(expected)) > tolerance:
        raise ValueError(f"{what}: expected {expected} within {tolerance}, got {actual}")


def rounded(value):
    return float(Decimal(str(value)).quantize(Decimal("0.00001"), rounding=ROUND_HALF_UP))


def expected_pod_costs(world, pod):
    node = dict(world["node"], gpu_price=world["node"]["gpu_price"])
    return worldlib.pod_cost(pod, {"cpu_price": node["cpu_price"], "memory_price": node["memory_price"], "gpu_price": node["gpu_price"]})


def allocation_rows(response):
    if response.get("code") != 200 or len(response["data"]) != 1:
        raise ValueError("expected one successful allocation set")
    return response["data"][0]


def window_hours(pod, window=24):
    """Hours of the pod's life inside the queried day, as (start, end) hours before T."""
    return min(pod["active"][0], window), pod["active"][1]


def pod_row(rows, pod):
    candidates = [row for row in rows.values() if row["properties"].get("pod") == f"{pod['name']} {pod['uid']}"
                  and row["properties"].get("namespace") == pod["namespace"] and row["properties"].get("container") == pod["container"]
                  and row["properties"].get("cluster") == pod["cluster"]]
    if len(candidates) != 1:
        raise ValueError(f"expected exactly one allocation for {pod['cluster']}/{pod['namespace']}/{pod['name']} {pod['uid']}, found {len(candidates)}")
    return candidates[0]


def check_pod_costs(world, rows, anchor, clusters=("pilot",), pv_costs=None, extra_allowed=()):
    """Every replayed pod of `clusters` has one row whose costs and interval match its inputs; nothing else is present.

    `pv_costs` maps a pod name to its expected pvCost; other pods must have none.
    """
    pv_costs = pv_costs or {}
    matched = {}
    for pod in world["pods"]:
        if pod["cluster"] not in clusters:
            continue
        row = pod_row(rows, pod)
        matched[pod["uid"]] = row
        begin, finish = window_hours(pod)
        costs = worldlib.pod_cost({**pod, "active": [begin, finish]}, {"cpu_price": world["node"]["cpu_price"], "memory_price": world["node"]["memory_price"], "gpu_price": world["node"]["gpu_price"]})
        what = f"{pod['cluster']}/{pod['namespace']}/{pod['name']}"
        close(row["cpuCost"], rounded(costs["cpu"]), what + " cpuCost")
        close(row["ramCost"], rounded(costs["ram"]), what + " ramCost")
        close(row["gpuCost"], rounded(costs["gpu"]), what + " gpuCost")
        close(row["pvCost"], pv_costs.get(pod["name"], 0), what + " pvCost")
        if row["start"] != timestamp(anchor, begin) or row["end"] != timestamp(anchor, finish):
            raise ValueError(f"{what} interval: expected {timestamp(anchor, begin)}..{timestamp(anchor, finish)}, got {row['start']}..{row['end']}")
        close(row["minutes"], (begin - finish) * 60, what + " minutes", 1e-6)
        close(row["cpuCoreRequestAverage"], pod["cpu_request"], what + " cpuCoreRequestAverage")
        close(row["ramByteRequestAverage"], pod["memory_request"], what + " ramByteRequestAverage", 0)
    known = {id(row) for row in matched.values()}
    extra = [key for key, row in rows.items() if id(row) not in known and not any(allowed in key for allowed in ALLOWED_EXTRA + tuple(extra_allowed))]
    if extra:
        raise ValueError(f"unexpected allocations: {extra}")
    return matched


def read(directory, name):
    return json.loads((directory / name).read_text(encoding="utf-8"))


def pods_named(world, *names, cluster="pilot"):
    return [pod for pod in world["pods"] if pod["name"] in names and pod["cluster"] == cluster]


def expected_cost_sum(world, pods, key, window=24):
    node = world["node"]
    prices = {"cpu_price": node["cpu_price"], "memory_price": node["memory_price"], "gpu_price": node["gpu_price"]}
    return sum(worldlib.pod_cost({**pod, "active": list(window_hours(pod, window))}, prices)[key] for pod in pods)


def aggregate(directory, name):
    return allocation_rows(read(directory, f"{name}.json"))


def check_lifecycle(world, fixture, directory, anchor):
    rows = aggregate(directory / "primary", "allocation")
    matched = check_pod_costs(world, rows, anchor)
    reborn = sorted((pod for pod in world["pods"] if pod["name"] == "reborn"), key=lambda pod: -pod["active"][0])
    if len(reborn) != 2 or reborn[0]["uid"] == reborn[1]["uid"]:
        raise ValueError("the recreated pod must have two distinct identities")
    first, second = (matched[pod["uid"]] for pod in reborn)
    if first["end"] != second["start"]:
        raise ValueError(f"recreated pod incarnations must meet without overlap or gap: {first['end']} vs {second['start']}")
    if len(rows) != 5:
        raise ValueError(f"expected five allocations (steady, finished, removed, two incarnations), got {sorted(rows)}")
    namespace = aggregate(directory / "primary", "namespace")
    close(namespace["default"]["cpuCost"], rounded(expected_cost_sum(world, world["pods"], "cpu")), "namespace cpuCost", 5e-5)
    close(namespace["default"]["ramCost"], rounded(expected_cost_sum(world, world["pods"], "ram")), "namespace ramCost", 5e-5)


def check_metadata(world, fixture, directory, anchor):
    primary = directory / "primary"
    rows = aggregate(primary, "allocation")
    matched = check_pod_costs(world, rows, anchor)
    collide = matched[pods_named(world, "collide")[0]["uid"]]
    # Two label keys that sanitize to the same name both survive: the second is suffixed, never overwritten.
    if collide["properties"]["labels"] != {"team": "meta", "app_kubernetes_io_name": "alpha", "app_kubernetes_io_name_conflict1": "beta"}:
        raise ValueError(f"sanitized label collision lost a value: {collide['properties']['labels']}")
    web = [matched[pod["uid"]] for pod in world["pods"] if pod["name"].startswith("web-")]
    nightly = [matched[pod["uid"]] for pod in world["pods"] if pod["name"].startswith("nightly-")]
    if len(web) != 2 or len(nightly) != 1:
        raise ValueError("expected two Deployment pods and one CronJob pod")
    for row in web:
        if (row["properties"].get("controller"), row["properties"].get("controllerKind")) != ("web", "deployment"):
            raise ValueError(f"Deployment pod not attributed through its ReplicaSet to the Deployment: {row['properties']}")
    if (nightly[0]["properties"].get("controller"), nightly[0]["properties"].get("controllerKind")) != ("nightly", "job"):
        raise ValueError(f"Job pod not attributed to its CronJob by name: {nightly[0]['properties']}")
    web_pods = [pod for pod in world["pods"] if pod["name"].startswith("web-")]
    deployments = aggregate(primary, "deployment")
    close(deployments["web"]["cpuCost"], rounded(expected_cost_sum(world, web_pods, "cpu")), "deployment web cpuCost", 5e-5)
    jobs = aggregate(primary, "job")
    close(jobs["nightly"]["cpuCost"], rounded(expected_cost_sum(world, [p for p in world["pods"] if p["name"].startswith("nightly-")], "cpu")), "job nightly cpuCost", 5e-5)
    controllers = aggregate(primary, "controller")
    if set(controllers) != {"meta/__unallocated__/__unallocated__", "meta/deployment/deployment:web", "meta/job/job:nightly"}:
        raise ValueError(f"unexpected controller aggregation: {sorted(controllers)}")
    close(controllers["meta/__unallocated__/__unallocated__"]["cpuCost"], rounded(expected_cost_sum(world, pods_named(world, "collide"), "cpu")), "unowned pod cpuCost")


def volume_price_per_hour(volume, gib):
    return volume["price_per_gib_hour"] * gib


def check_storage(world, fixture, directory, anchor):
    primary = directory / "primary"
    by_pv = {volume["pv"]: volume for volume in world["volumes"]}
    gib = worldlib.GIB
    day = 24
    shared = by_pv["pv-shared"]
    shared_each = volume_price_per_hour(shared, shared["requested_bytes"] / gib) * day / 2
    dup = by_pv["pv-dup"]
    dup_cost = volume_price_per_hour(dup, dup["requested_bytes"] / gib) * day
    rows = aggregate(primary, "allocation")
    check_pod_costs(world, rows, anchor, pv_costs={"shared-a": shared_each, "shared-b": shared_each, "dup-user": dup_cost}, extra_allowed=("store-unmounted-pvcs",))
    # A volume is priced once however many pods mount it and however many exporters report it.
    for name in ("shared-a", "shared-b"):
        row = pod_row(rows, pods_named(world, name)[0])
        if set(row["pvs"]) != {"cluster=pilot:name=pv-shared"}:
            raise ValueError(f"{name} volume identities: {sorted(row['pvs'])}")
    shared_total = sum(pod_row(rows, pods_named(world, name)[0])["pvs"]["cluster=pilot:name=pv-shared"]["cost"] for name in ("shared-a", "shared-b"))
    close(shared_total, rounded(volume_price_per_hour(shared, shared["requested_bytes"] / gib) * day), "shared volume total across pods")
    dup_row = pod_row(rows, pods_named(world, "dup-user")[0])
    close(dup_row["pvs"]["cluster=pilot:name=pv-dup"]["byteHours"], dup["requested_bytes"] * day, "duplicate-reported volume byteHours", 0)
    idle = by_pv["pv-idle"]
    orphan = by_pv["pv-orphan"]
    # A bound but unmounted claim is charged to its namespace's unmounted pod at the volume's size; a volume with no claim to the cluster's.
    unmounted_claim = rows["store/store-unmounted-pvcs/__unmounted__"]
    close(unmounted_claim["pvCost"], rounded(volume_price_per_hour(idle, idle["bytes"] / gib) * day), "unmounted claim pvCost")
    if set(unmounted_claim["pvs"]) != {"cluster=pilot:name=pv-idle"}:
        raise ValueError("unmounted claim volume identity mismatch")
    unmounted_volume = rows["__unmounted__/__unmounted__/__unmounted__"]
    close(unmounted_volume["pvCost"], rounded(volume_price_per_hour(orphan, orphan["bytes"] / gib) * day), "claimless volume pvCost")
    if set(unmounted_volume["pvs"]) != {"cluster=pilot:name=pv-orphan"}:
        raise ValueError("claimless volume identity mismatch")
    for key in ("cpuCost", "ramCost"):
        close(unmounted_claim[key], 0, "unmounted claim " + key)
        close(unmounted_volume[key], 0, "claimless volume " + key)
    assets = read(primary, "assets.json")["data"]
    disks = {asset["properties"]["name"]: asset for asset in assets.values() if asset["type"] == "Disk"}
    if set(disks) != set(by_pv):
        raise ValueError(f"expected one disk asset per volume, got {sorted(disks)}")
    close(disks["pv-dup"]["totalCost"], volume_price_per_hour(dup, dup["bytes"] / gib) * day, "duplicate-reported disk asset cost")
    namespace = aggregate(primary, "namespace")
    close(namespace["store"]["pvCost"], rounded(2 * shared_each + dup_cost) + rounded(volume_price_per_hour(idle, idle["bytes"] / gib) * day), "store namespace pvCost", 5e-5)


def check_gpu(world, fixture, directory, anchor):
    rows = aggregate(directory / "primary", "allocation")
    matched = check_pod_costs(world, rows, anchor)
    for pod in world["pods"]:
        row = matched[pod["uid"]]
        gpu = row.get("gpuAllocation")
        if not gpu or gpu["isGPUShared"] is not False:
            raise ValueError(f"{pod['name']} GPU identity mismatch")
        # Each pod keeps the usage of its own GPU; the exporter's device labels never pool the two.
        close(gpu["gpuUsageAverage"], pod["gpu"]["usage"], pod["name"] + " gpuUsageAverage")
        close(gpu["gpuRequestAverage"], pod["gpu"]["count"], pod["name"] + " gpuRequestAverage", 0)
        close(row["gpuHours"], 24 * pod["gpu"]["count"], pod["name"] + " gpuHours")


def check_cluster_aggregate(world, directory, clusters):
    result = aggregate(directory, "cluster")
    if set(result) != set(clusters):
        raise ValueError(f"expected clusters {sorted(clusters)}, got {sorted(result)}")
    for cluster in clusters:
        pods = [pod for pod in world["pods"] if pod["cluster"] == cluster]
        close(result[cluster]["cpuCost"], rounded(expected_cost_sum(world, pods, "cpu")), f"cluster {cluster} cpuCost", 5e-5)
        close(result[cluster]["ramCost"], rounded(expected_cost_sum(world, pods, "ram")), f"cluster {cluster} ramCost", 5e-5)


def check_tenancy(world, fixture, directory, anchor):
    """Same-named pods in two clusters stay separate, and the cluster filter and label select the right series."""
    clusters = ("pilot", "other")
    check_pod_costs(world, aggregate(directory / "primary", "allocation"), anchor, clusters=clusters)
    check_cluster_aggregate(world, directory / "primary", clusters)
    check_pod_costs(world, aggregate(directory / "filtered", "allocation"), anchor, clusters=("pilot",))
    check_cluster_aggregate(world, directory / "filtered", ("pilot",))
    if fixture["id"] == "world-tenancy-custom-label":
        # An agent still reading the default `cluster_id` label finds no cluster dimension in these series:
        # it cannot tell the clusters apart, so same-named pods must not be reported as two clusters.
        control = aggregate(directory / "default-label", "cluster")
        if set(control) == set(clusters):
            raise ValueError("the default cluster label separated clusters labelled only by the custom label")


def check_csv_new_day(world, fixture, directory, anchor, source, record_defect):
    path = directory / "primary" / "export.csv"
    with path.open(newline="", encoding="utf-8") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != CSV_HEADER:
            raise ValueError("CSV header mismatch")
        rows = list(reader)
    with (directory / "seed.csv").open(newline="", encoding="utf-8") as stream:
        seed_rows = list(csv.DictReader(stream))
    seed_date = seed_rows[0]["Date"]
    # The earlier export is kept exactly as it was, never recomputed from the replayed telemetry.
    if [row for row in rows if row["Date"] == seed_date] != seed_rows:
        raise ValueError(f"the previously exported day {seed_date} changed")
    new_day = (anchor - datetime.timedelta(days=1)).date().isoformat()
    added = [row for row in rows if row["Date"] == new_day]
    pod = world["pods"][0]
    if len(added) != 1 or added[0]["Pod"] != f"{pod['name']} {pod['uid']}":
        raise ValueError(f"expected exactly one {new_day} row for the replayed pod, got {added}")
    costs = worldlib.pod_cost({**pod, "active": [24, 0]}, {"cpu_price": world["node"]["cpu_price"], "memory_price": world["node"]["memory_price"], "gpu_price": 0})
    close(added[0]["CPUCost"], costs["cpu"], "new day CPUCost", 1e-6)
    close(added[0]["RAMCost"], costs["ram"], "new day RAMCost", 1e-6)
    close(added[0]["TotalCost"], costs["cpu"] + costs["ram"], "new day TotalCost", 1e-6)
    others = [row for row in rows if row["Date"] not in (seed_date, new_day)]
    current_day = anchor.date().isoformat()
    if others:
        if source == "collector" and all(row["Date"] == current_day for row in others):
            record_defect("#4374", "Collector exports an incomplete current day")
        else:
            raise ValueError(f"unexpected exported days: {sorted({row['Date'] for row in others})}")
    if len({(row["Date"], row["Pod"]) for row in rows}) != len(rows):
        raise ValueError("an exported day was written twice")


def validate(world, fixture, directory, anchor, source, record_defect):
    scenario = fixture["id"]
    if scenario == "world-lifecycle":
        check_lifecycle(world, fixture, directory, anchor)
    elif scenario == "world-metadata":
        check_metadata(world, fixture, directory, anchor)
    elif scenario == "world-storage":
        check_storage(world, fixture, directory, anchor)
    elif scenario == "world-gpu-labels":
        check_gpu(world, fixture, directory, anchor)
    elif scenario in ("world-tenancy-colliding", "world-tenancy-custom-label"):
        check_tenancy(world, fixture, directory, anchor)
    elif scenario == "world-csv-new-day":
        check_pod_costs(world, aggregate(directory / "primary", "allocation"), anchor)
        check_csv_new_day(world, fixture, directory, anchor, source, record_defect)
    else:
        raise ValueError(f"no validator for {scenario}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--world", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--result-dir", type=Path, required=True)
    parser.add_argument("--anchor", required=True)
    parser.add_argument("--source", choices=("prometheus", "collector"), required=True)
    parser.add_argument("--known-defects", type=Path)
    args = parser.parse_args()
    anchor = datetime.datetime.fromisoformat(args.anchor.replace("Z", "+00:00"))
    if anchor.utcoffset() != datetime.timedelta(0) or anchor.time() != datetime.time():
        parser.error("anchor must be UTC midnight")

    def record_defect(issue, description):
        if args.known_defects is None:
            raise ValueError(description)
        with args.known_defects.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"issue": issue, "assertion": description}) + "\n")
        print(f"EXPECTED FAILURE {issue}: {description}")

    world = json.loads(args.world.read_text(encoding="utf-8"))
    fixture = json.loads(args.fixture.read_text(encoding="utf-8"))
    validate(world, fixture, args.result_dir, anchor, args.source, record_defect)
    print(f"{fixture['id']} validated for {args.source}")


if __name__ == "__main__":
    main()
