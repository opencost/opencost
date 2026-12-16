#!/usr/bin/env python3
"""Check that a day with a node and no running workload reports no allocation.

Covers a cluster with no pod at all and a pod that stays Pending. Expected costs come
from the fixture: with nothing running, the whole node is idle and no workload row
may be invented, in the API or in the native CSV.
"""

import argparse
import csv
import datetime
import json
import math
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path


def close(actual, expected, tolerance, label):
    actual = float(actual)
    if not math.isfinite(actual) or abs(actual - float(expected)) > tolerance:
        raise ValueError(f"{label}: expected {expected} within {tolerance}, got {actual}")


def rounded(value):
    return float(Decimal(str(value)).quantize(Decimal("0.00001"), rounding=ROUND_HALF_UP))


def read(directory, name):
    document = json.loads((directory / name).read_text(encoding="utf-8"))
    if document.get("code") != 200:
        raise ValueError(f"{name}: query did not succeed")
    return document["data"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--query-dir", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--metrics", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--node-uid", required=True)
    parser.add_argument("--anchor", required=True)
    parser.add_argument("--csv", type=Path, help="native CSV, when the agent wrote one")
    args = parser.parse_args()
    anchor = datetime.datetime.fromisoformat(args.anchor.replace("Z", "+00:00"))
    if anchor.utcoffset() != datetime.timedelta(0) or anchor.time() != datetime.time():
        parser.error("anchor must be UTC midnight")
    start = (anchor - datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = anchor.strftime("%Y-%m-%dT%H:%M:%SZ")
    expected = json.loads(args.fixture.read_text(encoding="utf-8"))["expected"]
    directory = args.query_dir

    for name in ("allocation.json", "allocation-namespace.json", "allocation-node.json"):
        if any(read(directory, name)):
            raise ValueError(f"{name}: an allocation was reported although nothing ran")
    for name in ("summary.json", "summary-namespace.json"):
        sets = read(directory, name)["sets"]
        if any(item["allocations"] for item in sets):
            raise ValueError(f"{name}: a summary allocation was reported although nothing ran")

    # Observed on both sources: with no allocation at all the idle query returns [null], so
    # the idle node cost is visible only through the asset API. A response that reports the
    # whole node as idle is also accepted so that a fix does not fail the check.
    idle = read(directory, "allocation-idle-cluster.json")
    if idle != [None]:
        if len(idle) != 1 or set(idle[0]) != {"__idle__"}:
            raise ValueError(f"idle response must hold only __idle__, got {idle}")
        idle = idle[0]["__idle__"]
        if idle["window"] != {"start": start, "end": end}:
            raise ValueError("idle window mismatch")
        for key, value in (("totalCost", expected["idle_total"]), ("cpuCost", expected["idle_cpu_cost"]), ("ramCost", expected["idle_memory_cost"])):
            close(idle[key], rounded(value), 1e-9, f"idle {key}")

    nodes = [asset for asset in json.loads(args.assets.read_text(encoding="utf-8"))["data"].values() if asset["properties"].get("name") == "node-000000"]
    if len(nodes) != 1:
        raise ValueError("expected exactly one node asset")
    close(nodes[0]["totalCost"], expected["node_total"], 1e-6, "node asset total")

    prices = {line.split("{", 1)[0]: line for line in args.metrics.read_text(encoding="utf-8").splitlines() if line.startswith("node_cpu_hourly_cost{")}
    if len(prices) != 1 or f'uid="{args.node_uid}"' not in prices["node_cpu_hourly_cost"]:
        raise ValueError("node price metric identity mismatch")

    if args.csv is not None:
        with args.csv.open(newline="", encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        if rows:
            raise ValueError(f"native CSV holds {len(rows)} workload rows although nothing ran")
    print("No allocation, summary or CSV row was reported; the node asset carries the independent cost")


if __name__ == "__main__":
    main()
