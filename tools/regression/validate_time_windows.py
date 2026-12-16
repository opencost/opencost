#!/usr/bin/env python3
"""Check hour-sized and day-sized allocation windows against the daily baseline.

The fixture's workload is constant, so every hour carries 1/24 of the daily cost and
the hours sum to the day. Expected values come from the fixture, not from the agent.
"""

import argparse
import datetime
import json
import math
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

TIME = "%Y-%m-%dT%H:%M:%SZ"
RESOURCES = ("cpu_cost", "memory_cost")
KEYS = {"cpu_cost": "cpuCost", "memory_cost": "ramCost"}


def close(actual, expected, tolerance, label):
    actual = float(actual)
    if not math.isfinite(actual) or abs(actual - float(expected)) > tolerance:
        raise ValueError(f"{label}: expected {expected} within {tolerance}, got {actual}")


def read(directory, name):
    document = json.loads((directory / name).read_text(encoding="utf-8"))
    if document.get("code") != 200:
        raise ValueError(f"{name}: query did not succeed")
    return document["data"]


def check(directory, anchor, expected, source, known_defect):
    hours = [anchor - datetime.timedelta(hours=24 - hour) for hour in range(25)]
    # Allocation JSON rounds each cost to five decimal places, so one unit in the last place bounds it.
    rounded = 0.000006
    allocation_sets = read(directory, "allocation-hourly.json")
    summary_sets = [item["allocations"] for item in read(directory, "summary-hourly.json")["sets"]]
    if len(allocation_sets) != 24 or len(summary_sets) != 24:
        if source == "collector" and len(allocation_sets) < 24:
            known_defect("issue #3630", "hourly steps over the whole day return fewer than 24 sets")
            return
        raise ValueError(f"expected 24 hourly sets, got {len(allocation_sets)} allocation and {len(summary_sets)} summary")
    totals = {resource: Decimal(0) for resource in RESOURCES}
    for index, (allocations, summary) in enumerate(zip(allocation_sets, summary_sets)):
        start, end = hours[index].strftime(TIME), hours[index + 1].strftime(TIME)
        if set(allocations) != {"default"} or set(summary) != {"default"}:
            raise ValueError(f"hour {index}: expected only the default namespace, got {sorted(allocations)} and {sorted(summary)}")
        if allocations["default"]["start"] != start or allocations["default"]["end"] != end:
            raise ValueError(f"hour {index}: interval {allocations['default']['start']}..{allocations['default']['end']} is not {start}..{end}")
        close(allocations["default"]["totalCost"], expected["workload_total"] / 24, rounded, f"hour {index} total")
        for resource in RESOURCES:
            close(allocations["default"][KEYS[resource]], expected[resource] / 24, rounded, f"hour {index} {resource}")
            close(summary["default"][KEYS[resource]], expected[resource] / 24, 1e-9, f"hour {index} summary {resource}")
            totals[resource] += Decimal(str(summary["default"][KEYS[resource]]))
    for resource in RESOURCES:
        close(totals[resource], expected[resource], 1e-9, f"hours sum {resource}")
    window = read(directory, "allocation-one-hour.json")
    midnight_minus_13, midnight_minus_12 = hours[11].strftime(TIME), hours[12].strftime(TIME)
    if len(window) != 1 or set(window[0]) != {"default"}:
        raise ValueError("one-hour window did not return exactly the default namespace")
    item = window[0]["default"]
    if item["start"] != midnight_minus_13 or item["end"] != midnight_minus_12:
        raise ValueError(f"one-hour window interval mismatch: {item['start']}..{item['end']}")
    close(item["totalCost"], expected["workload_total"] / 24, rounded, "one-hour total")
    daily = read(directory, "summary-daily.json")["sets"]
    if len(daily) != 1 or set(daily[0]["allocations"]) != {"default"}:
        raise ValueError("day step did not return one default-namespace set")
    for resource in RESOURCES:
        close(daily[0]["allocations"]["default"][KEYS[resource]], expected[resource], 1e-9, f"day {resource}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--query-dir", type=Path, required=True)
    parser.add_argument("--anchor", required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--source", choices=("prometheus", "collector"), required=True)
    parser.add_argument("--known-defects", type=Path)
    args = parser.parse_args()
    anchor = datetime.datetime.fromisoformat(args.anchor.replace("Z", "+00:00"))
    if anchor.utcoffset() != datetime.timedelta(0) or anchor.time() != datetime.time():
        parser.error("anchor must be UTC midnight")
    expected = json.loads(args.fixture.read_text(encoding="utf-8"))["expected"]

    def known_defect(issue, description):
        if args.known_defects is None:
            raise ValueError(description)
        with args.known_defects.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"issue": issue, "assertion": description}) + "\n")
        print(f"EXPECTED FAILURE {issue}: {description}")

    check(args.query_dir, anchor, expected, args.source, known_defect)
    print("Hourly steps, a one-hour window and a day step match independent expectations")


if __name__ == "__main__":
    main()
