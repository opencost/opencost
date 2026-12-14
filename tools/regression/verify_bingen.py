#!/usr/bin/env python3
"""Validate persisted compute exports, independent expectations and mutation controls."""

import argparse
import csv
import datetime
import json
from pathlib import Path

from bingen_baseline import validate_allocation_and_asset, validate_independent_allocation_and_asset
from bingen_controls import check_controls
from bingen_kubemodel import validate_kubemodel
from bingen_network import validate_network_with_known_defect
from bingen_readback import read_compute_store


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--decoder", type=Path, required=True)
    args = parser.parse_args()
    output = args.output
    load = lambda name: json.loads((output / name).read_text(encoding="utf-8"))
    fixture, scenario = load("bingen-fixture.json"), load("scenario.json")
    store = output / "bingen-output"
    results = []
    def record(kind, status, detail):
        results.append({"output": kind, "source": scenario["source"], "status": status, "detail": detail})
    try:
        decoded = read_compute_store(store, args.decoder, scenario["anchor"], scenario["clusterUid"], output / "bingen-decoded")
        validate_independent_allocation_and_asset(decoded, fixture, scenario)
        validate_kubemodel(decoded["kubemodel"], fixture, scenario)
        network_failure = validate_network_with_known_defect(decoded, fixture, scenario)
        start = (datetime.datetime.fromisoformat(scenario["anchor"].replace("Z", "+00:00")) - datetime.timedelta(days=1)).date().isoformat()
        with (output / "export.csv").open(newline="", encoding="utf-8") as stream:
            rows = [row for row in csv.DictReader(stream) if row["Date"] == start]
        if len(rows) != 1:
            raise ValueError(f"completed-day CSV rows: expected 1, got {len(rows)}")
        validate_allocation_and_asset(decoded, fixture, scenario, load("allocation.json"), load("summary.json"), load("assets.json"), rows[0])
        paths = {
            "allocation": next(store.glob("federated/pilot/etl/bingen/allocations/1d/*")),
            "asset": next(store.glob("federated/pilot/etl/bingen/assets/1d/*")),
            "network-insight": next(store.glob("federated/pilot/etl/bingen/networkinsights/1d/*")),
            "kubemodel": next(store.glob("Opencost/*/kubemodel/1d/*/*/*/*")),
        }
        validate_base = lambda values: validate_independent_allocation_and_asset(values, fixture, scenario)
        controls = {
            "allocation": (validate_base, "allocation cpuCost"),
            "asset": (validate_base, "node CPUCost"),
            "kubemodel": (lambda values: validate_kubemodel(values["kubemodel"], fixture, scenario), "KubeModel cluster uid"),
        }
        if scenario["scenario"] == "network-cost":
            controls["network-insight"] = (lambda values: validate_network_with_known_defect(values, fixture, scenario), "network workload namespace")
        for kind, (validator, rejection) in controls.items():
            check_controls(args.decoder, kind, paths[kind], decoded, validator, rejection, output / "bingen-controls" / kind)
            status = "expected-failure" if kind == "network-insight" and network_failure else "passed"
            record(kind, status, network_failure["assertion"] if status == "expected-failure" else "independent values, corruption and wrong-value controls checked")
        if network_failure:
            with (output / "expected-failures.jsonl").open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(network_failure) + "\n")
    except Exception as error:
        record("compute-export", "failed", f"{type(error).__name__}: {error}")
        raise
    finally:
        (output / "bingen-results.json").write_text(json.dumps({"results": results}, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
