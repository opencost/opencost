#!/usr/bin/env python3
"""Reject missing or unsuccessful required regression scenario results."""

import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--matrix", type=Path, default=Path(__file__).with_name("matrix.json"))
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--implemented-only", action="store_true", help="report uncovered cases without treating them as passed")
    args = parser.parse_args()
    matrix = json.loads(args.matrix.read_text(encoding="utf-8"))
    results = json.loads(args.results.read_text(encoding="utf-8"))
    cases = matrix["cases"]
    if not cases:
        raise ValueError("required scenario matrix is empty")
    required = {}
    mandatory = set()
    unsupported = []
    for case in cases:
        if not case["owners"]:
            raise ValueError(f"scenario {case['id']} has no source owner")
        for owner in case["owners"]:
            key = (case["id"], owner)
            if key in required or key in unsupported:
                raise ValueError(f"duplicate required scenario {key}")
            required[key] = case["status"]
            if case.get("mandatory", False):
                mandatory.add(key)
        for owner in case.get("unsupported", []):
            key = (case["id"], owner)
            if key in required or key in unsupported:
                raise ValueError(f"duplicate supported or unsupported scenario {key}")
            unsupported.append(key)
    observed = {}
    for result in results["results"]:
        key = (result["id"], result["source"])
        if key in observed:
            raise ValueError(f"duplicate scenario result {key}")
        if key in unsupported:
            if result["status"] != "unsupported":
                raise ValueError(f"unsupported scenario cannot pass {key}: {result['status']}")
        elif key not in required:
            raise ValueError(f"unknown scenario result {key}")
        observed[key] = result["status"]
    if not any(status == "implemented" for status in required.values()):
        raise ValueError("scenario matrix has no implemented source scenarios")
    errors = []
    uncovered = []
    expected = []
    for key, implementation in sorted(required.items()):
        if implementation != "implemented":
            line = f"{key[0]}/{key[1]}: not implemented"
            uncovered.append(line)
            if key in mandatory:
                errors.append(line)
        elif observed.get(key) == "expected-failure":
            expected.append(f"{key[0]}/{key[1]}: expected failure")
        elif observed.get(key) != "passed":
            errors.append(f"{key[0]}/{key[1]}: {observed.get(key, 'missing')}")
    for line in expected:
        print(line)
    seen_outputs = set()
    output_states = {}
    for output in results.get("bingenOutputs", []):
        if set(output) != {"check", "output", "source", "status", "detail"} or output["output"] not in {"allocation", "asset", "kubemodel", "native-kubemodel", "network-insight", "compute-export", "collector-wal"} or output["source"] not in {"prometheus", "collector"} or output["status"] not in {"passed", "expected-failure", "failed"}:
            raise ValueError(f"invalid Bingen output result: {output!r}")
        key = (output["check"], output["output"], output["source"])
        if key in seen_outputs:
            raise ValueError(f"duplicate Bingen output result: {key!r}")
        seen_outputs.add(key)
        output_states[key] = output["status"]
        if output["status"] == "expected-failure":
            if output["output"] != "network-insight" or output["check"] != f"cluster-{output['source']}-network-cost" or not output["detail"].startswith("issue #4375: "):
                raise ValueError(f"unrecognized Bingen expected failure: {output!r}")
            print(f"{output['check']}/{output['output']}/{output['source']}: expected failure: {output['detail']}")
        elif output["status"] == "failed":
            errors.append(f"{output['check']}/{output['output']}/{output['source']}: {output['detail']}")
    for case in cases:
        if case["status"] != "implemented" or not case.get("bingenOutputs"):
            continue
        for source in case["owners"]:
            for scenario in case["scenarios"]:
                check = "cluster-" + source + ("" if scenario == "baseline" else "-" + scenario)
                for output in case["bingenOutputs"]:
                    status = output_states.get((check, output, source))
                    if status not in ("passed", "expected-failure"):
                        errors.append(f"{check}/{output}/{source}: {status or 'missing output'}")
                    elif observed.get((case["id"], source)) != status and not (observed.get((case["id"], source)) == "expected-failure" and status == "passed"):
                        errors.append(f"{case['id']}/{source}: output status {status} disagrees with scenario result")
    for line in uncovered:
        print(line)
    for case_id, owner in sorted(unsupported):
        print(f"{case_id}/{owner}: unsupported")
    if errors or (uncovered and not args.implemented_only):
        raise ValueError("required scenarios incomplete:\n" + "\n".join(errors + ([] if args.implemented_only else uncovered)))
    print(f"Checked {len(required) - len(uncovered)} implemented source scenarios; {len(expected)} expected failures and {len(uncovered)} not implemented")


if __name__ == "__main__":
    main()
