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
    for case in cases:
        if not case["owners"]:
            raise ValueError(f"scenario {case['id']} has no source owner")
        for owner in case["owners"]:
            key = (case["id"], owner)
            if key in required:
                raise ValueError(f"duplicate required scenario {key}")
            required[key] = case["status"]
    observed = {}
    for result in results["results"]:
        key = (result["id"], result["source"])
        if key in observed:
            raise ValueError(f"duplicate scenario result {key}")
        if key not in required:
            raise ValueError(f"unknown scenario result {key}")
        observed[key] = result["status"]
    if not any(status == "implemented" for status in required.values()):
        raise ValueError("scenario matrix has no implemented source scenarios")
    errors = []
    uncovered = []
    expected = []
    for key, implementation in sorted(required.items()):
        if implementation != "implemented":
            uncovered.append(f"{key[0]}/{key[1]}: not implemented")
        elif observed.get(key) == "expected-failure":
            expected.append(f"{key[0]}/{key[1]}: expected failure")
        elif observed.get(key) != "passed":
            errors.append(f"{key[0]}/{key[1]}: {observed.get(key, 'missing')}")
    for line in expected:
        print(line)
    for line in uncovered:
        print(line)
    if errors or (uncovered and not args.implemented_only):
        raise ValueError("required scenarios incomplete:\n" + "\n".join(errors + ([] if args.implemented_only else uncovered)))
    print(f"Checked {len(required) - len(uncovered)} implemented source scenarios; {len(expected)} expected failures and {len(uncovered)} not implemented")


if __name__ == "__main__":
    main()
