#!/usr/bin/env python3
"""Run implemented checks and fail while required regression scenarios are missing."""

import argparse
import datetime
import json
import os
import signal
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def matrix_results(matrix, checks):
    by_name = {check["name"]: check for check in checks}
    if len(by_name) != len(checks):
        raise ValueError("duplicate check names cannot establish matrix coverage")
    observed = []
    for case in matrix["cases"]:
        if case["status"] != "implemented":
            continue
        scenarios = case.get("scenarios")
        if not scenarios:
            raise ValueError(f"implemented case {case['id']} has no executable scenarios")
        for source in case["owners"]:
            names = ["cluster-" + source + ("" if scenario == "baseline" else "-" + scenario) for scenario in scenarios]
            if any(name not in by_name for name in names):
                status = "missing"
            elif any(by_name[name]["exitCode"] != 0 for name in names):
                status = "failed"
            elif any(by_name[name].get("expectedFailures") for name in names):
                status = "expected-failure"
            else:
                status = "passed"
            observed.append({"id": case["id"], "source": source, "status": status, "checks": names})
    return {"results": observed}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker-host", required=True, help="task-owned Docker daemon Unix socket URI")
    parser.add_argument("--daemon-socket", default="/var/run/docker.sock", help="daemon-side Docker socket path")
    parser.add_argument("--stage-dir", type=Path, required=True, help="staged images and verified binaries")
    parser.add_argument("--module-cache", type=Path, required=True, help="staged Go module cache")
    parser.add_argument("--workspace", type=Path, required=True, help="private directory visible to the Docker daemon")
    parser.add_argument("--output", type=Path, required=True, help="new directory inside the workspace")
    parser.add_argument("--linux-arch", choices=("amd64", "arm64"), required=True)
    parser.add_argument("--implemented-only", action="store_true", help="run the initial CI subset while reporting uncovered cases")
    args = parser.parse_args()
    if not args.docker_host.startswith("unix://"):
        parser.error("docker-host must be a Unix socket URI")
    workspace = args.workspace.absolute()
    output = args.output.absolute()
    if not workspace.is_dir() or not output.is_relative_to(workspace) or not output.resolve().is_relative_to(workspace.resolve()) or output == workspace:
        parser.error("output must be a new directory inside an existing Docker-visible workspace")
    if output.resolve().is_relative_to(ROOT):
        parser.error("output must be outside the working tree")
    stage = args.stage_dir.absolute()
    cache = args.module_cache.absolute()
    if not stage.is_dir() or not cache.is_dir():
        parser.error("stage-dir and module-cache must exist")
    output.mkdir(parents=True, exist_ok=False)
    anchor = datetime.datetime.now(datetime.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
    (output / "run.json").write_text(json.dumps({"anchor": anchor, "linuxArch": args.linux_arch, "completeMatrix": False}, indent=2) + "\n", encoding="utf-8")
    active = None
    interrupted = None
    results = []
    uncovered = []
    started = time.monotonic()

    def on_signal(signum, _frame):
        nonlocal interrupted
        interrupted = signum
        if active is not None and active.poll() is None:
            active.send_signal(signum)

    previous = {sig: signal.signal(sig, on_signal) for sig in (signal.SIGTERM, signal.SIGINT)}

    def check(name, command, expected_error=None):
        nonlocal active
        if interrupted is not None:
            raise InterruptedError(f"received signal {interrupted}")
        log_path = output / f"{name}.log"
        start = time.monotonic()
        with log_path.open("wb") as log:
            try:
                active = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
                code = active.wait()
            except OSError as error:
                log.write((str(error) + "\n").encode())
                code = 127
            finally:
                active = None
        raw_code = code
        if expected_error is not None:
            text = log_path.read_text(encoding="utf-8", errors="replace")
            control_valid = False
            try:
                control_dir = output / name / "result"
                allocation = json.loads((control_dir / "allocation.json").read_text(encoding="utf-8"))["data"][0]
                pod_uid = json.loads((control_dir / "scenario.json").read_text(encoding="utf-8"))["podUid"]
                workload = allocation[f"default/pod-000000 {pod_uid}/container-0"]
                control_valid = workload["cpuCoreUsageAverage"] == 0 and workload["cpuCoreRequestAverage"] == 0.5 and abs(workload["cpuCost"] - 0.37933) < 1e-8
            except (OSError, ValueError, TypeError, IndexError, KeyError):
                pass
            code = 0 if raw_code != 0 and expected_error in text and "cleanup failed" not in text and control_valid else 1
        failures_path = output / name / "result" / "expected-failures.jsonl"
        known_failures = []
        if failures_path.exists():
            try:
                known_failures = [json.loads(line) for line in failures_path.read_text(encoding="utf-8").splitlines()]
                if any(set(item) != {"issue", "assertion"} for item in known_failures):
                    raise ValueError("invalid expected-failure record")
            except (OSError, ValueError, TypeError):
                code = 1
        results.append({"name": name, "exitCode": code, "rawExitCode": raw_code, "expectedError": expected_error, "expectedFailures": known_failures, "elapsedSeconds": round(time.monotonic() - start, 3), "log": log_path.name})
        print(f"{name}: {'passed' if code == 0 else 'failed'}", flush=True)
        if interrupted is not None:
            raise InterruptedError(f"received signal {interrupted}")
        return code == 0

    try:
        archive = output / "source.tar"
        captured = check("snapshot", [sys.executable, str(HERE / "snapshot_source.py"), "--archive", str(archive), "--manifest", str(output / "source-manifest.json")])
        unit = output / "unit"
        if captured:
            check("offline-python", [sys.executable, str(HERE / "offline_python_probe.py"), "--docker-host", args.docker_host,
                                      "--source-archive", str(archive), "--output", str(output / "python")])
            check("offline-unit", [sys.executable, str(HERE / "offline_unit_probe.py"), "--docker-host", args.docker_host,
                                   "--source-archive", str(archive), "--module-cache", str(cache), "--output", str(unit)])
        binaries_ready = (unit / "opencost").is_file() and (unit / "collector-fixture").is_file()
        if captured and binaries_ready:
            for scenario in ("baseline", "usage-equal", "usage-above", "zero-request", "partial-lifetime", "namespace-labels", "node-labels", "missing-labels", "network-traffic", "network-reset", "network-interfaces", "network-cost", "pv-bound", "gpu-dedicated", "gpu-shared", "resolution-1m", "csv-disabled", "csv-none", "csv-all", "csv-list", "csv-label-negative", "price-double", "spot-price", "csv-provider", "csv-gpu"):
                for source in ("prometheus", "collector"):
                    name = "cluster-" + source + ("" if scenario == "baseline" else "-" + scenario)
                    check(name, [sys.executable, str(HERE / "offline_cluster_probe.py"), "--docker-host", args.docker_host,
                        "--daemon-socket", args.daemon_socket, "--source-archive", str(archive), "--agent-binary", str(unit / "opencost"),
                        "--collector-fixture", str(unit / "collector-fixture"), "--stage-dir", str(stage), "--workspace", str(output / name),
                        "--linux-arch", args.linux_arch, "--anchor", anchor, "--source", source, "--scenario", scenario])
            name = "cluster-prometheus-backend-error"
            check(name, [sys.executable, str(HERE / "offline_cluster_probe.py"), "--docker-host", args.docker_host,
                "--daemon-socket", args.daemon_socket, "--source-archive", str(archive), "--agent-binary", str(unit / "opencost"),
                "--collector-fixture", str(unit / "collector-fixture"), "--stage-dir", str(stage), "--workspace", str(output / name),
                "--linux-arch", args.linux_arch, "--anchor", anchor, "--source", "prometheus", "--scenario", "prometheus-backend-error"])
            name = "cluster-collector-acquisition"
            check(name, [sys.executable, str(HERE / "offline_cluster_probe.py"), "--docker-host", args.docker_host,
                "--daemon-socket", args.daemon_socket, "--source-archive", str(archive), "--agent-binary", str(unit / "opencost"),
                "--collector-fixture", str(unit / "collector-fixture"), "--stage-dir", str(stage), "--workspace", str(output / name),
                "--linux-arch", args.linux_arch, "--anchor", anchor, "--source", "collector", "--scenario", "collector-acquisition"])
            for source, mutation in (("prometheus", "--omit-cpu-usage"), ("collector", "--zero-collector-cpu")):
                for name_suffix, extra, expected_error in (("negative-cpu", [mutation], "expected 0.25000 within 1e-06, got 0.0"), ("restored-cpu", [], None)):
                    name = f"cluster-{source}-{name_suffix}"
                    check(name, [sys.executable, str(HERE / "offline_cluster_probe.py"), "--docker-host", args.docker_host,
                        "--daemon-socket", args.daemon_socket, "--source-archive", str(archive), "--agent-binary", str(unit / "opencost"),
                        "--collector-fixture", str(unit / "collector-fixture"), "--stage-dir", str(stage), "--workspace", str(output / name),
                        "--linux-arch", args.linux_arch, "--anchor", anchor, "--source", source, "--scenario", "baseline", *extra], expected_error)
        else:
            results.append({"name": "cluster-binaries", "exitCode": 1, "elapsedSeconds": 0, "log": "offline-unit.log"})
        matrix_path = output / "matrix-results.json"
        matrix = json.loads((HERE / "matrix.json").read_text(encoding="utf-8"))
        matrix_path.write_text(json.dumps(matrix_results(matrix, results), indent=2) + "\n", encoding="utf-8")
        matrix_command = [sys.executable, str(HERE / "check_matrix.py"), "--results", str(matrix_path)]
        if args.implemented_only:
            matrix_command.append("--implemented-only")
        check("required-matrix", matrix_command)
        for case in matrix["cases"]:
            if case["status"] != "implemented":
                for source in case["owners"]:
                    uncovered.append(f"{case['id']}/{source}")
    except InterruptedError as error:
        results.append({"name": "interrupted", "exitCode": 1, "elapsedSeconds": 0, "log": str(error)})
    except Exception as error:
        (output / "runner-error.log").write_text(str(error) + "\n", encoding="utf-8")
        results.append({"name": "runner-error", "exitCode": 1, "elapsedSeconds": 0, "log": "runner-error.log"})
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        (output / "checks.json").write_text(json.dumps({"elapsedSeconds": round(time.monotonic() - started, 3), "checks": results}, indent=2) + "\n", encoding="utf-8")
        expected_failures = sum(len(item.get("expectedFailures", [])) for item in results)
        suite = ET.Element("testsuite", name="opencost-regression-incomplete", tests=str(len(results) + expected_failures + len(uncovered)), failures=str(sum(item["exitCode"] != 0 for item in results)), skipped=str(expected_failures + len(uncovered)))
        for item in results:
            case = ET.SubElement(suite, "testcase", name=item["name"], time=str(item["elapsedSeconds"]))
            if item["exitCode"]:
                ET.SubElement(case, "failure", message=f"exit {item['exitCode']}; see {item['log']}")
            for failure in item.get("expectedFailures", []):
                expected_case = ET.SubElement(suite, "testcase", name=f"{item['name']}: {failure['issue']}")
                ET.SubElement(expected_case, "skipped", message=failure["assertion"])
        for name in uncovered:
            uncovered_case = ET.SubElement(suite, "testcase", name=f"uncovered: {name}")
            ET.SubElement(uncovered_case, "skipped", message="Not implemented")
        ET.ElementTree(suite).write(output / "junit.xml", encoding="utf-8", xml_declaration=True)
    if interrupted is not None or any(item["exitCode"] for item in results):
        raise SystemExit("Local regression failed or required scenarios remain unimplemented")


if __name__ == "__main__":
    main()
