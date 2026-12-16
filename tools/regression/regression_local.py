#!/usr/bin/env python3
"""Run regression scenarios and report missing coverage."""

import argparse
import concurrent.futures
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


def check_names(case, source):
    """Names of the cluster checks that must all succeed for one case and source.

    A case lists either `scenarios`, whose check names derive from the scenario, or
    `checks`, explicit names for checks the scenario naming cannot express, such as a
    negative control and its restored run. `{source}` expands to the data source.
    """
    if "checks" in case:
        return [name.format(source=source) for name in case["checks"]]
    return ["cluster-" + source + ("" if scenario == "baseline" else "-" + scenario) for scenario in case["scenarios"]]


def matrix_results(matrix, checks):
    by_name = {check["name"]: check for check in checks}
    if len(by_name) != len(checks):
        raise ValueError("duplicate check names cannot establish matrix coverage")
    observed = []
    for case in matrix["cases"]:
        for source in case.get("unsupported", []):
            observed.append({"id": case["id"], "source": source, "status": "unsupported", "checks": []})
        if case["status"] != "implemented":
            continue
        if bool(case.get("scenarios")) == bool(case.get("checks")):
            raise ValueError(f"implemented case {case['id']} needs exactly one of scenarios or checks")
        for source in case["owners"]:
            names = check_names(case, source)
            if any(name not in by_name for name in names):
                status = "missing"
            elif any(by_name[name]["exitCode"] != 0 for name in names):
                status = "failed"
            elif case.get("bingenOutputs"):
                actual = [item for name in names for item in by_name[name].get("bingenResults", []) if item.get("source") == source and item.get("output") in case["bingenOutputs"]]
                if len(actual) != len(case["bingenOutputs"]) or {item["output"] for item in actual} != set(case["bingenOutputs"]):
                    status = "missing"
                elif any(item["status"] == "failed" for item in actual):
                    status = "failed"
                elif any(item["status"] == "expected-failure" for item in actual):
                    status = "expected-failure"
                elif all(item["status"] == "passed" for item in actual):
                    status = "passed"
                else:
                    status = "failed"
            elif any(by_name[name].get("expectedFailures") for name in names):
                status = "expected-failure"
            else:
                status = "passed"
            observed.append({"id": case["id"], "source": source, "status": status, "checks": names})
    output_results = [{"check": check["name"], **result} for check in checks for result in check.get("bingenResults", [])]
    return {"results": observed, "bingenOutputs": output_results}


def build_junit(results, uncovered, mandatory_uncovered, unsupported):
    expected_failures = sum(len(item.get("expectedFailures", [])) for item in results)
    bingen = [case for item in results for case in item.get("bingenResults", [])]
    suite = ET.Element("testsuite", name="opencost-regression-incomplete", tests=str(len(results) + expected_failures + len(bingen) + len(uncovered) + len(mandatory_uncovered) + len(unsupported)), failures=str(sum(item["exitCode"] != 0 for item in results) + sum(case["status"] == "failed" for case in bingen) + len(mandatory_uncovered)), skipped=str(expected_failures + sum(case["status"] == "expected-failure" for case in bingen) + len(uncovered) + len(unsupported)))
    for item in results:
        case = ET.SubElement(suite, "testcase", name=item["name"], time=str(item["elapsedSeconds"]))
        if item["exitCode"]:
            ET.SubElement(case, "failure", message=f"exit {item['exitCode']}; see {item['log']}")
        for failure in item.get("expectedFailures", []):
            expected_case = ET.SubElement(suite, "testcase", name=f"{item['name']}: {failure['issue']}")
            ET.SubElement(expected_case, "skipped", message=failure["assertion"])
        for result in item.get("bingenResults", []):
            output_case = ET.SubElement(suite, "testcase", name=f"{item['name']}: bingen-{result['output']}/{result['source']}")
            if result["status"] == "expected-failure":
                ET.SubElement(output_case, "skipped", message=result["detail"])
            elif result["status"] == "failed":
                ET.SubElement(output_case, "failure", message=result["detail"])
    for name in mandatory_uncovered:
        missing_case = ET.SubElement(suite, "testcase", name=f"required: {name}")
        ET.SubElement(missing_case, "failure", message="Required output is not implemented")
    for name in uncovered:
        uncovered_case = ET.SubElement(suite, "testcase", name=f"uncovered: {name}")
        ET.SubElement(uncovered_case, "skipped", message="Not implemented")
    for name in unsupported:
        unsupported_case = ET.SubElement(suite, "testcase", name=f"unsupported: {name}")
        ET.SubElement(unsupported_case, "skipped", message="Unsupported source and output combination")
    return ET.ElementTree(suite)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker-host", required=True, help="dedicated Docker daemon Unix socket URI")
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
    def current_anchor():
        return datetime.datetime.now(datetime.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")

    (output / "run.json").write_text(json.dumps({"anchorPolicy": "per scenario; negative controls share the restored anchor", "linuxArch": args.linux_arch, "completeMatrix": False}, indent=2) + "\n", encoding="utf-8")
    active = set()
    baseline_pool = None
    interrupted = None
    results = []
    uncovered = []
    mandatory_uncovered = []
    unsupported = []
    started = time.monotonic()

    def on_signal(signum, _frame):
        nonlocal interrupted
        interrupted = signum
        for process in tuple(active):
            if process.poll() is None:
                try:
                    process.send_signal(signum)
                except ProcessLookupError:
                    pass

    previous = {sig: signal.signal(sig, on_signal) for sig in (signal.SIGTERM, signal.SIGINT)}

    def check(name, command, expected_error=None, anchor=None):
        if interrupted is not None:
            raise InterruptedError(f"received signal {interrupted}")
        log_path = output / f"{name}.log"
        start = time.monotonic()
        with log_path.open("wb") as log:
            try:
                process = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
                active.add(process)
                if interrupted is not None and process.poll() is None:
                    try:
                        process.send_signal(interrupted)
                    except ProcessLookupError:
                        pass
                code = process.wait()
            except OSError as error:
                log.write((str(error) + "\n").encode())
                code = 127
            finally:
                if "process" in locals():
                    active.discard(process)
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
        if anchor is not None and name not in ("cluster-prometheus", "cluster-collector") and anchor != current_anchor():
            with log_path.open("a", encoding="utf-8") as log:
                log.write("Scenario crossed UTC midnight; its replay anchor is no longer current.\n")
            code = 1
        failures_path = output / name / "result" / "expected-failures.jsonl"
        known_failures = []
        if failures_path.exists():
            try:
                known_failures = [json.loads(line) for line in failures_path.read_text(encoding="utf-8").splitlines()]
                if any(set(item) != {"issue", "assertion"} for item in known_failures):
                    raise ValueError("invalid expected-failure record")
            except (OSError, ValueError, TypeError):
                code = 1
        bingen_results = []
        bingen_path = output / name / "result" / "bingen-results.json"
        if bingen_path.exists():
            try:
                bingen_results = json.loads(bingen_path.read_text(encoding="utf-8"))["results"]
                if not isinstance(bingen_results, list) or any(set(item) != {"output", "source", "status", "detail"} or item["status"] not in ("passed", "expected-failure", "failed") for item in bingen_results):
                    raise ValueError("invalid Bingen output results")
            except (OSError, ValueError, TypeError, KeyError):
                code = 1
                bingen_results = []
        results.append({"name": name, "exitCode": code, "rawExitCode": raw_code, "expectedError": expected_error, "expectedFailures": known_failures, "bingenResults": bingen_results, "anchor": anchor, "elapsedSeconds": round(time.monotonic() - start, 3), "log": log_path.name})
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
        binaries_ready = all((unit / binary).is_file() for binary in ("opencost", "opencost-native-replay", "collector-fixture", "bingen-export", "bingen-inspect"))
        if captured and binaries_ready:
            baseline_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
            baseline_futures = []
            for scenario in ("baseline", "usage-equal", "usage-above", "zero-request", "partial-lifetime", "namespace-labels", "node-labels", "missing-labels", "network-traffic", "network-reset", "network-interfaces", "network-cost", "pv-bound", "gpu-dedicated", "gpu-shared", "resolution-1m", "csv-disabled", "csv-none", "csv-all", "csv-list", "csv-label-negative", "price-double", "spot-price", "csv-provider", "csv-gpu"):
                for source in ("prometheus", "collector"):
                    anchor = current_anchor()
                    name = "cluster-" + source + ("" if scenario == "baseline" else "-" + scenario)
                    bingen_args = ["--bingen-export", str(unit / "bingen-export"), "--bingen-inspect", str(unit / "bingen-inspect")] if scenario in ("baseline", "network-cost") else []
                    if scenario == "baseline":
                        bingen_args += ["--native-replay-agent", str(unit / "opencost-native-replay")]
                    command = [sys.executable, str(HERE / "offline_cluster_probe.py"), "--docker-host", args.docker_host,
                        "--daemon-socket", args.daemon_socket, "--source-archive", str(archive), "--agent-binary", str(unit / "opencost"),
                        "--collector-fixture", str(unit / "collector-fixture"), "--stage-dir", str(stage), "--workspace", str(output / name),
                        "--linux-arch", args.linux_arch, "--anchor", anchor, "--source", source, "--scenario", scenario, *bingen_args]
                    if scenario == "baseline":
                        baseline_futures.append(baseline_pool.submit(check, name, command, anchor=anchor))
                    else:
                        check(name, command, anchor=anchor)
            anchor = current_anchor()
            name = "cluster-prometheus-backend-error"
            check(name, [sys.executable, str(HERE / "offline_cluster_probe.py"), "--docker-host", args.docker_host,
                "--daemon-socket", args.daemon_socket, "--source-archive", str(archive), "--agent-binary", str(unit / "opencost"),
                "--collector-fixture", str(unit / "collector-fixture"), "--stage-dir", str(stage), "--workspace", str(output / name),
                "--linux-arch", args.linux_arch, "--anchor", anchor, "--source", "prometheus", "--scenario", "prometheus-backend-error"], anchor=anchor)
            anchor = current_anchor()
            name = "cluster-collector-collector-acquisition"
            check(name, [sys.executable, str(HERE / "offline_cluster_probe.py"), "--docker-host", args.docker_host,
                "--daemon-socket", args.daemon_socket, "--source-archive", str(archive), "--agent-binary", str(unit / "opencost"),
                "--collector-fixture", str(unit / "collector-fixture"), "--bingen-inspect", str(unit / "bingen-inspect"), "--stage-dir", str(stage), "--workspace", str(output / name),
                "--linux-arch", args.linux_arch, "--anchor", anchor, "--source", "collector", "--scenario", "collector-acquisition"], anchor=anchor)
            for source, mutation in (("prometheus", "--omit-cpu-usage"), ("collector", "--zero-collector-cpu")):
                anchor = current_anchor()
                for name_suffix, extra, expected_error in (("negative-cpu", [mutation], "expected 0.25000 within 1e-06, got 0.0"), ("restored-cpu", [], None)):
                    name = f"cluster-{source}-{name_suffix}"
                    check(name, [sys.executable, str(HERE / "offline_cluster_probe.py"), "--docker-host", args.docker_host,
                        "--daemon-socket", args.daemon_socket, "--source-archive", str(archive), "--agent-binary", str(unit / "opencost"),
                        "--collector-fixture", str(unit / "collector-fixture"), "--stage-dir", str(stage), "--workspace", str(output / name),
                        "--linux-arch", args.linux_arch, "--anchor", anchor, "--source", source, "--scenario", "baseline", *extra], expected_error, anchor=anchor)
        else:
            results.append({"name": "cluster-binaries", "exitCode": 1, "elapsedSeconds": 0, "log": "offline-unit.log"})
        if baseline_pool is not None:
            for future in baseline_futures:
                future.result()
            baseline_pool.shutdown()
            baseline_pool = None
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
                    target = mandatory_uncovered if case.get("mandatory", False) else uncovered
                    target.append(f"{case['id']}/{source}")
            for source in case.get("unsupported", []):
                unsupported.append(f"{case['id']}/{source}")
    except InterruptedError as error:
        results.append({"name": "interrupted", "exitCode": 1, "elapsedSeconds": 0, "log": str(error)})
    except Exception as error:
        (output / "runner-error.log").write_text(str(error) + "\n", encoding="utf-8")
        results.append({"name": "runner-error", "exitCode": 1, "elapsedSeconds": 0, "log": "runner-error.log"})
    finally:
        if baseline_pool is not None:
            interrupted = interrupted or signal.SIGTERM
            for process in tuple(active):
                if process.poll() is None:
                    try:
                        process.terminate()
                    except ProcessLookupError:
                        pass
            baseline_pool.shutdown(wait=True, cancel_futures=True)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        (output / "checks.json").write_text(json.dumps({"elapsedSeconds": round(time.monotonic() - started, 3), "checks": results}, indent=2) + "\n", encoding="utf-8")
        build_junit(results, uncovered, mandatory_uncovered, unsupported).write(output / "junit.xml", encoding="utf-8", xml_declaration=True)
    if interrupted is not None or any(item["exitCode"] for item in results):
        raise SystemExit("Local regression failed or required scenarios remain unimplemented")


if __name__ == "__main__":
    main()
