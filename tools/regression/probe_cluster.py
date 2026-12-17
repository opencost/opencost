#!/usr/bin/env python3
"""Run a scenario on a disposable internal-only KWOK cluster."""

import argparse
import hashlib
import json
import os
import platform
import re
import signal
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

from scenarios import ALL_SCENARIOS


ROOT = Path(__file__).resolve().parent
NODE = """apiVersion: v1
kind: Node
metadata:
  name: node-000000
  annotations:
    kwok.x-k8s.io/node: fake
  labels:
    type: kwok
    topology.kubernetes.io/region: test-region
spec:
  taints:
  - key: kwok.x-k8s.io/node
    value: fake
    effect: NoSchedule
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker-host", required=True, help="dedicated Docker daemon Unix socket URI")
    parser.add_argument("--stage-dir", required=True, type=Path)
    parser.add_argument("--linux-arch", choices=("amd64", "arm64"), required=True)
    parser.add_argument("--output", required=True, type=Path, help="new directory for probe results")
    parser.add_argument("--workspace", required=True, type=Path, help="dedicated directory visible to both the client and Docker daemon")
    parser.add_argument("--agent-binary", type=Path, help="checked-out Linux agent binary for the optional Prometheus baseline")
    parser.add_argument("--anchor", help="captured UTC midnight for the optional Prometheus baseline")
    parser.add_argument("--source", choices=("prometheus", "collector"), default="prometheus")
    parser.add_argument("--scenario", choices=ALL_SCENARIOS, default="baseline")
    parser.add_argument("--collector-fixture", type=Path, help="Linux binary that generates the Collector WAL in an isolated container")
    parser.add_argument("--bingen-export", type=Path, help="Linux binary for completed-window production exports")
    parser.add_argument("--bingen-inspect", type=Path, help="Linux typed Bingen decoder")
    parser.add_argument("--native-replay-agent", type=Path, help="Linux replay-only agent for native KubeModel validation")
    parser.add_argument("--validate-baseline", type=Path, help="Linux binary for the daily baseline validator; omit to use go run")
    parser.add_argument("--validate-no-workload", type=Path, help="Linux binary for the empty-workload validator; omit to use go run")
    parser.add_argument("--validate-time-windows", type=Path, help="Linux binary for the hour and day window validator; omit to use go run")
    parser.add_argument("--validate-world", type=Path, help="Linux binary for the multi-object world validator; omit to use go run")
    parser.add_argument("--omit-cpu-usage", action="store_true", help="negative control: remove raw CPU usage from replay")
    parser.add_argument("--zero-collector-cpu", action="store_true", help="negative control: change the Collector CPU counter")
    parser.add_argument("--csv-labels", action="store_true", help="check all-label JSON and selected label columns")
    parser.add_argument("--restart-check", action="store_true", help="check native CSV idempotence after agent restart")
    parser.add_argument("--run-id", help="eight lowercase hexadecimal characters for cleanup ownership")
    args = parser.parse_args()
    if bool(args.agent_binary) != bool(args.anchor):
        parser.error("--agent-binary and --anchor must be provided together")
    if args.omit_cpu_usage and (not args.agent_binary or args.source != "prometheus"):
        parser.error("--omit-cpu-usage requires the Prometheus baseline")
    if args.agent_binary and args.source == "collector" and not args.collector_fixture:
        parser.error("the Collector baseline requires --collector-fixture")
    if args.bingen_export and not args.bingen_inspect:
        parser.error("--bingen-export requires --bingen-inspect")
    if args.scenario == "collector-acquisition" and not args.bingen_inspect:
        parser.error("collector acquisition requires --bingen-inspect")
    if args.bingen_export and (not args.agent_binary or args.scenario not in ("baseline", "network-cost")):
        parser.error("--bingen-export requires a baseline or network-cost scenario")
    if args.zero_collector_cpu and (not args.agent_binary or args.source != "collector"):
        parser.error("--zero-collector-cpu requires the Collector baseline")
    if (args.csv_labels or args.restart_check) and not args.agent_binary:
        parser.error("CSV label and restart checks require a baseline")
    if not args.docker_host.startswith("unix://"):
        parser.error("docker-host must be a local Unix socket URI")
    machine = {"aarch64": "arm64", "arm64": "arm64", "x86_64": "amd64", "amd64": "amd64"}.get(platform.machine().lower())
    target = f"{platform.system().lower()}-{machine}"
    versions = json.loads((ROOT / "versions.json").read_text(encoding="utf-8"))
    binaries = {
        "kwokctl": versions["kwokctl"]["sha256"].get(target),
        "kubectl": versions["kubectl"]["sha256"].get(target),
        "kubectl-linux": versions["kubectl"]["sha256"].get(f"linux-{args.linux_arch}"),
    }
    stage = args.stage_dir.resolve(strict=True)
    for name, expected in binaries.items():
        path = stage / name
        if not expected or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError(f"{name} is missing or does not match its pinned SHA-256")
    args.output.mkdir(parents=True, exist_ok=False)
    if args.run_id and not re.fullmatch(r"[0-9a-f]{8}", args.run_id):
        parser.error("run-id must be eight lowercase hexadecimal characters")
    name = "r-" + (args.run_id or uuid.uuid4().hex[:8])
    network, client = "kwok-" + name, name + "-client"
    images = versions["images"]
    if not args.workspace.is_dir():
        parser.error("workspace must be an existing Docker-visible directory")
    with tempfile.TemporaryDirectory(prefix="opencost-regression-cluster-", dir=args.workspace.absolute()) as directory:
        tmp = Path(directory)
        (tmp / "docker").mkdir()
        environment = {
            "PATH": str(stage) + os.pathsep + os.environ.get("PATH", ""),
            "HOME": str(tmp), "DOCKER_CONFIG": str(tmp / "docker"), "DOCKER_HOST": args.docker_host,
            "KWOK_WORKDIR": str(tmp / "kwok"), "KUBECONFIG": str(tmp / "kubeconfig"),
            "HTTP_PROXY": "http://127.0.0.1:9", "HTTPS_PROXY": "http://127.0.0.1:9",
            "ALL_PROXY": "http://127.0.0.1:9", "NO_PROXY": "localhost,127.0.0.1,::1",
        }
        def run(*command, **kwargs):
            return subprocess.run(command, env=environment, check=True, **kwargs)

        def interrupted(signum, _frame):
            raise InterruptedError(f"received signal {signum}")

        previous = {sig: signal.signal(sig, interrupted) for sig in (signal.SIGTERM, signal.SIGINT)}
        network_created = cluster_attempted = client_started = False
        cleanup_errors = []
        containers = []
        image_tags = []
        try:
            for image in images.values():
                run("docker", "image", "inspect", image, stdout=subprocess.DEVNULL)
            run("docker", "network", "create", "--internal", network, stdout=subprocess.DEVNULL)
            network_created = True
            cluster_attempted = True
            run(str(stage / "kwokctl"), "--name", name, "create", "cluster", "--runtime", "docker",
                "--wait", "0s", "--timeout", "5m", "--quiet-pull",
                "--extra-args", "kube-apiserver=advertise-address=127.0.0.1",
                "--etcd-image", images["etcd"], "--kube-apiserver-image", images["kube_apiserver"],
                "--kube-controller-manager-image", images["kube_controller_manager"],
                "--kube-scheduler-image", images["kube_scheduler"], "--kwok-controller-image", images["kwok_controller"])
            kubeconfig = tmp / "kwok" / "clusters" / name / "kubeconfig.yaml"
            raw = run(str(stage / "kubectl"), "--kubeconfig", str(kubeconfig), "config", "view", "--raw", "--flatten", capture_output=True, text=True).stdout
            raw, count = re.subn(r"server: https://127\.0\.0\.1:\d+", f"server: https://kwok-{name}-kube-apiserver:6443\n    tls-server-name: 127.0.0.1", raw)
            if count != 1:
                raise ValueError("could not locate the single simulated API endpoint")
            helper_config = tmp / "helper-config"
            helper_config.write_text(raw, encoding="utf-8")
            helper_config.chmod(0o600)
            run("docker", "run", "-d", "--name", client, "--network", network, images["busybox"], "sleep", "600", stdout=subprocess.DEVNULL)
            client_started = True
            run("docker", "cp", str(stage / "kubectl-linux"), f"{client}:/kubectl")
            run("docker", "cp", str(helper_config), f"{client}:/kubeconfig")
            node = tmp / "node.yaml"
            node.write_text(NODE, encoding="utf-8")
            run("docker", "cp", str(node), f"{client}:/node.yaml")
            base = ("docker", "exec", client, "/kubectl", "--kubeconfig", "/kubeconfig", "--request-timeout=3s")
            deadline = time.monotonic() + 60
            while True:
                result = subprocess.run((*base, "get", "nodes"), env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                if result.returncode == 0:
                    break
                if time.monotonic() >= deadline:
                    status = run("docker", "ps", "-a", "--filter", f"name=kwok-{name}-", "--format", "{{.Names}} {{.Status}}", capture_output=True, text=True).stdout
                    api_log = subprocess.run(("docker", "logs", f"kwok-{name}-kube-apiserver"), env=environment, capture_output=True, text=True)
                    raise RuntimeError("simulated API did not become ready: " + result.stderr.decode(errors="replace") + "\n" + status + api_log.stderr)
                time.sleep(1)
            run(*base, "apply", "-f", "/node.yaml")
            run(*base, "wait", "--for=condition=Ready", "node/node-000000", "--timeout=60s")
            resources = {"cpu": "2", "memory": "4Gi", "pods": "110"}
            run(*base, "patch", "node", "node-000000", "--subresource=status", "--type=merge", "-p", json.dumps({"status": {"capacity": resources, "allocatable": resources}}))
            node_json = run(*base, "get", "node", "node-000000", "-o", "json", capture_output=True, text=True).stdout
            observed_resources = json.loads(node_json)["status"]
            if any(observed_resources[key] != resources for key in ("capacity", "allocatable")):
                raise ValueError("simulated node capacity does not match the baseline fixture")
            (args.output / "node.json").write_text(node_json, encoding="utf-8")
            network_data = json.loads(run("docker", "network", "inspect", network, capture_output=True, text=True).stdout)
            if len(network_data) != 1 or not network_data[0].get("Internal"):
                raise ValueError("cluster network is not internal")
            for component in ("etcd", "kube-apiserver", "kube-controller-manager", "kube-scheduler", "kwok-controller"):
                container = f"kwok-{name}-{component}"
                data = json.loads(run("docker", "inspect", container, capture_output=True, text=True).stdout)
                if set(data[0]["NetworkSettings"]["Networks"]) != {network}:
                    raise ValueError(f"{component} has an unexpected network")
            print("Simulated node reached Ready on the internal network")
            if args.agent_binary:
                from baseline_probe import exercise
                exercise(run, environment, name, network, client, base, tmp, args.output, images,
                         args.agent_binary.resolve(strict=True), args.anchor, args.source,
                         args.collector_fixture.resolve(strict=True) if args.collector_fixture else None,
                         args.omit_cpu_usage, args.zero_collector_cpu, args.csv_labels, args.restart_check, containers, image_tags, args.scenario,
                         args.bingen_export.resolve(strict=True) if args.bingen_export else None,
                         args.bingen_inspect.resolve(strict=True) if args.bingen_inspect else None,
                         args.native_replay_agent.resolve(strict=True) if args.native_replay_agent else None,
                         {name: getattr(args, name.replace("-", "_")).resolve(strict=True) for name in ("validate-baseline", "validate-no-workload", "validate-time-windows", "validate-world") if getattr(args, name.replace("-", "_"))})
        finally:
            for container in containers:
                logs = subprocess.run(("docker", "logs", container), env=environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                (args.output / f"{container}.log").write_bytes(logs.stdout)
            for container in reversed(containers):
                result = subprocess.run(("docker", "rm", "-f", container), env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
                if result.returncode:
                    cleanup_errors.append(f"docker container: {result.stderr.strip()}")
            for image in reversed(image_tags):
                result = subprocess.run(("docker", "image", "rm", image), env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
                if result.returncode:
                    cleanup_errors.append(f"docker image: {result.stderr.strip()}")
            for command, needed in [
                (("docker", "rm", "-f", client), client_started),
                ((str(stage / "kwokctl"), "--name", name, "delete", "cluster"), cluster_attempted),
            ]:
                if needed:
                    result = subprocess.run(command, env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
                    if result.returncode:
                        cleanup_errors.append(f"{command[0]}: {result.stderr.strip()}")
            if network_created:
                result = subprocess.run(("docker", "network", "rm", network), env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
                if result.returncode and "not found" not in result.stderr:
                    cleanup_errors.append(f"docker network: {result.stderr.strip()}")
            for sig, handler in previous.items():
                signal.signal(sig, handler)
            if cleanup_errors:
                raise RuntimeError("cluster cleanup failed: " + "; ".join(cleanup_errors))


if __name__ == "__main__":
    main()
