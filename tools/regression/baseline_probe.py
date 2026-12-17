"""Run one historical baseline inside an existing disposable probe cluster."""

import csv
import datetime
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import quote

from bingen_controls import check_controls
from bingen_native import check_native
from bingen_wal import validate_update_set
from bingen_wal_store import IncompleteWAL, validate_wal_store
from scenarios import BASELINE_FIXTURE_SCENARIOS, SINGLE_SOURCE_SCENARIOS, WORLD_SCENARIOS


ROOT = Path(__file__).resolve().parent


def classify_csv_restart(before_path, after_path, source, current_day):
    def read_csv(path):
        with path.open(newline="", encoding="utf-8") as stream:
            reader = csv.DictReader(stream)
            return reader.fieldnames, sorted(json.dumps(row, sort_keys=True) for row in reader)
    before_header, before_rows = read_csv(before_path)
    after_header, after_rows = read_csv(after_path)
    if (before_header, before_rows) == (after_header, after_rows):
        return "unchanged"
    remaining = list(after_rows)
    for row in before_rows:
        if row in remaining:
            remaining.remove(row)
    if source == "collector" and before_header == after_header and len(before_rows) == 1 and len(after_rows) == 2 and len(remaining) == 1:
        complete, added = json.loads(before_rows[0]), json.loads(remaining[0])
        if added["Date"] == current_day and all(added[key] == complete[key] for key in ("Namespace", "Cluster", "Pod", "Container")):
            return "incomplete-current-day"
    raise ValueError("native CSV changed after restart without a new completed day")


POD = """apiVersion: v1
kind: ServiceAccount
metadata:
  name: default
  namespace: default
---
apiVersion: v1
kind: Pod
metadata:
  name: pod-000000
  namespace: default
  labels: {pod_labels}
spec:
  nodeName: node-000000
  containers:
  - name: container-0
    image: registry.k8s.io/pause:3.10
    resources:
      requests:
        cpu: "{cpu_request}"
        memory: "{memory_request}"
"""


def check_node_price(metrics, metric_name, node_uid, expected):
    series = [line for line in metrics.splitlines() if line.startswith(metric_name + "{")]
    if len(series) != 1 or 'node="node-000000"' not in series[0] or f'uid="{node_uid}"' not in series[0]:
        raise ValueError(f"emitted {metric_name} identity mismatch")
    observed = float(series[0].rsplit(None, 1)[-1])
    if not abs(observed - expected) < 1e-9:
        raise ValueError(f"emitted {metric_name} price {observed} differs from {expected}")


def validator_argv(validators, name):
    binary = None if not validators else validators.get(name)
    if binary:
        return [str(binary)]
    return ["go", "run", str(ROOT.parents[1] / "tools" / "regression" / "cmd" / name)]


def run_validator(run, env, argv, **kwargs):
    # A staged binary runs in the probe environment. go run needs the module root and a live module cache, which the probe proxy would block.
    if argv[0] != "go":
        return run(*argv, **kwargs)
    return subprocess.run(argv, cwd=str(ROOT.parents[1]), env=os.environ.copy(), check=True, **kwargs)


def exercise(run, env, cluster_name, network, client, kubectl, temporary, output, images, agent_binary, anchor, source, collector_fixture, omit_cpu_usage, zero_collector_cpu, csv_labels, restart_check, containers, image_tags, scenario, bingen_export=None, bingen_inspect=None, native_replay_agent=None, validators=None):
    anchor_time = datetime.datetime.fromisoformat(anchor.replace("Z", "+00:00"))
    if anchor_time.utcoffset() != datetime.timedelta(0) or anchor_time.time() != datetime.time():
        raise ValueError("anchor must be UTC midnight")
    if scenario in WORLD_SCENARIOS:
        from world_probe import exercise_world
        return exercise_world(run, env, cluster_name, network, client, kubectl, temporary, output, images, agent_binary, anchor, source, collector_fixture, containers, image_tags, scenario, validators)
    csv_disabled = scenario == "csv-disabled"
    csv_mode = {"csv-none": "none", "csv-all": "all", "csv-list": "list"}.get(scenario, "both" if csv_labels else "none")
    if scenario == "collector-acquisition" and source != "collector":
        raise ValueError("Collector acquisition requires the Collector source")
    if scenario == "prometheus-backend-error" and source != "prometheus":
        raise ValueError("Prometheus backend error requires the Prometheus source")
    scenario_fixture = ROOT / ("baseline.json" if scenario in BASELINE_FIXTURE_SCENARIOS + ("baseline",) + SINGLE_SOURCE_SCENARIOS else f"{scenario}.json")
    scenario_inputs = json.loads(scenario_fixture.read_text(encoding="utf-8"))["inputs"]
    for resource, name, label_key in (("namespace", "default", "namespace_labels"), ("node", "node-000000", "node_labels")):
        labels = scenario_inputs.get(label_key, {})
        if labels:
            run(*kubectl, "label", resource, name, *(f"{key}={value}" for key, value in sorted(labels.items())), "--overwrite")
    gpu = scenario_inputs.get("gpu")
    if gpu:
        gpu_quantity = str(gpu["count"])
        gpu_resources = {"nvidia.com/gpu": gpu_quantity}
        if gpu.get("shared"):
            gpu_resources["nvidia.com/gpu.shared"] = "2"
        run(*kubectl, "patch", "node", "node-000000", "--subresource=status", "--type=merge", "-p", json.dumps({"status": {"capacity": gpu_resources, "allocatable": gpu_resources}}))
    volume = scenario_inputs.get("volume")
    if volume:
        storage_file = temporary / "storage.json"
        pv = {"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": volume["pv_name"]}, "spec": {"capacity": {"storage": str(volume["bytes"])}, "accessModes": ["ReadWriteOnce"], "persistentVolumeReclaimPolicy": "Retain", "storageClassName": volume["storage_class"], "hostPath": {"path": "/simulated-volume"}, "claimRef": {"namespace": "default", "name": volume["pvc_name"]}}}
        pvc = {"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": volume["pvc_name"], "namespace": "default"}, "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": str(volume["requested_bytes"])}}, "storageClassName": volume["storage_class"], "volumeName": volume["pv_name"]}}
        storage_file.write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": [pv, pvc]}), encoding="utf-8")
        run("docker", "cp", str(storage_file), f"{client}:/storage.json")
        run(*kubectl, "apply", "-f", "/storage.json")
    pod_file = temporary / "pod.yaml"
    pod_yaml = POD.format(pod_labels=json.dumps(scenario_inputs["pod_labels"]), cpu_request=scenario_inputs["container_cpu_request_cores"], memory_request=scenario_inputs["container_memory_request_bytes"])
    if gpu:
        resource = "nvidia.com/gpu.shared" if gpu.get("shared") else "nvidia.com/gpu"
        pod_yaml += f'        {resource}: "{gpu["count"]}"\n      limits:\n        {resource}: "{gpu["count"]}"\n'
    if volume:
        pod_yaml += f'    volumeMounts:\n    - name: data\n      mountPath: /data\n  volumes:\n  - name: data\n    persistentVolumeClaim:\n      claimName: {volume["pvc_name"]}\n'
    pod_file.write_text(pod_yaml, encoding="utf-8")
    if scenario_inputs.get("omit_requests"):
        pod_yaml = pod_yaml.split("    resources:\n")[0]
        pod_file.write_text(pod_yaml, encoding="utf-8")
    pod_phase = scenario_inputs.get("pod_phase")
    if pod_phase == "pending":
        # No node can satisfy this selector, so the scheduler leaves the pod Pending.
        pod_yaml = pod_yaml.replace("  nodeName: node-000000\n", "  nodeSelector:\n    regression.example.com/unschedulable: \"true\"\n")
        pod_file.write_text(pod_yaml, encoding="utf-8")
    if pod_phase != "absent":
        run("docker", "cp", str(pod_file), f"{client}:/pod.yaml")
        run(*kubectl, "apply", "-f", "/pod.yaml")
    if pod_phase == "pending":
        deadline = time.monotonic() + 60
        while True:
            conditions = json.loads(run(*kubectl, "get", "pod", "pod-000000", "-o", "json", capture_output=True, text=True).stdout)["status"]
            if conditions.get("phase") == "Pending" and any(c.get("type") == "PodScheduled" and c.get("status") == "False" for c in conditions.get("conditions", [])):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("pod did not become unschedulable Pending")
            time.sleep(1)
    elif pod_phase != "absent":
        run(*kubectl, "wait", "--for=condition=Ready", "pod/pod-000000", "--timeout=60s")

    def read_resource(*args):
        return json.loads(run(*kubectl, "get", *args, "-o", "json", capture_output=True, text=True).stdout)

    node = read_resource("node", "node-000000")
    pod = read_resource("pod", "pod-000000") if pod_phase != "absent" else {"metadata": {"uid": "00000000-0000-0000-0000-000000000001"}, "spec": {"containers": [{"name": "container-0"}]}}
    namespace = read_resource("namespace", "default")
    node_uid, pod_uid, namespace_uid = (obj["metadata"]["uid"] for obj in (node, pod, namespace))
    if scenario == "collector-acquisition":
        deadline = time.monotonic() + 60
        while True:
            services = read_resource("services", "--all-namespaces")
            if any(item["metadata"].get("namespace") == "default" and item["metadata"]["name"] == "kubernetes" for item in services["items"]):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("default Kubernetes service did not appear")
            time.sleep(1)
        objects = {"node": node, "pod": pod, "namespaces": read_resource("namespaces"), "services": services}
        (output / "collector-live-objects.json").write_text(json.dumps(objects, indent=2) + "\n", encoding="utf-8")
    cluster_uid = read_resource("namespace", "kube-system")["metadata"]["uid"] if bingen_export else ""
    if bingen_export:
        def labels_of(obj):
            return {re.sub(r"[^a-zA-Z0-9_]", "_", key): value for key, value in obj["metadata"].get("labels", {}).items()}
        manifest = json.loads(scenario_fixture.read_text(encoding="utf-8"))
        for key, obj in (("pod_labels", pod), ("node_labels", node), ("namespace_labels", namespace)):
            manifest["inputs"][key] = labels_of(obj)
        manifest["expected"]["allocation_labels"] = {
            **manifest["inputs"]["namespace_labels"],
            **manifest["inputs"]["node_labels"],
            **manifest["inputs"]["pod_labels"],
        }
        scenario_inputs = manifest["inputs"]
        scenario_fixture = temporary / "bingen-fixture.json"
        scenario_fixture.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        (output / "bingen-fixture.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        (output / "bingen-kubernetes-objects.json").write_text(json.dumps({"node": node, "pod": pod, "namespace": namespace}, indent=2) + "\n", encoding="utf-8")
    container = pod["spec"]["containers"][0]["name"]
    pv_uid = read_resource("pv", volume["pv_name"])["metadata"]["uid"] if volume else ""
    pvc_uid = read_resource("pvc", volume["pvc_name"])["metadata"]["uid"] if volume else ""
    replay = temporary / "replay.om"
    run(sys.executable, str(ROOT / "generate_prometheus_baseline.py"), "--anchor", anchor,
        "--node-uid", node_uid, "--pod-uid", pod_uid, "--namespace-uid", namespace_uid, "--cluster-uid", cluster_uid,
        "--pv-uid", pv_uid, "--pvc-uid", pvc_uid,
        "--container", container, "--fixture", str(scenario_fixture), "--output", str(replay))
    if omit_cpu_usage:
        lines = replay.read_text(encoding="utf-8").splitlines(keepends=True)
        filtered = [line for line in lines if not line.startswith(("# TYPE container_cpu_usage_seconds ", "container_cpu_usage_seconds_total{"))]
        if len(filtered) == len(lines):
            raise ValueError("negative control found no raw CPU usage series")
        replay.write_text("".join(filtered), encoding="utf-8")
    shutil.copyfile(replay, output / "replay.om")
    with agent_binary.open("rb") as binary:
        agent_sha = hashlib.file_digest(binary, "sha256").hexdigest()
    (output / "scenario.json").write_text(json.dumps({"anchor": anchor, "clusterUid": cluster_uid, "nodeUid": node_uid, "podUid": pod_uid, "namespaceUid": namespace_uid, "container": container, "agentSha256": agent_sha, "source": source, "scenario": scenario, "fixtureSha256": hashlib.sha256(scenario_fixture.read_bytes()).hexdigest(), "telemetry": "simulated historical raw and derived series", "omitCpuUsage": omit_cpu_usage, "zeroCollectorCpu": zero_collector_cpu, "csvLabels": not csv_disabled and csv_mode != "none", "csvMode": "disabled" if csv_disabled else csv_mode, "restartCheck": restart_check and not csv_disabled}, indent=2) + "\n", encoding="utf-8")
    shutil.copyfile(ROOT / "versions.json", output / "versions.json")

    def create(name, *args):
        run("docker", "create", "--name", name, "--network", network, *args, stdout=subprocess.DEVNULL)
        containers.append(name)

    importer = cluster_name + "-promtool"
    create(importer, "--user", "0", "--entrypoint", "/bin/promtool", images["prometheus"],
           "tsdb", "create-blocks-from", "openmetrics", "/tmp/replay.om", "/tmp/tsdb")
    run("docker", "cp", str(replay), f"{importer}:/tmp/replay.om")
    run("docker", "start", "-a", importer)
    run("docker", "cp", f"{importer}:/tmp/tsdb", str(temporary / "tsdb"))
    prometheus = cluster_name + "-prometheus"
    create(prometheus, "--user", "0", images["prometheus"], "--config.file=/etc/prometheus/prometheus.yml",
           "--storage.tsdb.path=/prometheus/tsdb", "--storage.tsdb.retention.time=72h")
    run("docker", "cp", str(temporary / "tsdb"), f"{prometheus}:/prometheus/tsdb")
    config = temporary / "prometheus.yml"
    config.write_text("global:\n  scrape_interval: 5s\n  query_log_file: /tmp/prometheus-query.log\nscrape_configs: []\n", encoding="utf-8")
    run("docker", "cp", str(config), f"{prometheus}:/etc/prometheus/prometheus.yml")
    run("docker", "start", prometheus, stdout=subprocess.DEVNULL)
    deadline = time.monotonic() + 60
    readiness_time = (anchor_time - datetime.timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    while True:
        result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{prometheus}:9090/api/v1/query?query=kube_node_status_capacity_cpu_cores&time={readiness_time}"), env=env, capture_output=True, text=True)
        if result.returncode == 0:
            response = json.loads(result.stdout)
            samples = response.get("data", {}).get("result", [])
            if response.get("status") == "success" and len(samples) == 1 and samples[0]["metric"].get("uid") == node_uid and float(samples[0]["value"][1]) == scenario_inputs["node_cpu_cores"]:
                break
        running = run("docker", "inspect", "--format", "{{.State.Running}}", prometheus, capture_output=True, text=True).stdout.strip()
        if running != "true" or time.monotonic() >= deadline:
            logs = subprocess.run(("docker", "logs", prometheus), env=env, capture_output=True, text=True)
            (output / "prometheus-startup.log").write_text(logs.stdout + logs.stderr, encoding="utf-8")
            (output / "prometheus-readiness.log").write_text(result.stdout + result.stderr, encoding="utf-8")
            raise RuntimeError("Prometheus did not report a running scrape target; see startup and readiness logs")
        time.sleep(1)
    image_tag = cluster_name + "-agent:local"
    context = temporary / "agent-context"
    context.mkdir()
    shutil.copyfile(agent_binary, context / "opencost")
    (context / "opencost").chmod(0o755)
    shutil.copyfile(ROOT.parents[1] / "configs" / "default.json", context / "default.json")
    (context / "Dockerfile").write_text("FROM scratch\nCOPY opencost /opencost\nCOPY default.json /models/default.json\nENTRYPOINT [\"/opencost\"]\n", encoding="utf-8")
    run("docker", "build", "--network", "none", "--tag", image_tag, str(context))
    image_tags.append(image_tag)

    def start_pricing_agent(name, extra_env, files):
        collector_env = []
        if source == "collector":
            collector_env = ["-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]
        create(name, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
               "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "CONFIG_PATH=/models",
               "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}",
               "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", *collector_env, *extra_env, image_tag)
        run("docker", "cp", str(temporary / "helper-config"), f"{name}:/kubeconfig")
        for src, dest in files:
            run("docker", "cp", str(src), f"{name}:{dest}")
        run("docker", "start", name, stdout=subprocess.DEVNULL)

    def pricing_metrics(name, required, description):
        deadline = time.monotonic() + 120
        while True:
            result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{name}:9003/metrics"), env=env, capture_output=True, text=True)
            if result.returncode == 0 and all(metric + "{" in result.stdout for metric in required):
                return result.stdout
            running = run("docker", "inspect", "--format", "{{.State.Running}}", name, capture_output=True, text=True).stdout.strip()
            if running != "true" or time.monotonic() >= deadline:
                raise RuntimeError(f"{description} agent did not emit required pricing")
            time.sleep(1)
    agent = cluster_name + "-agent"
    extra_env = []
    if bingen_export:
        extra_env += ["-e", "EXPORT_KUBEMODEL=true"]
    if source == "collector":
        wal = temporary / "wal"
        wal.mkdir()
        fixture = scenario_fixture
        if zero_collector_cpu:
            manifest = json.loads(fixture.read_text(encoding="utf-8"))
            manifest["inputs"]["container_cpu_usage_cores"] = 0
            fixture = temporary / "zero-cpu-baseline.json"
            fixture.write_text(json.dumps(manifest), encoding="utf-8")
        fixture_binary = temporary / "collector-fixture"
        shutil.copyfile(collector_fixture, fixture_binary)
        fixture_binary.chmod(0o755)
        fixture_input = temporary / "collector-input.json"
        shutil.copyfile(fixture, fixture_input)
        fixture_container = cluster_name + "-collector-fixture"
        containers.append(fixture_container)
        run("docker", "create", "--name", fixture_container, "--network", "none",
            "-v", f"{temporary}:/fixture", "--entrypoint", "/fixture/collector-fixture", images["busybox"],
            "--anchor", anchor, "--output", "/fixture/wal", "--fixture", "/fixture/collector-input.json",
            "--node-uid", node_uid, "--pod-uid", pod_uid, "--namespace-uid", namespace_uid, "--cluster-uid", cluster_uid, "--pv-uid", pv_uid, "--pvc-uid", pvc_uid, "--container", container,
            stdout=subprocess.DEVNULL)
        fixture_inspect = json.loads(run("docker", "inspect", fixture_container, capture_output=True, text=True).stdout)
        if set(fixture_inspect[0]["NetworkSettings"]["Networks"]) != {"none"}:
            raise ValueError("Collector fixture has an unexpected network")
        run("docker", "start", "-a", fixture_container)
        stats_root = temporary / "stats"
        stats_file = stats_root / "api/v1/nodes/node-000000/proxy/stats/summary"
        stats_file.parent.mkdir(parents=True)
        stats_file.write_text(json.dumps({"node": {"nodeName": "node-000000", "cpu": {"time": "2026-01-01T00:00:00Z", "usageCoreNanoSeconds": 2000000000}, "fs": {"time": "2026-01-01T00:00:00Z", "capacityBytes": 2000000000}}, "pods": []}), encoding="utf-8")
        stats = cluster_name + "-stats"
        create(stats, images["busybox"], "httpd", "-f", "-vv", "-p", "19080", "-h", "/www")
        run("docker", "cp", str(stats_root), f"{stats}:/www")
        run("docker", "start", stats, stdout=subprocess.DEVNULL)
        extra_env += ["-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]
    if csv_mode in ("all", "both"):
        extra_env += ["-e", "EXPORT_CSV_LABELS_ALL=true"]
    if csv_mode in ("list", "both"):
        extra_env += ["-e", "EXPORT_CSV_LABELS_LIST=team,environment"]
    if not csv_disabled:
        extra_env += ["-e", "EXPORT_CSV_FILE=/models/export.csv"]
    create(agent, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
           "-e", "INGEST_POD_UID=true", "-e", f'PROMETHEUS_QUERY_RESOLUTION_SECONDS={scenario_inputs.get("resolution_seconds", 300)}',
           "-e", "CLUSTER_ID=pilot",
           "-e", "USE_CUSTOM_PROVIDER=true", "-e", "CONFIG_PATH=/models",
           "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}", "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090",
           *extra_env, image_tag)
    run("docker", "cp", str(temporary / "helper-config"), f"{agent}:/kubeconfig")
    if source == "collector":
        run("docker", "cp", str(wal / "Opencost"), f"{agent}:/models/Opencost")
    run("docker", "start", agent, stdout=subprocess.DEVNULL)
    window = (anchor_time - datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ") + "," + anchor
    def fetch(path, destination):
        data = run("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{agent}:9003{path}", capture_output=True).stdout
        (output / destination).write_bytes(data)

    deadline = time.monotonic() + 120
    while True:
        result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "/dev/null", f"http://{agent}:9003/metrics"), env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if result.returncode == 0:
            break
        running = run("docker", "inspect", "--format", "{{.State.Running}}", agent, capture_output=True, text=True).stdout.strip()
        if running != "true" or time.monotonic() >= deadline:
            agent_log = subprocess.run(("docker", "logs", agent), env=env, capture_output=True, text=True)
            prom_log = subprocess.run(("docker", "logs", prometheus), env=env, capture_output=True, text=True)
            (output / "agent.log").write_text(agent_log.stdout + agent_log.stderr, encoding="utf-8")
            (output / "prometheus.log").write_text(prom_log.stdout + prom_log.stderr, encoding="utf-8")
            raise RuntimeError("agent did not become ready; see agent.log and prometheus.log")
        time.sleep(1)
    if source == "collector":
        agent_log = run("docker", "logs", agent, capture_output=True, text=True)
        wal_count = 86400 // scenario_inputs.get("resolution_seconds", 300) + 1
        if f"restoring {wal_count} wal files" not in agent_log.stdout + agent_log.stderr:
            raise ValueError("Collector agent did not report restoring the required WAL files")
    query = quote(window, safe=":,-")
    fetch(f"/allocation?window={query}&aggregate=namespace,pod,container", "allocation.json")
    fetch(f"/allocation/summary?window={query}&aggregate=namespace,pod,container", "summary.json")
    fetch(f"/allocation?window={query}&aggregate=namespace", "allocation-namespace.json")
    fetch(f"/allocation/summary?window={query}&aggregate=namespace", "summary-namespace.json")
    fetch(f"/allocation?window={query}&aggregate=node", "allocation-node.json")
    fetch(f"/allocation/summary?window={query}&aggregate=node", "summary-node.json")
    fetch(f"/allocation?window={query}&aggregate=label:team", "allocation-label-team.json")
    fetch(f"/allocation/summary?window={query}&aggregate=label:team", "summary-label-team.json")
    team_filter = quote('label[team]:"payments.core"', safe="")
    fetch(f"/allocation?window={query}&aggregate=namespace&filter={team_filter}", "allocation-filter-team.json")
    fetch(f"/allocation/summary?window={query}&aggregate=namespace&filter={team_filter}", "summary-filter-team.json")
    fetch(f"/allocation?window={query}&aggregate=namespace&step=12h&accumulate=false", "allocation-partitions.json")
    fetch(f"/allocation?window={query}&aggregate=namespace&step=12h&accumulate=true", "allocation-accumulated.json")
    fetch(f"/allocation/summary?window={query}&aggregate=namespace&step=12h&accumulate=false", "summary-partitions.json")
    fetch(f"/allocation/summary?window={query}&aggregate=namespace&step=12h&accumulate=true", "summary-accumulated.json")
    fetch(f"/allocation?window={query}&aggregate=namespace&includeIdle=true", "allocation-idle-cluster.json")
    fetch(f"/allocation?window={query}&aggregate=namespace&includeIdle=true&idleByNode=true", "allocation-idle-node.json")
    fetch(f"/allocation?window={query}&aggregate=namespace&includeIdle=true&shareIdle=true", "allocation-idle-shared.json")
    matching = quote('namespace:"default"', safe="")
    excluded = quote('namespace:"not-present"', safe="")
    invalid = quote('notafield:"x"', safe="")
    fetch(f"/allocation?window={query}&aggregate=namespace&filter={matching}", "allocation-filter-match.json")
    fetch(f"/allocation?window={query}&aggregate=namespace&filter={excluded}", "allocation-filter-empty.json")
    invalid_result = subprocess.run(("docker", "exec", client, "wget", "-S", "-O", "-", f"http://{agent}:9003/allocation?window={query}&filter={invalid}"), env=env, capture_output=True, text=True)
    (output / "invalid-filter.txt").write_text(invalid_result.stdout + invalid_result.stderr, encoding="utf-8")
    if invalid_result.returncode == 0 or "HTTP/1.1 400" not in invalid_result.stderr:
        raise ValueError("invalid allocation filter did not return HTTP 400")
    if scenario == "time-windows":
        hour_window = quote((anchor_time - datetime.timedelta(hours=13)).strftime("%Y-%m-%dT%H:%M:%SZ") + "," + (anchor_time - datetime.timedelta(hours=12)).strftime("%Y-%m-%dT%H:%M:%SZ"), safe=":,-")
        fetch(f"/allocation?window={query}&aggregate=namespace&step=1h&accumulate=false", "allocation-hourly.json")
        fetch(f"/allocation/summary?window={query}&aggregate=namespace&step=1h&accumulate=false", "summary-hourly.json")
        fetch(f"/allocation?window={hour_window}&aggregate=namespace", "allocation-one-hour.json")
        fetch(f"/allocation/summary?window={query}&aggregate=namespace&step=1d&accumulate=false", "summary-daily.json")
        run_validator(run, env, validator_argv(validators, "validate-time-windows") + ["--query-dir", str(output), "--anchor", anchor, "--fixture", str(scenario_fixture)])
    fetch(f"/assets?window={query}", "assets.json")
    fetch("/metrics", "metrics.txt")
    if source == "prometheus":
        query_log = output / "prometheus-query.log"
        run("docker", "cp", f"{prometheus}:/tmp/prometheus-query.log", str(query_log))
        queries = [json.loads(line).get("params", {}).get("query", "") for line in query_log.read_text(encoding="utf-8").splitlines()]
        if not any("container_cpu_usage_seconds_total" in query for query in queries):
            raise ValueError("Prometheus did not receive the raw container CPU usage query")
    if scenario == "collector-acquisition":
        for mode, seconds in (("original", 2), ("changed", 4), ("restored", 2), ("extra-interface", 2)):
            extra_interface = "eth1" if mode == "extra-interface" else "cni0"
            summary = {"node": {"nodeName": "node-000000", "cpu": {"time": "2026-01-01T00:00:00Z", "usageCoreNanoSeconds": seconds * 1000000000}, "fs": {"time": "2026-01-01T00:00:00Z", "capacityBytes": 2000000000}}, "pods": [{"podRef": {"name": "pod-000000", "namespace": "default", "uid": pod_uid}, "network": {"time": "2026-01-01T00:00:00Z", "interfaces": [{"name": "eth0", "rxBytes": seconds * 500, "txBytes": seconds * 1000}, {"name": extra_interface, "rxBytes": 99999, "txBytes": 99999}]}}]}
            stats_file.write_text(json.dumps(summary), encoding="utf-8")
            (output / f"collector-live-{mode}-summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            run("docker", "cp", str(stats_file), f"{stats}:/www/api/v1/nodes/node-000000/proxy/stats/summary")
            live = cluster_name + "-live-" + mode
            create(live, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
                   "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "CONFIG_PATH=/models",
                   "-e", "COLLECTOR_DATA_SOURCE_ENABLED=true", "-e", "COLLECTOR_SCRAPE_INTERVAL=5s",
                   "-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true",
                   "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080", "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", image_tag)
            run("docker", "cp", str(temporary / "helper-config"), f"{live}:/kubeconfig")
            live_started = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
            run("docker", "start", live, stdout=subprocess.DEVNULL)
            observer = cluster_name + "-observer-" + mode
            containers.append(observer)
            run("docker", "create", "--name", observer, "--network", "none", "-v", f"{temporary}:/fixture",
                "--entrypoint", "/fixture/collector-fixture", images["busybox"], "--observe-node-cpu", f"/fixture/live-{mode}/Opencost/pilot/collector",
                "--node-uid", node_uid, "--expected-node-cpu", str(seconds), stdout=subprocess.DEVNULL)
            deadline = time.monotonic() + 90
            while True:
                capture = temporary / f"live-{mode}"
                if capture.exists():
                    shutil.rmtree(capture)
                capture.mkdir()
                copied = subprocess.run(("docker", "cp", f"{live}:/models/Opencost", str(capture / "Opencost")), env=env, capture_output=True, text=True)
                observed = subprocess.run(("docker", "start", "-a", observer), env=env, capture_output=True, text=True) if copied.returncode == 0 else None
                if observed is not None and observed.returncode == 0:
                    (output / f"collector-live-{mode}.txt").write_text(observed.stdout + observed.stderr, encoding="utf-8")
                    network_observation = subprocess.run(("docker", "run", "--rm", "--network", "none", "-v", f"{temporary}:/fixture", "--entrypoint", "/fixture/collector-fixture", images["busybox"], "--observe-pod-network", f"/fixture/live-{mode}/Opencost/pilot/collector", "--pod-uid", pod_uid, "--expected-network-receive", str(seconds * 500), "--expected-network-transmit", str(seconds * 1000)), env=env, capture_output=True, text=True)
                    if mode == "extra-interface":
                        if network_observation.returncode == 0 or "counter 99999" not in network_observation.stderr:
                            raise ValueError("additional network interface was not detected by the Collector WAL observer")
                    elif network_observation.returncode != 0:
                        raise ValueError(f"Collector {mode} pod network observation failed: {network_observation.stderr}")
                    (output / f"collector-live-{mode}-network.txt").write_text(network_observation.stdout + network_observation.stderr, encoding="utf-8")
                    if mode != "extra-interface":
                        now = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
                        try:
                            records = validate_wal_store(capture / "Opencost/pilot/collector", bingen_inspect, objects, summary,
                                                         json.loads(scenario_fixture.read_text(encoding="utf-8")),
                                                         json.loads((context / "default.json").read_text(encoding="utf-8")), live_started, now)
                        except IncompleteWAL:
                            records = None
                        if records is None:
                            if time.monotonic() >= deadline:
                                raise RuntimeError(f"Collector {mode} did not persist every required live update")
                            time.sleep(1)
                            continue
                        decoded_dir = output / f"collector-live-{mode}-decoded"
                        decoded_dir.mkdir()
                        for path, record, _ in records:
                            (decoded_dir / f"{path.stem}.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
                        if mode == "original":
                            path, record, expected = records[0]
                            check_controls(bingen_inspect, "collector-wal", path, {"collector-wal": record},
                                           lambda values: validate_update_set(values["collector-wal"], expected, live_started, now, allow_partial=True),
                                           " value:", output / "bingen-controls" / "collector-wal")
                    shutil.copytree(capture / "Opencost", output / f"collector-live-{mode}-wal")
                    break
                running = run("docker", "inspect", "--format", "{{.State.Running}}", live, capture_output=True, text=True).stdout.strip()
                if running != "true" or time.monotonic() >= deadline:
                    raise RuntimeError(f"Collector {mode} agent did not persist the expected live CPU counter")
                time.sleep(1)
            if mode == "changed":
                rejection = cluster_name + "-observer-rejection"
                containers.append(rejection)
                run("docker", "create", "--name", rejection, "--network", "none", "-v", f"{temporary}:/fixture",
                    "--entrypoint", "/fixture/collector-fixture", images["busybox"], "--observe-node-cpu", "/fixture/live-changed/Opencost/pilot/collector",
                    "--node-uid", node_uid, "--expected-node-cpu", "2", stdout=subprocess.DEVNULL)
                rejected = subprocess.run(("docker", "start", "-a", rejection), env=env, capture_output=True, text=True)
                if rejected.returncode == 0 or "node CPU counter 2 seconds not found" not in rejected.stderr:
                    raise ValueError("original Collector counter assertion did not reject changed input")
                (output / "collector-live-rejection.txt").write_text(rejected.stdout + rejected.stderr, encoding="utf-8")
            run("docker", "stop", "--time", "10", live, stdout=subprocess.DEVNULL)
        logs = run("docker", "logs", stats, capture_output=True, text=True)
        (output / "collector-live-requests.txt").write_text(logs.stdout + logs.stderr, encoding="utf-8")
        if "url:/api/v1/nodes/node-000000/proxy/stats/summary" not in logs.stdout + logs.stderr:
            raise ValueError("Collector did not request the kubelet summary path")
        (output / "bingen-results.json").write_text(json.dumps({"results": [{"output": "collector-wal", "source": "collector", "status": "failed", "detail": "live update checks ran; restore and downstream validation did not complete"}]}, indent=2) + "\n", encoding="utf-8")
    if scenario == "spot-price":
        spot_config = json.loads((context / "default.json").read_text(encoding="utf-8"))
        spot_config.update({"spotLabel": "cost.example.com/lifecycle", "spotLabelValue": "spot"})
        config_file = output / "spot-provider.json"
        config_file.write_text(json.dumps(spot_config, indent=2) + "\n", encoding="utf-8")
        indicator_errors = []
        for mode, lifecycle, cpu_price, ram_price in (("on-demand", "regular", 0.031611, 0.004237), ("spot", "spot", 0.006655, 0.000892), ("restored", "regular", 0.031611, 0.004237)):
            run(*kubectl, "label", "node", "node-000000", f"cost.example.com/lifecycle={lifecycle}", "--overwrite")
            spot_agent = cluster_name + "-spot-" + mode
            start_pricing_agent(spot_agent, [], [(config_file, "/models/default.json")])
            metrics = pricing_metrics(spot_agent, ("node_cpu_hourly_cost", "node_ram_hourly_cost"), f"custom {mode}")
            (output / f"spot-price-{mode}.metrics").write_text(metrics, encoding="utf-8")
            check_node_price(metrics, "node_cpu_hourly_cost", node_uid, cpu_price)
            check_node_price(metrics, "node_ram_hourly_cost", node_uid, ram_price)
            check_node_price(metrics, "node_total_hourly_cost", node_uid, 2 * cpu_price + 4 * ram_price)
            try:
                check_node_price(metrics, "kubecost_node_is_spot", node_uid, 1 if mode == "spot" else 0)
            except ValueError as error:
                indicator_errors.append(str(error))
            if mode == "spot":
                try:
                    check_node_price(metrics, "node_cpu_hourly_cost", node_uid, 0.031611)
                except ValueError as error:
                    (output / "spot-price-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
                else:
                    raise ValueError("on-demand CPU price assertion accepted spot pricing")
            run("docker", "stop", "--time", "10", spot_agent, stdout=subprocess.DEVNULL)
        run(*kubectl, "label", "node", "node-000000", "cost.example.com/lifecycle-")
        if indicator_errors:
            if indicator_errors == ["emitted kubecost_node_is_spot price 0.0 differs from 1"]:
                failure = {"issue": "issue #3769", "assertion": "custom-provider spot node emits indicator 0 instead of 1"}
                with (output / "expected-failures.jsonl").open("a", encoding="utf-8") as stream:
                    stream.write(json.dumps(failure) + "\n")
                print("EXPECTED FAILURE " + failure["issue"] + ": " + failure["assertion"], flush=True)
            else:
                raise ValueError("custom-provider spot indicator mismatch: " + "; ".join(indicator_errors))
    if scenario == "csv-gpu":
        run(*kubectl, "label", "node", "node-000000", "nvidia.com/gpu_type=Quadro_RTX_4000", "--overwrite")
        gpu_resource = {"nvidia.com/gpu": "1"}
        run(*kubectl, "patch", "node", "node-000000", "--subresource=status", "--type=merge", "-p", json.dumps({"status": {"capacity": gpu_resource, "allocatable": gpu_resource}}))
        with (ROOT / "pricing-gpu.csv").open(newline="", encoding="utf-8") as stream:
            reader = csv.DictReader(stream)
            fields, rows = reader.fieldnames, list(reader)
        if fields is None or len(rows) != 4:
            raise ValueError("CSV GPU pricing fixture must contain one node and three GPU prices")
        for mode, gpu_price in (("regional", 0.75), ("fallback", 0.25), ("restored", 0.75)):
            selected_rows = rows if mode != "fallback" else [row for row in rows if not (row["AssetClass"] == "gpu" and row["Region"] == "test-region")]
            price_file = output / f"csv-gpu-{mode}.csv"
            with price_file.open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                writer.writerows(selected_rows)
            gpu_agent = cluster_name + "-gpu-" + mode
            start_pricing_agent(gpu_agent, ["-e", "USE_CSV_PROVIDER=true", "-e", "CSV_PATH=/models/pricing.csv"], [(price_file, "/models/pricing.csv")])
            metrics = pricing_metrics(gpu_agent, ("node_gpu_hourly_cost", "node_gpu_count"), f"CSV GPU {mode}")
            (output / f"csv-gpu-{mode}.metrics").write_text(metrics, encoding="utf-8")
            check_node_price(metrics, "node_gpu_count", node_uid, 1)
            check_node_price(metrics, "node_gpu_hourly_cost", node_uid, gpu_price)
            check_node_price(metrics, "node_total_hourly_cost", node_uid, 0.08017 + gpu_price)
            if mode == "fallback":
                try:
                    check_node_price(metrics, "node_gpu_hourly_cost", node_uid, 0.75)
                except ValueError as error:
                    (output / "csv-gpu-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
                else:
                    raise ValueError("regional GPU price assertion accepted the fallback value")
            run("docker", "stop", "--time", "10", gpu_agent, stdout=subprocess.DEVNULL)
        run(*kubectl, "label", "node", "node-000000", "nvidia.com/gpu_type-")
        run(*kubectl, "patch", "node", "node-000000", "--subresource=status", "--type=merge", "-p", json.dumps({"status": {"capacity": {"nvidia.com/gpu": None}, "allocatable": {"nvidia.com/gpu": None}}}))
    if scenario == "csv-provider":
        with (ROOT / "pricing-baseline.csv").open(newline="", encoding="utf-8") as stream:
            reader = csv.DictReader(stream)
            fields, price_rows = reader.fieldnames, list(reader)
        if fields is None or len(price_rows) != 1 or price_rows[0]["MarketPriceHourly"] != "0.08017":
            raise ValueError("CSV provider fixture does not have the required baseline node price")
        for mode, expected in (("original", 0.08017), ("changed", 0.16034), ("restored", 0.08017)):
            price_rows[0]["MarketPriceHourly"] = format(expected, ".5f")
            price_file = output / f"csv-provider-{mode}.csv"
            with price_file.open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                writer.writerows(price_rows)
            priced_agent = cluster_name + "-csv-" + mode
            start_pricing_agent(priced_agent, ["-e", "USE_CSV_PROVIDER=true", "-e", "CSV_PATH=/models/pricing.csv"], [(price_file, "/models/pricing.csv")])
            metrics = pricing_metrics(priced_agent, ("node_total_hourly_cost",), f"CSV-priced {mode}")
            (output / f"csv-provider-{mode}.metrics").write_text(metrics, encoding="utf-8")
            check_node_price(metrics, "node_total_hourly_cost", node_uid, expected)
            if mode == "changed":
                try:
                    check_node_price(metrics, "node_total_hourly_cost", node_uid, 0.08017)
                except ValueError as error:
                    (output / "csv-provider-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
                else:
                    raise ValueError("baseline CSV price assertion accepted the changed price")
            run("docker", "stop", "--time", "10", priced_agent, stdout=subprocess.DEVNULL)
    if scenario == "price-double":
        check_node_price((output / "metrics.txt").read_text(encoding="utf-8"), "node_cpu_hourly_cost", node_uid, 0.031611)
        doubled_config = json.loads((context / "default.json").read_text(encoding="utf-8"))
        doubled_config["CPU"] = "0.063222"
        doubled_file = temporary / "double-default.json"
        doubled_file.write_text(json.dumps(doubled_config), encoding="utf-8")
        mutant = cluster_name + "-price-control"
        start_pricing_agent(mutant, [], [(doubled_file, "/models/default.json")])
        metrics = pricing_metrics(mutant, ("node_cpu_hourly_cost",), "doubled-price")
        (output / "price-control.metrics").write_text(metrics, encoding="utf-8")
        check_node_price(metrics, "node_cpu_hourly_cost", node_uid, 0.063222)
        try:
            check_node_price(metrics, "node_cpu_hourly_cost", node_uid, 0.031611)
        except ValueError as error:
            (output / "price-control-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
        else:
            raise ValueError("baseline CPU price assertion accepted the doubled local rate")
    if scenario == "pricing-fallback":
        with (ROOT / "pricing-baseline.csv").open(newline="", encoding="utf-8") as stream:
            reader = csv.DictReader(stream)
            fields, price_rows = reader.fieldnames, list(reader)
        if fields is None or len(price_rows) != 1:
            raise ValueError("pricing fallback fixture must contain one node price")
        default_config = json.loads((context / "default.json").read_text(encoding="utf-8"))
        default_cpu, default_ram = float(default_config["CPU"]), float(default_config["RAM"])
        listed_price = 0.5
        for mode, instance, expected_total in (("unlisted", "some-other-node", 2 * default_cpu + 4 * default_ram), ("listed", "node-000000", listed_price)):
            # A row without an instance type is a class row that every node in its region matches, so the
            # unlisted row sits in another region to match neither by id nor by class.
            price_rows[0].update({"InstanceID": instance, "Region": "test-region" if mode == "listed" else "other-region", "MarketPriceHourly": format(listed_price, ".5f")})
            price_file = output / f"pricing-fallback-{mode}.csv"
            with price_file.open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                writer.writerows(price_rows)
            priced_agent = cluster_name + "-fallback-" + mode
            start_pricing_agent(priced_agent, ["-e", "USE_CSV_PROVIDER=true", "-e", "CSV_PATH=/models/pricing.csv"], [(price_file, "/models/pricing.csv")])
            metrics = pricing_metrics(priced_agent, ("node_total_hourly_cost", "node_cpu_hourly_cost", "node_ram_hourly_cost"), f"CSV fallback {mode}")
            (output / f"pricing-fallback-{mode}.metrics").write_text(metrics, encoding="utf-8")
            check_node_price(metrics, "node_total_hourly_cost", node_uid, expected_total)
            if mode == "unlisted":
                check_node_price(metrics, "node_cpu_hourly_cost", node_uid, default_cpu)
                check_node_price(metrics, "node_ram_hourly_cost", node_uid, default_ram)
                try:
                    check_node_price(metrics, "node_total_hourly_cost", node_uid, listed_price)
                except ValueError as error:
                    (output / "pricing-fallback-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
                else:
                    raise ValueError("CSV price assertion accepted a node the CSV does not list")
            run("docker", "stop", "--time", "10", priced_agent, stdout=subprocess.DEVNULL)
    if scenario == "pricing-reload":
        original = json.loads((context / "default.json").read_text(encoding="utf-8"))
        reloaded_agent = cluster_name + "-reload"
        namespace, configmap = "pricing-regression", "pricing-configs"
        run(*kubectl, "create", "namespace", namespace)
        start_pricing_agent(reloaded_agent, ["-e", "ADMIN_TOKEN=disposable-regression-token", "-e", f"INSTALL_NAMESPACE={namespace}"], [])
        metrics = pricing_metrics(reloaded_agent, ("node_cpu_hourly_cost",), "reload baseline")
        check_node_price(metrics, "node_cpu_hourly_cost", node_uid, float(original["CPU"]))

        def await_cpu_price(expected, description):
            deadline = time.monotonic() + 240
            while True:
                observed = pricing_metrics(reloaded_agent, ("node_cpu_hourly_cost",), description)
                try:
                    check_node_price(observed, "node_cpu_hourly_cost", node_uid, expected)
                except ValueError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(5)
                else:
                    return observed
        for mode, cpu in (("changed", 2 * float(original["CPU"])), ("restored", float(original["CPU"]))):
            value = format(cpu, ".6f")
            if mode == "changed":
                run(*kubectl, "create", "configmap", configmap, "-n", namespace, f"--from-literal=CPU={value}")
            else:
                run(*kubectl, "patch", "configmap", configmap, "-n", namespace, "--type=merge", "-p", json.dumps({"data": {"CPU": value}}))
            # The pricing ConfigMap watcher updates the stored configuration; the admin refresh then
            # rebuilds the custom provider's price table without waiting on a background cycle.
            time.sleep(15)
            run("docker", "exec", client, "wget", "-q", "-O", "-", "--header=Authorization: Bearer disposable-regression-token", "--post-data=", f"http://{reloaded_agent}:9003/refreshPricing", stdout=subprocess.DEVNULL)
            observed = await_cpu_price(cpu, f"reload {mode}")
            (output / f"pricing-reload-{mode}.metrics").write_text(observed, encoding="utf-8")
            (output / f"pricing-reload-{mode}.log").write_text(run("docker", "logs", reloaded_agent, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout, encoding="utf-8")
            if mode == "changed":
                try:
                    check_node_price(observed, "node_cpu_hourly_cost", node_uid, float(original["CPU"]))
                except ValueError as error:
                    (output / "pricing-reload-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
                else:
                    raise ValueError("original CPU price assertion accepted the reloaded rate")
        run("docker", "stop", "--time", "10", reloaded_agent, stdout=subprocess.DEVNULL)
    if pod_phase:
        # With no workload the exporter reports "no data"; wait for that confirmed outcome (or a file)
        # so a slow exporter cannot pass as an absent CSV.
        deadline = time.monotonic() + 120
        while True:
            logs = run("docker", "logs", agent, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout
            csv_copy = subprocess.run(("docker", "cp", f"{agent}:/models/export.csv", str(output / "export.csv")), env=env, capture_output=True, text=True)
            (output / "csv-copy.txt").write_text(csv_copy.stdout + csv_copy.stderr, encoding="utf-8")
            if csv_copy.returncode == 0 or "no allocation data was found" in logs:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("CSV exporter produced neither a file nor a no-data outcome")
            time.sleep(2)
        if csv_copy.returncode != 0 and "Could not find the file" not in csv_copy.stderr:
            raise ValueError("CSV copy failed for a reason other than a missing file: " + csv_copy.stderr.strip())
        run_validator(run, env, validator_argv(validators, "validate-no-workload") + ["--query-dir", str(output), "--assets", str(output / "assets.json"),
            "--metrics", str(output / "metrics.txt"), "--fixture", str(scenario_fixture), "--node-uid", node_uid, "--anchor", anchor,
            *(["--csv", str(output / "export.csv")] if csv_copy.returncode == 0 else [])])
        return
    if csv_disabled:
        logs = run("docker", "logs", agent, capture_output=True, text=True)
        if "CSV export is disabled" not in logs.stdout + logs.stderr:
            raise ValueError("agent did not confirm CSV export is disabled")
        missing = subprocess.run(("docker", "cp", f"{agent}:/models/export.csv", str(output / "export.csv")), env=env, capture_output=True, text=True)
        (output / "csv-absence.txt").write_text(missing.stdout + missing.stderr, encoding="utf-8")
        if missing.returncode == 0 or "Could not find the file" not in missing.stderr:
            raise ValueError("disabled CSV file absence could not be verified")
    else:
        deadline = time.monotonic() + 60
        while True:
            result = subprocess.run(("docker", "cp", f"{agent}:/models/export.csv", str(output / "export.csv")), env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if result.returncode == 0:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("native CSV did not appear")
            time.sleep(1)
    validator = validator_argv(validators, "validate-baseline") + ["--allocation", str(output / "allocation.json"),
                 "--summary", str(output / "summary.json"), "--metrics", str(output / "metrics.txt"),
                 "--assets", str(output / "assets.json"), "--csv", str(output / "export.csv"), "--anchor", anchor,
                 "--pod-uid", pod_uid, "--node-uid", node_uid, "--container", container,
                 "--fixture", str(scenario_fixture), "--source", source, "--query-dir", str(output)]
    validator.extend(["--csv-mode", csv_mode, "--known-defects", str(output / "expected-failures.jsonl")])
    if csv_disabled:
        validator.append("--csv-disabled")
    if scenario == "csv-label-negative":
        if csv_mode != "both":
            raise ValueError("CSV label control requires both label modes")
        with (output / "export.csv").open(newline="", encoding="utf-8") as stream:
            reader = csv.DictReader(stream)
            fields = reader.fieldnames
            rows = list(reader)
        if fields is None or "Label_team" not in fields:
            raise ValueError("CSV label control did not find the required team column")
        changed_csv = output / "export-missing-team.csv"
        with changed_csv.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=[field for field in fields if field != "Label_team"], extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
        control = validator.copy()
        control[control.index("--csv") + 1] = str(changed_csv)
        query = control.index("--query-dir")
        del control[query:query + 2]
        rejected = subprocess.run(control, cwd=None if control[0] != "go" else str(ROOT.parents[1]), env=env if control[0] != "go" else os.environ.copy(), capture_output=True, text=True)
        (output / "csv-label-rejection.txt").write_text(rejected.stdout + rejected.stderr, encoding="utf-8")
        if rejected.returncode == 0 or "CSV header mismatch" not in rejected.stderr:
            raise ValueError("missing CSV team column did not fail the header assertion")
        control[control.index("--csv") + 1] = str(output / "export.csv")
        run_validator(run, env, control)
    run_validator(run, env, validator)
    if restart_check and not csv_disabled:
        before_restart = run("docker", "logs", agent, capture_output=True, text=True)
        run("docker", "restart", agent, stdout=subprocess.DEVNULL)
        deadline = time.monotonic() + 120
        while True:
            logs = subprocess.run(("docker", "logs", agent), env=env, capture_output=True, text=True)
            if not logs.stdout.startswith(before_restart.stdout) or not logs.stderr.startswith(before_restart.stderr):
                raise RuntimeError("agent logs changed unexpectedly across restart")
            restart_logs = logs.stdout[len(before_restart.stdout):] + logs.stderr[len(before_restart.stderr):]
            if "already contain data for all dates, skipping update" in restart_logs or "CSV export updated" in restart_logs:
                break
            running = run("docker", "inspect", "--format", "{{.State.Running}}", agent, capture_output=True, text=True).stdout.strip()
            if running != "true" or time.monotonic() >= deadline:
                (output / "restart-agent.log").write_text(restart_logs, encoding="utf-8")
                raise RuntimeError("CSV exporter did not finish its restart check")
            time.sleep(1)
        restarted = output / "export-after-restart.csv"
        run("docker", "cp", f"{agent}:/models/export.csv", str(restarted))
        if classify_csv_restart(output / "export.csv", restarted, source, anchor_time.date().isoformat()) == "incomplete-current-day":
            with (output / "expected-failures.jsonl").open("a", encoding="utf-8") as failures:
                failures.write(json.dumps({"issue": "issue #4374", "assertion": "native CSV restart appended the incomplete current UTC day"}) + "\n")
            print("EXPECTED FAILURE issue #4374: native CSV restart appended the incomplete current UTC day")
        else:
            print("Native CSV remained unchanged after restart")
    if bingen_export:
        exporter = cluster_name + "-bingen-export"
        create(exporter, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
               "-e", "INGEST_POD_UID=true", "-e", f'PROMETHEUS_QUERY_RESOLUTION_SECONDS={scenario_inputs.get("resolution_seconds", 300)}',
               "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "CONFIG_PATH=/models",
               "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}",
               "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", *extra_env,
               "--entrypoint", "/bingen-export", image_tag, "--anchor", anchor,
               "--cluster-name", "pilot", "--output", "/bingen-output")
        run("docker", "cp", str(temporary / "helper-config"), f"{exporter}:/kubeconfig")
        export_binary = temporary / "bingen-export"
        shutil.copyfile(bingen_export, export_binary)
        export_binary.chmod(0o755)
        run("docker", "cp", str(export_binary), f"{exporter}:/bingen-export")
        if source == "collector":
            run("docker", "cp", str(wal / "Opencost"), f"{exporter}:/models/Opencost")
        try:
            run("docker", "start", "-a", exporter)
        finally:
            subprocess.run(("docker", "cp", f"{exporter}:/bingen-output", str(output / "bingen-output")), env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        run(sys.executable, str(ROOT / "verify_bingen.py"), "--output", str(output), "--decoder", str(bingen_inspect))
        if scenario == "baseline":
            current = datetime.datetime.now(datetime.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
            if current != anchor_time:
                raise ValueError("anchor-bound checks crossed UTC midnight")
            result_path = output / "bingen-results.json"
            results = json.loads(result_path.read_text(encoding="utf-8"))
            try:
                if not native_replay_agent:
                    raise ValueError("native KubeModel check requires the dedicated replay agent")
                native_image = cluster_name + "-native-agent:local"
                shutil.copyfile(native_replay_agent, context / "opencost")
                (context / "opencost").chmod(0o755)
                run("docker", "build", "--network", "none", "--tag", native_image, str(context))
                image_tags.append(native_image)
                check_native(run, env, create, containers, cluster_name, network, temporary, output, images,
                             native_image, source, stats if source == "collector" else None, scenario_fixture, bingen_inspect,
                             json.loads((output / "scenario.json").read_text(encoding="utf-8")))
            except Exception as error:
                results["results"].append({"output": "native-kubemodel", "source": source, "status": "failed", "detail": f"{type(error).__name__}: {error}"})
                raise
            else:
                results["results"].append({"output": "native-kubemodel", "source": source, "status": "passed", "detail": "native agent export passed the independent full-model validator for a completed UTC hour"})
            finally:
                result_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    if scenario == "prometheus-backend-error":
        run("docker", "stop", "--time", "10", prometheus, stdout=subprocess.DEVNULL)
        error_start = (anchor_time - datetime.timedelta(hours=23, minutes=55)).strftime("%Y-%m-%dT%H:%M:%SZ")
        error_query = quote(error_start + "," + anchor, safe=":,-")
        failed = subprocess.run(("docker", "exec", client, "wget", "-T", "90", "-S", "-O", "-", f"http://{agent}:9003/allocation?window={error_query}&aggregate=namespace,pod,container"), env=env, capture_output=True, text=True)
        (output / "prometheus-backend-error.txt").write_text(failed.stdout + failed.stderr, encoding="utf-8")
        if failed.returncode == 0 or "HTTP/1.1 500" not in failed.stderr:
            raise ValueError("unavailable Prometheus did not produce an allocation HTTP 500")
        run("docker", "start", prometheus, stdout=subprocess.DEVNULL)
        deadline = time.monotonic() + 60
        while True:
            ready = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{prometheus}:9090/api/v1/query?query=up"), env=env, capture_output=True, text=True)
            if ready.returncode == 0 and json.loads(ready.stdout).get("status") == "success":
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("Prometheus did not recover after restart")
            time.sleep(1)
        fetch(f"/allocation?window={error_query}&aggregate=namespace,pod,container", "prometheus-backend-restored-window.json")
        recovered = json.loads((output / "prometheus-backend-restored-window.json").read_text(encoding="utf-8"))
        expected_key = f"default/pod-000000 {pod_uid}/{container}"
        if recovered.get("code") != 200 or len(recovered["data"]) != 1 or set(recovered["data"][0]) != {expected_key}:
            raise ValueError("allocation did not recover the same window and identity after Prometheus restart")
        if abs(float(recovered["data"][0][expected_key]["totalCost"]) - 0.47935) > 1e-6:
            raise ValueError("recovered 23-hour-55-minute allocation cost mismatch")
        fetch(f"/allocation?window={query}&aggregate=namespace,pod,container", "prometheus-backend-restored-allocation.json")
        restored_validator = validator.copy()
        restored_validator[restored_validator.index("--allocation") + 1] = str(output / "prometheus-backend-restored-allocation.json")
        run(*restored_validator)
        print("Allocation rejected an unavailable Prometheus and recovered after restart")
    if scenario == "collector-acquisition":
        original_wal = output / "collector-live-original-wal"
        wal_files = sorted((original_wal / "pilot/collector").glob("*.bingen"))
        if not wal_files:
            raise ValueError("live WAL restoration requires captured records")
        first = datetime.datetime.strptime(wal_files[0].stem, "%Y%m%d%H%M%S").replace(tzinfo=datetime.timezone.utc)
        last = datetime.datetime.strptime(wal_files[-1].stem, "%Y%m%d%H%M%S").replace(tzinfo=datetime.timezone.utc)
        start = first.replace(minute=(first.minute // 10) * 10, second=0, microsecond=0)
        end = last + datetime.timedelta(seconds=1)
        restored_window = quote(start.strftime("%Y-%m-%dT%H:%M:%SZ") + "," + end.strftime("%Y-%m-%dT%H:%M:%SZ"), safe=":,-")
        run(*kubectl, "delete", "pod", "pod-000000", "--wait=true", "--timeout=60s", stdout=subprocess.DEVNULL)
        expected_key = f"default/pod-000000 {pod_uid}/{container}"
        for mode in ("empty", "restored"):
            restored_agent = cluster_name + "-wal-" + mode
            create(restored_agent, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
                   "-e", "INGEST_POD_UID=true", "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "CONFIG_PATH=/models",
                   "-e", "COLLECTOR_DATA_SOURCE_ENABLED=true", "-e", "COLLECTOR_SCRAPE_INTERVAL=24h",
                   "-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true",
                   "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080", "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", image_tag)
            run("docker", "cp", str(temporary / "helper-config"), f"{restored_agent}:/kubeconfig")
            if mode == "restored":
                run("docker", "cp", str(original_wal), f"{restored_agent}:/models/Opencost")
            run("docker", "start", restored_agent, stdout=subprocess.DEVNULL)
            deadline = time.monotonic() + 120
            while True:
                ready = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "/dev/null", f"http://{restored_agent}:9003/metrics"), env=env, capture_output=True)
                if ready.returncode == 0:
                    break
                running = run("docker", "inspect", "--format", "{{.State.Running}}", restored_agent, capture_output=True, text=True).stdout.strip()
                if running != "true" or time.monotonic() >= deadline:
                    raise RuntimeError(f"{mode} live-WAL agent did not become ready")
                time.sleep(1)
            logs = run("docker", "logs", restored_agent, capture_output=True, text=True)
            (output / f"collector-live-agent-{mode}.log").write_text(logs.stdout + logs.stderr, encoding="utf-8")
            expected_count = len(wal_files) if mode == "restored" else 0
            if f"restoring {expected_count} wal files" not in logs.stdout + logs.stderr:
                raise ValueError(f"{mode} agent did not report restoring {expected_count} live WAL files")
            response = run("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{restored_agent}:9003/allocation?window={restored_window}&aggregate=namespace,pod,container", capture_output=True).stdout
            (output / f"collector-live-agent-{mode}-allocation.json").write_bytes(response)
            data = json.loads(response)
            if data.get("code") != 200 or len(data.get("data", [])) != 1:
                raise ValueError(f"{mode} agent returned an invalid restored allocation response")
            allocations = data["data"][0]
            if mode == "empty":
                if expected_key in allocations:
                    raise ValueError("empty-WAL agent unexpectedly returned the captured pod")
            else:
                if set(allocations) != {expected_key}:
                    raise ValueError(f"restored live allocation identities: expected {expected_key!r}, got {sorted(allocations)!r}")
                value = allocations[expected_key].get("cpuCoreRequestAverage")
                if value is None or abs(value - scenario_inputs["container_cpu_request_cores"]) > 1e-6:
                    raise ValueError(f"restored live CPU request: expected {scenario_inputs['container_cpu_request_cores']}, got {value!r}")
            run("docker", "stop", "--time", "10", restored_agent, stdout=subprocess.DEVNULL)
        (output / "bingen-results.json").write_text(json.dumps({"results": [{"output": "collector-wal", "source": "collector", "status": "passed", "detail": "live updates, corruption controls and restored agent allocation checked"}]}, indent=2) + "\n", encoding="utf-8")
