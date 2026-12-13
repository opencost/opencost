"""Run one historical baseline inside an existing disposable probe cluster."""

import csv
import datetime
import hashlib
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import quote


ROOT = Path(__file__).resolve().parent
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


def exercise(run, env, cluster_name, network, client, kubectl, temporary, output, images, agent_binary, anchor, source, collector_fixture, omit_cpu_usage, zero_collector_cpu, csv_labels, restart_check, containers, image_tags, scenario):
    anchor_time = datetime.datetime.fromisoformat(anchor.replace("Z", "+00:00"))
    if anchor_time.utcoffset() != datetime.timedelta(0) or anchor_time.time() != datetime.time():
        raise ValueError("anchor must be UTC midnight")
    csv_disabled = scenario == "csv-disabled"
    csv_mode = {"csv-none": "none", "csv-all": "all", "csv-list": "list"}.get(scenario, "both" if csv_labels else "none")
    if scenario == "collector-acquisition" and source != "collector":
        raise ValueError("Collector acquisition requires the Collector source")
    if scenario == "prometheus-backend-error" and source != "prometheus":
        raise ValueError("Prometheus backend error requires the Prometheus source")
    scenario_fixture = ROOT / ("baseline.json" if scenario in ("baseline", "csv-disabled", "csv-none", "csv-all", "csv-list", "csv-label-negative", "price-double", "spot-price", "csv-provider", "csv-gpu", "collector-acquisition", "prometheus-backend-error") else f"{scenario}.json")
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
    run("docker", "cp", str(pod_file), f"{client}:/pod.yaml")
    run(*kubectl, "apply", "-f", "/pod.yaml")
    run(*kubectl, "wait", "--for=condition=Ready", "pod/pod-000000", "--timeout=60s")

    def read_resource(*args):
        return json.loads(run(*kubectl, "get", *args, "-o", "json", capture_output=True, text=True).stdout)

    node = read_resource("node", "node-000000")
    pod = read_resource("pod", "pod-000000")
    namespace = read_resource("namespace", "default")
    node_uid, pod_uid, namespace_uid = (obj["metadata"]["uid"] for obj in (node, pod, namespace))
    container = pod["spec"]["containers"][0]["name"]
    pv_uid = read_resource("pv", volume["pv_name"])["metadata"]["uid"] if volume else ""
    pvc_uid = read_resource("pvc", volume["pvc_name"])["metadata"]["uid"] if volume else ""
    replay = temporary / "replay.om"
    run(sys.executable, str(ROOT / "generate_prometheus_baseline.py"), "--anchor", anchor,
        "--node-uid", node_uid, "--pod-uid", pod_uid, "--namespace-uid", namespace_uid,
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
    (output / "scenario.json").write_text(json.dumps({"anchor": anchor, "nodeUid": node_uid, "podUid": pod_uid, "namespaceUid": namespace_uid, "container": container, "agentSha256": agent_sha, "source": source, "scenario": scenario, "fixtureSha256": hashlib.sha256(scenario_fixture.read_bytes()).hexdigest(), "telemetry": "simulated historical raw and derived series", "omitCpuUsage": omit_cpu_usage, "zeroCollectorCpu": zero_collector_cpu, "csvLabels": not csv_disabled and csv_mode != "none", "csvMode": "disabled" if csv_disabled else csv_mode, "restartCheck": restart_check and not csv_disabled}, indent=2) + "\n", encoding="utf-8")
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
    config.write_text("global:\n  scrape_interval: 5s\n  query_log_file: /tmp/prometheus-query.log\nscrape_configs:\n  - job_name: prometheus\n    static_configs:\n      - targets: [localhost:9090]\n", encoding="utf-8")
    run("docker", "cp", str(config), f"{prometheus}:/etc/prometheus/prometheus.yml")
    run("docker", "start", prometheus, stdout=subprocess.DEVNULL)
    deadline = time.monotonic() + 60
    while True:
        result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{prometheus}:9090/api/v1/query?query=up"), env=env, capture_output=True, text=True)
        if result.returncode == 0:
            response = json.loads(result.stdout)
            if response.get("status") == "success" and any(sample["value"][1] == "1" for sample in response["data"]["result"]):
                break
        if time.monotonic() >= deadline:
            raise RuntimeError("Prometheus did not report a running scrape target")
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
    agent = cluster_name + "-agent"
    extra_env = []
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
            "--node-uid", node_uid, "--pod-uid", pod_uid, "--namespace-uid", namespace_uid, "--pv-uid", pv_uid, "--pvc-uid", pvc_uid, "--container", container,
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
        extra_env = ["-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]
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
            run("docker", "start", live, stdout=subprocess.DEVNULL)
            observer = cluster_name + "-observer-" + mode
            containers.append(observer)
            run("docker", "create", "--name", observer, "--network", "none", "-v", f"{temporary}:/fixture",
                "--entrypoint", "/fixture/collector-fixture", images["busybox"], "--observe-node-cpu", f"/fixture/live-{mode}/Opencost",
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
                    network_observation = subprocess.run(("docker", "run", "--rm", "--network", "none", "-v", f"{temporary}:/fixture", "--entrypoint", "/fixture/collector-fixture", images["busybox"], "--observe-pod-network", f"/fixture/live-{mode}/Opencost", "--pod-uid", pod_uid, "--expected-network-receive", str(seconds * 500), "--expected-network-transmit", str(seconds * 1000)), env=env, capture_output=True, text=True)
                    if mode == "extra-interface":
                        if network_observation.returncode == 0 or "counter 99999" not in network_observation.stderr:
                            raise ValueError("additional network interface was not detected by the Collector WAL observer")
                    elif network_observation.returncode != 0:
                        raise ValueError(f"Collector {mode} pod network observation failed: {network_observation.stderr}")
                    (output / f"collector-live-{mode}-network.txt").write_text(network_observation.stdout + network_observation.stderr, encoding="utf-8")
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
                    "--entrypoint", "/fixture/collector-fixture", images["busybox"], "--observe-node-cpu", "/fixture/live-changed/Opencost",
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
    if scenario == "spot-price":
        spot_config = json.loads((context / "default.json").read_text(encoding="utf-8"))
        spot_config.update({"spotLabel": "cost.example.com/lifecycle", "spotLabelValue": "spot"})
        config_file = output / "spot-provider.json"
        config_file.write_text(json.dumps(spot_config, indent=2) + "\n", encoding="utf-8")
        indicator_errors = []
        for mode, lifecycle, cpu_price, ram_price in (("on-demand", "regular", 0.031611, 0.004237), ("spot", "spot", 0.006655, 0.000892), ("restored", "regular", 0.031611, 0.004237)):
            run(*kubectl, "label", "node", "node-000000", f"cost.example.com/lifecycle={lifecycle}", "--overwrite")
            spot_agent = cluster_name + "-spot-" + mode
            spot_env = []
            if source == "collector":
                spot_env = ["-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]
            create(spot_agent, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
                   "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "CONFIG_PATH=/models",
                   "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}",
                   "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", *spot_env, image_tag)
            run("docker", "cp", str(temporary / "helper-config"), f"{spot_agent}:/kubeconfig")
            run("docker", "cp", str(config_file), f"{spot_agent}:/models/default.json")
            run("docker", "start", spot_agent, stdout=subprocess.DEVNULL)
            deadline = time.monotonic() + 120
            while True:
                result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{spot_agent}:9003/metrics"), env=env, capture_output=True, text=True)
                if result.returncode == 0 and "node_cpu_hourly_cost{" in result.stdout and "node_ram_hourly_cost{" in result.stdout:
                    break
                running = run("docker", "inspect", "--format", "{{.State.Running}}", spot_agent, capture_output=True, text=True).stdout.strip()
                if running != "true" or time.monotonic() >= deadline:
                    raise RuntimeError(f"custom {mode} agent did not emit node prices")
                time.sleep(1)
            (output / f"spot-price-{mode}.metrics").write_text(result.stdout, encoding="utf-8")
            check_node_price(result.stdout, "node_cpu_hourly_cost", node_uid, cpu_price)
            check_node_price(result.stdout, "node_ram_hourly_cost", node_uid, ram_price)
            check_node_price(result.stdout, "node_total_hourly_cost", node_uid, 2 * cpu_price + 4 * ram_price)
            try:
                check_node_price(result.stdout, "kubecost_node_is_spot", node_uid, 1 if mode == "spot" else 0)
            except ValueError as error:
                indicator_errors.append(str(error))
            if mode == "spot":
                try:
                    check_node_price(result.stdout, "node_cpu_hourly_cost", node_uid, 0.031611)
                except ValueError as error:
                    (output / "spot-price-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
                else:
                    raise ValueError("on-demand CPU price assertion accepted spot pricing")
            run("docker", "stop", "--time", "10", spot_agent, stdout=subprocess.DEVNULL)
        run(*kubectl, "label", "node", "node-000000", "cost.example.com/lifecycle-")
        if indicator_errors:
            if indicator_errors == ["emitted kubecost_node_is_spot price 0.0 differs from 1"]:
                failure = {"issue": "PR #4230", "assertion": "custom-provider spot node emits indicator 0 instead of 1"}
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
            gpu_env = []
            if source == "collector":
                gpu_env = ["-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]
            create(gpu_agent, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
                   "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "USE_CSV_PROVIDER=true",
                   "-e", "CSV_PATH=/models/pricing.csv", "-e", "CONFIG_PATH=/models",
                   "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}",
                   "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", *gpu_env, image_tag)
            run("docker", "cp", str(temporary / "helper-config"), f"{gpu_agent}:/kubeconfig")
            run("docker", "cp", str(price_file), f"{gpu_agent}:/models/pricing.csv")
            run("docker", "start", gpu_agent, stdout=subprocess.DEVNULL)
            deadline = time.monotonic() + 120
            while True:
                result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{gpu_agent}:9003/metrics"), env=env, capture_output=True, text=True)
                if result.returncode == 0 and "node_gpu_hourly_cost{" in result.stdout and "node_gpu_count{" in result.stdout:
                    break
                running = run("docker", "inspect", "--format", "{{.State.Running}}", gpu_agent, capture_output=True, text=True).stdout.strip()
                if running != "true" or time.monotonic() >= deadline:
                    raise RuntimeError(f"CSV GPU {mode} agent did not emit GPU prices")
                time.sleep(1)
            (output / f"csv-gpu-{mode}.metrics").write_text(result.stdout, encoding="utf-8")
            check_node_price(result.stdout, "node_gpu_count", node_uid, 1)
            check_node_price(result.stdout, "node_gpu_hourly_cost", node_uid, gpu_price)
            check_node_price(result.stdout, "node_total_hourly_cost", node_uid, 0.08017 + gpu_price)
            if mode == "fallback":
                try:
                    check_node_price(result.stdout, "node_gpu_hourly_cost", node_uid, 0.75)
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
            csv_env = []
            if source == "collector":
                csv_env = ["-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]
            create(priced_agent, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
                   "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "USE_CSV_PROVIDER=true",
                   "-e", "CSV_PATH=/models/pricing.csv", "-e", "CONFIG_PATH=/models",
                   "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}",
                   "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", *csv_env, image_tag)
            run("docker", "cp", str(temporary / "helper-config"), f"{priced_agent}:/kubeconfig")
            run("docker", "cp", str(price_file), f"{priced_agent}:/models/pricing.csv")
            run("docker", "start", priced_agent, stdout=subprocess.DEVNULL)
            deadline = time.monotonic() + 120
            while True:
                result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{priced_agent}:9003/metrics"), env=env, capture_output=True, text=True)
                if result.returncode == 0 and "node_total_hourly_cost{" in result.stdout:
                    break
                running = run("docker", "inspect", "--format", "{{.State.Running}}", priced_agent, capture_output=True, text=True).stdout.strip()
                if running != "true" or time.monotonic() >= deadline:
                    raise RuntimeError(f"CSV-priced {mode} agent did not emit a node price")
                time.sleep(1)
            (output / f"csv-provider-{mode}.metrics").write_text(result.stdout, encoding="utf-8")
            check_node_price(result.stdout, "node_total_hourly_cost", node_uid, expected)
            if mode == "changed":
                try:
                    check_node_price(result.stdout, "node_total_hourly_cost", node_uid, 0.08017)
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
        mutant_env = []
        if source == "collector":
            mutant_env = ["-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]
        create(mutant, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
               "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "CONFIG_PATH=/models",
               "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}",
               "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", *mutant_env, image_tag)
        run("docker", "cp", str(temporary / "helper-config"), f"{mutant}:/kubeconfig")
        run("docker", "cp", str(doubled_file), f"{mutant}:/models/default.json")
        run("docker", "start", mutant, stdout=subprocess.DEVNULL)
        deadline = time.monotonic() + 120
        while True:
            result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{mutant}:9003/metrics"), env=env, capture_output=True, text=True)
            if result.returncode == 0 and "node_cpu_hourly_cost{" in result.stdout:
                break
            running = run("docker", "inspect", "--format", "{{.State.Running}}", mutant, capture_output=True, text=True).stdout.strip()
            if running != "true" or time.monotonic() >= deadline:
                raise RuntimeError("doubled-price agent did not emit node CPU pricing")
            time.sleep(1)
        (output / "price-control.metrics").write_text(result.stdout, encoding="utf-8")
        check_node_price(result.stdout, "node_cpu_hourly_cost", node_uid, 0.063222)
        try:
            check_node_price(result.stdout, "node_cpu_hourly_cost", node_uid, 0.031611)
        except ValueError as error:
            (output / "price-control-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
        else:
            raise ValueError("baseline CPU price assertion accepted the doubled local rate")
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
    validator = [sys.executable, str(ROOT / "validate_baseline.py"), "--allocation", str(output / "allocation.json"),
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
        rejected = subprocess.run(control, env=env, capture_output=True, text=True)
        (output / "csv-label-rejection.txt").write_text(rejected.stdout + rejected.stderr, encoding="utf-8")
        if rejected.returncode == 0 or "CSV header mismatch" not in rejected.stderr:
            raise ValueError("missing CSV team column did not fail the header assertion")
        control[control.index("--csv") + 1] = str(output / "export.csv")
        run(*control)
    run(*validator)
    if restart_check and not csv_disabled:
        run("docker", "restart", agent, stdout=subprocess.DEVNULL)
        deadline = time.monotonic() + 120
        while True:
            logs = subprocess.run(("docker", "logs", agent), env=env, capture_output=True, text=True)
            if "already contain data for all dates, skipping update" in logs.stdout + logs.stderr:
                break
            running = run("docker", "inspect", "--format", "{{.State.Running}}", agent, capture_output=True, text=True).stdout.strip()
            if running != "true" or time.monotonic() >= deadline:
                raise RuntimeError("CSV exporter did not finish its restart check")
            time.sleep(1)
        restarted = output / "export-after-restart.csv"
        run("docker", "cp", f"{agent}:/models/export.csv", str(restarted))
        def read_csv(path):
            with path.open(newline="", encoding="utf-8") as stream:
                reader = csv.DictReader(stream)
                return reader.fieldnames, sorted(json.dumps(row, sort_keys=True) for row in reader)
        if read_csv(output / "export.csv") != read_csv(restarted):
            raise ValueError("native CSV changed after restart without a new completed day")
        print("Native CSV remained unchanged after restart")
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
