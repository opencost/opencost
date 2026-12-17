"""Run one multi-object world inside an existing disposable probe cluster."""

import csv
import datetime
import hashlib
import json
import shutil
import subprocess
import time
from pathlib import Path
from urllib.parse import quote

import world as worldlib
from baseline_probe import run_validator, validator_argv

# Native export columns before optional label columns. Kept here so the seed file matches cmd/validate-world.
CSV_HEADER = [
    "Date", "Namespace", "Cluster", "ControllerKind", "ControllerName", "Pod", "Container",
    "CPUCoreUsageAverage", "CPUCoreRequestAverage", "RAMBytesUsageAverage", "RAMBytesRequestAverage",
    "NetworkReceiveBytes", "NetworkTransferBytes", "GPUs", "PVBytes", "CPUCost", "RAMCost",
    "NetworkCost", "PVCost", "GPUCost", "TotalCost",
]

ROOT = Path(__file__).resolve().parent


def exercise_world(run, env, cluster_name, network, client, kubectl, temporary, output, images, agent_binary, anchor, source, collector_fixture, containers, image_tags, scenario, validators=None):
    anchor_time = datetime.datetime.fromisoformat(anchor.replace("Z", "+00:00"))
    fixture_path = ROOT / f"{scenario}.json"
    fixture = worldlib.load_world(fixture_path)
    inputs = fixture["inputs"]
    objects = fixture["objects"]
    if fixture.get("clusters") and source != "prometheus":
        raise ValueError("a multi-cluster world needs the Prometheus source; the Collector stores one cluster")

    def read_resource(*args):
        return json.loads(run(*kubectl, "get", *args, "-o", "json", capture_output=True, text=True).stdout)

    def apply(items, label):
        path = temporary / f"{label}.json"
        path.write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}), encoding="utf-8")
        run("docker", "cp", str(path), f"{client}:/{label}.json")
        run(*kubectl, "apply", "-f", f"/{label}.json")

    def wait_for(description, check, seconds=90):
        deadline = time.monotonic() + seconds
        while True:
            value = check()
            if value:
                return value
            if time.monotonic() >= deadline:
                raise RuntimeError(f"timed out waiting for {description}")
            time.sleep(1)

    if inputs.get("gpu_count"):
        resources = {"nvidia.com/gpu": str(inputs["gpu_count"])}
        run(*kubectl, "patch", "node", worldlib.NODE_NAME, "--subresource=status", "--type=merge", "-p", json.dumps({"status": {"capacity": resources, "allocatable": resources}}))
    manifests = worldlib.kubernetes_manifests(fixture)
    if manifests["namespaces"]:
        apply(manifests["namespaces"], "namespaces")
    if manifests["volumes"]:
        apply(manifests["volumes"] + manifests["claims"], "storage")
    # The service-account controller may not have created `default` yet; pods are refused without it.
    namespaces_used = {"default"} | {m["metadata"]["name"] for m in manifests["namespaces"]}
    apply([{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": "default", "namespace": name}} for name in sorted(namespaces_used)], "service-accounts")
    observed_pods = []

    def wait_ready(namespace, name):
        run(*kubectl, "wait", "--for=condition=Ready", f"pod/{name}", "-n", namespace, "--timeout=60s")

    for spec in objects.get("pods", []):
        incarnations = spec.get("incarnations") or [{"id": "only", "active": spec["active"]}]
        for position, incarnation in enumerate(incarnations):
            apply([worldlib.pod_manifest(spec, spec["name"])], f"pod-{spec['name']}-{incarnation['id']}")
            wait_ready(spec["namespace"], spec["name"])
            pod = read_resource("pod", spec["name"], "-n", spec["namespace"])
            last = position == len(incarnations) - 1
            end_state = spec.get("end_state", "running") if last else "replaced"
            if end_state == "succeeded":
                run(*kubectl, "patch", "pod", spec["name"], "-n", spec["namespace"], "--subresource=status", "--type=merge", "-p", json.dumps({"status": {"phase": "Succeeded"}}))
            if end_state in ("deleted", "replaced"):
                run(*kubectl, "delete", "pod", spec["name"], "-n", spec["namespace"], "--grace-period=0", "--force", "--wait=true")
            final_phase = pod["status"]["phase"]
            if end_state == "succeeded":
                final_phase = wait_for("the pod to report Succeeded", lambda: read_resource("pod", spec["name"], "-n", spec["namespace"])["status"].get("phase") == "Succeeded" and "Succeeded")
            observed_pods.append({"spec": spec["name"], "namespace": spec["namespace"], "name": spec["name"], "uid": pod["metadata"]["uid"],
                                  "active": incarnation["active"], "kube_state": end_state, "phase_at_end": final_phase})
    replicasets = []
    deployments = []
    for workload in objects.get("workloads", []):
        namespace = workload["namespace"]
        selector = f"regression/workload={workload['name']}"
        if workload["kind"] == "Deployment":
            apply(worldlib.workload_manifests(workload), f"workload-{workload['name']}")
            pods = wait_for("deployment pods", lambda: (lambda items: items if len(items) == workload["replicas"] else None)(read_resource("pods", "-n", namespace, "-l", selector)["items"]))
            for pod in pods:
                wait_ready(namespace, pod["metadata"]["name"])
            pods = read_resource("pods", "-n", namespace, "-l", selector)["items"]
            replicaset_names = {ref["name"] for pod in pods for ref in pod["metadata"]["ownerReferences"]}
            if len(replicaset_names) != 1:
                raise ValueError(f"expected one ReplicaSet, saw {sorted(replicaset_names)}")
            replicaset = read_resource("replicaset", next(iter(replicaset_names)), "-n", namespace)
            deployment_ref = replicaset["metadata"]["ownerReferences"][0]
            deployment = read_resource("deployment", workload["name"], "-n", namespace)
            deployments.append({"name": workload["name"], "namespace": namespace, "uid": deployment["metadata"]["uid"], "match_labels": deployment["spec"]["selector"]["matchLabels"]})
            replicasets.append({"name": replicaset["metadata"]["name"], "namespace": namespace, "uid": replicaset["metadata"]["uid"],
                                "owner": {"kind": deployment_ref["kind"], "name": deployment_ref["name"], "uid": deployment_ref["uid"]}})
            owner_kind = "ReplicaSet"
            owner = {"kind": owner_kind, "name": replicaset["metadata"]["name"], "uid": replicaset["metadata"]["uid"]}
        else:
            cronjob_manifest, job_manifest = worldlib.workload_manifests(workload)
            apply([cronjob_manifest], f"workload-{workload['name']}-cronjob")
            cronjob_uid = read_resource("cronjob", workload["name"], "-n", namespace)["metadata"]["uid"]
            apply([worldlib.workload_manifests(workload, {"cronjob": cronjob_uid})[1]], f"workload-{workload['name']}-job")
            pods = wait_for("job pods", lambda: read_resource("pods", "-n", namespace, "-l", selector)["items"])
            owner = {"kind": "Job", "name": workload["job"], "uid": read_resource("job", workload["job"], "-n", namespace)["metadata"]["uid"]}
        for pod in pods:
            observed_pods.append({"workload": workload["name"], "namespace": namespace, "name": pod["metadata"]["name"], "uid": pod["metadata"]["uid"],
                                  "active": workload["template"]["active"], "owner": owner, "kube_state": "running", "labels": {"regression/workload": workload["name"]}})
    namespace_names = sorted({item["namespace"] for item in observed_pods} | {"default"} | {v["namespace"] for v in objects.get("volumes", [])})
    observed = {
        "node_uid": read_resource("node", worldlib.NODE_NAME)["metadata"]["uid"],
        "namespaces": {name: read_resource("namespace", name)["metadata"]["uid"] for name in namespace_names},
        "pods": observed_pods, "replicasets": replicasets, "deployments": deployments,
        "volumes": {v["pv"]: {"uid": read_resource("pv", v["pv"])["metadata"]["uid"], "pvc_uid": read_resource("pvc", v["pvc"], "-n", v["namespace"])["metadata"]["uid"] if v.get("pvc") else ""} for v in objects.get("volumes", [])},
    }
    resolved = worldlib.resolve(fixture, observed)
    (output / "world.json").write_text(json.dumps(resolved, indent=2) + "\n", encoding="utf-8")
    (output / "world-kubernetes-state.json").write_text(json.dumps({"observed": observed}, indent=2) + "\n", encoding="utf-8")
    shutil.copyfile(fixture_path, output / "fixture.json")
    with agent_binary.open("rb") as binary:
        agent_sha = hashlib.file_digest(binary, "sha256").hexdigest()
    (output / "scenario.json").write_text(json.dumps({"anchor": anchor, "source": source, "scenario": scenario, "agentSha256": agent_sha,
                                                     "fixtureSha256": hashlib.sha256(fixture_path.read_bytes()).hexdigest(),
                                                     "telemetry": "simulated historical raw and derived series"}, indent=2) + "\n", encoding="utf-8")
    shutil.copyfile(ROOT / "versions.json", output / "versions.json")

    def create(name, *args):
        run("docker", "create", "--name", name, "--network", network, *args, stdout=subprocess.DEVNULL)
        containers.append(name)

    replay = temporary / "replay.om"
    worldlib.emit_openmetrics(resolved, int(anchor_time.timestamp()), replay)
    shutil.copyfile(replay, output / "replay.om")
    importer = cluster_name + "-promtool"
    create(importer, "--user", "0", "--entrypoint", "/bin/promtool", images["prometheus"], "tsdb", "create-blocks-from", "openmetrics", "/tmp/replay.om", "/tmp/tsdb")
    run("docker", "cp", str(replay), f"{importer}:/tmp/replay.om")
    run("docker", "start", "-a", importer)
    run("docker", "cp", f"{importer}:/tmp/tsdb", str(temporary / "tsdb"))
    prometheus = cluster_name + "-prometheus"
    create(prometheus, "--user", "0", images["prometheus"], "--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/prometheus/tsdb", "--storage.tsdb.retention.time=96h")
    run("docker", "cp", str(temporary / "tsdb"), f"{prometheus}:/prometheus/tsdb")
    config = temporary / "prometheus.yml"
    config.write_text("global:\n  scrape_interval: 5s\n  query_log_file: /tmp/prometheus-query.log\nscrape_configs: []\n", encoding="utf-8")
    run("docker", "cp", str(config), f"{prometheus}:/etc/prometheus/prometheus.yml")
    run("docker", "start", prometheus, stdout=subprocess.DEVNULL)
    cluster_label = resolved["cluster_label"]
    readiness_time = (anchor_time - datetime.timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    deadline = time.monotonic() + 60
    while True:
        result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{prometheus}:9090/api/v1/query?query=kube_node_status_capacity_cpu_cores&time={readiness_time}"), env=env, capture_output=True, text=True)
        if result.returncode == 0:
            samples = json.loads(result.stdout).get("data", {}).get("result", [])
            if len(samples) == len(resolved["clusters"]):
                break
        if time.monotonic() >= deadline:
            raise RuntimeError("Prometheus did not serve the replayed node series")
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
    collector_env = []
    wal = temporary / "wal"
    if source == "collector":
        wal.mkdir()
        fixture_binary = temporary / "collector-fixture"
        shutil.copyfile(collector_fixture, fixture_binary)
        fixture_binary.chmod(0o755)
        shutil.copyfile(output / "world.json", temporary / "collector-world.json")
        fixture_container = cluster_name + "-collector-fixture"
        containers.append(fixture_container)
        run("docker", "create", "--name", fixture_container, "--network", "none", "-v", f"{temporary}:/fixture", "--entrypoint", "/fixture/collector-fixture", images["busybox"],
            "--anchor", anchor, "--output", "/fixture/wal", "--world", "/fixture/collector-world.json", stdout=subprocess.DEVNULL)
        run("docker", "start", "-a", fixture_container)
        stats_root = temporary / "stats"
        stats_file = stats_root / f"api/v1/nodes/{worldlib.NODE_NAME}/proxy/stats/summary"
        stats_file.parent.mkdir(parents=True)
        stats_file.write_text(json.dumps({"node": {"nodeName": worldlib.NODE_NAME, "cpu": {"time": "2026-01-01T00:00:00Z", "usageCoreNanoSeconds": 2000000000}, "fs": {"time": "2026-01-01T00:00:00Z", "capacityBytes": 2000000000}}, "pods": []}), encoding="utf-8")
        stats = cluster_name + "-stats"
        create(stats, images["busybox"], "httpd", "-f", "-vv", "-p", "19080", "-h", "/www")
        run("docker", "cp", str(stats_root), f"{stats}:/www")
        run("docker", "start", stats, stdout=subprocess.DEVNULL)
        collector_env = ["-e", "NODESTATS_INSECURE=true", "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]

    seeded = fixture.get("seeded_csv")
    seed_file = None
    if seeded:
        day = (anchor_time - datetime.timedelta(hours=seeded["date_hours_before_T"])).date().isoformat()
        seed_file = temporary / "seed.csv"
        row = {name: "0" for name in CSV_HEADER}
        row.update({"Date": day, "Namespace": "default", "Cluster": "pilot", "Pod": seeded["pod"], "Container": "container-0", "TotalCost": str(seeded["total_cost"])})
        with seed_file.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=CSV_HEADER)
            writer.writeheader()
            writer.writerow(row)
        shutil.copyfile(seed_file, output / "seed.csv")

    agents = []
    base_env = ["-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1", "-e", "INGEST_POD_UID=true", "-e", f'PROMETHEUS_QUERY_RESOLUTION_SECONDS={inputs.get("resolution_seconds", 300)}',
                "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true", "-e", "CONFIG_PATH=/models",
                "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}", "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{prometheus}:9090", *collector_env]
    variants = fixture.get("agents") or [{"label": "primary", "env": {}}]
    for variant in variants:
        name = cluster_name + "-agent-" + variant["label"]
        extra = [item for key, value in variant.get("env", {}).items() for item in ("-e", f"{key}={value}")]
        if seeded and variant["label"] == "primary":
            extra += ["-e", "EXPORT_CSV_FILE=/models/export.csv"]
        create(name, "--tmpfs", "/tmp", *base_env, *extra, image_tag)
        run("docker", "cp", str(temporary / "helper-config"), f"{name}:/kubeconfig")
        if source == "collector":
            run("docker", "cp", str(wal / "Opencost"), f"{name}:/models/Opencost")
        if seed_file and variant["label"] == "primary":
            run("docker", "cp", str(seed_file), f"{name}:/models/export.csv")
        run("docker", "start", name, stdout=subprocess.DEVNULL)
        agents.append((variant, name))
    window = (anchor_time - datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ") + "," + anchor
    query = quote(window, safe=":,-")
    for variant, name in agents:
        deadline = time.monotonic() + 120
        while True:
            result = subprocess.run(("docker", "exec", client, "wget", "-q", "-O", "/dev/null", f"http://{name}:9003/metrics"), env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if result.returncode == 0:
                break
            running = run("docker", "inspect", "--format", "{{.State.Running}}", name, capture_output=True, text=True).stdout.strip()
            if running != "true" or time.monotonic() >= deadline:
                (output / f"{variant['label']}-agent.log").write_text(subprocess.run(("docker", "logs", name), env=env, capture_output=True, text=True).stderr, encoding="utf-8")
                raise RuntimeError(f"agent {variant['label']} did not become ready")
            time.sleep(1)
        directory = output / variant["label"]
        directory.mkdir()
        for label, extra_query in {"allocation": "aggregate=namespace,pod,container", **fixture.get("queries", {})}.items():
            data = run("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{name}:9003/allocation?window={query}&{extra_query}", capture_output=True).stdout
            (directory / f"{label}.json").write_bytes(data)
        for label, path in {"assets": f"/assets?window={query}", "metrics": "/metrics"}.items():
            (directory / f"{label}.json").write_bytes(run("docker", "exec", client, "wget", "-q", "-O", "-", f"http://{name}:9003{path}", capture_output=True).stdout)
        (directory / "agent.log").write_text(subprocess.run(("docker", "logs", name), env=env, capture_output=True, text=True).stderr, encoding="utf-8")
        if seeded and variant["label"] == "primary":
            deadline = time.monotonic() + 90
            while True:
                copied = subprocess.run(("docker", "cp", f"{name}:/models/export.csv", str(directory / "export.csv")), env=env, capture_output=True, text=True)
                logs = subprocess.run(("docker", "logs", name), env=env, capture_output=True, text=True)
                if copied.returncode == 0 and ("CSV export updated" in logs.stdout + logs.stderr):
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("the CSV exporter did not report an update")
                time.sleep(2)
    run_validator(run, env, validator_argv(validators, "validate-world") + ["--world", str(output / "world.json"), "--fixture", str(fixture_path), "--result-dir", str(output),
        "--anchor", anchor, "--source", source, "--known-defects", str(output / "expected-failures.jsonl")])
