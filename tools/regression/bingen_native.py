"""Exercise the agent's native KubeModel controller over a completed UTC hour."""

import copy
import datetime
import hashlib
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

from bingen_kubemodel import validate_kubemodel


def validate_native_store(run, store, decoder, fixture, scenario):
    seen = set()
    checked = []
    resolutions = {"1h": datetime.timedelta(hours=1), "1d": datetime.timedelta(days=1)}
    for path in sorted(store.rglob("*")):
        if path.is_symlink():
            raise ValueError(f"unexpected symbolic link in native KubeModel store: {path}")
        parts = path.relative_to(store).parts
        if path.is_dir():
            if not 1 <= len(parts) <= 4 or parts[0] not in resolutions or any(len(part) != width or not part.isdecimal() for part, width in zip(parts[1:], (4, 2, 2))):
                raise ValueError(f"unexpected native KubeModel directory: {path}")
            continue
        if not path.is_file() or len(parts) != 5 or parts[0] not in resolutions:
            raise ValueError(f"unexpected native KubeModel output: {path}")
        try:
            start = datetime.datetime.strptime(parts[4], "%Y%m%d%H%M%S").replace(tzinfo=datetime.timezone.utc)
        except ValueError as error:
            raise ValueError(f"invalid native KubeModel output name: {path}") from error
        if tuple(parts[1:4]) != (start.strftime("%Y"), start.strftime("%m"), start.strftime("%d")):
            raise ValueError(f"native KubeModel output date does not match its name: {path}")
        end = start + resolutions[parts[0]]
        if (parts[0], start) in seen:
            raise ValueError(f"duplicate native KubeModel window: {path}")
        seen.add((parts[0], start))
        decoded = run(str(decoder), "--type", "kubemodel", "--input", str(path), capture_output=True)
        model = json.loads(decoded.stdout)
        expected_window = {"start": start.strftime("%Y-%m-%dT%H:%M:%SZ"), "end": end.strftime("%Y-%m-%dT%H:%M:%SZ")}
        if model.get("window") != expected_window:
            raise ValueError(f"native KubeModel path/window mismatch: {path}")
        now = datetime.datetime.now(datetime.timezone.utc)
        checked_model = model
        if end > now:
            checked_model = copy.deepcopy(model)
            objects = [("cluster", checked_model.get("cluster"))]
            for kind in ("namespaces", "nodes", "pods", "containers"):
                objects.extend((kind, obj) for obj in (checked_model.get(kind) or {}).values())
            for kind, obj in objects:
                if not isinstance(obj, dict) or obj.get("start") != expected_window["start"]:
                    raise ValueError(f"native KubeModel {kind} has an invalid active-window start: {path}")
                try:
                    actual_end = datetime.datetime.fromisoformat(obj["end"].replace("Z", "+00:00"))
                except (KeyError, TypeError, ValueError) as error:
                    raise ValueError(f"native KubeModel {kind} has no valid active-window end: {path}") from error
                if actual_end > now or actual_end < max(start, now - datetime.timedelta(minutes=10)):
                    raise ValueError(f"native KubeModel {kind} active-window end is stale or in the future: {path}")
                obj["end"] = expected_window["end"]
        validate_kubemodel(checked_model, fixture, scenario)
        checked.append({"path": path.relative_to(store).as_posix(), "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "window": expected_window, "completed": end <= now})
    if {resolution for resolution, _ in seen} != set(resolutions):
        raise ValueError(f"native KubeModel store is missing a production resolution: {sorted(seen)!r}")
    return checked


SETUP_MARGIN = datetime.timedelta(minutes=10)


def target_hour_start(now):
    """Start of the hour the native check observes, or None when no suitable hour remains in now's UTC day.

    Setup must finish before the hour begins, so a start inside the last SETUP_MARGIN of an hour skips that hour.
    The replay covers one UTC day: the agent initializes from samples at the time it starts, so the target must be
    on the same UTC day as now, and its first and last hours are skipped (00:00 has no earlier history to initialize
    from; 23:00 ends at midnight, when newly exported windows extend beyond the replay).
    """
    start = now.replace(minute=0, second=0, microsecond=0) + datetime.timedelta(hours=1)
    while start - now < SETUP_MARGIN:
        start += datetime.timedelta(hours=1)
    if start.date() != now.date() or start.hour == 23:
        return None
    return start


def wait_for_target_hour():
    """Return the target hour start, first sleeping into the next UTC day when today has no suitable hour left."""
    while True:
        now = datetime.datetime.now(datetime.timezone.utc)
        start = target_hour_start(now)
        if start is not None:
            return now, start
        tomorrow = (now + datetime.timedelta(days=1)).replace(hour=0, minute=0, second=30, microsecond=0)
        time.sleep((tomorrow - now).total_seconds())


def check_native(run, env, create, containers, cluster_name, network, temporary, output, images,
                 image_tag, source, stats, fixture_path, decoder, objects):
    """Seed simulated telemetry, wait for the native controller, and validate its completed export."""
    now, start = wait_for_target_hour()
    end = start + datetime.timedelta(hours=1)
    replay_anchor = ((end - datetime.timedelta(microseconds=1)) + datetime.timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    anchor = replay_anchor.strftime("%Y-%m-%dT%H:%M:%SZ")
    cluster_uid = objects["clusterUid"]
    node_uid, pod_uid = objects["nodeUid"], objects["podUid"]
    namespace_uid, container = objects["namespaceUid"], objects["container"]
    native_prom = cluster_name + "-native-prometheus"
    native_wal = temporary / "native-wal"
    if source == "prometheus":
        replay = temporary / "native-replay.om"
        run(sys.executable, str(Path(__file__).with_name("generate_prometheus_baseline.py")), "--anchor", anchor,
            "--node-uid", node_uid, "--pod-uid", pod_uid, "--namespace-uid", namespace_uid, "--cluster-uid", cluster_uid,
            "--container", container, "--fixture", str(fixture_path), "--output", str(replay))
        importer = cluster_name + "-native-promtool"
        create(importer, "--user", "0", "--entrypoint", "/bin/promtool", images["prometheus"],
               "tsdb", "create-blocks-from", "openmetrics", "/tmp/replay.om", "/tmp/tsdb")
        run("docker", "cp", str(replay), f"{importer}:/tmp/replay.om")
        run("docker", "start", "-a", importer)
        run("docker", "cp", f"{importer}:/tmp/tsdb", str(temporary / "native-tsdb"))
        config = temporary / "native-prometheus.yml"
        config.write_text("global:\n  scrape_interval: 5s\nscrape_configs: []\n", encoding="utf-8")
        create(native_prom, "--user", "0", images["prometheus"], "--config.file=/etc/prometheus/prometheus.yml",
               "--storage.tsdb.path=/prometheus/tsdb", "--storage.tsdb.retention.time=72h")
        run("docker", "cp", str(temporary / "native-tsdb"), f"{native_prom}:/prometheus/tsdb")
        run("docker", "cp", str(config), f"{native_prom}:/etc/prometheus/prometheus.yml")
        run("docker", "start", native_prom, stdout=subprocess.DEVNULL)
    else:
        native_wal.mkdir()
        shutil.copyfile(fixture_path, temporary / "native-collector-input.json")
        writer = cluster_name + "-native-collector-fixture"
        containers.append(writer)
        run("docker", "create", "--name", writer, "--network", "none", "-v", f"{temporary}:/fixture",
            "--entrypoint", "/fixture/collector-fixture", images["busybox"], "--anchor", anchor,
            "--output", "/fixture/native-wal", "--fixture", "/fixture/native-collector-input.json",
            "--node-uid", node_uid, "--pod-uid", pod_uid, "--namespace-uid", namespace_uid,
            "--cluster-uid", cluster_uid, "--container", container, stdout=subprocess.DEVNULL)
        run("docker", "start", "-a", writer)
    native_agent = cluster_name + "-native-agent"
    collector_env = (["-e", "COLLECTOR_SCRAPE_INTERVAL=5m", "-e", "NODESTATS_INSECURE=true",
                      "-e", "NODESTATS_FORCE_KUBE_PROXY=true", "-e", f"NODESTATS_LOCAL_PROXY=http://{stats}:19080"]
                     if source == "collector" else [])
    create(native_agent, "--tmpfs", "/tmp", "-e", "KUBECONFIG=/kubeconfig", "-e", "KUBERNETES_PORT=1",
           "-e", "INGEST_POD_UID=true", "-e", "CLUSTER_ID=pilot", "-e", "USE_CUSTOM_PROVIDER=true",
           "-e", "CONFIG_PATH=/models", "-e", "EXPORT_KUBEMODEL=true",
           "-e", f"COLLECTOR_DATA_SOURCE_ENABLED={'true' if source == 'collector' else 'false'}",
           "-e", f"PROMETHEUS_SERVER_ENDPOINT=http://{native_prom}:9090", *collector_env, image_tag)
    run("docker", "cp", str(temporary / "helper-config"), f"{native_agent}:/kubeconfig")
    if source == "collector":
        run("docker", "cp", str(native_wal / "Opencost"), f"{native_agent}:/models/Opencost")
    run("docker", "start", native_agent, stdout=subprocess.DEVNULL)
    if datetime.datetime.now(datetime.timezone.utc) >= start:
        raise RuntimeError("native agent started too late to isolate the target hour from its first live scrape")
    deadline = time.monotonic() + (end - datetime.datetime.now(datetime.timezone.utc)).total_seconds() + 420
    path = f"/models/Opencost/{cluster_uid}/kubemodel/1h/{start:%Y/%m/%d/%Y%m%d%H%M%S}"
    captured = temporary / "native-kubemodel"
    initial_observed = False
    while True:
        timestamp = datetime.datetime.now(datetime.timezone.utc)
        observed = subprocess.run(("docker", "cp", f"{native_agent}:{path}", str(captured)), env=env, capture_output=True, text=True)
        if observed.returncode == 0:
            modified = int(captured.stat().st_mtime)
            if timestamp < end:
                initial_observed = True
            if timestamp >= end and initial_observed and modified >= int(end.timestamp()):
                decoded = run(str(decoder), "--type", "kubemodel", "--input", str(captured), capture_output=True)
                model = json.loads(decoded.stdout)
                shutil.copyfile(captured, output / "native-kubemodel")
                (output / "native-kubemodel.json").write_bytes(decoded.stdout)
                scenario = {**objects, "source": source}
                if model.get("window") != {"start": start.strftime("%Y-%m-%dT%H:%M:%SZ"), "end": end.strftime("%Y-%m-%dT%H:%M:%SZ")}:
                    raise ValueError(f"native KubeModel has the wrong completed window: {model.get('window')!r}")
                fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
                validate_kubemodel(model, fixture, scenario)
                native_store = output / "native-kubemodel-store"
                run("docker", "cp", f"{native_agent}:/models/Opencost/{cluster_uid}/kubemodel", str(native_store))
                checked = validate_native_store(run, native_store, decoder, fixture, scenario)
                (output / "native-kubemodel-store-manifest.json").write_text(json.dumps(checked, indent=2) + "\n", encoding="utf-8")
                logs = run("docker", "logs", native_agent, capture_output=True, text=True)
                (output / "native-kubemodel-agent.log").write_text(logs.stdout + logs.stderr, encoding="utf-8")
                run("docker", "stop", "--time", "10", native_agent, stdout=subprocess.DEVNULL)
                return
        running = run("docker", "inspect", "--format", "{{.State.Running}}", native_agent, capture_output=True, text=True).stdout.strip()
        if running != "true" or time.monotonic() >= deadline:
            raise RuntimeError("native KubeModel agent did not export the completed UTC hour")
        time.sleep(5)
