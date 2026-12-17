"""Multi-object regression worlds: fixtures, Kubernetes manifests, resolution and Prometheus replay.

A world fixture (`world-*.json`) describes several simulated pods, workloads, volumes and clusters
at once. The probe turns it into real Kubernetes objects on the disposable cluster, reads back the
identities the API server assigned, and writes one resolved world that both telemetry generators
(this module for Prometheus, `cmd/collector-fixture` for the Collector) replay.
"""

import json
import re
from pathlib import Path

GIB = 1024 ** 3
ROOT = Path(__file__).resolve().parent
NODE_NAME = "node-000000"
PROVIDER_ID = "pilot-provider"
CONFLICT_SUFFIX = "_conflict"


def load_world(name_or_path):
    path = Path(name_or_path)
    if not path.is_absolute() and not path.exists():
        path = ROOT / (name_or_path if str(name_or_path).endswith(".json") else f"{name_or_path}.json")
    world = json.loads(path.read_text(encoding="utf-8"))
    if not world.get("objects"):
        raise ValueError(f"{path.name} is not a world fixture")
    return world


def sanitize_label(key):
    """kube-state-metrics' label name rewrite: every character outside [a-zA-Z0-9_] becomes `_`."""
    return re.sub(r"[^a-zA-Z0-9_]", "_", key)


def sanitized_labels(labels):
    """Prefix and sanitize pod labels as kube-state-metrics does.

    Two keys that sanitize to the same name cannot share one Prometheus label, so the later one
    (in sorted key order) gets a `_conflictN` suffix, as kube-state-metrics does.
    """
    result = {}
    for key in sorted(labels):
        name = "label_" + sanitize_label(key)
        suffix = 0
        candidate = name
        while candidate in result:
            suffix += 1
            candidate = f"{name}{CONFLICT_SUFFIX}{suffix}"
        result[candidate] = labels[key]
    return result


def hours_between(start_h, end_h):
    return start_h - end_h


def pod_cost(pod, node_inputs, hours=None):
    """Independent cost of one pod over `hours`, from request and price, never from product output."""
    hours = hours if hours is not None else hours_between(*pod["active"])
    cpu = hours * max(pod["cpu_request"], pod["cpu_usage"]) * node_inputs["cpu_price"]
    ram = hours * max(pod["memory_request"], pod["memory_usage"]) / GIB * node_inputs["memory_price"]
    return {"hours": hours, "cpu": cpu, "ram": ram, "gpu": hours * (pod.get("gpu") or {}).get("count", 0) * node_inputs.get("gpu_price", 0)}


def kubernetes_manifests(world, incarnation=None):
    """Namespaces, volumes and pod specs to apply to the cluster, as plain dicts."""
    objects = world["objects"]
    manifests = {"namespaces": [], "volumes": [], "claims": [], "workloads": []}
    for namespace in sorted({pod["namespace"] for pod in objects.get("pods", [])} | {w["namespace"] for w in objects.get("workloads", [])} | {v["namespace"] for v in objects.get("volumes", []) if v.get("pvc")}):
        if namespace not in ("default",):
            manifests["namespaces"].append({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}})
    for volume in objects.get("volumes", []):
        pv = {"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": volume["pv"]},
              "spec": {"capacity": {"storage": str(volume["bytes"])}, "accessModes": ["ReadWriteMany"], "persistentVolumeReclaimPolicy": "Retain",
                       "storageClassName": volume["storage_class"], "hostPath": {"path": f"/simulated-{volume['pv']}"}}}
        if volume.get("pvc"):
            pv["spec"]["claimRef"] = {"namespace": volume["namespace"], "name": volume["pvc"]}
            manifests["claims"].append({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": volume["pvc"], "namespace": volume["namespace"]},
                                        "spec": {"accessModes": ["ReadWriteMany"], "resources": {"requests": {"storage": str(volume["requested_bytes"])}},
                                                 "storageClassName": volume["storage_class"], "volumeName": volume["pv"]}})
        manifests["volumes"].append(pv)
    return manifests


def pod_manifest(pod, name, workload_labels=None, owner=None):
    container = {
        "name": "container-0", "image": "registry.k8s.io/pause:3.10",
        "resources": {"requests": {"cpu": str(pod["cpu_request"]), "memory": str(int(pod["memory_request"]))}},
    }
    spec = {"nodeName": NODE_NAME, "containers": [container]}
    if pod.get("pvcs"):
        container["volumeMounts"] = [{"name": f"data-{i}", "mountPath": f"/data-{i}"} for i, _ in enumerate(pod["pvcs"])]
        spec["volumes"] = [{"name": f"data-{i}", "persistentVolumeClaim": {"claimName": claim}} for i, claim in enumerate(pod["pvcs"])]
    if pod.get("gpu"):
        container["resources"]["requests"]["nvidia.com/gpu"] = str(pod["gpu"]["count"])
        container["resources"]["limits"] = {"nvidia.com/gpu": str(pod["gpu"]["count"])}
    metadata = {"name": name, "namespace": pod["namespace"], "labels": dict(pod.get("labels", {}))}
    if workload_labels:
        metadata["labels"].update(workload_labels)
    return {"apiVersion": "v1", "kind": "Pod", "metadata": metadata, "spec": spec}


def workload_manifests(workload, uids=None):
    """Deployment or CronJob-owned Job. A Job gets its owner reference once the CronJob's UID is known."""
    template_pod = workload["template"]
    pod = pod_manifest({**template_pod, "namespace": workload["namespace"]}, "template", {"regression/workload": workload["name"]})
    spec_template = {"metadata": {"labels": pod["metadata"]["labels"]}, "spec": pod["spec"]}
    if workload["kind"] == "Deployment":
        return [{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": workload["name"], "namespace": workload["namespace"]},
                 "spec": {"replicas": workload["replicas"], "selector": {"matchLabels": {"regression/workload": workload["name"]}}, "template": spec_template}}]
    if workload["kind"] == "CronJob":
        spec_template["spec"] = {**spec_template["spec"], "restartPolicy": "Never"}
        cronjob = {"apiVersion": "batch/v1", "kind": "CronJob", "metadata": {"name": workload["name"], "namespace": workload["namespace"]},
                   "spec": {"schedule": "0 0 1 1 *", "suspend": True, "jobTemplate": {"spec": {"template": spec_template}}}}
        job_name = workload["job"]
        job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": job_name, "namespace": workload["namespace"],
                                                                     "ownerReferences": [{"apiVersion": "batch/v1", "kind": "CronJob", "name": workload["name"], "uid": (uids or {}).get("cronjob", "PENDING"), "controller": True, "blockOwnerDeletion": True}]},
               "spec": {"template": spec_template}}
        return [cronjob, job]
    raise ValueError(f"unsupported workload kind {workload['kind']}")


def resolve(world, observed, anchor_hours=24):
    """Combine the fixture with the identities read from the cluster into the replay input.

    `observed` maps: namespaces -> uid; node -> uid; pods -> [{namespace,name,uid,incarnation,
    owner{kind,name,uid},replicaset{name,uid,owner{kind,name,uid}}}]; volumes -> {pv: {uid, pvc_uid}}.
    """
    inputs = world["inputs"]
    clusters = world.get("clusters") or [{"id": "pilot"}]
    resolved = {
        "resolution_seconds": inputs.get("resolution_seconds", 300),
        "days": inputs.get("days", 1),
        "cluster_label": inputs.get("cluster_label", "cluster_id"),
        "node": {"name": NODE_NAME, "cpu": inputs["node_cpu_cores"], "memory": inputs["node_memory_bytes"],
                 "cpu_price": inputs["cpu_price"], "memory_price": inputs["memory_price"], "provider_id": PROVIDER_ID,
                 "gpu_count": inputs.get("gpu_count", 0), "gpu_price": inputs.get("gpu_price", 0)},
        "clusters": [], "namespaces": [], "pods": [], "replicasets": [], "deployments": observed.get("deployments", []), "volumes": [],
    }
    for cluster in clusters:
        cid = cluster["id"]
        resolved["clusters"].append({"id": cid, "node_uid": observed["node_uid"] if cid == "pilot" else synthetic_uid(cid, "node"),
                                     "node_cpu_scale": cluster.get("node_cpu_scale", 1)})
    for namespace, uid in sorted(observed["namespaces"].items()):
        resolved["namespaces"].append({"name": namespace, "uid": uid})
    pods_spec = {pod["name"]: pod for pod in world["objects"].get("pods", [])}
    for item in observed["pods"]:
        if item.get("workload"):
            spec = next(w for w in world["objects"]["workloads"] if w["name"] == item["workload"])["template"]
            spec = {**spec, "active": item.get("active", spec["active"])}
        else:
            spec = pods_spec[item["spec"]]
        active = item.get("active") or spec["active"]
        resolved["pods"].append({
            "cluster": item.get("cluster", "pilot"), "namespace": item["namespace"], "name": item["name"], "uid": item["uid"],
            "container": "container-0", "node": NODE_NAME, "labels": {**spec.get("labels", {}), **item.get("labels", {})},
            "cpu_request": spec["cpu_request"], "cpu_usage": spec["cpu_usage"], "memory_request": spec["memory_request"], "memory_usage": spec["memory_usage"],
            "active": list(active), "owner": item.get("owner"), "pvcs": spec.get("pvcs", []), "gpu": spec.get("gpu"),
            "kube_state": item.get("kube_state", "running"),
        })
    for replicaset in observed.get("replicasets", []):
        resolved["replicasets"].append(replicaset)
    for volume in world["objects"].get("volumes", []):
        uids = observed["volumes"][volume["pv"]]
        resolved["volumes"].append({**volume, "uid": uids["uid"], "pvc_uid": uids.get("pvc_uid", ""), "duplicate": volume.get("duplicate", False)})
    if world.get("clusters"):
        resolved["pods"].extend(synthetic_cluster_pods(world, resolved))
    return resolved


def synthetic_uid(*parts):
    import uuid
    return str(uuid.uuid5(uuid.NAMESPACE_URL, "https://regression.invalid/" + "/".join(parts)))


def synthetic_cluster_pods(world, resolved):
    """Pods for the non-pilot clusters: same names as pilot's pods, other identities and sizes."""
    result = []
    for cluster in world["clusters"]:
        if cluster["id"] == "pilot":
            continue
        for pod in world["objects"]["pods"]:
            override = cluster.get("pod_overrides", {}).get(pod["name"], {})
            spec = {**pod, **override}
            result.append({
                "cluster": cluster["id"], "namespace": pod["namespace"], "name": pod["name"], "uid": synthetic_uid(cluster["id"], pod["namespace"], pod["name"]),
                "container": "container-0", "node": NODE_NAME, "labels": spec.get("labels", {}),
                "cpu_request": spec["cpu_request"], "cpu_usage": spec["cpu_usage"], "memory_request": spec["memory_request"], "memory_usage": spec["memory_usage"],
                "active": list(spec["active"]), "owner": None, "pvcs": [], "gpu": None, "kube_state": "running",
            })
    return result


def emit_openmetrics(resolved, anchor_epoch, output):
    """Write the world's historical series. `anchor_epoch` is the UTC midnight T in seconds."""
    cadence = resolved["resolution_seconds"]
    days = resolved["days"]
    end = anchor_epoch
    start = end - 86400 * days
    cluster_key = resolved["cluster_label"]
    node = resolved["node"]
    namespaces = {item["name"]: item["uid"] for item in resolved["namespaces"]}
    series = []  # (name, labels, value, kind, first, stop, counter_start)

    def add(name, labels, value, kind="gauge", first=None, stop=None, counter_start=None):
        series.append((name, labels, value, kind, first, stop, counter_start))

    add("up", {"job": "fixture"}, 1, stop=end + 86401)
    for cluster in resolved["clusters"]:
        cid = cluster["id"]
        base = {cluster_key: cid}
        node_labels = {**base, "node": node["name"], "uid": cluster["node_uid"], "provider_id": node["provider_id"], "instance_type": "simulated"}
        cpu, memory = node["cpu"] * cluster["node_cpu_scale"], node["memory"] * cluster["node_cpu_scale"]
        add("kube_node_status_capacity_cpu_cores", node_labels, cpu)
        add("kube_node_status_allocatable_cpu_cores", node_labels, cpu)
        add("kube_node_status_capacity_memory_bytes", node_labels, memory)
        add("kube_node_status_allocatable_memory_bytes", node_labels, memory)
        add("node_cpu_hourly_cost", node_labels, node["cpu_price"], first=start - 3600, stop=end + 3601)
        add("node_ram_hourly_cost", node_labels, node["memory_price"])
        add("node_total_hourly_cost", node_labels, cpu * node["cpu_price"] + memory / GIB * node["memory_price"] + node["gpu_count"] * node["gpu_price"])
        add("kube_node_labels", node_labels, 1)
        if node["gpu_count"]:
            add("node_gpu_count", node_labels, node["gpu_count"])
            add("node_gpu_hourly_cost", node_labels, node["gpu_price"])
    pod_series_prefix = ("container_", "kube_pod_")
    for pod in resolved["pods"]:
        cid = pod["cluster"]
        labels = {cluster_key: cid, "namespace": pod["namespace"], "pod": pod["name"], "node": pod["node"], "uid": pod["uid"],
                  "container": pod["container"], "provider_id": node["provider_id"]}
        node_uid = next(c["node_uid"] for c in resolved["clusters"] if c["id"] == cid)
        active_start = end - pod["active"][0] * 3600
        active_end = end - pod["active"][1] * 3600
        window = {"first": active_start, "stop": active_end + 1, "counter_start": active_start}
        add("kube_pod_container_status_running", labels, 1, **window)
        add("kube_pod_labels", {**labels, **sanitized_labels(pod["labels"])}, 1, **window)
        add("container_cpu_allocation", labels, pod["cpu_request"], **window)
        add("container_memory_allocation_bytes", labels, pod["memory_request"], **window)
        add("container_memory_working_set_bytes", labels, pod["memory_usage"], **window)
        add("container_cpu_usage_seconds_total", labels, ("rate", pod["cpu_usage"]), "counter", **window)
        add("kube_pod_container_resource_requests", {**labels, "resource": "cpu", "unit": "core"}, pod["cpu_request"], **window)
        add("kube_pod_container_resource_requests", {**labels, "resource": "memory", "unit": "byte"}, pod["memory_request"], **window)
        add("pod_info", {cluster_key: cid, "uid": pod["uid"], "pod": pod["name"], "node_uid": node_uid, "namespace_uid": namespaces.get(pod["namespace"], "")}, 1, **window)
        owner = pod.get("owner")
        if owner:
            add("kube_pod_owner", {cluster_key: cid, "namespace": pod["namespace"], "pod": pod["name"], "uid": pod["uid"], "owner_kind": owner["kind"],
                                   "owner_name": owner["name"], "owner_uid": owner["uid"], "controller": "true"}, 1, **window)
        gpu = pod.get("gpu")
        if gpu:
            resource = "nvidia_com_gpu"
            add("kube_pod_container_resource_requests", {**labels, "resource": resource, "unit": "integer"}, gpu["count"], **window)
            add("container_gpu_allocation", labels, gpu.get("allocation", gpu["count"]), **window)
            exporter = {key: str(value) for key, value in gpu.get("exporter_labels", {}).items()}
            add("DCGM_FI_PROF_GR_ENGINE_ACTIVE", {**labels, "pod_uid": pod["uid"], **exporter}, gpu["usage"], **window)
        for pvc in pod.get("pvcs", []):
            volume = next(v for v in resolved["volumes"] if v["pvc"] == pvc and v["namespace"] == pod["namespace"])
            add("pod_pvc_allocation", {**labels, "persistentvolume": volume["pv"], "persistentvolumeclaim": pvc}, volume["requested_bytes"], **window)
    for replicaset in resolved["replicasets"]:
        owner = replicaset.get("owner")
        add("kube_replicaset_owner", {cluster_key: "pilot", "namespace": replicaset["namespace"], "replicaset": replicaset["name"], "uid": replicaset["uid"],
                                      "owner_kind": owner["kind"] if owner else "<none>", "owner_name": owner["name"] if owner else "<none>",
                                      "owner_uid": owner["uid"] if owner else "", "controller": "true" if owner else "<none>"}, 1)
    for deployment in resolved["deployments"]:
        # The Deployment's selector, as the cost model exports it, is how pods are attributed to a Deployment.
        add("deployment_match_labels", {cluster_key: "pilot", "namespace": deployment["namespace"], "deployment": deployment["name"], "uid": deployment["uid"],
                                        **sanitized_labels(deployment["match_labels"])}, 1)
    for volume in resolved["volumes"]:
        pv = {cluster_key: "pilot", "persistentvolume": volume["pv"], "uid": volume["uid"]}
        copies = [{}] + ([{"instance": "kube-state-metrics-replica-b"}] if volume["duplicate"] else [])
        for extra in copies:
            add("kube_persistentvolume_capacity_bytes", {**pv, **extra}, volume["bytes"])
            add("pv_hourly_cost", {**pv, **extra, "volumename": volume["pv"], "provider_id": volume["provider_id"]}, volume["price_per_gib_hour"])
            add("kubecost_pv_info", {**pv, **extra, "provider_id": volume["provider_id"], "storageclass": volume["storage_class"]}, 1)
        if volume.get("pvc"):
            pvc = {cluster_key: "pilot", "namespace": volume["namespace"], "persistentvolumeclaim": volume["pvc"], "uid": volume["pvc_uid"]}
            for extra in copies:
                add("kube_persistentvolumeclaim_info", {**pvc, **extra, "volumename": volume["pv"], "storageclass": volume["storage_class"]}, 1)
                add("kube_persistentvolumeclaim_resource_requests_storage_bytes", {**pvc, **extra}, volume["requested_bytes"])
                add("kubelet_volume_stats_used_bytes", {**pvc, **extra}, volume["used_bytes"])
    with Path(output).open("w", encoding="utf-8") as stream:
        declared = set()
        for name, labels, value, kind, first, stop, counter_start in series:
            base_name = name[:-6] if kind == "counter" and name.endswith("_total") else name
            if base_name not in declared:
                stream.write(f"# TYPE {base_name} {kind}\n")
                declared.add(base_name)
            label_text = ",".join(f"{key}={json.dumps(val)}" for key, val in sorted(labels.items()))
            first = start - (3600 if name == "node_cpu_hourly_cost" else 600) if first is None else first
            stop = end + 1 if stop is None else stop
            origin = start - 600 if counter_start is None else counter_start
            for timestamp in range(first, stop, cadence):
                reading = (timestamp - origin) * value[1] if isinstance(value, tuple) else value
                stream.write(f"{name}{{{label_text}}} {reading} {timestamp}\n")
        stream.write("# EOF\n")
