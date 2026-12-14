"""Check a decoded full KubeModel against simulated cluster inputs."""

from bingen_baseline import _equal, _number


def validate_kubemodel(model, fixture, scenario):
    inputs, expected = fixture["inputs"], fixture["expected"]
    window = model["window"]
    cluster_uid, namespace_uid = scenario["clusterUid"], scenario["namespaceUid"]
    node_uid, pod_uid, container_name = scenario["nodeUid"], scenario["podUid"], scenario["container"]
    cluster = model.get("cluster")
    if not cluster:
        raise ValueError("KubeModel cluster: expected seeded cluster, got none")
    for key, value in {"uid": cluster_uid, "provider": "Custom", "region": "test-region", "start": window["start"], "end": window["end"]}.items():
        _equal(f"KubeModel cluster {key}", cluster.get(key), value)
    namespaces, nodes, pods, containers = (model.get(key) or {} for key in ("namespaces", "nodes", "pods", "containers"))
    container_key = f"{pod_uid}/{container_name}"
    for label, actual, wanted in (("namespace", set(namespaces), {namespace_uid}), ("node", set(nodes), {node_uid}),
                                  ("pod", set(pods), {pod_uid}), ("container", set(containers), {container_key})):
        _equal(f"KubeModel {label} keys", actual, wanted)
    namespace, node, pod, container = namespaces[namespace_uid], nodes[node_uid], pods[pod_uid], containers[container_key]
    for label, obj in (("namespace", namespace), ("node", node), ("pod", pod), ("container", container)):
        _equal(f"KubeModel {label} start", obj.get("start"), window["start"])
        _equal(f"KubeModel {label} end", obj.get("end"), window["end"])
    for label, obj, checks in (
        ("namespace", namespace, {"uid": namespace_uid, "name": "default", "labels": inputs.get("namespace_labels")}),
        ("node", node, {"uid": node_uid, "name": "node-000000", "providerId": "pilot-provider", "labels": inputs.get("node_labels", {})}),
        ("pod", pod, {"uid": pod_uid, "name": "pod-000000", "namespaceUid": namespace_uid, "nodeUid": node_uid, "labels": inputs["pod_labels"]}),
        ("container", container, {"name": container_name, "podUid": pod_uid}),
    ):
        for key, value in checks.items():
            _equal(f"KubeModel {label} {key}", obj.get(key), value)
    for field in ("resourceCapacities", "resourcesAllocatable"):
        for resource, unit, quantity in (("cpu", "c", inputs["node_cpu_cores"]), ("memory", "B", inputs["node_memory_bytes"])):
            item = node[field][resource]
            _equal(f"KubeModel node {field} {resource} unit", item["unit"], unit)
            _number(f"KubeModel node {field} {resource}", item["values"]["avg"], quantity, 0)
    for resource, unit, quantity in (("cpu", "c", inputs["container_cpu_request_cores"]), ("memory", "B", inputs["container_memory_request_bytes"])):
        item = container["resourceRequests"][resource]
        _equal(f"KubeModel container {resource} request unit", item["unit"], unit)
        _number(f"KubeModel container {resource} request", item["values"]["avg"], quantity, 0)
    cpu_usage = expected.get("cpu_usage_average", {}).get(scenario["source"], inputs["container_cpu_usage_cores"])
    for key, value in {"cpuCoreAllocationAvg": inputs["container_cpu_allocation_cores"], "cpuCoreUsageAvg": cpu_usage,
                       "ramBytesAllocationAvg": inputs["container_memory_allocation_bytes"], "ramBytesUsageAvg": inputs["container_memory_usage_bytes"]}.items():
        _number(f"KubeModel container {key}", container[key], value, 0 if "Bytes" in key else 1e-9)
