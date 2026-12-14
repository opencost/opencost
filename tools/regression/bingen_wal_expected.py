"""Derive the live Collector update contract from simulated Kubernetes and scrape inputs."""

import re


def _labels(obj):
    return {"label_" + re.sub(r"[^a-zA-Z0-9_]", "_", key): value for key, value in obj.get("metadata", {}).get("labels", {}).items()}


def _quantity(value):
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(m|Ki|Mi|Gi|Ti)?", str(value))
    if not match:
        raise ValueError(f"unsupported simulated resource quantity: {value!r}")
    return float(match.group(1)) * {None: 1, "m": .001, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4}[match.group(2)]


def expected_live_updates(objects, summary, fixture, pricing, price_metrics=False):
    node, pod = objects["node"], objects["pod"]
    namespaces, services = objects["namespaces"]["items"], objects["services"]["items"]
    names = {entry["metadata"]["name"]: entry for entry in namespaces}
    node_name, node_uid = node["metadata"]["name"], node["metadata"]["uid"]
    pod_name, pod_uid = pod["metadata"]["name"], pod["metadata"]["uid"]
    ns = pod["metadata"]["namespace"]
    ns_uid, cluster_uid = names[ns]["metadata"]["uid"], names["kube-system"]["metadata"]["uid"]
    inputs = fixture["inputs"]
    updates = []
    def add(name, labels, value=0, info=None):
        updates.append({"name": name, "labels": labels, "value": value, "additionalInfo": info})
    n = {"node": node_name, "provider_id": node.get("spec", {}).get("providerID", ""), "uid": node_uid}
    add("node_info", n, info=n)
    for kubefield, name in (("capacity", "node_resource_capacities"), ("allocatable", "node_resources_allocatable")):
        values = node["status"][kubefield]
        for resource, unit in (("cpu", "core"), ("memory", "byte"), ("pods", "integer")):
            add(name, {**n, "resource": resource, "unit": unit}, _quantity(values[resource]))
        short = "capacity" if kubefield == "capacity" else "allocatable"
        add(f"kube_node_status_{short}_cpu_cores", n, _quantity(values["cpu"]))
        add(f"kube_node_status_{short}_memory_bytes", n, _quantity(values["memory"]))
    add("kube_node_labels", n, info=_labels(node))
    for namespace in namespaces:
        identity = {"namespace": namespace["metadata"]["name"], "uid": namespace["metadata"]["uid"]}
        add("namespace_info", identity, info=identity)
        add("kube_namespace_labels", identity, info=_labels(namespace))
    p = {"instance": node_name, "namespace": ns, "namespace_uid": ns_uid, "node": node_name,
         "node_uid": node_uid, "pod": pod_name, "uid": pod_uid}
    add("pod_info", p, info=p)
    add("kube_pod_labels", p, info=_labels(pod))
    if len(pod["spec"]["containers"]) != 1:
        raise ValueError("live fixture requires exactly one container")
    container = pod["spec"]["containers"][0]
    c = {**p, "container": container["name"]}
    add("kube_pod_container_status_running", c, info=c)
    for resource, unit in (("cpu", "core"), ("memory", "byte")):
        add("kube_pod_container_resource_requests", {**c, "resource": resource, "unit": unit}, _quantity(container["resources"]["requests"][resource]))
    for service in services:
        m, spec = service["metadata"], service["spec"]
        service_ns = m.get("namespace", "default")
        identity = {"lb_ingress_address": "", "namespace": service_ns, "namespace_uid": names[service_ns]["metadata"]["uid"],
                    "service": m["name"], "service_type": spec["type"], "uid": m["uid"]}
        add("service_info", identity, info=identity)
        selector = {"label_" + re.sub(r"[^a-zA-Z0-9_]", "_", k): v for k, v in spec.get("selector", {}).items()}
        add("service_selector_labels", identity, info=selector)
    cluster = {"account_id": "", "cluster_name": "pilot", "kubemodel_version": "3", "provider": "custom", "provisioner_name": "", "region": "test-region", "uid": cluster_uid}
    add("cluster_info", cluster, info=cluster)
    add("cluster_info", {k: ("pilot" if k == "uid" else v) for k, v in cluster.items() if k != "cluster_name"}, 1)
    add("kubecost_cluster_management_cost", {"provisioner_name": ""}, 0)
    for name, key in (("internet_egress", "internetNetworkEgress"), ("nat_gateway_egress", "natGatewayEgress"),
                      ("nat_gateway_ingress", "natGatewayIngress"), ("region_egress", "regionNetworkEgress"), ("zone_egress", "zoneNetworkEgress")):
        add(f"kubecost_network_{name}_cost", None, float(pricing[key]))
    add("node_cpu_seconds_total", {"kubernetes_node": node_name, "mode": "", "uid": node_uid}, summary["node"]["cpu"]["usageCoreNanoSeconds"] / 1e9)
    add("node_fs_capacity_bytes", {"device": "local", "instance": node_name, "uid": node_uid}, summary["node"]["fs"]["capacityBytes"])
    network_labels = {"namespace": ns, "node_uid": node_uid, "pod": pod_name, "uid": pod_uid}
    network = summary["pods"][0]["network"]["interfaces"]
    for suffix, field in (("receive", "rxBytes"), ("transmit", "txBytes")):
        for interface in network:
            if interface["name"] != "cni0":
                add(f"container_network_{suffix}_bytes_total", network_labels, interface[field])
    add("container_memory_allocation_bytes", c, inputs["container_memory_allocation_bytes"])
    add("container_cpu_allocation", c, inputs["container_cpu_allocation_cores"])
    if price_metrics:
        labels = {"arch": "", "instance": node_name, "instance_type": "", "node": node_name,
                  "provider_id": n["provider_id"], "region": node["metadata"]["labels"]["topology.kubernetes.io/region"], "uid": node_uid}
        cpu, ram = float(pricing["CPU"]), float(pricing["RAM"])
        for name, value in (("kubecost_node_is_spot", 0), ("node_cpu_hourly_cost", cpu), ("node_ram_hourly_cost", ram),
                            ("node_gpu_count", 0), ("node_gpu_hourly_cost", 0),
                            ("node_total_hourly_cost", cpu * inputs["node_cpu_cores"] + ram * inputs["node_memory_bytes"] / 1073741824)):
            add(name, labels, value)
    return updates
