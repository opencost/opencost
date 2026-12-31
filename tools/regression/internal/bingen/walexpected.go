package bingen

import (
	"fmt"
	"regexp"
	"strconv"
)

var (
	labelUnsafe = regexp.MustCompile(`[^a-zA-Z0-9_]`)
	quantityRe  = regexp.MustCompile(`^([0-9]+(?:\.[0-9]+)?)(m|Ki|Mi|Gi|Ti)?$`)
	suffixScale = map[string]float64{"": 1, "m": .001, "Ki": 1024, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40}
)

func kubeLabels(obj any) Object {
	out := Object{}
	metadata, _ := look(obj, "metadata").(Object)
	labels, _ := metadata["labels"].(Object)
	for key, value := range labels {
		out["label_"+labelUnsafe.ReplaceAllString(key, "_")] = value
	}
	return out
}

func quantity(value any) float64 {
	text := fmt.Sprint(value)
	match := quantityRe.FindStringSubmatch(text)
	if match == nil {
		fail("unsupported simulated resource quantity: %q", text)
	}
	base, _ := strconv.ParseFloat(match[1], 64)
	return base * suffixScale[match[2]]
}

func merged(base Object, extra Object) Object {
	out := make(Object, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// ExpectedLiveUpdates derives the live Collector update contract from simulated
// Kubernetes objects, the kubelet summary and the fixture. objects holds node, pod,
// namespaces and services; priceMetrics adds the node price group.
func ExpectedLiveUpdates(objects, summary, fixture, pricing Object, priceMetrics bool) (updates []Object, err error) {
	defer guard(&err)
	node, pod := object("node", objects["node"]), object("pod", objects["pod"])
	namespaces := at(objects, "namespaces", "items").([]any)
	services := at(objects, "services", "items").([]any)
	names := Object{}
	for _, entry := range namespaces {
		names[at(entry, "metadata", "name").(string)] = entry
	}
	nodeName, nodeUID := at(node, "metadata", "name").(string), at(node, "metadata", "uid").(string)
	podName, podUID := at(pod, "metadata", "name").(string), at(pod, "metadata", "uid").(string)
	ns := at(pod, "metadata", "namespace").(string)
	nsUID, clusterUID := at(names, ns, "metadata", "uid"), at(names, "kube-system", "metadata", "uid")
	inputs := object("inputs", fixture["inputs"])
	add := func(name string, labels Object, value float64, info Object) {
		var labelValue, infoValue any
		if labels != nil {
			labelValue = labels
		}
		if info != nil {
			infoValue = info
		}
		updates = append(updates, Object{"name": name, "labels": labelValue, "value": value, "additionalInfo": infoValue})
	}
	providerID, _ := look(orEmpty(node["spec"]), "providerID").(string)
	n := Object{"node": nodeName, "provider_id": providerID, "uid": nodeUID}
	add("node_info", n, 0, n)
	for _, c := range [][2]string{{"capacity", "node_resource_capacities"}, {"allocatable", "node_resources_allocatable"}} {
		values := at(node, "status", c[0])
		for _, r := range [][2]string{{"cpu", "core"}, {"memory", "byte"}, {"pods", "integer"}} {
			add(c[1], merged(n, Object{"resource": r[0], "unit": r[1]}), quantity(at(values, r[0])), nil)
		}
		add("kube_node_status_"+c[0]+"_cpu_cores", n, quantity(at(values, "cpu")), nil)
		add("kube_node_status_"+c[0]+"_memory_bytes", n, quantity(at(values, "memory")), nil)
	}
	add("kube_node_labels", n, 0, kubeLabels(node))
	for _, namespace := range namespaces {
		identity := Object{"namespace": at(namespace, "metadata", "name"), "uid": at(namespace, "metadata", "uid")}
		add("namespace_info", identity, 0, identity)
		add("kube_namespace_labels", identity, 0, kubeLabels(namespace))
	}
	p := Object{"instance": nodeName, "namespace": ns, "namespace_uid": nsUID, "node": nodeName, "node_uid": nodeUID, "pod": podName, "uid": podUID}
	add("pod_info", p, 0, p)
	add("kube_pod_labels", p, 0, kubeLabels(pod))
	containersSpec := at(pod, "spec", "containers").([]any)
	if len(containersSpec) != 1 {
		fail("live fixture requires exactly one container")
	}
	container := containersSpec[0]
	c := merged(p, Object{"container": at(container, "name")})
	add("kube_pod_container_status_running", c, 0, c)
	for _, r := range [][2]string{{"cpu", "core"}, {"memory", "byte"}} {
		add("kube_pod_container_resource_requests", merged(c, Object{"resource": r[0], "unit": r[1]}), quantity(at(container, "resources", "requests", r[0])), nil)
	}
	for _, service := range services {
		metadata, spec := at(service, "metadata"), at(service, "spec")
		serviceNS := "default"
		if v, ok := look(metadata, "namespace").(string); ok {
			serviceNS = v
		}
		identity := Object{"lb_ingress_address": "", "namespace": serviceNS, "namespace_uid": at(names, serviceNS, "metadata", "uid"),
			"service": at(metadata, "name"), "service_type": at(spec, "type"), "uid": at(metadata, "uid")}
		add("service_info", identity, 0, identity)
		selector := Object{}
		for k, v := range orEmpty(look(spec, "selector")) {
			selector["label_"+labelUnsafe.ReplaceAllString(k, "_")] = v
		}
		add("service_selector_labels", identity, 0, selector)
	}
	cluster := Object{"account_id": "", "cluster_name": "pilot", "kubemodel_version": "3", "provider": "custom", "provisioner_name": "", "region": "test-region", "uid": clusterUID}
	add("cluster_info", cluster, 0, cluster)
	short := Object{}
	for k, v := range cluster {
		if k != "cluster_name" {
			short[k] = v
		}
	}
	short["uid"] = "pilot"
	add("cluster_info", short, 1, nil)
	add("kubecost_cluster_management_cost", Object{"provisioner_name": ""}, 0, nil)
	for _, c := range [][2]string{{"internet_egress", "internetNetworkEgress"}, {"nat_gateway_egress", "natGatewayEgress"},
		{"nat_gateway_ingress", "natGatewayIngress"}, {"region_egress", "regionNetworkEgress"}, {"zone_egress", "zoneNetworkEgress"}} {
		add("kubecost_network_"+c[0]+"_cost", nil, priceOf(at(pricing, c[1])), nil)
	}
	add("node_cpu_seconds_total", Object{"kubernetes_node": nodeName, "mode": "", "uid": nodeUID}, numeric(at(summary, "node", "cpu", "usageCoreNanoSeconds"))/1e9, nil)
	add("node_fs_capacity_bytes", Object{"device": "local", "instance": nodeName, "uid": nodeUID}, numeric(at(summary, "node", "fs", "capacityBytes")), nil)
	networkLabels := Object{"namespace": ns, "node_uid": nodeUID, "pod": podName, "uid": podUID}
	interfaces := at(at(summary, "pods").([]any)[0], "network", "interfaces").([]any)
	for _, f := range [][2]string{{"receive", "rxBytes"}, {"transmit", "txBytes"}} {
		for _, iface := range interfaces {
			if at(iface, "name") != "cni0" {
				add("container_network_"+f[0]+"_bytes_total", networkLabels, numeric(at(iface, f[1])), nil)
			}
		}
	}
	add("container_memory_allocation_bytes", c, numeric(inputs["container_memory_allocation_bytes"]), nil)
	add("container_cpu_allocation", c, numeric(inputs["container_cpu_allocation_cores"]), nil)
	if priceMetrics {
		labels := Object{"arch": "", "instance": nodeName, "instance_type": "", "node": nodeName, "provider_id": providerID,
			"region": at(node, "metadata", "labels", "topology.kubernetes.io/region"), "uid": nodeUID}
		cpu, ram := priceOf(at(pricing, "CPU")), priceOf(at(pricing, "RAM"))
		total := cpu*numeric(inputs["node_cpu_cores"]) + ram*numeric(inputs["node_memory_bytes"])/1073741824
		for _, price := range []struct {
			name  string
			value float64
		}{{"kubecost_node_is_spot", 0}, {"node_cpu_hourly_cost", cpu}, {"node_ram_hourly_cost", ram}, {"node_gpu_count", 0}, {"node_gpu_hourly_cost", 0}, {"node_total_hourly_cost", total}} {
			add(price.name, labels, price.value, nil)
		}
	}
	return updates, nil
}

func numeric(v any) float64 {
	f, ok := v.(float64)
	if !ok {
		fail("expected a number, got %s", show(v))
	}
	return f
}

func priceOf(v any) float64 {
	if f, ok := v.(float64); ok {
		return f
	}
	f, err := strconv.ParseFloat(fmt.Sprint(v), 64)
	if err != nil {
		fail("invalid price %s", show(v))
	}
	return f
}
