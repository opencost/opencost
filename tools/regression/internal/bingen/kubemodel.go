package bingen

import "strings"

// ValidateKubeModel checks a decoded full KubeModel against simulated cluster inputs.
func ValidateKubeModel(model, fixture, scenario Object) (err error) {
	defer guard(&err)
	inputs, expected := object("inputs", fixture["inputs"]), object("expected", fixture["expected"])
	window := at(model, "window")
	clusterUID, namespaceUID := at(scenario, "clusterUid"), at(scenario, "namespaceUid").(string)
	nodeUID, podUID, containerName := at(scenario, "nodeUid").(string), at(scenario, "podUid").(string), at(scenario, "container").(string)
	cluster, ok := model["cluster"].(Object)
	if !ok || len(cluster) == 0 {
		fail("KubeModel cluster: expected seeded cluster, got none")
	}
	for _, c := range []pair{{"uid", clusterUID}, {"provider", "Custom"}, {"region", "test-region"}, {"start", at(window, "start")}, {"end", at(window, "end")}} {
		equal("KubeModel cluster "+c.key, cluster[c.key], c.value)
	}
	namespaces, nodes, pods, containers := orEmpty(model["namespaces"]), orEmpty(model["nodes"]), orEmpty(model["pods"]), orEmpty(model["containers"])
	containerKey := podUID + "/" + containerName
	equal("KubeModel namespace keys", keys(namespaces), []string{namespaceUID})
	equal("KubeModel node keys", keys(nodes), []string{nodeUID})
	equal("KubeModel pod keys", keys(pods), []string{podUID})
	equal("KubeModel container keys", keys(containers), []string{containerKey})
	namespace, node, pod, container := object("namespace", namespaces[namespaceUID]), object("node", nodes[nodeUID]), object("pod", pods[podUID]), object("container", containers[containerKey])
	for _, c := range []struct {
		label string
		obj   Object
	}{{"namespace", namespace}, {"node", node}, {"pod", pod}, {"container", container}} {
		equal("KubeModel "+c.label+" start", c.obj["start"], window.(Object)["start"])
		equal("KubeModel "+c.label+" end", c.obj["end"], window.(Object)["end"])
	}
	nodeLabels := any(Object{})
	if v, ok := inputs["node_labels"]; ok {
		nodeLabels = v
	}
	for _, group := range []struct {
		label  string
		obj    Object
		checks []pair
	}{
		{"namespace", namespace, []pair{{"uid", namespaceUID}, {"name", "default"}, {"labels", inputs["namespace_labels"]}}},
		{"node", node, []pair{{"uid", nodeUID}, {"name", "node-000000"}, {"providerId", "pilot-provider"}, {"labels", nodeLabels}}},
		{"pod", pod, []pair{{"uid", podUID}, {"name", "pod-000000"}, {"namespaceUid", namespaceUID}, {"nodeUid", nodeUID}, {"labels", inputs["pod_labels"]}}},
		{"container", container, []pair{{"name", containerName}, {"podUid", podUID}}},
	} {
		for _, c := range group.checks {
			equal("KubeModel "+group.label+" "+c.key, group.obj[c.key], c.value)
		}
	}
	for _, field := range []string{"resourceCapacities", "resourcesAllocatable"} {
		for _, c := range []struct {
			resource, unit string
			quantity       any
		}{{"cpu", "c", inputs["node_cpu_cores"]}, {"memory", "B", inputs["node_memory_bytes"]}} {
			item := at(node, field, c.resource)
			equal("KubeModel node "+field+" "+c.resource+" unit", at(item, "unit"), c.unit)
			number("KubeModel node "+field+" "+c.resource, at(item, "values", "avg"), float("quantity", c.quantity), 0)
		}
	}
	for _, c := range []struct {
		resource, unit string
		quantity       any
	}{{"cpu", "c", inputs["container_cpu_request_cores"]}, {"memory", "B", inputs["container_memory_request_bytes"]}} {
		item := at(container, "resourceRequests", c.resource)
		equal("KubeModel container "+c.resource+" request unit", at(item, "unit"), c.unit)
		number("KubeModel container "+c.resource+" request", at(item, "values", "avg"), float("quantity", c.quantity), 0)
	}
	cpuUsage := inputs["container_cpu_usage_cores"]
	if bySource, ok := expected["cpu_usage_average"].(Object); ok {
		if v, ok := bySource[at(scenario, "source").(string)]; ok {
			cpuUsage = v
		}
	}
	for _, c := range []pair{{"cpuCoreAllocationAvg", inputs["container_cpu_allocation_cores"]}, {"cpuCoreUsageAvg", cpuUsage},
		{"ramBytesAllocationAvg", inputs["container_memory_allocation_bytes"]}, {"ramBytesUsageAvg", inputs["container_memory_usage_bytes"]}} {
		tolerance := 1e-9
		if strings.Contains(c.key, "Bytes") {
			tolerance = 0
		}
		number("KubeModel container "+c.key, at(container, c.key), float(c.key, c.value), tolerance)
	}
	return nil
}
