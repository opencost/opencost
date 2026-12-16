import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent
GENERATOR = HERE / "generate_prometheus_baseline.py"


class PrometheusScenarioTest(unittest.TestCase):
    def test_scenarios(self):
        scenarios = (
            ("test_prometheus_allocations", self.check_request_and_usage_scenarios),
            ("test_prometheus_baseline", self.check_baseline_replays_usage_and_identity),
            ("test_prometheus_baseline", self.check_replay_requires_utc_midnight),
            ("test_prometheus_baseline", self.check_full_model_identities),
            ("test_prometheus_baseline", self.check_replay_remains_discoverable_during_anchor_day),
            ("test_prometheus_gpu", self.check_dedicated_gpu_samples),
            ("test_prometheus_gpu_shared", self.check_shared_gpu_allocation_and_label),
            ("test_prometheus_namespace_labels", self.check_namespace_labels_preserve_identity_and_day),
            ("test_prometheus_network", self.check_daily_network_counters_and_identity),
            ("test_prometheus_network_cost", self.check_routes_counters_and_prices),
            ("test_prometheus_network_interfaces", self.check_two_interface_counters),
            ("test_prometheus_network_reset", self.check_midday_counter_reset),
            ("test_prometheus_node_labels", self.check_node_labels_preserve_identity_and_day),
            ("test_prometheus_partial_lifetime", self.check_partial_lifetime_limits_workload_samples),
            ("test_prometheus_pv", self.check_bound_volume_samples),
            ("test_prometheus_resolution", self.check_one_minute_cadence),
            ("test_prometheus_no_workload", self.check_absent_and_pending_pod_replay_no_workload),
            ("test_prometheus_missing_request", self.check_missing_request_drops_request_series),
        )
        for name, check in scenarios:
            with self.subTest(scenario=name):
                check()

    def check_replay_remains_discoverable_during_anchor_day(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "replay.om"
            self.generate(output=str(output), check=True)
            samples = [line for line in output.read_text(encoding="utf-8").splitlines() if line.startswith('up{job="fixture"}')]
            timestamps = {int(line.rsplit(" ", 1)[1]) for line in samples}
            self.assertEqual(max(timestamps), 1797206400)
            self.assertTrue({1797120000, 1797130800, 1797206100}.issubset(timestamps))

    def check_request_and_usage_scenarios(self):
        scenarios = (
            ("usage-equal.json", "container_cpu_usage_seconds_total", "43500.0", "container_memory_working_set_bytes", "1073741824", False),
            ("usage-above.json", "container_cpu_allocation", "1.0", "container_memory_allocation_bytes", "2147483648", False),
            ("zero-request.json", "container_cpu_allocation", "0.25", "container_memory_allocation_bytes", "805306368", True),
        )
        for fixture, cpu_metric, cpu_value, memory_metric, memory_value, zero_requests in scenarios:
            with self.subTest(fixture=fixture), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "replay.om"
                result = self.generate(output=str(output), container='app', fixture=str(HERE / fixture), capture_output=True, text=True, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                lines = output.read_text(encoding="utf-8").splitlines()
                for name, expected in ((cpu_metric, cpu_value), (memory_metric, memory_value)):
                    samples = [line for line in lines if line.startswith(name + "{")]
                    self.assertEqual(len(samples), 291)
                    self.assertTrue(samples[-1].endswith(f" {expected} 1797120000"))
                if zero_requests:
                    requests = [line for line in lines if line.startswith("kube_pod_container_resource_requests{")]
                    self.assertEqual(len(requests), 582)
                    self.assertTrue(all(line.rsplit(" ", 2)[1] == "0" for line in requests))

    def generate(self, output, fixture=None, anchor="2026-12-13T00:00:00Z", node_uid="node-uid", pod_uid="pod-uid", namespace_uid="namespace-uid", container="container-0", pv_uid=None, pvc_uid=None, cluster_uid=None, **kwargs):
        command = [sys.executable, str(GENERATOR), "--anchor", anchor, "--node-uid", node_uid,
                   "--pod-uid", pod_uid, "--namespace-uid", namespace_uid, "--container", container,
                   "--output", str(output)]
        for flag, value in (("--fixture", fixture), ("--pv-uid", pv_uid), ("--pvc-uid", pvc_uid), ("--cluster-uid", cluster_uid)):
            if value is not None:
                command.extend((flag, str(value)))
        return subprocess.run(command, **kwargs)

    def run_generator(self, anchor, output):
        return self.generate(output=str(output), anchor=anchor, container='app', capture_output=True, text=True, check=False)

    def check_baseline_replays_usage_and_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "baseline.om"
            result = self.run_generator("2026-12-13T00:00:00Z", output)
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = output.read_text().splitlines()
            counters = [line for line in lines if line.startswith("container_cpu_usage_seconds_total{")]
            self.assertEqual(len(counters), 291)
            self.assertIn('pod="pod-000000"', counters[0])
            self.assertIn('uid="pod-uid"', counters[0])
            self.assertTrue(counters[0].endswith(" 0.0 1797033000"))
            self.assertTrue(counters[-1].endswith(" 21750.0 1797120000"))
            labels = [line for line in lines if line.startswith("kube_pod_labels{")]
            self.assertEqual(len(labels), 291)
            expected = json.loads((HERE / "baseline.json").read_text())["inputs"]["pod_labels"]
            for key, value in expected.items():
                self.assertIn(f'label_{key}={json.dumps(value)}', labels[0])
            self.assertIn('uid="pod-uid"', labels[0])
            self.assertEqual(lines[-1], "# EOF")

    def check_full_model_identities(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "model.om"
            cluster = "f0a7d654-283e-4478-b1fd-abf4ccf186d0"
            self.generate(output=str(output), cluster_uid=cluster, check=True)
            lines = output.read_text(encoding="utf-8").splitlines()
            for metric, identity in (("cluster_info", cluster), ("namespace_info", "namespace-uid"), ("node_info", "node-uid")):
                samples = [line for line in lines if line.startswith(metric + "{")]
                self.assertEqual(len(samples), 291)
                self.assertIn(f'uid="{identity}"', samples[0])
            cluster_lines = [line for line in lines if line.startswith("cluster_info{")]
            self.assertIn('kubemodel_version="3"', cluster_lines[0])
            self.assertTrue(any(line.startswith('kube_node_status_capacity{') and 'resource="cpu"' in line and ' 2 ' in line for line in lines))

    def check_replay_requires_utc_midnight(self):
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_generator("2026-12-13T01:00:00Z", Path(directory) / "baseline.om")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("anchor must be UTC midnight", result.stderr)

    def replay_lines(self, fixture):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'replay.om'
            self.generate(output=str(output), fixture=str(HERE / fixture), check=True)
            return output.read_text(encoding='utf-8').splitlines()

    def check_absent_and_pending_pod_replay_no_workload(self):
        workload = ('container_cpu_allocation{', 'container_memory_allocation_bytes{', 'kube_pod_container_resource_requests{', 'container_memory_working_set_bytes{', 'pod_info{', 'kube_pod_labels{')
        for fixture, labels in (('empty-input.json', 0), ('pending-pod.json', 1)):
            with self.subTest(fixture=fixture):
                lines = self.replay_lines(fixture)
                for prefix in workload:
                    found = [line for line in lines if line.startswith(prefix)]
                    self.assertEqual(bool(found), bool(labels) and prefix == 'kube_pod_labels{', prefix)
                self.assertTrue([line for line in lines if line.startswith('kube_node_status_capacity_cpu_cores{')])
                if labels:
                    self.assertTrue(all('node=' not in line for line in lines if line.startswith('kube_pod_labels{')))

    def check_missing_request_drops_request_series(self):
        lines = self.replay_lines('missing-request.json')
        self.assertEqual([line for line in lines if line.startswith('kube_pod_container_resource_requests{')], [])
        self.assertTrue([line for line in lines if line.startswith('container_cpu_allocation{')])
        zero = self.replay_lines('zero-request.json')
        self.assertTrue([line for line in zero if line.startswith('kube_pod_container_resource_requests{')])

    def check_dedicated_gpu_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'gpu.om'
            self.generate(output=str(output), fixture=str(HERE / 'gpu-dedicated.json'), check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            for name, identity, value in (
                ('node_gpu_count', 'uid="node-uid"', 1),
                ('node_gpu_hourly_cost', 'uid="node-uid"', 0.95),
                ('container_gpu_allocation', 'uid="pod-uid"', 1),
                ('DCGM_FI_PROF_GR_ENGINE_ACTIVE', 'pod_uid="pod-uid"', 0.4),
            ):
                last = [line for line in lines if line.startswith(name + '{') and line.endswith(' 1797120000')]
                self.assertEqual(len(last), 1)
                self.assertIn(identity, last[0])
                self.assertEqual(float(last[0].rsplit(' ', 2)[1]), value)
            requests = [line for line in lines if line.startswith('kube_pod_container_resource_requests{') and 'resource="nvidia_com_gpu"' in line and line.endswith(' 1797120000')]
            self.assertEqual(len(requests), 1)
            self.assertIn('unit="integer"', requests[0])
            self.assertEqual(float(requests[0].rsplit(' ', 2)[1]), 1)

    def check_shared_gpu_allocation_and_label(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'gpu.om'
            self.generate(output=str(output), fixture=str(HERE / 'gpu-shared.json'), check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            gpu = [line for line in lines if line.startswith('container_gpu_allocation{') and line.endswith(' 1797120000')]
            request = [line for line in lines if line.startswith('kube_pod_container_resource_requests{') and 'resource="nvidia_com_gpu_shared"' in line and line.endswith(' 1797120000')]
            self.assertEqual(len(gpu), 1)
            self.assertEqual(len(request), 1)
            self.assertIn('uid="pod-uid"', gpu[0])
            self.assertIn('unit="integer"', request[0])
            self.assertEqual(float(gpu[0].rsplit(' ', 2)[1]), 0.5)
            self.assertEqual(float(request[0].rsplit(' ', 2)[1]), 1)

    def check_namespace_labels_preserve_identity_and_day(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "namespace.om"
            self.generate(output=str(output), node_uid='0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6', pod_uid='46b8ab45-46f6-431b-8bd3-ef823620c994', namespace_uid='e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f', fixture=str(HERE / 'namespace-labels.json'), check=True)
            samples = []
            for line in output.read_text(encoding="utf-8").splitlines():
                if line.startswith("kube_namespace_labels{"):
                    match = re.fullmatch(r"kube_namespace_labels\{(.*)\} ([^ ]+) ([0-9]+)", line)
                    self.assertIsNotNone(match)
                    labels = {key: json.loads(value) for key, value in re.findall(r'(\w+)=("(?:[^"\\]|\\.)*")', match.group(1))}
                    samples.append((labels, float(match.group(2)), int(match.group(3))))
            self.assertEqual(len(samples), 291)
            for labels, value, _ in (samples[0], samples[-1]):
                self.assertEqual(labels, {"cluster_id": "pilot", "namespace": "default", "uid": "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f", "label_team": "platform", "label_cost_center": "engineering"})
                self.assertEqual(value, 1)
            self.assertEqual(samples[0][2], 1797033000)
            self.assertEqual(samples[-1][2], 1797120000)

    def check_daily_network_counters_and_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "network.om"
            self.generate(output=str(output), node_uid='0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6', pod_uid='46b8ab45-46f6-431b-8bd3-ef823620c994', namespace_uid='e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f', fixture=str(HERE / 'network-traffic.json'), check=True)
            lines = output.read_text(encoding="utf-8").splitlines()
            for direction, final in (("receive", 870000000), ("transmit", 1740000000)):
                name = f"container_network_{direction}_bytes_total"
                samples = [line for line in lines if line.startswith(name + "{")]
                self.assertEqual(len(samples), 291)
                for sample, expected, timestamp in ((samples[0], 0, 1797033000), (samples[-1], final, 1797120000)):
                    match = re.fullmatch(rf'{name}\{{(.*)\}} ([^ ]+) ([0-9]+)', sample)
                    self.assertIsNotNone(match)
                    self.assertIn('uid="46b8ab45-46f6-431b-8bd3-ef823620c994"', match.group(1))
                    self.assertIn('interface="eth0"', match.group(1))
                    self.assertEqual(float(match.group(2)), expected)
                    self.assertEqual(int(match.group(3)), timestamp)

    def check_routes_counters_and_prices(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "network-cost.om"
            self.generate(output=str(output), node_uid='0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6', pod_uid='46b8ab45-46f6-431b-8bd3-ef823620c994', namespace_uid='e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f', fixture=str(HERE / 'network-cost.json'), check=True)
            lines = output.read_text(encoding="utf-8").splitlines()
            for direction, value in (('egress', 91226112000), ('ingress', 45613056000)):
                counter = f'kubecost_pod_network_{direction}_bytes_total'
                routes = set()
                for line in lines:
                    if line.startswith(counter + '{') and line.endswith(' 1797120000'):
                        self.assertIn(f' {value} ', line)
                        self.assertIn('pod_name="pod-000000"', line)
                        self.assertIn('service="external-api"', line)
                        self.assertIn('same_zone="false"', line)
                        internet = re.search(r'internet="([^"]+)"', line).group(1)
                        same_region = re.search(r'same_region="([^"]+)"', line).group(1)
                        routes.add((internet, same_region))
                self.assertEqual(routes, {('false', 'true'), ('false', 'false'), ('true', 'false')})
            for destination, value in (('zone', '0.01'), ('region', '0.02'), ('internet', '0.08')):
                name = f'kubecost_network_{destination}_egress_cost'
                self.assertIn(f'{name}{{cluster_id="pilot"}} {value} 1797120000', lines)

    def check_two_interface_counters(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'interfaces.om'
            self.generate(output=str(output), fixture=str(HERE / 'network-interfaces.json'), check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            for direction, values in (('receive', {'eth0': 870000000, 'eth1': 348000000}), ('transmit', {'eth0': 1740000000, 'eth1': 522000000})):
                name = f'container_network_{direction}_bytes_total'
                found = [line for line in lines if line.startswith(name + '{') and line.endswith(' 1797120000')]
                self.assertEqual(len(found), 2)
                for interface, expected in values.items():
                    sample = next(line for line in found if f'interface="{interface}"' in line)
                    self.assertIn('uid="pod-uid"', sample)
                    self.assertEqual(float(sample.rsplit(' ', 2)[1]), expected)

    def check_midday_counter_reset(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'reset.om'
            self.generate(output=str(output), fixture=str(HERE / 'network-reset.json'), check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            for direction, before, after in (('receive', 435000000, 3000000), ('transmit', 870000000, 6000000)):
                name = f'container_network_{direction}_bytes_total'
                for timestamp, expected in ((1797076500, before), (1797076800, 0), (1797077100, after)):
                    found = [line for line in lines if line.startswith(name + '{') and line.endswith(f' {timestamp}')]
                    self.assertEqual(len(found), 1)
                    self.assertEqual(float(found[0].rsplit(' ', 2)[1]), expected)

    def check_node_labels_preserve_identity_and_day(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "node.om"
            self.generate(output=str(output), node_uid='0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6', pod_uid='46b8ab45-46f6-431b-8bd3-ef823620c994', namespace_uid='e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f', fixture=str(HERE / 'node-labels.json'), check=True)
            samples = []
            for line in output.read_text(encoding="utf-8").splitlines():
                if line.startswith("kube_node_labels{"):
                    match = re.fullmatch(r"kube_node_labels\{(.*)\} ([^ ]+) ([0-9]+)", line)
                    self.assertIsNotNone(match)
                    labels = {key: json.loads(value) for key, value in re.findall(r'(\w+)=("(?:[^"\\]|\\.)*")', match.group(1))}
                    samples.append((labels, float(match.group(2)), int(match.group(3))))
            self.assertEqual(len(samples), 291)
            for labels, value, _ in (samples[0], samples[-1]):
                self.assertEqual(labels, {"cluster_id": "pilot", "node": "node-000000", "uid": "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6", "provider_id": "pilot-provider", "instance_type": "simulated", "label_team": "core-infrastructure", "label_cost_center": "operations", "label_nodepool": "batch"})
                self.assertEqual(value, 1)
            self.assertEqual(samples[0][2], 1797033000)
            self.assertEqual(samples[-1][2], 1797120000)

    def check_partial_lifetime_limits_workload_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "partial.om"
            result = self.generate(output=str(output), container='app', fixture=str(HERE / 'partial-lifetime.json'), capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = output.read_text(encoding="utf-8").splitlines()
            for name in ("kube_pod_container_status_running", "container_cpu_usage_seconds_total", "container_memory_allocation_bytes"):
                with self.subTest(metric=name):
                    samples = [line for line in lines if line.startswith(name + "{")]
                    self.assertEqual(len(samples), 145)
                    self.assertEqual(samples[0].rsplit(" ", 1)[1], "1797055200")
                    self.assertEqual(samples[-1].rsplit(" ", 1)[1], "1797098400")
            node = [line for line in lines if line.startswith("kube_node_status_capacity_cpu_cores{")]
            self.assertEqual(len(node), 291)

    def check_bound_volume_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'pv.om'
            self.generate(output=str(output), pv_uid='pv-uid', pvc_uid='pvc-uid', fixture=str(HERE / 'pv-bound.json'), check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            expected = {
                'kube_persistentvolume_capacity_bytes': ('uid="pv-uid"', ' 10737418240 1797120000'),
                'pv_hourly_cost': ('volumename="pv-regression"', ' 0.01 1797120000'),
                'kube_persistentvolumeclaim_info': ('uid="pvc-uid"', ' 1 1797120000'),
                'kube_persistentvolumeclaim_resource_requests_storage_bytes': ('uid="pvc-uid"', ' 8589934592 1797120000'),
                'kubelet_volume_stats_used_bytes': ('uid="pvc-uid"', ' 3221225472 1797120000'),
                'pod_pvc_allocation': ('persistentvolumeclaim="claim-regression"', ' 10737418240 1797120000'),
            }
            for name, (identity, value) in expected.items():
                last = [line for line in lines if line.startswith(name + '{') and line.endswith(' 1797120000')]
                self.assertEqual(len(last), 1)
                self.assertIn(identity, last[0])
                self.assertTrue(last[0].endswith(value))

    def check_one_minute_cadence(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'resolution.om'
            self.generate(output=str(output), fixture=str(HERE / 'resolution-1m.json'), check=True)
            samples = [line for line in output.read_text(encoding='utf-8').splitlines() if line.startswith('container_cpu_usage_seconds_total{')]
            self.assertEqual(len(samples), 1451)
            self.assertEqual(int(samples[0].rsplit(' ', 1)[1]), 1797033000)
            self.assertEqual(int(samples[-1].rsplit(' ', 1)[1]), 1797120000)
            self.assertTrue(all(int(b.rsplit(' ', 1)[1]) - int(a.rsplit(' ', 1)[1]) == 60 for a, b in zip(samples, samples[1:])))
