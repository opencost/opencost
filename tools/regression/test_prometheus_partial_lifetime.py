import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class PrometheusPartialLifetimeTest(unittest.TestCase):
    def test_approved_partial_lifetime_limits_workload_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "partial.om"
            result = subprocess.run([
                sys.executable, str(HERE / "generate_prometheus_baseline.py"),
                "--anchor", "2026-12-13T00:00:00Z", "--node-uid", "node-uid",
                "--pod-uid", "pod-uid", "--namespace-uid", "namespace-uid", "--container", "app",
                "--fixture", str(HERE / "partial-lifetime.json"), "--output", str(output),
            ], capture_output=True, text=True, check=False)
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


if __name__ == "__main__":
    unittest.main()
