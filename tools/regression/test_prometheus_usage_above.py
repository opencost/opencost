import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class PrometheusAboveUsageTest(unittest.TestCase):
    def test_approved_above_request_usage_and_allocations_are_distinct(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "above.om"
            result = subprocess.run([
                sys.executable, str(HERE / "generate_prometheus_baseline.py"),
                "--anchor", "2026-12-13T00:00:00Z", "--node-uid", "node-uid",
                "--pod-uid", "pod-uid", "--namespace-uid", "namespace-uid", "--container", "app",
                "--fixture", str(HERE / "usage-above.json"), "--output", str(output),
            ], capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = output.read_text(encoding="utf-8").splitlines()
            cpu = [line for line in lines if line.startswith("container_cpu_allocation{")]
            memory = [line for line in lines if line.startswith("container_memory_allocation_bytes{")]
            self.assertEqual(len(cpu), 291)
            self.assertEqual(len(memory), 291)
            with self.subTest(resource="cpu"):
                self.assertTrue(cpu[-1].endswith(" 1.0 1797120000"))
            with self.subTest(resource="memory"):
                self.assertTrue(memory[-1].endswith(" 2147483648 1797120000"))


if __name__ == "__main__":
    unittest.main()
