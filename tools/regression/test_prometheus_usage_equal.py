import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class PrometheusEqualUsageTest(unittest.TestCase):
    def test_approved_equal_request_usage_is_in_historical_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "equal.om"
            result = subprocess.run([
                sys.executable, str(HERE / "generate_prometheus_baseline.py"),
                "--anchor", "2026-12-13T00:00:00Z", "--node-uid", "node-uid",
                "--pod-uid", "pod-uid", "--namespace-uid", "namespace-uid", "--container", "app",
                "--fixture", str(HERE / "usage-equal.json"), "--output", str(output),
            ], capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = output.read_text(encoding="utf-8").splitlines()
            cpu = [line for line in lines if line.startswith("container_cpu_usage_seconds_total{")]
            memory = [line for line in lines if line.startswith("container_memory_working_set_bytes{")]
            self.assertEqual(len(cpu), 291)
            self.assertTrue(cpu[-1].endswith(" 43500.0 1797120000"))
            self.assertEqual(len(memory), 291)
            self.assertTrue(memory[-1].endswith(" 1073741824 1797120000"))


if __name__ == "__main__":
    unittest.main()
