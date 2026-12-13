import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent
GENERATOR = HERE / "generate_prometheus_baseline.py"


class PrometheusBaselineTest(unittest.TestCase):
    def run_generator(self, anchor, output):
        return subprocess.run(
            [sys.executable, str(GENERATOR), "--anchor", anchor, "--node-uid", "node-uid",
             "--pod-uid", "pod-uid", "--namespace-uid", "namespace-uid", "--container", "app",
             "--output", str(output)],
            capture_output=True, text=True, check=False,
        )

    def test_approved_baseline_replays_usage_and_identity(self):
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

    def test_approved_replay_requires_utc_midnight(self):
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_generator("2026-12-13T01:00:00Z", Path(directory) / "baseline.om")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("anchor must be UTC midnight", result.stderr)


if __name__ == "__main__":
    unittest.main()
