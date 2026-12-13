import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class NodeLabelReplayTest(unittest.TestCase):
    def test_approved_node_labels_preserve_identity_and_day(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "node.om"
            subprocess.run([
                sys.executable, str(HERE / "generate_prometheus_baseline.py"),
                "--anchor", "2026-12-13T00:00:00Z",
                "--node-uid", "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6",
                "--pod-uid", "46b8ab45-46f6-431b-8bd3-ef823620c994",
                "--namespace-uid", "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f",
                "--container", "container-0", "--fixture", str(HERE / "node-labels.json"),
                "--output", str(output),
            ], check=True)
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


if __name__ == "__main__":
    unittest.main()
