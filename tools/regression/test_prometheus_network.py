import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class NetworkReplayTest(unittest.TestCase):
    def test_approved_daily_network_counters_and_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "network.om"
            subprocess.run([
                sys.executable, str(HERE / "generate_prometheus_baseline.py"),
                "--anchor", "2026-12-13T00:00:00Z",
                "--node-uid", "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6",
                "--pod-uid", "46b8ab45-46f6-431b-8bd3-ef823620c994",
                "--namespace-uid", "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f",
                "--container", "container-0", "--fixture", str(HERE / "network-traffic.json"),
                "--output", str(output),
            ], check=True)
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


if __name__ == "__main__":
    unittest.main()
