import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class NetworkCostReplayTest(unittest.TestCase):
    def test_approved_routes_counters_and_prices(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "network-cost.om"
            subprocess.run([
                sys.executable, str(HERE / "generate_prometheus_baseline.py"),
                "--anchor", "2026-12-13T00:00:00Z",
                "--node-uid", "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6",
                "--pod-uid", "46b8ab45-46f6-431b-8bd3-ef823620c994",
                "--namespace-uid", "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f",
                "--container", "container-0", "--fixture", str(HERE / "network-cost.json"),
                "--output", str(output),
            ], check=True)
            lines = output.read_text(encoding="utf-8").splitlines()
            counter = 'kubecost_pod_network_egress_bytes_total'
            routes = set()
            for line in lines:
                if line.startswith(counter + '{') and line.endswith(' 1797120000'):
                    self.assertIn(' 91226112000 ', line)
                    self.assertIn('pod_name="pod-000000"', line)
                    self.assertIn('same_zone="false"', line)
                    internet = re.search(r'internet="([^"]+)"', line).group(1)
                    same_region = re.search(r'same_region="([^"]+)"', line).group(1)
                    routes.add((internet, same_region))
            self.assertEqual(routes, {('false', 'true'), ('false', 'false'), ('true', 'false')})
            for destination, value in (('zone', '0.01'), ('region', '0.02'), ('internet', '0.08')):
                name = f'kubecost_network_{destination}_egress_cost'
                self.assertIn(f'{name}{{cluster_id="pilot"}} {value} 1797120000', lines)


if __name__ == '__main__':
    unittest.main()
