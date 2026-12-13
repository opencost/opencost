import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class NetworkInterfacesReplayTest(unittest.TestCase):
    def test_approved_two_interface_counters(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'interfaces.om'
            subprocess.run([
                sys.executable, str(HERE / 'generate_prometheus_baseline.py'), '--anchor', '2026-12-13T00:00:00Z',
                '--node-uid', 'node-uid', '--pod-uid', 'pod-uid', '--namespace-uid', 'namespace-uid',
                '--container', 'container-0', '--fixture', str(HERE / 'network-interfaces.json'), '--output', str(output),
            ], check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            for direction, values in (('receive', {'eth0': 870000000, 'eth1': 348000000}), ('transmit', {'eth0': 1740000000, 'eth1': 522000000})):
                name = f'container_network_{direction}_bytes_total'
                found = [line for line in lines if line.startswith(name + '{') and line.endswith(' 1797120000')]
                self.assertEqual(len(found), 2)
                for interface, expected in values.items():
                    sample = next(line for line in found if f'interface="{interface}"' in line)
                    self.assertIn('uid="pod-uid"', sample)
                    self.assertEqual(float(sample.rsplit(' ', 2)[1]), expected)


if __name__ == '__main__':
    unittest.main()
