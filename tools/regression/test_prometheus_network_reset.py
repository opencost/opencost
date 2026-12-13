import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class NetworkResetReplayTest(unittest.TestCase):
    def test_approved_midday_counter_reset(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'reset.om'
            subprocess.run([
                sys.executable, str(HERE / 'generate_prometheus_baseline.py'), '--anchor', '2026-12-13T00:00:00Z',
                '--node-uid', 'node-uid', '--pod-uid', 'pod-uid', '--namespace-uid', 'namespace-uid',
                '--container', 'container-0', '--fixture', str(HERE / 'network-reset.json'), '--output', str(output),
            ], check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            for direction, before, after in (('receive', 435000000, 3000000), ('transmit', 870000000, 6000000)):
                name = f'container_network_{direction}_bytes_total'
                for timestamp, expected in ((1797076500, before), (1797076800, 0), (1797077100, after)):
                    found = [line for line in lines if line.startswith(name + '{') and line.endswith(f' {timestamp}')]
                    self.assertEqual(len(found), 1)
                    self.assertEqual(float(found[0].rsplit(' ', 2)[1]), expected)


if __name__ == '__main__':
    unittest.main()
