import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class ResolutionReplayTest(unittest.TestCase):
    def test_approved_one_minute_cadence(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'resolution.om'
            subprocess.run([
                sys.executable, str(HERE / 'generate_prometheus_baseline.py'), '--anchor', '2026-12-13T00:00:00Z',
                '--node-uid', 'node-uid', '--pod-uid', 'pod-uid', '--namespace-uid', 'namespace-uid',
                '--container', 'container-0', '--fixture', str(HERE / 'resolution-1m.json'), '--output', str(output),
            ], check=True)
            samples = [line for line in output.read_text(encoding='utf-8').splitlines() if line.startswith('container_cpu_usage_seconds_total{')]
            self.assertEqual(len(samples), 1451)
            self.assertEqual(int(samples[0].rsplit(' ', 1)[1]), 1797033000)
            self.assertEqual(int(samples[-1].rsplit(' ', 1)[1]), 1797120000)
            self.assertTrue(all(int(b.rsplit(' ', 1)[1]) - int(a.rsplit(' ', 1)[1]) == 60 for a, b in zip(samples, samples[1:])))


if __name__ == '__main__':
    unittest.main()
