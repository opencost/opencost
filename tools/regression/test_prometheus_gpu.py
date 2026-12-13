import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class DedicatedGPUReplayTest(unittest.TestCase):
    def test_approved_dedicated_gpu_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'gpu.om'
            subprocess.run([
                sys.executable, str(HERE / 'generate_prometheus_baseline.py'), '--anchor', '2026-12-13T00:00:00Z',
                '--node-uid', 'node-uid', '--pod-uid', 'pod-uid', '--namespace-uid', 'namespace-uid',
                '--container', 'container-0', '--fixture', str(HERE / 'gpu-dedicated.json'), '--output', str(output),
            ], check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            for name, identity, value in (
                ('node_gpu_count', 'uid="node-uid"', 1),
                ('node_gpu_hourly_cost', 'uid="node-uid"', 0.95),
                ('container_gpu_allocation', 'uid="pod-uid"', 1),
                ('DCGM_FI_PROF_GR_ENGINE_ACTIVE', 'pod_uid="pod-uid"', 0.4),
            ):
                last = [line for line in lines if line.startswith(name + '{') and line.endswith(' 1797120000')]
                self.assertEqual(len(last), 1)
                self.assertIn(identity, last[0])
                self.assertEqual(float(last[0].rsplit(' ', 2)[1]), value)
            requests = [line for line in lines if line.startswith('kube_pod_container_resource_requests{') and 'resource="nvidia_com_gpu"' in line and line.endswith(' 1797120000')]
            self.assertEqual(len(requests), 1)
            self.assertIn('unit="integer"', requests[0])
            self.assertEqual(float(requests[0].rsplit(' ', 2)[1]), 1)


if __name__ == '__main__':
    unittest.main()
