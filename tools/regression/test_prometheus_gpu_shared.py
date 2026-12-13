import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class SharedGPUReplayTest(unittest.TestCase):
    def test_approved_shared_gpu_allocation_and_label(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'gpu.om'
            subprocess.run([
                sys.executable, str(HERE / 'generate_prometheus_baseline.py'), '--anchor', '2026-12-13T00:00:00Z',
                '--node-uid', 'node-uid', '--pod-uid', 'pod-uid', '--namespace-uid', 'namespace-uid',
                '--container', 'container-0', '--fixture', str(HERE / 'gpu-shared.json'), '--output', str(output),
            ], check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            gpu = [line for line in lines if line.startswith('container_gpu_allocation{') and line.endswith(' 1797120000')]
            request = [line for line in lines if line.startswith('kube_pod_container_resource_requests{') and 'resource="nvidia_com_gpu_shared"' in line and line.endswith(' 1797120000')]
            self.assertEqual(len(gpu), 1)
            self.assertEqual(len(request), 1)
            self.assertIn('uid="pod-uid"', gpu[0])
            self.assertIn('unit="integer"', request[0])
            self.assertEqual(float(gpu[0].rsplit(' ', 2)[1]), 0.5)
            self.assertEqual(float(request[0].rsplit(' ', 2)[1]), 1)


if __name__ == '__main__':
    unittest.main()
