import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent


class BoundVolumeReplayTest(unittest.TestCase):
    def test_approved_bound_volume_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'pv.om'
            subprocess.run([
                sys.executable, str(HERE / 'generate_prometheus_baseline.py'), '--anchor', '2026-12-13T00:00:00Z',
                '--node-uid', 'node-uid', '--pod-uid', 'pod-uid', '--namespace-uid', 'namespace-uid',
                '--pv-uid', 'pv-uid', '--pvc-uid', 'pvc-uid', '--container', 'container-0',
                '--fixture', str(HERE / 'pv-bound.json'), '--output', str(output),
            ], check=True)
            lines = output.read_text(encoding='utf-8').splitlines()
            expected = {
                'kube_persistentvolume_capacity_bytes': ('uid="pv-uid"', ' 10737418240 1797120000'),
                'pv_hourly_cost': ('volumename="pv-regression"', ' 0.01 1797120000'),
                'kube_persistentvolumeclaim_info': ('uid="pvc-uid"', ' 1 1797120000'),
                'kube_persistentvolumeclaim_resource_requests_storage_bytes': ('uid="pvc-uid"', ' 8589934592 1797120000'),
                'kubelet_volume_stats_used_bytes': ('uid="pvc-uid"', ' 3221225472 1797120000'),
                'pod_pvc_allocation': ('persistentvolumeclaim="claim-regression"', ' 10737418240 1797120000'),
            }
            for name, (identity, value) in expected.items():
                last = [line for line in lines if line.startswith(name + '{') and line.endswith(' 1797120000')]
                self.assertEqual(len(last), 1)
                self.assertIn(identity, last[0])
                self.assertTrue(last[0].endswith(value))


if __name__ == '__main__':
    unittest.main()
