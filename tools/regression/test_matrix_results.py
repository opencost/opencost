import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location('regression_local', HERE / 'regression_local.py')
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class MatrixResultTest(unittest.TestCase):
    def test_approved_gate_never_passes_missing_or_failed_scenarios(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        checks = [
            {'name': 'cluster-prometheus', 'exitCode': 0},
            {'name': 'cluster-collector', 'exitCode': 1},
            {'name': 'cluster-prometheus-pv-bound', 'exitCode': 1},
        ]
        report = RUNNER.matrix_results(matrix, checks)
        results = {(row['id'], row['source']): row['status'] for row in report['results']}
        self.assertEqual(results[('baseline-node-assets', 'prometheus')], 'passed')
        self.assertEqual(results[('baseline-node-assets', 'collector')], 'failed')
        self.assertEqual(results[('storage-bound-pvc', 'prometheus')], 'failed')
        self.assertEqual(results[('storage-bound-pvc', 'collector')], 'missing')
        self.assertEqual(results[('idle-provider-identity', 'prometheus')], 'failed')
        self.assertNotIn(('gpu-shared', 'prometheus'), results)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'results.json'
            path.write_text(json.dumps(report), encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--results', str(path)], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('baseline-node-assets/collector: failed', result.stderr)
            self.assertIn('storage-bound-pvc/collector: missing', result.stderr)
            self.assertIn('gpu-shared/prometheus: not implemented', result.stderr)

    def test_ci_keeps_known_defects_visible_and_missing_checks_fatal(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        checks = [
            {'name': 'cluster-prometheus', 'exitCode': 0},
            {'name': 'cluster-collector', 'exitCode': 0, 'expectedFailures': [{'issue': 'PR #4368', 'assertion': 'allocation partition truncated'}]},
        ]
        report = RUNNER.matrix_results(matrix, checks)
        results = {(row['id'], row['source']): row['status'] for row in report['results']}
        self.assertEqual(results[('baseline-node-assets', 'prometheus')], 'passed')
        self.assertEqual(results[('baseline-node-assets', 'collector')], 'expected-failure')
        self.assertEqual(results[('storage-bound-pvc', 'collector')], 'missing')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'results.json'
            path.write_text(json.dumps(report), encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--results', str(path), '--implemented-only'], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('baseline-node-assets/collector: expected failure', result.stdout)
            self.assertIn('gpu-shared/prometheus: not implemented', result.stdout)
            self.assertIn('storage-bound-pvc/collector: missing', result.stderr)

    def test_initial_gate_rejects_a_matrix_with_no_implemented_cases(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        for case in matrix['cases']:
            case['status'] = 'unimplemented'
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / 'matrix.json').write_text(json.dumps(matrix), encoding='utf-8')
            (path / 'results.json').write_text('{"results": []}', encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--matrix', str(path / 'matrix.json'), '--results', str(path / 'results.json'), '--implemented-only'], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('no implemented source scenarios', result.stderr)

    def test_approved_gate_rejects_duplicate_check_names(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        with self.assertRaisesRegex(ValueError, 'duplicate check names'):
            RUNNER.matrix_results(matrix, [{'name': 'cluster-prometheus', 'exitCode': 0}, {'name': 'cluster-prometheus', 'exitCode': 1}])


if __name__ == '__main__':
    unittest.main()
