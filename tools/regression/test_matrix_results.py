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
    def test_gate_never_passes_missing_or_failed_scenarios(self):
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
        self.assertEqual(results[('storage-shared-pvc', 'prometheus')], 'missing')
        self.assertEqual(results[('bingen-collector-wal', 'prometheus')], 'unsupported')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'results.json'
            path.write_text(json.dumps(report), encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--results', str(path)], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('baseline-node-assets/collector: failed', result.stderr)
            self.assertIn('storage-bound-pvc/collector: missing', result.stderr)
            self.assertIn('storage-shared-pvc/prometheus: missing', result.stderr)

    def test_ci_keeps_known_defects_visible_and_missing_checks_fatal(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        checks = [
            {'name': 'cluster-prometheus', 'exitCode': 0},
            {'name': 'cluster-collector', 'exitCode': 0, 'expectedFailures': [
                {'issue': 'issue #3630', 'assertion': 'allocation partition truncated'},
                {'issue': 'issue #4374', 'assertion': 'native CSV includes the incomplete current UTC day'},
            ]},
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
            self.assertIn('time-tenancy-colliding-clusters/collector: unsupported', result.stdout)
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

    def test_bingen_cases_remain_required_in_implemented_only_mode(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        for case in matrix['cases']:
            if case['id'] == 'bingen-allocations':
                case['status'] = 'unimplemented'
        results = [
            {'id': case['id'], 'source': owner, 'status': 'passed'}
            for case in matrix['cases'] if case['status'] == 'implemented'
            for owner in case['owners']
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / 'matrix.json').write_text(json.dumps(matrix), encoding='utf-8')
            (path / 'results.json').write_text(json.dumps({'results': results}), encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--matrix', str(path / 'matrix.json'), '--results', str(path / 'results.json'), '--implemented-only'], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('bingen-allocations/prometheus: not implemented', result.stderr)
            self.assertIn('bingen-collector-wal/prometheus: unsupported', result.stdout)

    def test_gate_rejects_a_passed_case_without_its_bingen_output(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        results = [{'id': case['id'], 'source': owner, 'status': 'passed'}
                   for case in matrix['cases'] if case['status'] == 'implemented' for owner in case['owners']]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'results.json'
            path.write_text(json.dumps({'results': results, 'bingenOutputs': []}), encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--results', str(path), '--implemented-only'], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('cluster-prometheus/native-kubemodel/prometheus: missing output', result.stderr)

    def test_gate_rejects_unsupported_output_as_passed(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        results = RUNNER.matrix_results(matrix, [])
        wal = next(row for row in results['results'] if row['id'] == 'bingen-collector-wal' and row['source'] == 'prometheus')
        wal['status'] = 'passed'
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'results.json'
            path.write_text(json.dumps(results), encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--results', str(path), '--implemented-only'], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('unsupported scenario cannot pass', result.stderr)

    def test_network_bingen_old_defect_is_not_accepted(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        report = RUNNER.matrix_results(matrix, [{
            'name': 'cluster-prometheus-network-cost', 'exitCode': 0,
            'bingenResults': [{'output': 'network-insight', 'source': 'prometheus', 'status': 'expected-failure', 'detail': 'issue #4375: bytes are GiB'}],
        }])
        self.assertEqual(report['bingenOutputs'][0]['status'], 'expected-failure')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'results.json'
            path.write_text(json.dumps(report), encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--results', str(path), '--implemented-only'], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('unrecognized Bingen expected failure', result.stderr)

    def test_gate_rejects_an_unrecognized_bingen_expected_failure(self):
        report = {'results': [], 'bingenOutputs': [{
            'check': 'cluster-prometheus', 'output': 'native-kubemodel', 'source': 'prometheus',
            'status': 'expected-failure', 'detail': 'an unrelated native export failure',
        }]}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'results.json'
            path.write_text(json.dumps(report), encoding='utf-8')
            result = subprocess.run([sys.executable, str(HERE / 'check_matrix.py'), '--results', str(path), '--implemented-only'], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('unrecognized Bingen expected failure', result.stderr)

    def test_bingen_kubemodel_requires_the_native_result(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        result = RUNNER.matrix_results(matrix, [{
            'name': 'cluster-prometheus', 'exitCode': 0,
            'bingenResults': [{'output': 'kubemodel', 'source': 'prometheus', 'status': 'passed', 'detail': 'fixture matched'}],
        }])
        cases = {(row['id'], row['source']): row['status'] for row in result['results']}
        self.assertEqual(cases[('bingen-kubemodel', 'prometheus')], 'missing')

    def test_network_bingen_junit_reports_failure_not_passed(self):
        checks = [{
            'name': 'cluster-prometheus-network-cost', 'exitCode': 0, 'elapsedSeconds': 1.2, 'log': 'cluster-prometheus-network-cost.log',
            'bingenResults': [
                {'output': 'allocation', 'source': 'prometheus', 'status': 'passed', 'detail': 'independent values checked'},
                {'output': 'network-insight', 'source': 'prometheus', 'status': 'failed', 'detail': 'wrong network bytes'},
            ],
        }]
        tree = RUNNER.build_junit(checks, [], [], ['bingen-collector-wal/prometheus'])
        root = tree.getroot()
        self.assertEqual(root.get('tests'), '4')
        self.assertEqual(root.get('skipped'), '1')
        self.assertEqual(root.get('failures'), '1')
        cases = {case.get('name'): case for case in root.findall('testcase')}
        network = cases['cluster-prometheus-network-cost: bingen-network-insight/prometheus']
        self.assertEqual(network.find('failure').get('message'), 'wrong network bytes')
        self.assertIsNone(network.find('skipped'))
        self.assertIsNone(cases['cluster-prometheus-network-cost: bingen-allocation/prometheus'].find('skipped'))
        self.assertIsNotNone(cases['unsupported: bingen-collector-wal/prometheus'].find('skipped'))

    def test_case_with_explicit_checks_needs_every_named_check(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        passed = [{'name': name, 'exitCode': 0} for name in ('cluster-collector', 'cluster-collector-negative-cpu', 'cluster-collector-restored-cpu')]
        results = {(row['id'], row['source']): row['status'] for row in RUNNER.matrix_results(matrix, passed)['results']}
        self.assertEqual(results[('baseline-cpu-ram-usage', 'collector')], 'passed')
        without_control = [check for check in passed if check['name'] != 'cluster-collector-negative-cpu']
        results = {(row['id'], row['source']): row['status'] for row in RUNNER.matrix_results(matrix, without_control)['results']}
        self.assertEqual(results[('baseline-cpu-ram-usage', 'collector')], 'missing')
        failed = [{**check, 'exitCode': 1} if check['name'].endswith('restored-cpu') else check for check in passed]
        results = {(row['id'], row['source']): row['status'] for row in RUNNER.matrix_results(matrix, failed)['results']}
        self.assertEqual(results[('baseline-cpu-ram-usage', 'collector')], 'failed')

    def test_source_without_the_capability_is_unsupported_not_passed(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        results = {(row['id'], row['source']): row['status'] for row in RUNNER.matrix_results(matrix, [])['results']}
        self.assertEqual(results[('network-cni0-exclusion', 'prometheus')], 'unsupported')
        self.assertEqual(results[('output-failure-backend-error', 'collector')], 'unsupported')
        self.assertNotIn(('network-cni0-exclusion', 'prometheus'), {key for key, status in results.items() if status == 'passed'})

    def test_gate_rejects_duplicate_check_names(self):
        matrix = json.loads((HERE / 'matrix.json').read_text(encoding='utf-8'))
        with self.assertRaisesRegex(ValueError, 'duplicate check names'):
            RUNNER.matrix_results(matrix, [{'name': 'cluster-prometheus', 'exitCode': 0}, {'name': 'cluster-prometheus', 'exitCode': 1}])


if __name__ == '__main__':
    unittest.main()
