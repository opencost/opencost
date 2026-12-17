import copy
import datetime
import json
import tempfile
import unittest
from pathlib import Path

import validate_world
import world as worldlib

HERE = Path(__file__).resolve().parent
ANCHOR = datetime.datetime(2026, 12, 17, tzinfo=datetime.timezone.utc)
# Real output of the world-lifecycle scenario against the Prometheus source.
CAPTURE = HERE / 'testdata' / 'world-lifecycle'


class WorldTest(unittest.TestCase):
    def test_colliding_label_keys_keep_both_values_with_a_conflict_suffix(self):
        # Sanitization of 'app.kubernetes.io/name' and 'app_kubernetes_io_name' collides.
        labels = worldlib.sanitized_labels({'app.kubernetes.io/name': 'a', 'app_kubernetes_io_name': 'b'})
        self.assertEqual(labels, {'label_app_kubernetes_io_name': 'a', 'label_app_kubernetes_io_name_conflict1': 'b'})

    def test_pod_cost_is_hours_times_the_larger_of_request_and_usage_times_price(self):
        pod = {'active': [24, 12], 'cpu_request': 0.25, 'cpu_usage': 0.5, 'memory_request': 2 * 2**30, 'memory_usage': 2**30}
        cost = worldlib.pod_cost(pod, {'cpu_price': 0.04, 'memory_price': 0.01})
        self.assertAlmostEqual(cost['cpu'], 12 * 0.5 * 0.04)
        self.assertAlmostEqual(cost['ram'], 12 * 2 * 0.01)
        self.assertEqual(cost['gpu'], 0)

    def test_openmetrics_replay_has_one_sample_per_step_and_ends_with_eof(self):
        world = json.loads((CAPTURE / 'world.json').read_text(encoding='utf-8'))
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'replay.om'
            worldlib.emit_openmetrics(world, int(ANCHOR.timestamp()), output)
            lines = output.read_text(encoding='utf-8').splitlines()
        self.assertEqual(lines[-1], '# EOF')
        steady = [line for line in lines if line.startswith('container_cpu_usage_seconds_total') and 'pod="steady"' in line]
        self.assertEqual(len(steady), 24 * 12 + 1)  # both ends of the window are sampled
        reborn_uids = {pod['uid'] for pod in world['pods'] if pod['name'] == 'reborn'}
        self.assertEqual(len(reborn_uids), 2)
        for uid in reborn_uids:
            self.assertTrue(any(f'uid="{uid}"' in line for line in lines))


class ValidateWorldTest(unittest.TestCase):
    def load(self):
        world = json.loads((CAPTURE / 'world.json').read_text(encoding='utf-8'))
        fixture = json.loads((CAPTURE / 'fixture.json').read_text(encoding='utf-8'))
        return world, fixture

    def run_validate(self, mutate=None):
        world, fixture = self.load()
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)
            (target / 'primary').mkdir()
            for name in ('allocation.json', 'namespace.json'):
                data = json.loads((CAPTURE / 'primary' / name).read_text(encoding='utf-8'))
                if mutate:
                    mutate(name, data)
                (target / 'primary' / name).write_text(json.dumps(data), encoding='utf-8')
            validate_world.validate(world, fixture, target, ANCHOR, 'prometheus', lambda issue, text: None)

    def test_real_lifecycle_output_validates(self):
        self.run_validate()

    def test_a_wrong_cpu_cost_is_rejected(self):
        def mutate(name, data):
            if name == 'allocation.json':
                for row in data['data'][0].values():
                    row['cpuCost'] *= 2
                    break
        with self.assertRaises(ValueError):
            self.run_validate(mutate)

    def test_a_missing_incarnation_is_rejected(self):
        def mutate(name, data):
            if name == 'allocation.json':
                key = next(k for k in data['data'][0] if 'reborn' in k)
                del data['data'][0][key]
        with self.assertRaises(ValueError):
            self.run_validate(mutate)

    def test_an_unexpected_extra_allocation_is_rejected(self):
        def mutate(name, data):
            if name == 'allocation.json':
                row = copy.deepcopy(next(iter(data['data'][0].values())))
                row['name'] = 'default/ghost/uid/container-0'
                data['data'][0]['default/ghost/uid/container-0'] = row
        with self.assertRaises(ValueError):
            self.run_validate(mutate)


if __name__ == '__main__':
    unittest.main()
