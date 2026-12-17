import copy
import datetime
import json
import tempfile
import unittest
from pathlib import Path

import validate_world

HERE = Path(__file__).resolve().parent
ANCHOR = datetime.datetime(2026, 12, 17, tzinfo=datetime.timezone.utc)
# Real output of the world-lifecycle scenario against the Prometheus source.
CAPTURE = HERE / 'testdata' / 'world-lifecycle'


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
