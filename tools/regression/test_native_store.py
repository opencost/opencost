import tempfile
import unittest
from pathlib import Path

from bingen_native import validate_native_store


class NativeStoreTest(unittest.TestCase):
    def test_unrecognized_native_file_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'unrecognized.bingen').write_bytes(b'not a known output')
            with self.assertRaisesRegex(ValueError, 'unexpected native KubeModel output'):
                validate_native_store(None, root, None, {}, {})

    def test_unrecognized_native_directory_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'unrecognized').mkdir()
            with self.assertRaisesRegex(ValueError, 'unexpected native KubeModel directory'):
                validate_native_store(None, root, None, {}, {})

    def test_missing_native_resolutions_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, 'missing a production resolution'):
                validate_native_store(None, Path(directory), None, {}, {})


if __name__ == '__main__':
    unittest.main()
