#!/usr/bin/env python3
"""Run regression harness tests in a network-disabled staged Python container."""

import argparse
import json
import os
import signal
import subprocess
import tempfile
import uuid
from pathlib import Path


HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--docker-host', required=True)
    parser.add_argument('--source-archive', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not args.docker_host.startswith('unix://'):
        parser.error('docker-host must be a Unix socket URI')
    archive = args.source_archive.resolve(strict=True)
    if not archive.is_file():
        parser.error('source archive must be a file')
    args.output.mkdir(parents=True, exist_ok=False)
    image = json.loads((HERE / 'versions.json').read_text(encoding='utf-8'))['images']['python']
    name = 'opencost-python-unit-' + uuid.uuid4().hex[:12]
    with tempfile.TemporaryDirectory(prefix='opencost-python-docker-') as temporary:
        env = {'PATH': os.environ.get('PATH', ''), 'HOME': temporary, 'DOCKER_CONFIG': temporary, 'DOCKER_HOST': args.docker_host}
        def run(*command, **kwargs):
            return subprocess.run(command, env=env, check=True, **kwargs)
        def interrupted(signum, _frame):
            raise InterruptedError(f'received signal {signum}')
        previous = {sig: signal.signal(sig, interrupted) for sig in (signal.SIGTERM, signal.SIGINT)}
        attempted = False
        try:
            run('docker', 'image', 'inspect', image, stdout=subprocess.DEVNULL)
            attempted = True
            run('docker', 'create', '--name', name, '--network', 'none', image, '/bin/sh', '-c',
                'set -eu; mkdir /work; tar -xf /tmp/source.tar -C /work; cd /work; python -B -m unittest discover -s tools/regression -p "test_*.py"', stdout=subprocess.DEVNULL)
            networks = json.loads(run('docker', 'inspect', name, capture_output=True, text=True).stdout)[0]['NetworkSettings']['Networks']
            if set(networks) != {'none'}:
                raise ValueError('Python test container has an unexpected network')
            run('docker', 'cp', str(archive), f'{name}:/tmp/source.tar')
            with (args.output / 'python-tests.log').open('wb') as log:
                result = subprocess.run(('docker', 'start', '-a', name), env=env, stdout=log, stderr=subprocess.STDOUT)
            if result.returncode:
                raise SystemExit('Offline Python regression tests failed; see python-tests.log')
            print('Regression harness tests passed in a network-disabled container')
        finally:
            if attempted:
                inspect = subprocess.run(('docker', 'container', 'inspect', name), env=env, capture_output=True, text=True)
                if inspect.returncode == 0:
                    cleanup = subprocess.run(('docker', 'rm', '-f', name), env=env, capture_output=True, text=True)
                    if cleanup.returncode:
                        raise RuntimeError('failed to remove Python test container: ' + cleanup.stderr.strip())
                elif 'No such' not in inspect.stderr:
                    raise RuntimeError('failed to inspect Python test container: ' + inspect.stderr.strip())
            for sig, handler in previous.items():
                signal.signal(sig, handler)


if __name__ == '__main__':
    main()
