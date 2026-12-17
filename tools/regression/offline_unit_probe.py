#!/usr/bin/env python3
"""Run repository unit tests inside a network-disabled container from staged inputs."""

import argparse
import json
import os
import signal
import subprocess
import tempfile
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path


HERE = Path(__file__).resolve().parent
SCRIPT = r'''set -uo pipefail
SECONDS=0
mkdir -p /work /results
if ! command -v curl >/dev/null; then
  echo 'outbound network control could not run: curl is missing' > /results/network.log
  printf 'network\t1\n' >> /results/status.tsv
elif curl --noproxy '*' --connect-timeout 2 --max-time 3 -fsS http://1.1.1.1/ >/dev/null 2>&1; then
  echo 'outbound network control unexpectedly succeeded' > /results/network.log
  printf 'network\t1\n' >> /results/status.tsv
else
  echo 'outbound connection was denied' > /results/network.log
  printf 'network\t0\n' >> /results/status.tsv
fi
if ! tar -xf /tmp/source.tar -C /work; then
  printf 'extract\t1\n' >> /results/status.tsv
  exit 1
fi
cd /work
if gofmt -l . > /results/format.log 2>&1 && [ ! -s /results/format.log ]; then
  printf 'format\t0\n' >> /results/status.tsv
else
  printf 'format\t1\n' >> /results/status.tsv
fi
for entry in root:. core:core prometheus:modules/prometheus-source collector:modules/collector-source pricing-basic:modules/pricing/basic pricing-public:modules/pricing/public; do
  name=${entry%%:*}; dir=${entry#*:}
  cd "/work/$dir" || exit 1
  if go test -p 1 ./... -coverprofile="/results/$name.coverage" > "/results/$name-test.log" 2>&1; then
    printf 'test-%s\t0\n' "$name" >> /results/status.tsv
  else
    printf 'test-%s\t1\n' "$name" >> /results/status.tsv
  fi
  if go vet -p 1 ./... > "/results/$name-vet.log" 2>&1; then
    printf 'vet-%s\t0\n' "$name" >> /results/status.tsv
  else
    printf 'vet-%s\t1\n' "$name" >> /results/status.tsv
  fi
done
cd /work
if go build -p 1 -o /results/opencost ./cmd/costmodel > /results/build-agent.log 2>&1; then
  printf 'build-agent\t0\n' >> /results/status.tsv
else
  printf 'build-agent\t1\n' >> /results/status.tsv
fi
if go build -p 1 -ldflags='-X github.com/opencost/opencost/modules/collector-source/pkg/collector.regressionReplayOnly=true' -o /results/opencost-native-replay ./cmd/costmodel > /results/build-native-replay-agent.log 2>&1; then
  printf 'build-native-replay-agent\t0\n' >> /results/status.tsv
else
  printf 'build-native-replay-agent\t1\n' >> /results/status.tsv
fi
if go build -p 1 -o /results/collector-fixture ./tools/regression/cmd/collector-fixture > /results/build-collector-fixture.log 2>&1; then
  printf 'build-collector-fixture\t0\n' >> /results/status.tsv
else
  printf 'build-collector-fixture\t1\n' >> /results/status.tsv
fi
if go build -p 1 -o /results/bingen-export ./tools/regression/cmd/bingen-export > /results/build-bingen-export.log 2>&1; then
  printf 'build-bingen-export\t0\n' >> /results/status.tsv
else
  printf 'build-bingen-export\t1\n' >> /results/status.tsv
fi
if go build -p 1 -o /results/bingen-inspect ./tools/regression/cmd/bingen-inspect > /results/build-bingen-inspect.log 2>&1; then
  printf 'build-bingen-inspect\t0\n' >> /results/status.tsv
else
  printf 'build-bingen-inspect\t1\n' >> /results/status.tsv
fi
for validator in validate-baseline validate-no-workload validate-time-windows validate-world; do
  if go build -p 1 -o "/results/$validator" "./tools/regression/cmd/$validator" > "/results/build-$validator.log" 2>&1; then
    printf 'build-%s\t0\n' "$validator" >> /results/status.tsv
  else
    printf 'build-%s\t1\n' "$validator" >> /results/status.tsv
  fi
done
printf '%s\n' "$SECONDS" > /results/elapsed-seconds
if [ -r /sys/fs/cgroup/memory.peak ]; then cat /sys/fs/cgroup/memory.peak > /results/memory-peak-bytes; fi
if grep -q "$(printf '\t1')$" /results/status.tsv; then exit 1; fi
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker-host", required=True, help="dedicated Docker daemon Unix socket")
    parser.add_argument("--source-archive", type=Path, required=True, help="tar archive of the intended source tree")
    parser.add_argument("--module-cache", type=Path, required=True, help="staged Go module cache")
    parser.add_argument("--output", type=Path, required=True, help="new artifact directory")
    args = parser.parse_args()
    if not args.docker_host.startswith("unix://"):
        parser.error("docker-host must be a Unix socket URI")
    source = args.source_archive.resolve(strict=True)
    cache = args.module_cache.resolve(strict=True)
    if not source.is_file() or not cache.is_dir():
        parser.error("source archive and module cache must exist")
    args.output.mkdir(parents=True, exist_ok=False)
    output = args.output.absolute()
    try:
        image = json.loads((HERE / "versions.json").read_text(encoding="utf-8"))["images"]["go"]
        name = "opencost-unit-" + uuid.uuid4().hex[:12]
        with tempfile.TemporaryDirectory(prefix="opencost-unit-docker-") as temporary:
            env = {"PATH": os.environ.get("PATH", ""), "HOME": temporary, "DOCKER_CONFIG": temporary, "DOCKER_HOST": args.docker_host}
            def run(*command, **kwargs):
                return subprocess.run(command, env=env, check=True, **kwargs)
            def interrupted(signum, _frame):
                raise InterruptedError(f"received signal {signum}")
            previous = {sig: signal.signal(sig, interrupted) for sig in (signal.SIGTERM, signal.SIGINT)}
            created = False
            code = 1
            try:
                run("docker", "image", "inspect", image, stdout=subprocess.DEVNULL)
                run("docker", "create", "--name", name, "--network", "none", "-e", "GOTOOLCHAIN=local",
                    "-e", "GOPROXY=off", "-e", "GOSUMDB=off", "-e", "GOWORK=off", "-e", "GOFLAGS=-mod=readonly",
                    "-e", "CGO_ENABLED=0", "-e", "GOMAXPROCS=1", "-e", "GOMEMLIMIT=2500MiB",
                    "-e", "GOMODCACHE=/tmp/module-cache", image, "/bin/bash", "-c", SCRIPT, stdout=subprocess.DEVNULL)
                created = True
                run("docker", "cp", str(source), f"{name}:/tmp/source.tar")
                run("docker", "cp", str(cache), f"{name}:/tmp/module-cache")
                with (output / "container.log").open("wb") as log:
                    code = subprocess.run(("docker", "start", "-a", name), env=env, stdout=log, stderr=subprocess.STDOUT).returncode
                run("docker", "cp", f"{name}:/results/.", str(output))
            finally:
                if created:
                    cleanup = subprocess.run(("docker", "rm", "-f", name), env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
                    if cleanup.returncode:
                        raise RuntimeError("failed to remove unit test container: " + cleanup.stderr.strip())
                for sig, handler in previous.items():
                    signal.signal(sig, handler)
        statuses = []
        for line in (output / "status.tsv").read_text(encoding="utf-8").splitlines():
            name, status = line.split("\t")
            statuses.append((name, int(status)))
        expected = {"network", "format", "build-agent", "build-native-replay-agent", "build-collector-fixture", "build-bingen-export", "build-bingen-inspect", "build-validate-baseline", "build-validate-no-workload", "build-validate-time-windows", "build-validate-world"} | {f"{kind}-{module}" for module in ("root", "core", "prometheus", "collector", "pricing-basic", "pricing-public") for kind in ("test", "vet")}
        if {name for name, _ in statuses} != expected or len(statuses) != len(expected):
            raise RuntimeError("unit container did not report every required check exactly once")
        suite = ET.Element("testsuite", name="offline-unit-probe", tests=str(len(statuses)), failures=str(sum(status != 0 for _, status in statuses)))
        for name, status in statuses:
            case = ET.SubElement(suite, "testcase", name=name)
            if status:
                ET.SubElement(case, "failure", message=f"{name} failed; see its log")
        ET.ElementTree(suite).write(output / "junit.xml", encoding="utf-8", xml_declaration=True)
        if code or any(status for _, status in statuses):
            raise SystemExit("offline unit probe failed; see retained logs")
        print("All unit and vet checks passed inside a network-disabled container")

    except Exception as error:
        suite = ET.Element("testsuite", name="offline-unit-probe", tests="1", failures="1")
        case = ET.SubElement(suite, "testcase", name="probe-error")
        ET.SubElement(case, "failure", message=str(error))
        ET.ElementTree(suite).write(output / "junit.xml", encoding="utf-8", xml_declaration=True)
        raise


if __name__ == "__main__":
    main()
