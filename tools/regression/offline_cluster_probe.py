#!/usr/bin/env python3
"""Run a diagnostic cluster probe from a network-disabled controller container."""

import argparse
import json
import os
import shutil
import signal
import subprocess
import tempfile
import uuid
from pathlib import Path


HERE = Path(__file__).resolve().parent
CONTROLLER = r'''set -eu
python3 -c 'import socket; s=socket.socket(); s.settimeout(2); assert s.connect_ex(("1.1.1.1",80)) != 0; print("CONTROLLER_EGRESS_DENIED", flush=True)'
mkdir -p /repo /tmp/stage
tar -xf /tmp/source.tar -C /repo
cp /input/stage/kwokctl-linux /tmp/stage/kwokctl
cp /input/stage/kubectl-linux /tmp/stage/kubectl
cp /input/stage/kubectl-linux /tmp/stage/kubectl-linux
set --
if [ "$OMIT_CPU_USAGE" = 1 ]; then set -- "$@" --omit-cpu-usage; fi
if [ "$ZERO_COLLECTOR_CPU" = 1 ]; then set -- "$@" --zero-collector-cpu; fi
exec python3 /repo/tools/regression/probe_cluster.py --docker-host unix:///var/run/docker.sock --stage-dir /tmp/stage --linux-arch "$ARCH" --workspace "$WORKSPACE" --output "$WORKSPACE/result" --agent-binary "$WORKSPACE/agent" --anchor "$ANCHOR" --source "$SOURCE" --scenario "$SCENARIO" --collector-fixture "$WORKSPACE/collector-fixture" --run-id "$RUN_ID" --csv-labels --restart-check "$@"
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker-host", required=True)
    parser.add_argument("--daemon-socket", default="/var/run/docker.sock", help="Docker daemon's Unix socket path on its own host")
    parser.add_argument("--source-archive", type=Path, required=True)
    parser.add_argument("--agent-binary", type=Path, required=True)
    parser.add_argument("--collector-fixture", type=Path, required=True)
    parser.add_argument("--stage-dir", type=Path, required=True)
    parser.add_argument("--workspace", type=Path, required=True, help="new, Docker-visible directory")
    parser.add_argument("--linux-arch", choices=("amd64", "arm64"), required=True)
    parser.add_argument("--anchor", required=True)
    parser.add_argument("--source", choices=("prometheus", "collector"), required=True)
    parser.add_argument("--scenario", choices=("baseline", "usage-equal", "usage-above", "zero-request", "partial-lifetime", "namespace-labels", "node-labels", "missing-labels", "network-traffic", "network-reset", "network-interfaces", "network-cost", "pv-bound", "gpu-dedicated", "gpu-shared", "resolution-1m", "csv-disabled", "csv-none", "csv-all", "csv-list", "csv-label-negative", "price-double", "spot-price", "csv-provider", "csv-gpu", "collector-acquisition", "prometheus-backend-error"), default="baseline")
    parser.add_argument("--omit-cpu-usage", action="store_true")
    parser.add_argument("--zero-collector-cpu", action="store_true")
    args = parser.parse_args()
    if (args.omit_cpu_usage and args.source != "prometheus") or (args.zero_collector_cpu and args.source != "collector") or (args.omit_cpu_usage and args.zero_collector_cpu):
        parser.error("CPU controls apply only to their corresponding source")
    if not args.docker_host.startswith("unix://") or not args.daemon_socket.startswith("/"):
        parser.error("Docker sockets must be local Unix paths")
    source = args.source_archive.resolve(strict=True)
    agent = args.agent_binary.resolve(strict=True)
    fixture = args.collector_fixture.resolve(strict=True)
    stage = args.stage_dir.absolute()
    if not stage.is_dir():
        parser.error("stage-dir must exist")
    workspace = args.workspace.absolute()
    workspace.mkdir(parents=True, exist_ok=False)
    shutil.copyfile(agent, workspace / "agent")
    shutil.copyfile(fixture, workspace / "collector-fixture")
    versions = json.loads((HERE / "versions.json").read_text(encoding="utf-8"))["images"]
    token = uuid.uuid4().hex[:12]
    container, image = "opencost-controller-" + token, "opencost-controller-" + token + ":local"
    creation_attempted = False
    image_attempted = False
    with tempfile.TemporaryDirectory(prefix="opencost-controller-docker-") as temporary:
        env = {"PATH": os.environ.get("PATH", ""), "HOME": temporary, "DOCKER_CONFIG": temporary, "DOCKER_HOST": args.docker_host}
        context = Path(temporary) / "context"
        context.mkdir()
        (context / "Dockerfile").write_text(f"FROM {versions['docker_cli']} AS cli\nFROM {versions['python']}\nCOPY --from=cli /usr/local/bin/docker /usr/local/bin/docker\n", encoding="utf-8")
        def run(*command, **kwargs):
            return subprocess.run(command, env=env, check=True, **kwargs)
        def interrupted(signum, _frame):
            raise InterruptedError(f"received signal {signum}")
        previous = {sig: signal.signal(sig, interrupted) for sig in (signal.SIGTERM, signal.SIGINT)}
        try:
            image_attempted = True
            run("docker", "build", "--network", "none", "--tag", image, str(context))
            creation_attempted = True
            run("docker", "create", "--name", container, "--network", "none",
                "-v", f"{args.daemon_socket}:/var/run/docker.sock", "-v", f"{stage}:/input/stage:ro",
                "-v", f"{workspace}:{workspace}", "-e", f"WORKSPACE={workspace}", "-e", f"ARCH={args.linux_arch}",
                "-e", f"ANCHOR={args.anchor}", "-e", f"SOURCE={args.source}", "-e", f"SCENARIO={args.scenario}", "-e", f"RUN_ID={token[:8]}",
                "-e", f"OMIT_CPU_USAGE={int(args.omit_cpu_usage)}", "-e", f"ZERO_COLLECTOR_CPU={int(args.zero_collector_cpu)}", image, "/bin/sh", "-c", CONTROLLER,
                stdout=subprocess.DEVNULL)
            inspection = json.loads(run("docker", "inspect", container, capture_output=True, text=True).stdout)
            if set(inspection[0]["NetworkSettings"]["Networks"]) != {"none"}:
                raise ValueError("controller has an unexpected network")
            run("docker", "cp", str(source), f"{container}:/tmp/source.tar")
            run("docker", "start", "-a", container)
        finally:
            errors = []
            if creation_attempted:
                inspection = subprocess.run(("docker", "container", "inspect", container), env=env, capture_output=True, text=True)
                if inspection.returncode == 0:
                    subprocess.run(("docker", "stop", "--time", "60", container), env=env, capture_output=True, text=True)
                    result = subprocess.run(("docker", "rm", "-f", container), env=env, capture_output=True, text=True)
                    if result.returncode:
                        errors.append("controller container: " + result.stderr.strip())
                elif "No such" not in inspection.stderr:
                    errors.append("inspecting controller container: " + inspection.stderr.strip())
            if creation_attempted:
                cluster = "r-" + token[:8]
                remaining = subprocess.run(("docker", "ps", "-a", "--format", "{{.Names}}"), env=env, capture_output=True, text=True)
                if remaining.returncode:
                    errors.append("listing cluster containers: " + remaining.stderr.strip())
                else:
                    names = [name for name in remaining.stdout.splitlines() if name.startswith((cluster + "-", "kwok-" + cluster + "-"))]
                    for name in names:
                        logs = subprocess.run(("docker", "logs", name), env=env, capture_output=True)
                        (workspace / (name + "-recovery.log")).write_bytes(logs.stdout + logs.stderr)
                        result = subprocess.run(("docker", "rm", "-f", name), env=env, capture_output=True, text=True)
                        if result.returncode:
                            errors.append("cluster container: " + result.stderr.strip())
                for kind, name in (("network", "kwok-" + cluster), ("image", cluster + "-agent:local")):
                    inspection = subprocess.run(("docker", kind, "inspect", name), env=env, capture_output=True, text=True)
                    if inspection.returncode == 0:
                        result = subprocess.run(("docker", kind, "rm", name), env=env, capture_output=True, text=True)
                        if result.returncode:
                            errors.append(f"cluster {kind}: " + result.stderr.strip())
                    elif "no such" not in inspection.stderr.lower() and "not found" not in inspection.stderr.lower():
                        errors.append(f"inspecting cluster {kind}: " + inspection.stderr.strip())
                for temporary_workspace in workspace.glob("opencost-regression-cluster-*"):
                    if temporary_workspace.is_dir() and not temporary_workspace.is_symlink():
                        shutil.rmtree(temporary_workspace)
            if image_attempted:
                inspection = subprocess.run(("docker", "image", "inspect", image), env=env, capture_output=True, text=True)
                if inspection.returncode == 0:
                    result = subprocess.run(("docker", "image", "rm", image), env=env, capture_output=True, text=True)
                    if result.returncode:
                        errors.append("controller image: " + result.stderr.strip())
                elif "No such" not in inspection.stderr:
                    errors.append("inspecting controller image: " + inspection.stderr.strip())
            for sig, handler in previous.items():
                signal.signal(sig, handler)
            if errors:
                raise RuntimeError("cleanup failed: " + "; ".join(errors))


if __name__ == "__main__":
    main()
