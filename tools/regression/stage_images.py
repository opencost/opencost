#!/usr/bin/env python3
"""Stage pinned images and kwokctl without using registry credentials."""

import argparse
import hashlib
import json
import os
import platform
import subprocess
import tempfile
import urllib.request
from pathlib import Path


def download_verified(url, destination, checksum):
    digest = hashlib.sha256()
    with urllib.request.urlopen(url, timeout=120) as response, destination.open("wb") as output:
        while chunk := response.read(1024 * 1024):
            output.write(chunk)
            digest.update(chunk)
    if digest.hexdigest() != checksum:
        raise ValueError(f"download did not match the pinned SHA-256: {url}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--docker-host", required=True, help="task-owned Docker daemon socket URI")
    parser.add_argument("--output", type=Path, required=True, help="directory for the verified client binaries")
    parser.add_argument("--linux-arch", choices=("amd64", "arm64"), help="architecture of containers (defaults to host architecture)")
    args = parser.parse_args()
    if not args.docker_host.startswith("unix://"):
        parser.error("docker-host must be a local Unix socket URI")
    machine = {"aarch64": "arm64", "arm64": "arm64", "x86_64": "amd64", "amd64": "amd64"}.get(platform.machine().lower())
    target = f"{platform.system().lower()}-{machine}"
    versions = json.loads(Path(__file__).with_name("versions.json").read_text(encoding="utf-8"))
    checksum = versions["kwokctl"]["sha256"].get(target)
    if checksum is None:
        parser.error(f"unsupported kwokctl platform: {target}")
    version = versions["kwokctl"]["version"]
    url = f"https://github.com/kubernetes-sigs/kwok/releases/download/{version}/kwokctl-{target}"
    kube_version = versions["kubectl"]["version"]
    kube_checksum = versions["kubectl"]["sha256"][target]
    kube_url = f"https://dl.k8s.io/release/{kube_version}/bin/{target.replace('-', '/')}/kubectl"
    linux_arch = args.linux_arch or machine
    linux_checksum = versions["kubectl"]["sha256"][f"linux-{linux_arch}"]
    linux_url = f"https://dl.k8s.io/release/{kube_version}/bin/linux/{linux_arch}/kubectl"
    linux_kwok_checksum = versions["kwokctl"]["sha256"][f"linux-{linux_arch}"]
    linux_kwok_url = f"https://github.com/kubernetes-sigs/kwok/releases/download/{version}/kwokctl-linux-{linux_arch}"
    args.output.mkdir(parents=True, exist_ok=True)
    destinations = [args.output / "kwokctl", args.output / "kubectl", args.output / "kubectl-linux", args.output / "kwokctl-linux"]
    for destination in destinations:
        if destination.exists():
            raise FileExistsError(f"refusing to overwrite {destination}")
    with tempfile.TemporaryDirectory(prefix="opencost-regression-stage-") as temporary:
        temporary = Path(temporary)
        downloads = [temporary / "kwokctl", temporary / "kubectl", temporary / "kubectl-linux", temporary / "kwokctl-linux"]
        download_verified(url, downloads[0], checksum)
        download_verified(kube_url, downloads[1], kube_checksum)
        download_verified(linux_url, downloads[2], linux_checksum)
        download_verified(linux_kwok_url, downloads[3], linux_kwok_checksum)
        docker_config = temporary / "docker-config"
        docker_config.mkdir()
        environment = {"PATH": os.environ.get("PATH", ""), "HOME": str(temporary), "DOCKER_CONFIG": str(docker_config), "DOCKER_HOST": args.docker_host}
        for image in versions["images"].values():
            subprocess.run(["docker", "pull", image], env=environment, check=True)
        created = []
        try:
            for download, destination in zip(downloads, destinations):
                with destination.open("xb") as output:
                    created.append(destination)
                    output.write(download.read_bytes())
                destination.chmod(0o755)
        except OSError:
            for destination in created:
                destination.unlink(missing_ok=True)
            raise
    print("Pinned images and host/Linux kwokctl and kubectl binaries staged; Go dependency staging remains separate")


if __name__ == "__main__":
    main()
