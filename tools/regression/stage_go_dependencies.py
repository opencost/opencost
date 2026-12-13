#!/usr/bin/env python3
"""Populate an isolated Go module cache for the repository's deterministic gates."""

import argparse
import os
import re
import subprocess
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
MODULES = (".", "core", "modules/prometheus-source", "modules/collector-source", "modules/pricing/basic", "modules/pricing/public")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--go", type=Path, required=True, help="path to the already-staged Go toolchain binary")
    parser.add_argument("--module-cache", type=Path, required=True)
    parser.add_argument("--linux-arch", choices=("amd64", "arm64"), required=True, help="architecture of the Linux agent container")
    parser.add_argument("--verify-offline", action="store_true", help="check an existing cache without network module access")
    args = parser.parse_args()
    go = args.go.resolve(strict=True)
    cache = args.module_cache.resolve()
    cache.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="opencost-regression-go-") as temporary:
        temporary = Path(temporary)
        environment = {
            "PATH": os.environ.get("PATH", ""),
            "HOME": str(temporary),
            "GOCACHE": str(temporary / "build-cache"),
            "GOMODCACHE": str(cache),
            "GOTOOLCHAIN": "local",
            "GOWORK": "off",
            "GOFLAGS": "-mod=readonly",
            "CGO_ENABLED": "0",
        }
        if args.verify_offline:
            environment.update(GOPROXY="off", GOSUMDB="off")
        versions = set()
        for module in MODULES:
            match = re.search(r"(?m)^go (\S+)$", (ROOT / module / "go.mod").read_text(encoding="utf-8"))
            if not match:
                raise ValueError(f"missing Go version in {module}/go.mod")
            versions.add(match.group(1))
        if len(versions) != 1:
            raise ValueError(f"module Go versions differ: {sorted(versions)}")
        expected_go = "go" + versions.pop()
        actual_go = subprocess.check_output([str(go), "env", "GOVERSION"], env=environment, text=True).strip()
        if actual_go != expected_go:
            raise ValueError(f"expected {expected_go}, got {actual_go}")
        for target in ("host", f"linux/{args.linux_arch}"):
            target_environment = environment.copy()
            if target != "host":
                target_environment.update(GOOS="linux", GOARCH=args.linux_arch)
            for module in MODULES:
                print(f"Staging Go dependencies for {module} ({target})", flush=True)
                subprocess.run([str(go), "list", "-deps", "-test", "./..."], cwd=ROOT / module, env=target_environment, stdout=subprocess.DEVNULL, check=True)
    print("Go module dependency enumeration completed; use GOPROXY=off and GOSUMDB=off for offline execution")


if __name__ == "__main__":
    main()
