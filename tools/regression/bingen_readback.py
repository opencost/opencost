"""Read the four completed-day compute exports without treating decoding as validation."""

import datetime
import json
import os
import subprocess
from pathlib import Path


def read_compute_store(store, decoder, anchor, cluster_uid, output):
    end = datetime.datetime.fromisoformat(anchor.replace("Z", "+00:00"))
    if end.utcoffset() != datetime.timedelta(0) or end.time() != datetime.time():
        raise ValueError(f"expected UTC midnight anchor, got {anchor!r}")
    if not cluster_uid or "/" in cluster_uid or cluster_uid in (".", ".."):
        raise ValueError(f"invalid cluster UID {cluster_uid!r}")
    start = end - datetime.timedelta(days=1)
    epoch_range = f"{int(start.timestamp())}-{int(end.timestamp())}"
    expected = {
        Path("federated/pilot/etl/bingen/allocations/1d") / epoch_range: "allocation",
        Path("federated/pilot/etl/bingen/assets/1d") / epoch_range: "asset",
        Path("federated/pilot/etl/bingen/networkinsights/1d") / epoch_range: "network-insight",
        Path("Opencost") / cluster_uid / "kubemodel/1d" / start.strftime("%Y/%m/%d/%Y%m%d%H%M%S"): "kubemodel",
    }
    store = Path(store)
    if store.is_symlink() or not store.is_dir():
        raise ValueError(f"expected isolated export directory, got {store}")
    found = set()
    inodes = set()
    expected_dirs = {parent for path in expected for parent in path.parents if parent != Path(".")}
    def walk_error(error):
        raise error
    for root, dirs, files in os.walk(store, followlinks=False, onerror=walk_error):
        base = Path(root)
        for name in dirs:
            path = base / name
            rel = path.relative_to(store)
            if path.is_symlink() or rel not in expected_dirs:
                raise ValueError(f"unexpected export directory: {rel}")
        for name in files:
            path = base / name
            rel = path.relative_to(store)
            if path.is_symlink() or not path.is_file() or rel not in expected:
                raise ValueError(f"unexpected export file: {rel}")
            stat = path.stat()
            identity = (stat.st_dev, stat.st_ino)
            if rel in found or identity in inodes:
                raise ValueError(f"duplicate export: {rel}")
            found.add(rel)
            inodes.add(identity)
    missing = set(expected) - found
    if missing:
        raise ValueError(f"missing exports: {', '.join(map(str, sorted(missing)))}")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    decoded = {}
    expected_window = {"start": start.strftime("%Y-%m-%dT%H:%M:%SZ"), "end": end.strftime("%Y-%m-%dT%H:%M:%SZ")}
    for path, kind in expected.items():
        result = subprocess.run((str(decoder), "--type", kind, "--input", str(store / path)), capture_output=True, text=True)
        if result.returncode:
            raise ValueError(f"{kind} decode failed for {path}: {result.stderr.strip()}")
        try:
            data = json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise ValueError(f"{kind} decoded JSON is invalid: {error}") from error
        (output / f"{kind}.json").write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        if data.get("window") != expected_window:
            raise ValueError(f"{kind} window: expected {expected_window}, got {data.get('window')}")
        decoded[kind] = data
    return decoded
