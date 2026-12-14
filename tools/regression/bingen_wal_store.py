"""Validate all live Collector WAL files against independent scrape inputs."""

import json
import re
import subprocess
from pathlib import Path

from bingen_wal import _instant, _key, validate_update_set
from bingen_wal_expected import expected_live_updates


class IncompleteWAL(ValueError):
    pass


def validate_wal_store(directory, decoder, objects, summary, fixture, pricing, earliest, latest):
    directory = Path(directory)
    if directory.is_symlink() or not directory.is_dir():
        raise IncompleteWAL(f"WAL directory missing: {directory}")
    files = sorted(directory.iterdir())
    if not files:
        raise IncompleteWAL("no live WAL files")
    price_names = {"kubecost_node_is_spot", "node_cpu_hourly_cost", "node_gpu_count", "node_gpu_hourly_cost", "node_ram_hourly_cost", "node_total_hourly_cost"}
    required = {_key(item) for item in expected_live_updates(objects, summary, fixture, pricing)}
    seen_inodes, found, decoded = set(), set(), []
    for path in files:
        if path.is_symlink() or not path.is_file() or not re.fullmatch(r"[0-9]{14}\.bingen", path.name):
            raise ValueError(f"unexpected live WAL entry: {path.name}")
        stat = path.stat()
        inode = stat.st_dev, stat.st_ino
        if inode in seen_inodes:
            raise ValueError(f"duplicate live WAL inode: {path.name}")
        seen_inodes.add(inode)
        result = subprocess.run((str(decoder), "--type", "collector-wal", "--input", str(path)), capture_output=True, text=True)
        if result.returncode:
            raise ValueError(f"WAL decode {path.name}: {result.stderr.strip()}")
        record = json.loads(result.stdout)
        timestamp = _instant(record.get("timestamp"))
        if timestamp.strftime("%Y%m%d%H%M%S") != path.stem:
            raise ValueError(f"WAL filename/timestamp mismatch: {path.name} versus {record.get('timestamp')!r}")
        names = {item.get("name") for item in record.get("updates", []) if isinstance(item, dict)}
        present_prices = names & price_names
        if present_prices and present_prices != price_names:
            raise ValueError(f"incomplete node-price update group in {path.name}: {sorted(present_prices)}")
        expected = expected_live_updates(objects, summary, fixture, pricing, bool(present_prices))
        found |= validate_update_set(record, expected, earliest, latest, allow_partial=True)
        decoded.append((path, record, expected))
    missing = required - found
    if missing:
        raise IncompleteWAL(f"required live WAL updates missing: {sorted(missing)!r}")
    return decoded
