#!/usr/bin/env python3
"""Capture a reproducible archive and hashes of the checked-out source tree."""

import argparse
import hashlib
import json
import os
import subprocess
import tarfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class DigestingReader:
    def __init__(self, file):
        self.file = file
        self.digest = hashlib.sha256()

    def read(self, size):
        data = self.file.read(size)
        self.digest.update(data)
        return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()
    if args.archive.resolve() == args.manifest.resolve():
        parser.error("archive and manifest must be different files")
    for path in (args.archive, args.manifest):
        if path.resolve().is_relative_to(ROOT):
            parser.error("snapshot artifacts must be outside the working tree")
        if path.exists():
            parser.error("snapshot artifacts must not already exist")
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    status = subprocess.check_output(["git", "status", "--porcelain=v1", "-z"], cwd=ROOT)
    paths = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"], cwd=ROOT).split(b"\0")
    names = sorted({os.fsdecode(path) for path in paths if path})
    files = []
    archive_created = False
    manifest_created = False
    try:
        with tarfile.open(args.archive, "x", format=tarfile.PAX_FORMAT) as archive:
            archive_created = True
            for name in names:
                source = ROOT / name
                if not source.exists() and not source.is_symlink():
                    continue
                if source.is_symlink():
                    target = source.resolve(strict=True)
                    if not target.is_relative_to(ROOT):
                        raise ValueError(f"source link leaves working tree: {name}")
                info = archive.gettarinfo(str(source), arcname=name)
                info.uid = info.gid = 0
                info.uname = info.gname = ""
                info.mtime = 0
                if info.isfile():
                    before = source.stat()
                    with source.open("rb") as stream:
                        reader = DigestingReader(stream)
                        archive.addfile(info, reader)
                    after = source.stat()
                    if (before.st_ino, before.st_size, before.st_mtime_ns) != (after.st_ino, after.st_size, after.st_mtime_ns):
                        raise ValueError(f"source changed while snapshotting: {name}")
                    files.append({"path": name, "sha256": reader.digest.hexdigest()})
                elif info.issym():
                    archive.addfile(info)
                    files.append({"path": name, "symlink": info.linkname})
                else:
                    raise ValueError(f"unsupported source file type: {name}")
        for entry in files:
            source = ROOT / entry["path"]
            if "sha256" in entry:
                with source.open("rb") as stream:
                    if hashlib.file_digest(stream, "sha256").hexdigest() != entry["sha256"]:
                        raise ValueError(f"source changed while snapshotting: {entry['path']}")
            elif not source.is_symlink() or os.readlink(source) != entry["symlink"]:
                raise ValueError(f"source link changed while snapshotting: {entry['path']}")
        if subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip() != head or subprocess.check_output(["git", "status", "--porcelain=v1", "-z"], cwd=ROOT) != status:
            raise ValueError("working tree changed while snapshotting")
        with args.manifest.open("x", encoding="utf-8") as manifest:
            manifest_created = True
            json.dump({"head": head, "workingTreeDirty": bool(status), "files": files}, manifest, indent=2)
            manifest.write("\n")
    except BaseException:
        if archive_created:
            args.archive.unlink(missing_ok=True)
        if manifest_created:
            args.manifest.unlink(missing_ok=True)
        raise
    print(f"Captured {len(files)} source files at {head}")


if __name__ == "__main__":
    main()
