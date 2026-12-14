"""Reject truncation and a validly encoded wrong value in persisted exports."""

import json
import subprocess
from pathlib import Path


def check_controls(decoder, kind, source, decoded, validate, rejection, output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    validate(decoded)
    data = Path(source).read_bytes()
    if len(data) < 2:
        raise ValueError(f"{kind}: original export is too short for the truncation control")
    truncated = output / "truncated"
    truncated.write_bytes(data[:len(data) // 2])
    result = subprocess.run((str(decoder), "--type", kind, "--input", str(truncated)), capture_output=True, text=True)
    if result.returncode:
        rejection_message = result.stderr
    else:
        try:
            trial = dict(decoded)
            trial[kind] = json.loads(result.stdout)
            validate(trial)
        except (ValueError, TypeError, KeyError) as error:
            rejection_message = f"decoded truncated data rejected by semantic validation: {error}\n"
        else:
            raise ValueError(f"{kind}: truncated export passed semantic validation")
    (output / "truncation.txt").write_text(rejection_message, encoding="utf-8")
    mutation = output / "mutated"
    result = subprocess.run((str(decoder), "--type", kind, "--input", str(source), "--mutate-output", str(mutation)), capture_output=True, text=True)
    if result.returncode:
        raise ValueError(f"{kind}: failed to encode mutation: {result.stderr.strip()}")
    result = subprocess.run((str(decoder), "--type", kind, "--input", str(mutation)), capture_output=True, text=True)
    if result.returncode:
        raise ValueError(f"{kind}: mutated export did not decode: {result.stderr.strip()}")
    changed = json.loads(result.stdout)
    (output / "mutated.json").write_text(json.dumps(changed, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    trial = dict(decoded)
    trial[kind] = changed
    try:
        validate(trial)
    except ValueError as error:
        if rejection not in str(error):
            raise ValueError(f"{kind}: mutation failed for an unrelated reason: {error}") from error
        (output / "mutation-rejection.txt").write_text(str(error) + "\n", encoding="utf-8")
    else:
        raise ValueError(f"{kind}: validly encoded wrong value passed validation")
    validate(decoded)
