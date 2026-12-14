"""Typed checks for Collector UpdateSet write-ahead logs."""

import datetime
import math


def _instant(value):
    if not isinstance(value, str):
        raise ValueError(f"WAL timestamp is not a string: {value!r}")
    try:
        parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"invalid WAL timestamp: {value!r}") from error
    if parsed.tzinfo is None or parsed.utcoffset() != datetime.timedelta(0):
        raise ValueError(f"WAL timestamp is not UTC: {value!r}")
    return parsed


def _key(update):
    if not isinstance(update, dict) or not isinstance(update.get("name"), str):
        raise ValueError(f"invalid WAL update identity: {update!r}")
    labels = update.get("labels")
    if labels is not None and (not isinstance(labels, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in labels.items())):
        raise ValueError(f"invalid WAL labels for {update['name']}")
    return update["name"], tuple(sorted((labels or {}).items()))


def validate_update_set(record, expected_updates, earliest, latest, allow_partial=False):
    """Compare every update to independent Kubernetes objects and scrape inputs."""
    timestamp = _instant(record.get("timestamp"))
    if not _instant(earliest) <= timestamp <= _instant(latest):
        raise ValueError(f"WAL timestamp: expected [{earliest}, {latest}], got {record.get('timestamp')!r}")
    updates = record.get("updates")
    if not isinstance(updates, list) or not updates:
        raise ValueError("WAL updates: expected a nonempty list")
    expected, actual = {}, {}
    for label, records, target in (("expected", expected_updates, expected), ("actual", updates, actual)):
        for update in records:
            key = _key(update)
            if key in target:
                raise ValueError(f"duplicate {label} WAL update {key!r}")
            value = update.get("value")
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"invalid {label} WAL value for {key!r}: {value!r}")
            target[key] = update
    if not expected:
        raise ValueError("WAL validation requires independent expected updates")
    missing, unexpected = sorted(set(expected) - set(actual)), sorted(set(actual) - set(expected))
    if unexpected or (missing and not allow_partial):
        raise ValueError(f"WAL update identities: missing {missing!r}; unexpected or unvalidated {unexpected!r}")
    for key, observed in actual.items():
        wanted = expected[key]
        if observed.get("labels") != wanted.get("labels"):
            raise ValueError(f"WAL {key!r} labels: expected {wanted.get('labels')!r}, got {observed.get('labels')!r}")
        if not math.isclose(observed["value"], wanted["value"], rel_tol=0, abs_tol=1e-12):
            raise ValueError(f"WAL {key!r} value: expected {wanted['value']!r}, got {observed['value']!r}")
        if observed.get("additionalInfo") != wanted.get("additionalInfo"):
            raise ValueError(f"WAL {key!r} additionalInfo: expected {wanted.get('additionalInfo')!r}, got {observed.get('additionalInfo')!r}")
    return set(actual)
