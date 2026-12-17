import json
import tempfile
import unittest
from pathlib import Path

import bingen_native
import validate_baseline
import validate_time_windows

HERE = Path(__file__).resolve().parent
# The partition and accumulation shapes below were observed from a Collector run replaying baseline.json:
# issue #3630 returns one hour of each half-day partition and two hours of cost for the day.
EXPECTED = json.loads((HERE / "baseline.json").read_text(encoding="utf-8"))["expected"]


def allocation(end, cpu, ram):
    return {"default": {"start": "2026-12-15T00:00:00Z", "end": end, "cpuCost": cpu, "ramCost": ram, "networkCost": 0, "pvCost": 0, "gpuCost": 0}}


class TruncationSignatureTest(unittest.TestCase):
    def test_exact_collector_truncation_is_the_known_defect(self):
        part = allocation("2026-12-15T01:00:00Z", 0.01581, 0.00424)
        self.assertTrue(validate_baseline.truncated_to(part, "2026-12-15T00:00:00Z", 1, validate_baseline.Decimal(1) / 24, "allocation", EXPECTED))

    def test_wrong_interval_or_cost_is_not_the_known_defect(self):
        share = validate_baseline.Decimal(1) / 24
        for part in (allocation("2026-12-15T02:00:00Z", 0.01581, 0.00424), allocation("2026-12-15T01:00:00Z", 0.0, 0.00424)):
            with self.subTest(part=part):
                self.assertFalse(validate_baseline.truncated_to(part, "2026-12-15T00:00:00Z", 1, share, "allocation", EXPECTED))


class NativeTargetHourTest(unittest.TestCase):
    def test_target_leaves_setup_time_and_stays_inside_the_replayed_day(self):
        utc = bingen_native.datetime.timezone.utc
        datetime = bingen_native.datetime.datetime
        for now, want in (
            (datetime(2026, 12, 16, 10, 5, tzinfo=utc), datetime(2026, 12, 16, 11, 0, tzinfo=utc)),
            (datetime(2026, 12, 16, 10, 49, 59, tzinfo=utc), datetime(2026, 12, 16, 11, 0, tzinfo=utc)),
            (datetime(2026, 12, 16, 10, 50, 1, tzinfo=utc), datetime(2026, 12, 16, 12, 0, tzinfo=utc)),
            (datetime(2026, 12, 16, 0, 5, tzinfo=utc), datetime(2026, 12, 16, 1, 0, tzinfo=utc)),
            (datetime(2026, 12, 16, 21, 49, tzinfo=utc), datetime(2026, 12, 16, 22, 0, tzinfo=utc)),
            (datetime(2026, 12, 16, 21, 51, tzinfo=utc), None),
            (datetime(2026, 12, 16, 22, 30, tzinfo=utc), None),
            (datetime(2026, 12, 16, 23, 15, tzinfo=utc), None),
            (datetime(2026, 12, 16, 23, 59, tzinfo=utc), None),
        ):
            with self.subTest(now=now):
                self.assertEqual(bingen_native.target_hour_start(now), want)


class TimeWindowsTest(unittest.TestCase):
    def test_short_hourly_response_fails_on_either_source(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "allocation-hourly.json").write_text(json.dumps({"code": 200, "data": []}), encoding="utf-8")
            (root / "summary-hourly.json").write_text(json.dumps({"code": 200, "data": {"sets": []}}), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "expected 24 hourly sets"):
                validate_time_windows.check(root, validate_time_windows.datetime.datetime(2026, 12, 16, tzinfo=validate_time_windows.datetime.timezone.utc), EXPECTED)


if __name__ == "__main__":
    unittest.main()
