"""
Unit tests for TopResourceOverTime class
"""

import json
import tempfile
from pathlib import Path
from unittest import mock

from post_processing.run_results.resources.top_resource_over_time import TopResourceOverTime

# ---------------------------------------------------------------------------
# Shared fixture helpers
# ---------------------------------------------------------------------------

# A minimal two-snapshot top -b output for a single PID.
# Snapshot 1 (timestamp 14:32:01): one thread at 25.0 % CPU, 100m RES → snapshot total = 25.0
# Snapshot 2 (timestamp 14:32:02): one thread at 35.0 % CPU, 200m RES → snapshot total = 35.0
# With cpu_count=4: normalised CPU = 25.0 / 4 = 6.25, then 35.0 / 4 = 8.75
# RES: 100m = 100 * 1024 = 102400.00 KiB, then 200m = 200 * 1024 = 204800.00 KiB
SINGLE_PID_TWO_SNAPSHOTS = """\
top - 14:32:01 up 2 days,  3:10,  0 users,  load average: 6.06, 7.09, 8.13
Tasks:   1 total,   0 running,   1 sleeping,   0 stopped,   0 zombie
%Cpu(s): 12.3 us,  4.1 sy,  0.0 ni, 83.2 id,  0.3 wa
MiB Mem : 376023.2 total, 333174.8 free,  38078.1 used

  PID USER      PR  NI    VIRT    RES    SHR S  %CPU  %MEM     TIME+ COMMAND
12345 ceph      20   0  1.234g 100m  12.0m S  25.0   0.6   1:23.45 crimson-osd

top - 14:32:02 up 2 days,  3:10,  0 users,  load average: 6.06, 7.09, 8.13
Tasks:   1 total,   0 running,   1 sleeping,   0 stopped,   0 zombie
%Cpu(s): 13.1 us,  3.9 sy,  0.0 ni, 82.6 id,  0.4 wa
MiB Mem : 376023.2 total, 333174.8 free,  38078.1 used

  PID USER      PR  NI    VIRT    RES    SHR S  %CPU  %MEM     TIME+ COMMAND
12345 ceph      20   0  1.234g 200m  12.0m S  35.0   0.8   1:24.50 crimson-osd
"""

# Snapshots deliberately out of chronological order.
SINGLE_PID_REVERSED_SNAPSHOTS = """\
top - 14:32:02 up 2 days,  3:10,  0 users,  load average: 6.06, 7.09, 8.13
Tasks:   1 total,   0 running,   1 sleeping,   0 stopped,   0 zombie
%Cpu(s): 13.1 us,  3.9 sy,  0.0 ni, 82.6 id,  0.4 wa
MiB Mem : 376023.2 total, 333174.8 free,  38078.1 used

  PID USER      PR  NI    VIRT    RES    SHR S  %CPU  %MEM     TIME+ COMMAND
12345 ceph      20   0  1.234g 200m  12.0m S  35.0   0.8   1:24.50 crimson-osd

top - 14:32:01 up 2 days,  3:10,  0 users,  load average: 6.06, 7.09, 8.13
Tasks:   1 total,   0 running,   1 sleeping,   0 stopped,   0 zombie
%Cpu(s): 12.3 us,  4.1 sy,  0.0 ni, 83.2 id,  0.3 wa
MiB Mem : 376023.2 total, 333174.8 free,  38078.1 used

  PID USER      PR  NI    VIRT    RES    SHR S  %CPU  %MEM     TIME+ COMMAND
12345 ceph      20   0  1.234g 100m  12.0m S  25.0   0.6   1:23.45 crimson-osd
"""
_CPU_COUNT = 4


def _make_top_dir(base: Path, files: dict[str, str]) -> None:
    """Create a 'top' subdirectory containing the given {filename: content} files."""
    top_dir = base / "top"
    top_dir.mkdir()
    for name, content in files.items():
        (top_dir / name).write_text(content)


# ---------------------------------------------------------------------------
# Output format
# ---------------------------------------------------------------------------

_EXPECTED_POINT_KEYS = {"timestamp", "cpu_percent", "res_kib"}


class TestTopResourceOverTimeFormat:
    """Test that the time-series output has the agreed shape."""

    def test_each_point_has_expected_keys(self) -> None:
        """Every point contains timestamp, cpu_percent and res_kib."""
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            file_path = base / "json_output.0"
            file_path.touch()
            _make_top_dir(base, {"12345_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS})

            with mock.patch(
                "post_processing.run_results.resources.top_resource_over_time.os.cpu_count", return_value=_CPU_COUNT
            ):
                timeseries = TopResourceOverTime(file_path).get_timeseries()

        assert len(timeseries) == 2, f"Expected one point per top snapshot, got {len(timeseries)}"
        for point in timeseries:
            assert set(point) == _EXPECTED_POINT_KEYS, f"Unexpected keys in point: {sorted(point)}"

    def test_output_is_json_serialisable(self) -> None:
        """Timeseries survives JSON encode/decode."""
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            file_path = base / "json_output.0"
            file_path.touch()
            _make_top_dir(base, {"12345_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS})

            with mock.patch(
                "post_processing.run_results.resources.top_resource_over_time.os.cpu_count", return_value=_CPU_COUNT
            ):
                timeseries = TopResourceOverTime(file_path).get_timeseries()

        decoded = json.loads(json.dumps(timeseries, sort_keys=True))
        assert decoded == timeseries, f"Timeseries changed after JSON encode/decode: {timeseries} -> {decoded}"

    def test_timestamps_are_system_time_strings(self) -> None:
        """Each point's timestamp is the HH:MM:SS from its 'top -' header line."""
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            file_path = base / "json_output.0"
            file_path.touch()
            _make_top_dir(base, {"12345_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS})

            with mock.patch(
                "post_processing.run_results.resources.top_resource_over_time.os.cpu_count", return_value=_CPU_COUNT
            ):
                timeseries = TopResourceOverTime(file_path).get_timeseries()

        timestamps = [point["timestamp"] for point in timeseries]
        assert timestamps == ["14:32:01", "14:32:02"], f"Expected the header times as strings, got {timestamps}"


# ---------------------------------------------------------------------------
# Output content
# ---------------------------------------------------------------------------


class TestTopResourceOverTimeContent:
    """Test that the timeseries results for correctness"""

    def test_res_is_reported_per_snapshot(self) -> None:
        """RES has expected values per timestamp"""
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            file_path = base / "json_output.0"
            file_path.touch()
            _make_top_dir(base, {"12345_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS})

            with mock.patch(
                "post_processing.run_results.resources.top_resource_over_time.os.cpu_count", return_value=_CPU_COUNT
            ):
                timeseries = TopResourceOverTime(file_path).get_timeseries()

        res_values = [point["res_kib"] for point in timeseries]
        assert res_values == [
            (100 * 1024),
            (200 * 1024),
        ], f"Expected per-snapshot RES values of [102400, 204800], got {res_values}"

    def test_cpu_is_reported_per_snapshot(self) -> None:
        """CPU has expected values per timestamp"""
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            file_path = base / "json_output.0"
            file_path.touch()
            _make_top_dir(base, {"12345_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS})

            with mock.patch(
                "post_processing.run_results.resources.top_resource_over_time.os.cpu_count", return_value=_CPU_COUNT
            ):
                timeseries = TopResourceOverTime(file_path).get_timeseries()

        cpu_values = [point["cpu_percent"] for point in timeseries]
        assert cpu_values == [
            (25.0 / _CPU_COUNT),
            (35.0 / _CPU_COUNT),
        ], f"Expected [6.25, 8.75], got {cpu_values}"

    def test_result_sorted(self) -> None:
        """Result is sorted by timestamp regardless of snapshot order in input files"""
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            file_path = base / "json_output.0"
            file_path.touch()
            _make_top_dir(base, {"12345_osd_top.out": SINGLE_PID_REVERSED_SNAPSHOTS})

            with mock.patch(
                "post_processing.run_results.resources.top_resource_over_time.os.cpu_count", return_value=_CPU_COUNT
            ):
                timeseries = TopResourceOverTime(file_path).get_timeseries()

        timestamps = [point["timestamp"] for point in timeseries]

        assert timestamps == [
            "14:32:01",
            "14:32:02",
        ], "Timestamps are not in chronological order"


# ---------------------------------------------------------------------------
# Multi-File testing
# ---------------------------------------------------------------------------


class TestTopResourceOverTimeMultiFileHandling:
    def test_multiple_files_aggregate_res_correctly(self) -> None:
        """RES values from multiple PID files at the same timestamp are summed"""
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            file_path = base / "json_output.0"
            file_path.touch()
            _make_top_dir(
                base,
                {
                    "12345_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS,
                    "67890_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS,
                },
            )

            with mock.patch(
                "post_processing.run_results.resources.top_resource_over_time.os.cpu_count", return_value=_CPU_COUNT
            ):
                timeseries = TopResourceOverTime(file_path).get_timeseries()

        res_values = [point["res_kib"] for point in timeseries]
        assert res_values == [
            (100 * 1024) * 2,
            (200 * 1024) * 2,
        ], f"Expected per-snapshot RES values of [204800, 409600], got {res_values}"

    def test_multiple_files_aggregate_cpu_correctly(self) -> None:
        """CPU values from multiple PID files at the same timestamp are summed"""
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            file_path = base / "json_output.0"
            file_path.touch()
            _make_top_dir(
                base,
                {
                    "12345_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS,
                    "67890_osd_top.out": SINGLE_PID_TWO_SNAPSHOTS,
                },
            )

            with mock.patch(
                "post_processing.run_results.resources.top_resource_over_time.os.cpu_count", return_value=_CPU_COUNT
            ):
                timeseries = TopResourceOverTime(file_path).get_timeseries()

        cpu_values = [point["cpu_percent"] for point in timeseries]
        assert cpu_values == [
            (25.0 / _CPU_COUNT) * 2,
            (35.0 / _CPU_COUNT) * 2,
        ], f"Expected per-snapshot CPU values of [12.5, 17.5], got {cpu_values}"
