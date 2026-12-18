"""
Unit tests for FIO._get_job_start_ms in post_processing/run_results/benchmarks/fio.py
"""

import json
import tempfile
from pathlib import Path
from typing import Any

import pytest

from post_processing.run_results.benchmarks.fio import FIO


class TestFIOGetJobStart:
    """Test _get_job_start_ms method."""

    def test_get_job_start_ms_single_job(self) -> None:
        """Test that a single job's job_start (epoch milliseconds) is returned unchanged."""
        with tempfile.TemporaryDirectory() as tmpdir:
            test_file = Path(tmpdir) / "test.json"
            test_data = {
                "global options": {
                    "bs": "4K",
                    "rw": "randread",
                    "iodepth": "4",
                    "numjobs": "1",
                    "runtime": "60",
                },
                "jobs": [
                    {
                        "job_start": 1797501600400,
                        "read": {
                            "io_bytes": 1000,
                            "bw_bytes": 100,
                            "iops": 10.0,
                            "total_ios": 50,
                            "clat_ns": {"mean": 5000.0, "stddev": 500.0},
                        },
                        "write": {
                            "io_bytes": 0,
                            "bw_bytes": 0,
                            "iops": 0.0,
                            "total_ios": 0,
                            "clat_ns": {"mean": 0.0, "stddev": 0.0},
                        },
                    }
                ],
            }

            with open(test_file, "w") as f:
                json.dump(test_data, f)

            fio = FIO(test_file)

            assert fio._get_job_start_ms() == 1797501600400

    def test_get_job_start_ms_multiple_jobs_returns_earliest(self) -> None:
        """Test that the earliest job_start is returned when the jobs are not in start order."""
        with tempfile.TemporaryDirectory() as tmpdir:
            test_file = Path(tmpdir) / "test.json"
            test_data = {
                "global options": {
                    "bs": "4K",
                    "rw": "randread",
                    "iodepth": "4",
                    "numjobs": "1",
                    "runtime": "60",
                },
                "jobs": [
                    {
                        "job_start": 1797501600900,
                        "read": {
                            "io_bytes": 1000,
                            "bw_bytes": 100,
                            "iops": 10.0,
                            "total_ios": 50,
                            "clat_ns": {"mean": 5000.0, "stddev": 500.0},
                        },
                        "write": {
                            "io_bytes": 0,
                            "bw_bytes": 0,
                            "iops": 0.0,
                            "total_ios": 0,
                            "clat_ns": {"mean": 0.0, "stddev": 0.0},
                        },
                    },
                    {
                        "job_start": 1797501600400,
                        "read": {
                            "io_bytes": 1000,
                            "bw_bytes": 100,
                            "iops": 10.0,
                            "total_ios": 50,
                            "clat_ns": {"mean": 5000.0, "stddev": 500.0},
                        },
                        "write": {
                            "io_bytes": 0,
                            "bw_bytes": 0,
                            "iops": 0.0,
                            "total_ios": 0,
                            "clat_ns": {"mean": 0.0, "stddev": 0.0},
                        },
                    },
                    {
                        "job_start": 1797501601200,
                        "read": {
                            "io_bytes": 1000,
                            "bw_bytes": 100,
                            "iops": 10.0,
                            "total_ios": 50,
                            "clat_ns": {"mean": 5000.0, "stddev": 500.0},
                        },
                        "write": {
                            "io_bytes": 0,
                            "bw_bytes": 0,
                            "iops": 0.0,
                            "total_ios": 0,
                            "clat_ns": {"mean": 0.0, "stddev": 0.0},
                        },
                    },
                ],
            }

            with open(test_file, "w") as f:
                json.dump(test_data, f)

            fio = FIO(test_file)

            assert fio._get_job_start_ms() == 1797501600400

    def test_get_job_start_ms_missing_key(self) -> None:
        """Test that a job without a job_start key raises ValueError naming job_start."""
        with tempfile.TemporaryDirectory() as tmpdir:
            test_file = Path(tmpdir) / "test.json"
            test_data = {
                "global options": {
                    "bs": "4K",
                    "rw": "randread",
                    "iodepth": "4",
                    "numjobs": "1",
                    "runtime": "60",
                },
                "jobs": [
                    {
                        "read": {
                            "io_bytes": 1000,
                            "bw_bytes": 100,
                            "iops": 10.0,
                            "total_ios": 50,
                            "clat_ns": {"mean": 5000.0, "stddev": 500.0},
                        },
                        "write": {
                            "io_bytes": 0,
                            "bw_bytes": 0,
                            "iops": 0.0,
                            "total_ios": 0,
                            "clat_ns": {"mean": 0.0, "stddev": 0.0},
                        },
                    }
                ],
            }

            with open(test_file, "w") as f:
                json.dump(test_data, f)

            fio = FIO(test_file)

            with pytest.raises(ValueError, match="job_start"):
                fio._get_job_start_ms()

    @pytest.mark.parametrize("bad_value", ["1797501600400", None, 1797501600400.5])
    def test_get_job_start_ms_non_integer_value(self, bad_value: Any) -> None:
        """Test that a non-integer job_start raises ValueError naming job_start."""
        with tempfile.TemporaryDirectory() as tmpdir:
            test_file = Path(tmpdir) / "test.json"
            test_data = {
                "global options": {
                    "bs": "4K",
                    "rw": "randread",
                    "iodepth": "4",
                    "numjobs": "1",
                    "runtime": "60",
                },
                "jobs": [
                    {
                        "job_start": bad_value,
                        "read": {
                            "io_bytes": 1000,
                            "bw_bytes": 100,
                            "iops": 10.0,
                            "total_ios": 50,
                            "clat_ns": {"mean": 5000.0, "stddev": 500.0},
                        },
                        "write": {
                            "io_bytes": 0,
                            "bw_bytes": 0,
                            "iops": 0.0,
                            "total_ios": 0,
                            "clat_ns": {"mean": 0.0, "stddev": 0.0},
                        },
                    }
                ],
            }

            with open(test_file, "w") as f:
                json.dump(test_data, f)

            fio = FIO(test_file)

            with pytest.raises(ValueError, match="job_start"):
                fio._get_job_start_ms()
