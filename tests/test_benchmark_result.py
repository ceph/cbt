"""
Unit tests for the post_processing/run_results module classes
"""

# pyright: strict, reportPrivateUsage=false
#
# We are OK to ignore private use in unit tests as the whole point of the tests
# is to validate the functions contained in the module

import json
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any, Optional

from post_processing.post_processing_types import TimeSeriesFormatType
from post_processing.run_results.benchmark_result import BenchmarkResult


class ConcreteBenchmarkResult(BenchmarkResult):
    """Concrete implementation of BenchmarkResult for a non-fio output layout"""

    @property
    def source(self) -> str:
        return "test_benchmark"

    @property
    def blocksize(self) -> str:
        return f"{self._data['config']['block_size']}"

    @property
    def operation(self) -> str:
        return f"{self._data['config']['operation']}"

    def _parse_global_options(self) -> dict[str, str]:
        self._number_of_jobs = f"{self._data['config']['threads']}"
        return {"test_option": "test_value", "number_of_jobs": self._number_of_jobs}

    def _parse_iodepth(self) -> str:
        return f"{self._data['config']['io_depth']}"

    def _parse_io_details(self) -> dict[str, str]:
        return {"test_io": f"{self._data['results']['iops']}"}

    def get_timeseries_data(self) -> Optional[TimeSeriesFormatType]:
        """Test implementation returns None (no time-series support)"""
        return None


class TestBenchmarkResult(unittest.TestCase):
    """Test cases for BenchmarkResult base class"""

    def setUp(self) -> None:
        """Set up test fixtures"""
        self.temp_dir = tempfile.mkdtemp()
        self.test_file = Path(self.temp_dir) / "test_output.json"

        self.test_data: dict[str, Any] = {
            "config": {"block_size": "4096", "operation": "read", "io_depth": "1", "threads": "1"},
            "results": {"iops": "4.0"},
        }

        with open(self.test_file, "w", encoding="utf-8") as f:
            json.dump(self.test_data, f)

    def tearDown(self) -> None:
        """Clean up test fixtures"""
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_initialization(self) -> None:
        """Test BenchmarkResult initialization"""
        result = ConcreteBenchmarkResult(self.test_file)

        self.assertEqual(result.resource_file_path, self.test_file)

    def test_subclass_parses_output_without_fio_global_options(self) -> None:
        """The base class leaves the output layout to the subclass hooks"""
        result = ConcreteBenchmarkResult(self.test_file)

        self.assertEqual(result.blocksize, "4096", "blocksize should come from the subclass")
        self.assertEqual(result.operation, "read", "operation should come from the subclass")

    def test_global_options_property(self) -> None:
        """Test global_options property"""
        result = ConcreteBenchmarkResult(self.test_file)

        self.assertIsInstance(result.global_options, dict)
        self.assertEqual(result.global_options["test_option"], "test_value")

    def test_iodepth_property(self) -> None:
        """Test iodepth property"""
        result = ConcreteBenchmarkResult(self.test_file)

        self.assertEqual(result.iodepth, "1")

    def test_io_details_property(self) -> None:
        """Test io_details property"""
        result = ConcreteBenchmarkResult(self.test_file)

        self.assertIsInstance(result.io_details, dict)
        self.assertEqual(result.io_details["test_io"], "4.0")

    def test_number_of_jobs_property(self) -> None:
        """Test number_of_jobs property"""
        result = ConcreteBenchmarkResult(self.test_file)

        self.assertEqual(result.number_of_jobs, "1")

    def test_read_results_from_empty_file(self) -> None:
        """Test reading from empty file raises KeyError"""
        empty_file = Path(self.temp_dir) / "empty.json"
        empty_file.touch()

        with self.assertRaises(ValueError):
            ConcreteBenchmarkResult(empty_file)

    def test_read_results_from_invalid_json(self) -> None:
        """Test reading from file with invalid JSON raises ValueError"""
        invalid_file = Path(self.temp_dir) / "invalid.json"
        with open(invalid_file, "w", encoding="utf-8") as f:
            f.write("not valid json {")

        # Invalid JSON returns empty dict, which raises ValueError
        with self.assertRaises(ValueError):
            ConcreteBenchmarkResult(invalid_file)


# Made with Bob
