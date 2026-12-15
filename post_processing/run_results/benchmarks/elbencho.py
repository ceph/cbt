"""
Process the data from one phase of an elbencho benchmark run
"""

import math
from logging import Logger, getLogger
from pathlib import Path
from typing import Any, Optional

from post_processing.parsers.elbencho_json_parser import (
    read_data_phases,
    require_float,
    require_int,
    require_key,
    require_section,
    to_float,
)
from post_processing.post_processing_types import IoDetailsType, TimeSeriesFormatType
from post_processing.run_results.benchmark_result import BenchmarkResult, zero_io_details

log: Logger = getLogger("cbt.formatter")


def histogram_bucket_midpoint_us(bucket_range: str, file_path: Path) -> float:
    """
    Return the midpoint of an elbencho latency histogram range: "<start>-<end>us",
    or "<start>+us" for the open-ended last bucket, which has no end to average with.
    """
    bounds: str = bucket_range.removesuffix("us")
    if bounds.endswith("+"):
        return to_float(bounds[:-1], "range", file_path)
    start, _, end = bounds.partition("-")
    return (to_float(start, "range", file_path) + to_float(end, "range", file_path)) / 2


def histogram_sample_standard_deviation(midpoints_and_counts: list[tuple[float, int]], mean: float) -> float:
    """Sample standard deviation of histogram bucket midpoints around the reported mean"""
    total_count: int = sum(count for _, count in midpoints_and_counts)
    if total_count < 2:
        return 0.0
    squared_deviations: float = sum(count * (midpoint - mean) ** 2 for midpoint, count in midpoints_and_counts)
    return math.sqrt(squared_deviations / (total_count - 1))


class Elbencho(BenchmarkResult):
    """
    One WRITE or READ phase of an elbencho --jsonfile results file
    """

    def __init__(self, file_path: Path, phase_number: int = 0) -> None:
        self._phase_number: int = phase_number
        super().__init__(file_path)

    @property
    def source(self) -> str:
        return "elbencho"

    @property
    def blocksize(self) -> str:
        return str(self._config_int("block_size"))

    @property
    def operation(self) -> str:
        return f"{self._data['phase_type']}".lower()

    def get_timeseries_data(self) -> Optional[TimeSeriesFormatType]:
        return None

    def _read_results_from_file(self) -> dict[str, Any]:
        data_phases: list[dict[str, Any]] = read_data_phases(self._resource_file_path)
        if self._phase_number >= len(data_phases):
            raise ValueError(f"Found no data phase {self._phase_number} in elbencho results {self._resource_file_path}")
        return data_phases[self._phase_number]

    def _parse_global_options(self) -> dict[str, str]:
        self._number_of_jobs = str(self._config_int("threads"))
        elapsed_time_ms: float = require_float(self._section("last_done"), "elapsed_time_ms", self._resource_file_path)
        return {
            "number_of_jobs": self._number_of_jobs,
            "blocksize": self.blocksize,
            "runtime_seconds": f"{elapsed_time_ms / 1000}",
        }

    def _parse_iodepth(self) -> str:
        return self._get_iodepth(str(self._config_int("io_depth")))

    def _parse_io_details(self) -> IoDetailsType:
        file_path: Path = self._resource_file_path
        last_done: dict[str, Any] = self._section("last_done")
        # elbencho omits the counters and latency of a phase that did no IO
        if "iops" not in last_done:
            log.warning("No IO operations found in %s", file_path)
            return zero_io_details()

        io_latency: dict[str, Any] = require_section(require_section(last_done, "latency", file_path), "IO", file_path)
        mean_latency_us: float = require_float(io_latency, "avg_us", file_path)
        histogram: dict[str, Any] = require_section(io_latency, "histogram", file_path)
        midpoints_and_counts: list[tuple[float, int]] = [
            (
                histogram_bucket_midpoint_us(f"{require_key(bucket, 'range', file_path)}", file_path),
                require_int(bucket, "count", file_path),
            )
            for bucket in require_key(histogram, "buckets", file_path)
        ]
        standard_deviation_us: float = histogram_sample_standard_deviation(midpoints_and_counts, mean_latency_us)

        return {
            "io_bytes": str(require_int(last_done, "bytes", file_path)),
            "bandwidth_bytes": str(require_int(last_done, "bytes/s", file_path)),
            "iops": str(require_float(last_done, "iops", file_path)),
            # The common format holds latency in ns, like fio
            "latency": str(mean_latency_us * 1000),
            "std_deviation": str(standard_deviation_us * 1000),
            "total_ios": str(sum(count for _, count in midpoints_and_counts)),
        }

    def _section(self, key: str) -> dict[str, Any]:
        return require_section(self._data, key, self._resource_file_path)

    def _config_int(self, key: str) -> int:
        return require_int(self._section("config"), key, self._resource_file_path)
