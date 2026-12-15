"""
A base class that encapsulates the IO results from a benchmark run

This includes latency, throughput and other details
"""

import json
from abc import ABC, abstractmethod
from logging import Logger, getLogger
from pathlib import Path
from typing import Any, Optional

from post_processing.common import file_is_empty, get_iodepth_from_path
from post_processing.post_processing_types import IoDetailsType, TimeSeriesFormatType

log: Logger = getLogger("cbt.formatter")


def zero_io_details() -> IoDetailsType:
    """IO details for a run that completed no IO operations"""
    return {
        "io_bytes": "0",
        "bandwidth_bytes": "0",
        "iops": "0.0",
        "latency": "0.0",
        "std_deviation": "0.0",
        "total_ios": "0",
    }


class BenchmarkResult(ABC):  # pylint: disable=too-many-instance-attributes
    """
    This is the top level class for a benchmark run result. As each
    benchmark tool produces different output results we will need a
    sub-class for each type
    """

    def __init__(self, file_path: Path) -> None:
        self._resource_file_path: Path = file_path
        self._data: dict[str, Any] = self._read_results_from_file()
        if not self._data:
            raise ValueError(f"File {file_path} is empty")

        self._number_of_jobs: str = ""  # Will be set by subclass in _parse_global_options
        self._global_options: dict[str, str] = self._parse_global_options()
        self._iodepth: str = self._parse_iodepth()
        self._io_details: IoDetailsType = self._parse_io_details()

        self._has_been_parsed: bool = False
        self._source: str = self.source

    @property
    @abstractmethod
    def source(self) -> str:
        """
        Get the source/type identifier for the benchmark tool.

        Returns:
            A string identifier for the benchmark source (e.g., "fio", "cosbench")
        """

    @abstractmethod
    def _parse_global_options(self) -> dict[str, str]:
        """
        Read the run options from self._data, setting self._number_of_jobs
        """

    @abstractmethod
    def _parse_iodepth(self) -> str:
        """
        Read the iodepth for this run from self._data and the result file path
        """

    @abstractmethod
    def _parse_io_details(self) -> IoDetailsType:
        """
        Read the total I/O submitted by the benchmark tool from self._data
        """

    @property
    @abstractmethod
    def blocksize(self) -> str:
        """
        Return the blocksize for this benchmark run.
        """

    @property
    @abstractmethod
    def operation(self) -> str:
        """
        Return the operation type for this benchmark run.
        """

    @property
    def global_options(self) -> dict[str, str]:
        """
        Return the global options for this benchmark run.
        """
        return self._global_options

    @property
    def iodepth(self) -> str:
        """
        Return the IO depth for this benchmark run.
        """
        return self._iodepth

    @property
    def io_details(self) -> IoDetailsType:
        """
        Return the IO details for this benchmark run.
        """
        return self._io_details

    @property
    def number_of_jobs(self) -> str:
        """
        Return the number of jobs for this benchmark run.
        """
        return self._number_of_jobs

    @property
    def resource_file_path(self) -> Path:
        """
        Return the resource file path for this benchmark run.
        """
        return self._resource_file_path

    @abstractmethod
    def get_timeseries_data(self) -> Optional[TimeSeriesFormatType]:
        """
        Get time-series data if available for this benchmark.

        Subclasses must implement this method to either:
        - Return TimeSeriesFormatType with time-indexed metrics if supported
        - Return None if time-series data is not available for this benchmark

        This forces explicit consideration of time-series support for each benchmark type.

        Returns:
            TimeSeriesFormatType with time-indexed metrics, or None if not supported
        """

    def _get_iodepth(self, iodepth_value: str) -> str:
        log.debug("Getting iodepth from %s and %s", iodepth_value, self._resource_file_path)
        iodepth: int = int(iodepth_value)

        # The log file path is of the format:
        #  /tmp/cbt/00000000/LibrbdFio/randwrite_1048576/iodepth-001/numjobs-001/output.0
        # or, for the new workloads:
        #  <workload>/numjobs-001/total_iodepth-256/iodepth-000032/output.0
        logfile_iodepth: int = int(get_iodepth_from_path(self._resource_file_path) or 0)

        iodepth = max(iodepth, logfile_iodepth)

        log.debug("iodepth value is %s", iodepth)
        return str(iodepth)

    def _read_results_from_file(self) -> dict[str, Any]:
        """
        Read the data from the results file and return the results in a dict
        """
        if file_is_empty(self._resource_file_path):
            log.warning("Unable to process file %s as it is empty", self._resource_file_path)
            return {}

        try:
            with open(str(self._resource_file_path), encoding="utf8") as file:
                data: dict[str, Any] = json.load(file)

        except json.JSONDecodeError:
            log.warning("Unable to process file %s as it is not in json format", self._resource_file_path)
            return {}

        return data
