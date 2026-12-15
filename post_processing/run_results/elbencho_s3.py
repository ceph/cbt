"""
Convert elbencho S3 benchmark results into the common intermediate format
"""

from pathlib import Path

from post_processing.parsers.elbencho_json_parser import read_data_phases
from post_processing.run_results.benchmark_result import BenchmarkResult
from post_processing.run_results.benchmarks.elbencho import Elbencho
from post_processing.run_results.resource_result import ResourceResult
from post_processing.run_results.resources.elbencho_resource import ElbenchoResource
from post_processing.run_results.run_result import RunResult


class ElbenchoS3(RunResult):
    """
    Processes the json_output.<N> files of an elbencho workload, one per bucket process.

    A readwrite run records a WRITE and a READ phase in the same file, so each file
    can yield more than one operation.
    """

    @property
    def type(self) -> str:
        return "elbencho"

    def _create_benchmark_result(self, file_path: Path) -> BenchmarkResult:
        return Elbencho(file_path)

    def _create_benchmark_results(self, file_path: Path) -> list[BenchmarkResult]:
        phase_types: list[str] = [f"{phase['phase_type']}" for phase in read_data_phases(file_path)]
        # Phases in one file ran one after another, so they must not be summed as if concurrent
        for phase_type in phase_types:
            if phase_types.count(phase_type) > 1:
                raise ValueError(f"Found more than one {phase_type} phase in elbencho results {file_path}")
        return [Elbencho(file_path, phase_number) for phase_number in range(len(phase_types))]

    def _create_resource_result(self, file_path: Path) -> ResourceResult:
        return ElbenchoResource(file_path)
