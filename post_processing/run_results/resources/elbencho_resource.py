"""
Process the CPU statistics as provided by elbencho
"""

from pathlib import Path
from typing import Any

from post_processing.parsers.elbencho_json_parser import read_data_phases, require_float, require_section
from post_processing.run_results.resource_result import ResourceResult


class ElbenchoResource(ResourceResult):
    """
    Reads the cpu% elbencho records for the data phases of its --jsonfile results.

    elbencho samples cpu% from the system-wide /proc/stat, so the value is a shared
    view of the host rather than a per-process measurement.
    """

    @property
    def source(self) -> str:
        return "elbencho"

    def _get_resource_output_file_from_file_path(self, file_path: Path) -> Path:
        return file_path

    def _read_results_from_file(self) -> dict[str, Any]:
        return {"data_phases": read_data_phases(self._resource_file_path)}

    def _parse(self, data: dict[str, Any]) -> None:
        # One resource reading covers the whole file, so a readwrite run reports its
        # time-weighted mean rather than giving the read the write phase's cpu%
        cpu_and_elapsed_ms: list[tuple[float, float]] = []
        for phase in data["data_phases"]:
            last_done: dict[str, Any] = require_section(phase, "last_done", self._resource_file_path)
            cpu_and_elapsed_ms.append(
                (
                    require_float(last_done, "cpu%", self._resource_file_path),
                    require_float(last_done, "elapsed_time_ms", self._resource_file_path),
                )
            )

        total_elapsed_ms: float = sum(elapsed_ms for _, elapsed_ms in cpu_and_elapsed_ms)
        if total_elapsed_ms > 0:
            cpu_usage = sum(cpu * elapsed_ms for cpu, elapsed_ms in cpu_and_elapsed_ms) / total_elapsed_ms
        else:
            cpu_usage = sum(cpu for cpu, _ in cpu_and_elapsed_ms) / len(cpu_and_elapsed_ms)

        self._cpu = f"{cpu_usage:.2f}"
        self._memory = "0.00"
        self._has_been_parsed = True
