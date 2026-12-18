"""Process Linux top batch-mode output files into time-series data points."""

import os
from logging import Logger, getLogger

from post_processing.post_processing_types import TopTimeSeriesDataPoint
from post_processing.run_results.resources.top_resource import TopResource

log: Logger = getLogger("cbt.formatter")

_MILLISECONDS_PER_DAY: int = 24 * 60 * 60 * 1000


class TopResourceOverTime(TopResource):
    """
    Processes resource usage from Linux top batch-mode output files over time

    Extends TopResource to produce per-timestamp data points aggregating CPU and memory
    across all monitored PIDs

    CPU Aggregation:
        - Per snapshot: sum all thread %CPU values, divide by CPU count
        - Across files: sum per-file snapshot values

    Memory Aggregation:
        - Per snapshot: average RES across all threads
        - Across files: sum per-file averages
    """

    @staticmethod
    def _elapsed_seconds_from_fio_start(timestamp: str, job_start_ms: int) -> float:
        """
        Convert a top HH:MM:SS timestamp into seconds elapsed from the FIO start.

        The result is negative if the top snapshot was taken before the FIO job started. The
        calculation is done in integer milliseconds

        The time of day of job_start_ms is taken in UTC, so top is assumed to report UTC too.

        Args:
            timestamp: The HH:MM:SS time from a top snapshot header
            job_start_ms: The FIO job start, in milliseconds since the epoch

        Returns:
            Seconds elapsed from the FIO start to the top snapshot

        Raises:
            ValueError: If the timestamp is not in HH:MM:SS format
        """
        try:
            hours, minutes, seconds = (int(part) for part in timestamp.split(":"))
        except ValueError as e:
            raise ValueError(f"Invalid top timestamp '{timestamp}': expected HH:MM:SS") from e

        top_time_of_day_ms: int = ((hours * 60 + minutes) * 60 + seconds) * 1000
        fio_start_time_of_day_ms: int = job_start_ms % _MILLISECONDS_PER_DAY

        return (top_time_of_day_ms - fio_start_time_of_day_ms) / 1000

    def get_timeseries(self, job_start_ms: int) -> list[TopTimeSeriesDataPoint]:
        """Aggregate per-timestamp CPU and memory across all monitored PID files.

        Parse all files in the top/ directory and produces one data point per unique timestamp
        When multiple PID files have snapshogts at the same timestamp, CPU and memory values are summed

        Each top timestamp is converted into seconds elapsed from the FIO start. A snapshot whose
        timestamp cannot be converted is skipped with a warning.

        Args:
            job_start_ms: The FIO job start, in milliseconds since the epoch

        Returns:
            List of TopTimeSeriesDataPoint sorted chronologically by timestamp_sec.
        """

        top_files = [f for f in self._resource_file_path.iterdir() if f.is_file()]
        cpu_count: int = os.cpu_count() or 1

        points: dict[float, TopTimeSeriesDataPoint] = {}

        for top_file in top_files:
            snapshots = self._parse_top_file_snapshots(top_file)

            for snapshot in snapshots:
                try:
                    timestamp_sec: float = self._elapsed_seconds_from_fio_start(snapshot.timestamp, job_start_ms)
                except ValueError as e:
                    log.warning("Skipping top snapshot in %s: %s", top_file.name, e)
                    continue

                snapshot_cpu: float = sum(snapshot.cpu_samples) / cpu_count  # Normalise %CPU to system capacity
                snapshot_res: float = (
                    sum(snapshot.mem_samples) / len(snapshot.mem_samples) if snapshot.mem_samples else 0.0
                )

                if timestamp_sec not in points:
                    points[timestamp_sec] = {
                        "timestamp_sec": timestamp_sec,
                        "cpu_percent": snapshot_cpu,
                        "res_kib": snapshot_res,
                    }
                else:
                    points[timestamp_sec]["cpu_percent"] += snapshot_cpu
                    points[timestamp_sec]["res_kib"] += snapshot_res
        result: list[TopTimeSeriesDataPoint] = list(points.values())
        result.sort(key=lambda p: p["timestamp_sec"])
        return result
