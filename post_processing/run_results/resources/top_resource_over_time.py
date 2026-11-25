"""Process Linux top batch-mode output files into time-series data points."""

import os

from post_processing.post_processing_types import TopTimeSeriesDataPoint
from post_processing.run_results.resources.top_resource import TopResource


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

    def get_timeseries(self) -> list[TopTimeSeriesDataPoint]:
        """Aggregate per-timestamp CPU and memory across all monitored PID files.

        Parse all files in the top/ directory and produces one data point per unique timestamp
        When multiple PID files have snapshogts at the same timestamp, CPU and memory values are summed


        Returns:
            List of TopTimeSeriesDataPoint sorted chronologically by timestamp.
        """

        top_files = [f for f in self._resource_file_path.iterdir() if f.is_file()]
        cpu_count: int = os.cpu_count() or 1

        points: dict[str, TopTimeSeriesDataPoint] = {}

        for top_file in top_files:
            snapshots = self._parse_top_file_snapshots(top_file)

            for snapshot in snapshots:
                timestamp: str = snapshot.timestamp
                snapshot_cpu: float = sum(snapshot.cpu_samples) / cpu_count  # Normalise %CPU to system capacity
                snapshot_res: float = (
                    sum(snapshot.mem_samples) / len(snapshot.mem_samples) if snapshot.mem_samples else 0.0
                )

                if timestamp not in points:
                    points[timestamp] = {
                        "timestamp": timestamp,
                        "cpu_percent": snapshot_cpu,
                        "res_kib": snapshot_res,
                    }
                else:
                    points[timestamp]["cpu_percent"] += snapshot_cpu
                    points[timestamp]["res_kib"] += snapshot_res
        result: list[TopTimeSeriesDataPoint] = list(points.values())
        result.sort(key=lambda p: p["timestamp"])
        return result
