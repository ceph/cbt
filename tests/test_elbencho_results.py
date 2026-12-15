"""
Tests for parsing elbencho --jsonfile results into the common intermediate format
"""

import json
import math
from pathlib import Path
from typing import Any, Optional

import pytest

from post_processing.formatter.common_output_formatter import CommonOutputFormatter
from post_processing.formatter.time_series_output_formatter import TimeSeriesOutputFormatter
from post_processing.run_results.benchmarks.elbencho import Elbencho
from post_processing.run_results.elbencho_s3 import ElbenchoS3
from post_processing.run_results.resources.elbencho_resource import ElbenchoResource
from post_processing.run_results.run_result_factory import get_run_result_from_directory_name

DEFAULT_BUCKETS: tuple[tuple[str, str], ...] = (("262144-266240us", "18"),)
RUN_CELL = Path("write_small.client1/elbencho/mode-write/blocksize-5242880/numjobs-004/iodepth-000004")


def elbencho_phase(  # pylint: disable=too-many-arguments
    phase_type: str = "WRITE",
    *,
    threads: str = "4",
    block_size: str = "5242880",
    io_depth: str = "4",
    elapsed_time_ms: str = "30000",
    iops: Optional[str] = "60",
    bytes_per_second: str = "314572800",
    total_bytes: str = "9437184000",
    cpu: str = "12",
    avg_us: str = "265000",
    buckets: tuple[tuple[str, str], ...] = DEFAULT_BUCKETS,
) -> dict[str, Any]:
    """One phase line as elbencho writes it: every value is a string. iops=None builds a phase with no IO."""
    last_done: dict[str, Any] = {"elapsed_time_ms": elapsed_time_ms, "cpu%": cpu}
    if iops is not None:
        last_done.update(
            {
                "iops": iops,
                "bytes/s": bytes_per_second,
                "bytes": total_bytes,
                "latency": {
                    "IO": {
                        "min_us": "1",
                        "avg_us": avg_us,
                        "max_us": "999999",
                        "histogram": {
                            "buckets": [{"range": bucket_range, "count": count} for bucket_range, count in buckets]
                        },
                    }
                },
            }
        )
    return {
        "phase_type": phase_type,
        "phase_id": "1",
        "config": {"path_type": "bucket", "threads": threads, "block_size": block_size, "io_depth": io_depth},
        "first_done": {"elapsed_time_ms": "1", "iops": "999", "bytes/s": "999", "cpu%": "99"},
        "last_done": last_done,
    }


def mkbuckets_phase() -> dict[str, Any]:
    """A bucket creation phase line, which carries no IO results."""
    return {
        "phase_type": "MKBUCKETS",
        "phase_id": "0",
        "config": {"path_type": "bucket", "threads": "4", "block_size": "5242880", "io_depth": "4"},
        "first_done": {"elapsed_time_ms": "5", "cpu%": "1"},
        "last_done": {"elapsed_time_ms": "5", "entries": "1", "cpu%": "1"},
    }


def write_json_lines(file_path: Path, phases: list[dict[str, Any]]) -> Path:
    """Write phases one JSON object per line, as elbencho appends them."""
    file_path.parent.mkdir(parents=True, exist_ok=True)
    file_path.write_text("".join(f"{json.dumps(phase)}\n" for phase in phases))
    return file_path


class TestElbenchoBenchmarkResult:
    """One data phase of an elbencho results file maps onto the common fields."""

    def test_write_phase_maps_last_done_values_to_common_fields(self, tmp_path: Path) -> None:
        """first_done is when the fastest thread finished, so only last_done covers the whole phase."""
        result = Elbencho(write_json_lines(tmp_path / "json_output.0", [elbencho_phase()]))

        assert result.source == "elbencho"
        assert result.operation == "write", "operation should be the lowercase phase type"
        assert result.blocksize == "5242880", "blocksize should be config.block_size in bytes"
        assert result.number_of_jobs == "4", "number_of_jobs should be config.threads"
        assert result.global_options == {"number_of_jobs": "4", "blocksize": "5242880", "runtime_seconds": "30.0"}
        io_details = result.io_details
        assert float(io_details["iops"]) == pytest.approx(60.0), "iops should come from last_done, not first_done"
        assert io_details["bandwidth_bytes"] == "314572800"
        assert io_details["io_bytes"] == "9437184000"
        assert float(io_details["latency"]) == pytest.approx(265_000_000.0), "latency should be avg_us in ns"
        assert io_details["total_ios"] == "18", "total_ios should be the histogram count"

    def test_std_deviation_is_the_sample_deviation_of_histogram_bucket_midpoints(self, tmp_path: Path) -> None:
        """elbencho reports no deviation, so it is estimated from the latency histogram."""
        phase = elbencho_phase(avg_us="200", buckets=(("0-200us", "2"), ("200-400us", "2")))
        result = Elbencho(write_json_lines(tmp_path / "json_output.0", [phase]))

        expected_us = math.sqrt((2 * 100**2 + 2 * 100**2) / 3)
        assert float(result.io_details["std_deviation"]) == pytest.approx(expected_us * 1000), "result is in ns"
        assert result.io_details["total_ios"] == "4", "total_ios should sum every bucket"

    def test_open_ended_histogram_bucket_counts_at_its_start(self, tmp_path: Path) -> None:
        """The last bucket has no upper bound to take a midpoint with."""
        phase = elbencho_phase(avg_us="600", buckets=(("100-300us", "1"), ("1000+us", "1")))
        result = Elbencho(write_json_lines(tmp_path / "json_output.0", [phase]))

        expected_us = math.sqrt(((200 - 600) ** 2 + (1000 - 600) ** 2) / 1)
        assert float(result.io_details["std_deviation"]) == pytest.approx(expected_us * 1000)

    def test_single_io_has_zero_std_deviation(self, tmp_path: Path) -> None:
        """A sample of one has no spread, rather than dividing by zero."""
        phase = elbencho_phase(avg_us="150", buckets=(("100-200us", "1"),))
        result = Elbencho(write_json_lines(tmp_path / "json_output.0", [phase]))

        assert float(result.io_details["std_deviation"]) == 0.0, "a sample of one has no spread"

    def test_bucket_management_phases_are_not_data_phases(self, tmp_path: Path) -> None:
        """MKBUCKETS precedes WRITE in the file but has no IO to report."""
        file_path = write_json_lines(tmp_path / "json_output.0", [mkbuckets_phase(), elbencho_phase("WRITE")])

        result = Elbencho(file_path)

        assert result.operation == "write", "the MKBUCKETS line should be skipped"

    def test_phase_number_selects_the_read_phase_of_a_readwrite_run(self, tmp_path: Path) -> None:
        """A readwrite run records its READ phase after the WRITE phase."""
        phases = [elbencho_phase("WRITE", iops="60"), elbencho_phase("READ", iops="90")]
        file_path = write_json_lines(tmp_path / "json_output.0", phases)

        result = Elbencho(file_path, phase_number=1)

        assert result.operation == "read"
        assert float(result.io_details["iops"]) == pytest.approx(90.0)

    def test_iodepth_prefers_total_iodepth_from_the_path(self, tmp_path: Path) -> None:
        """Each bucket process sees only its share of the depth, so the path gives the aggregate."""
        run_cell = tmp_path / "elbencho/mode-write/blocksize-5242880/numjobs-004/total_iodepth-8/iodepth-000002"
        result = Elbencho(write_json_lines(run_cell / "json_output.0", [elbencho_phase(io_depth="2")]))

        assert result.iodepth == "8", "a multi-bucket run should report its aggregate depth"

    def test_iodepth_falls_back_to_config_io_depth(self, tmp_path: Path) -> None:
        """Without a total_iodepth directory the phase's own depth is used."""
        result = Elbencho(write_json_lines(tmp_path / "json_output.0", [elbencho_phase(io_depth="4")]))

        assert result.iodepth == "4"

    def test_phase_without_io_gives_all_zero_io_details(self, tmp_path: Path) -> None:
        """elbencho omits the counters of a phase that did no IO."""
        result = Elbencho(write_json_lines(tmp_path / "json_output.0", [elbencho_phase(iops=None)]))

        assert result.io_details == {
            "io_bytes": "0",
            "bandwidth_bytes": "0",
            "iops": "0.0",
            "latency": "0.0",
            "std_deviation": "0.0",
            "total_ios": "0",
        }

    def test_timeseries_is_not_supported(self, tmp_path: Path) -> None:
        """elbencho writes no per-interval log to build a time series from."""
        result = Elbencho(write_json_lines(tmp_path / "json_output.0", [elbencho_phase()]))

        assert result.get_timeseries_data() is None


class TestElbenchoValidation:
    """Malformed results fail loudly, naming the key and the file."""

    @pytest.mark.parametrize(
        ("section", "key"),
        [
            ("phase", "config"),
            ("phase", "last_done"),
            ("config", "threads"),
            ("config", "block_size"),
            ("config", "io_depth"),
            ("last_done", "elapsed_time_ms"),
            ("last_done", "latency"),
            ("io_latency", "avg_us"),
            ("io_latency", "histogram"),
        ],
    )
    def test_missing_key_in_data_phase_raises(self, tmp_path: Path, section: str, key: str) -> None:
        """A truncated result must fail loudly rather than be reported as zero."""
        phase = elbencho_phase()
        containers: dict[str, dict[str, Any]] = {
            "phase": phase,
            "config": phase["config"],
            "last_done": phase["last_done"],
            "io_latency": phase["last_done"]["latency"]["IO"],
        }
        del containers[section][key]
        file_path = write_json_lines(tmp_path / "json_output.0", [phase])

        with pytest.raises(ValueError, match=rf"'{key}'.*json_output\.0"):
            Elbencho(file_path)

    def test_file_without_data_phase_raises(self, tmp_path: Path) -> None:
        """A file with only bucket management has nothing to report."""
        file_path = write_json_lines(tmp_path / "json_output.0", [mkbuckets_phase()])

        with pytest.raises(ValueError, match=r"no WRITE or READ phase.*json_output\.0"):
            Elbencho(file_path)

    def test_non_numeric_value_raises(self, tmp_path: Path) -> None:
        """elbencho writes every value as a string, so each one is checked."""
        file_path = write_json_lines(tmp_path / "json_output.0", [elbencho_phase(iops="lots")])

        with pytest.raises(ValueError, match=r"'iops'.*json_output\.0"):
            Elbencho(file_path)

    def test_line_that_is_not_json_raises(self, tmp_path: Path) -> None:
        """A garbled line names the file it came from."""
        file_path = tmp_path / "json_output.0"
        file_path.write_text("not json\n")

        with pytest.raises(ValueError, match=r"json_output\.0"):
            Elbencho(file_path)


class TestElbenchoResource:
    """elbencho's cpu% is a system-wide figure for the file's data phases."""

    def test_cpu_comes_from_last_done(self, tmp_path: Path) -> None:
        """cpu% is read from the end of the phase, like the IO results."""
        file_path = write_json_lines(tmp_path / "json_output.0", [mkbuckets_phase(), elbencho_phase(cpu="12")])

        resource = ElbenchoResource(file_path)

        assert resource.source == "elbencho"
        assert resource.get() == {"source": "elbencho", "cpu": "12.00", "memory": "0.00"}

    def test_cpu_of_a_readwrite_run_is_weighted_by_phase_duration(self, tmp_path: Path) -> None:
        """A longer phase contributes more of the file's cpu usage."""
        phases = [
            elbencho_phase("WRITE", cpu="10", elapsed_time_ms="1000"),
            elbencho_phase("READ", cpu="40", elapsed_time_ms="3000"),
        ]
        resource = ElbenchoResource(write_json_lines(tmp_path / "json_output.0", phases))

        assert float(resource.cpu) == pytest.approx(32.5), "(10 * 1s + 40 * 3s) / 4s"


class TestElbenchoS3RunResult:
    """ElbenchoS3 turns the run cells of one workload directory into the intermediate format."""

    def test_readwrite_file_yields_a_write_and_a_read_operation(self, tmp_path: Path) -> None:
        """Each data phase of one file becomes its own operation."""
        phases = [mkbuckets_phase(), elbencho_phase("WRITE", iops="60"), elbencho_phase("READ", iops="90")]
        write_json_lines(tmp_path / RUN_CELL / "json_output.0", phases)

        data = ElbenchoS3(tmp_path, "json_output").get()

        assert set(data) == {"write", "read"}
        read_entry = data["read"]["4"]["5242880"]["4"]
        assert isinstance(read_entry, dict)
        assert float(str(read_entry["iops"])) == pytest.approx(90.0)

    def test_file_with_two_phases_of_the_same_type_raises(self, tmp_path: Path) -> None:
        """Phases in one file ran one after another, so summing them as concurrent would inflate the results."""
        phases = [elbencho_phase("WRITE"), elbencho_phase("WRITE")]
        write_json_lines(tmp_path / RUN_CELL / "json_output.0", phases)

        with pytest.raises(ValueError, match=r"more than one WRITE phase.*json_output\.0"):
            ElbenchoS3(tmp_path, "json_output").get()

    def test_bucket_processes_of_a_multi_bucket_run_are_summed(self, tmp_path: Path) -> None:
        """Bucket processes run concurrently, so their IO adds up while system cpu does not."""
        run_cell = (
            tmp_path / "w.client1/elbencho/mode-write/blocksize-5242880/numjobs-004/total_iodepth-8/iodepth-000002"
        )
        for index in range(2):
            write_json_lines(run_cell / f"json_output.{index}", [elbencho_phase(io_depth="2", iops="60", cpu="20")])

        data = ElbenchoS3(tmp_path, "json_output").get()

        entry = data["write"]["4"]["5242880"]["8"]
        assert isinstance(entry, dict)
        assert float(str(entry["iops"])) == pytest.approx(120.0), "bucket processes should be summed"
        assert entry["total_ios"] == "36"
        cpu = entry["cpu"]
        assert isinstance(cpu, dict)
        assert float(cpu["elbencho"]) == pytest.approx(20.0), "system-wide cpu should be averaged, not summed"

    def test_factory_finds_elbencho_from_the_workload_directory(self, tmp_path: Path) -> None:
        """The elbencho directory inside <workload>.<client> picks the elbencho run result."""
        workload_directory = tmp_path / "write_small.client1"
        write_json_lines(
            workload_directory / "elbencho/mode-write/blocksize-1/numjobs-001/iodepth-000001/json_output.0", []
        )

        result = get_run_result_from_directory_name(workload_directory, "json_output")

        assert isinstance(result, ElbenchoS3)
        assert result.type == "elbencho"


class TestElbenchoCommonOutput:
    """End to end: an archive of elbencho results becomes visualisation/<bs>_<numjobs>_<op>.json."""

    def _write_archive(self, archive: Path) -> Path:
        testrun = archive / "results/00000000/id-0123abcd"
        write_json_lines(
            testrun / RUN_CELL / "json_output.0",
            [mkbuckets_phase(), elbencho_phase(avg_us="200", buckets=(("0-200us", "2"), ("200-400us", "2")))],
        )
        return testrun / "write_small.client1"

    def test_formatter_writes_the_common_format_file(self, tmp_path: Path) -> None:
        """The formatter writes the same common format file as for fio."""
        workload_directory = self._write_archive(tmp_path)

        CommonOutputFormatter(str(tmp_path)).process()

        output_file = workload_directory / "visualisation/5242880_4_write.json"
        assert output_file.exists(), f"expected {output_file}"
        output = json.loads(output_file.read_text())
        assert output["benchmark"] == "elbencho"
        assert output["number_of_jobs"] == "4"
        assert float(output["maximum_iops"]) == pytest.approx(60.0)
        assert float(output["latency_at_max_iops"]) == pytest.approx(0.2), "200us average latency, in ms"
        assert float(output["maximum_cpu_usage"]) == pytest.approx(12.0)
        iodepth_entry = output["4"]
        assert iodepth_entry["blocksize"] == "5242880"
        assert iodepth_entry["total_ios"] == "4"
        assert iodepth_entry["cpu"] == {"elbencho": "12.00"}

    def test_timeseries_formatter_skips_elbencho(self, tmp_path: Path) -> None:
        """The time-series formatter must not fail on results with no time series."""
        workload_directory = self._write_archive(tmp_path)

        TimeSeriesOutputFormatter(str(tmp_path)).process()

        assert not list(workload_directory.glob("**/*_timeseries.json")), "elbencho has no time-series data"
