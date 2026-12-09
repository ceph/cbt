"""Unit tests for the optional fio buffer_pattern option"""

# pyright: strict, reportPrivateUsage=false
#
# We are OK to ignore private use in unit tests as the whole point of the tests
# is to validate the functions contained in the module

import shlex
import unittest
from typing import Any, Optional
from unittest.mock import MagicMock, patch

import benchmarkfactory
import settings
from cluster.ceph import Ceph
from command.rbd_fio_command import RbdFioCommand
from workloads.workload import Workload
from workloads.workload_types import WorkloadType
from workloads.workloads import Workloads

PATTERN_FILE = "/home/user/patterns/zeros_4k_tailff_64k.bin"
# Paths that need shell quoting: a space, a double quote and a $. (A single quote cannot be used
# at all: fio's buffer_pattern parser ends the file name at the next single quote.)
AWKWARD_PATHS = ["/home/user/my patterns/a b.bin", '/tmp/say "hi".bin', "/tmp/$HOME.bin"]


def fio_argument(path: str) -> str:
    """The --buffer_pattern argument fio must receive: the path in single quotes"""
    return f"--buffer_pattern='{path}'"


def fio_arguments(command: str) -> list[str]:
    """The arguments a shell passes to the programs in command, i.e. after shell quote removal"""
    return shlex.split(command)


class TestRbdFioCommandBufferPattern(unittest.TestCase):
    """Tests that the workloads fio command line includes buffer_pattern only when set"""

    def _command_line(self, extra_options: dict[str, str]) -> str:
        options: dict[str, str] = {
            "mode": "randwrite",
            "op_size": "1048576",
            "iodepth": "8",
            "numjobs": "1",
            "target_number": "0",
            "name": "1Mrandomwrite",
            "poolname": "rbd_replicated",
            "rbdname": "cbt-librbdfio",
        }
        options.update(extra_options)
        command = RbdFioCommand(options, "/tmp/test_run/1Mrandomwrite")
        command.set_executable("/usr/local/bin/fio")
        return command.get()

    def test_buffer_pattern_reaches_fio_in_single_quotes(self) -> None:
        """fio receives --buffer_pattern='<path>' when buffer_pattern is set"""
        command = self._command_line({"buffer_pattern": PATTERN_FILE})
        self.assertIn(fio_argument(PATTERN_FILE), fio_arguments(command))

    def test_path_needing_shell_quoting_reaches_fio_intact(self) -> None:
        """Paths containing spaces, double quotes or $ still reach fio unchanged, in single quotes"""
        for path in AWKWARD_PATHS:
            with self.subTest(path=path):
                command = self._command_line({"buffer_pattern": path})
                self.assertIn(fio_argument(path), fio_arguments(command))

    def test_buffer_pattern_not_added_when_absent(self) -> None:
        """The fio command has no --buffer_pattern when buffer_pattern is not set"""
        self.assertNotIn("buffer_pattern", self._command_line({}))

    def test_buffer_pattern_not_added_when_empty(self) -> None:
        """The fio command has no --buffer_pattern when buffer_pattern is ''"""
        self.assertNotIn("buffer_pattern", self._command_line({"buffer_pattern": ""}))


class TestWorkloadBufferPattern(unittest.TestCase):
    """Tests that a global buffer_pattern reaches workloads and can be overridden per workload"""

    def _commands(self, workload_options: WorkloadType, global_options: WorkloadType) -> list[str]:
        workload = Workload("test_workload", workload_options, "/tmp/test_run/")
        workload.add_global_options(global_options)
        workload.set_benchmark_type("rbdfio")
        workload.set_executable("/usr/local/bin/fio")
        commands: list[str] = []
        for _, command_list in workload.get_commands_list():
            commands.extend(command_list)
        return commands

    def _workload_options(self) -> WorkloadType:
        return {"mode": "randwrite", "op_size": "65536", "numjobs": ["1"], "total_iodepth": ["16"]}

    def test_global_buffer_pattern_used_by_every_command(self) -> None:
        """A global buffer_pattern is used by the fio command for every volume"""
        commands = self._commands(self._workload_options(), {"buffer_pattern": PATTERN_FILE, "volumes_per_client": "4"})
        self.assertEqual(len(commands), 4)
        for command in commands:
            self.assertIn(fio_argument(PATTERN_FILE), fio_arguments(command))

    def test_workload_can_disable_global_buffer_pattern(self) -> None:
        """buffer_pattern: '' in a workload turns off the global buffer_pattern"""
        options = self._workload_options()
        options["buffer_pattern"] = ""
        commands = self._commands(options, {"buffer_pattern": PATTERN_FILE})
        self.assertTrue(commands)
        for command in commands:
            self.assertNotIn("buffer_pattern", command)

    def test_workload_can_use_a_different_pattern(self) -> None:
        """A workload's own buffer_pattern overrides the global one"""
        options = self._workload_options()
        options["buffer_pattern"] = "/other/random_64k.bin"
        commands = self._commands(options, {"buffer_pattern": PATTERN_FILE})
        self.assertTrue(commands)
        for command in commands:
            self.assertIn(fio_argument("/other/random_64k.bin"), fio_arguments(command))

    def test_no_buffer_pattern_by_default(self) -> None:
        """Without buffer_pattern no fio command has --buffer_pattern"""
        for command in self._commands(self._workload_options(), {}):
            self.assertNotIn("buffer_pattern", command)


class TestWorkloadsBufferPatternFromConfig(unittest.TestCase):
    """Tests that buffer_pattern in the librbdfio yaml section reaches the generated workload commands"""

    def _workloads(self, configuration: dict[str, Any]) -> Workloads:
        workloads = Workloads(configuration, "/tmp/test_run/")
        workloads.set_benchmark_type("rbdfio")
        workloads.set_executable("/usr/local/bin/fio")
        return workloads

    def _commands(self, configuration: dict[str, Any]) -> list[str]:
        commands: list[str] = []
        for _, command_list in self._workloads(configuration).command_groups():
            commands.extend(command_list)
        return commands

    def _configuration(self, buffer_pattern: Optional[str]) -> dict[str, Any]:
        configuration: dict[str, Any] = {
            "volumes_per_client": [2],
            "poolname": "rbd_replicated",
            "workloads": {
                "precondition": {"mode": "randwrite", "op_size": 65536, "numjobs": [1], "total_iodepth": [2]},
                "4krandomwrite": {"mode": "randwrite", "op_size": 4096, "numjobs": [1], "total_iodepth": [2, 4]},
            },
        }
        if buffer_pattern is not None:
            configuration["buffer_pattern"] = buffer_pattern
        return configuration

    def test_buffer_pattern_in_config_reaches_every_workload_command(self) -> None:
        """buffer_pattern in the benchmark yaml reaches every workload's fio commands"""
        commands = self._commands(self._configuration(PATTERN_FILE))
        self.assertEqual(len(commands), 6)  # (1 + 2) parameter sets x 2 volumes
        for command in commands:
            self.assertIn(fio_argument(PATTERN_FILE), fio_arguments(command))

    def test_no_buffer_pattern_in_config_means_no_option(self) -> None:
        """Without buffer_pattern in the benchmark yaml no fio command has --buffer_pattern"""
        commands = self._commands(self._configuration(None))
        self.assertTrue(commands)
        for command in commands:
            self.assertNotIn("buffer_pattern", command)

    def test_workload_can_disable_buffer_pattern_from_config(self) -> None:
        """buffer_pattern: '' on one workload turns it off there while the others keep it"""
        configuration = self._configuration(PATTERN_FILE)
        configuration["workloads"]["precondition"]["buffer_pattern"] = ""
        for output_directory, command_list in self._workloads(configuration).command_groups():
            for command in command_list:
                if "/precondition/" in output_directory:
                    self.assertNotIn("buffer_pattern", command)
                else:
                    self.assertIn(fio_argument(PATTERN_FILE), fio_arguments(command))


class TestLibrbdFioBufferPattern(unittest.TestCase):
    """Tests for buffer_pattern in the LibrbdFio benchmark (original-style run and prefill)"""

    cluster: Any

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file="tools/invariant.yaml")  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call]

    def _make_benchmark(self, **options: Any) -> Any:
        config: dict[str, Any] = {"iteration": 0}
        config.update(options)
        benchmark = benchmarkfactory.get_object(  # type: ignore[no-untyped-call]
            "/tmp", self.cluster, "librbdfio", config
        )
        self.assertIsNotNone(benchmark, "librbdfio benchmark should be created by the factory")
        return benchmark

    def test_buffer_pattern_defaults_to_none(self) -> None:
        """The benchmark's buffer_pattern attribute is None when not configured"""
        self.assertIsNone(self._make_benchmark().buffer_pattern)

    def test_mkfiocmd_passes_buffer_pattern_to_fio_in_single_quotes(self) -> None:
        """mkfiocmd() makes fio receive --buffer_pattern='<path>' when buffer_pattern is set"""
        benchmark = self._make_benchmark(buffer_pattern=PATTERN_FILE)
        self.assertIn(fio_argument(PATTERN_FILE), fio_arguments(benchmark.mkfiocmd(0)))

    def test_mkfiocmd_path_needing_shell_quoting_reaches_fio_intact(self) -> None:
        """mkfiocmd() passes paths containing spaces, double quotes or $ to fio unchanged"""
        for path in AWKWARD_PATHS:
            with self.subTest(path=path):
                benchmark = self._make_benchmark(buffer_pattern=path)
                self.assertIn(fio_argument(path), fio_arguments(benchmark.mkfiocmd(0)))

    def test_mkfiocmd_omits_buffer_pattern_when_not_set(self) -> None:
        """mkfiocmd() has no --buffer_pattern when buffer_pattern is not set"""
        self.assertNotIn("buffer_pattern", self._make_benchmark().mkfiocmd(0))

    def test_mkfiocmd_omits_buffer_pattern_when_none_or_empty(self) -> None:
        """mkfiocmd() has no --buffer_pattern when buffer_pattern is None or ''"""
        for value in (None, ""):
            with self.subTest(value=value):
                self.assertNotIn("buffer_pattern", self._make_benchmark(buffer_pattern=value).mkfiocmd(0))

    @patch("benchmark.librbdfio.common.pdsh")
    def test_prefill_never_uses_buffer_pattern(self, mock_pdsh: MagicMock) -> None:
        """prefill() never passes --buffer_pattern, even when buffer_pattern is set"""
        benchmark = self._make_benchmark(buffer_pattern=PATTERN_FILE, volumes_per_client=2)
        benchmark.prefill()
        commands = [call.args[1] for call in mock_pdsh.call_args_list]
        self.assertEqual(len(commands), 2, "prefill should run one fio command per volume")
        for command in commands:
            self.assertIn("--rw=write", command)
            self.assertNotIn("buffer_pattern", command)


if __name__ == "__main__":
    unittest.main()
