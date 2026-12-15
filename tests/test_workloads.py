"""Unit tests for the Workloads class"""

# pyright: strict, reportPrivateUsage=false
#
# We are OK to ignore private use in unit tests as the whole point of the tests
# is to validate the functions contained in the module

import unittest
from typing import Any, Optional
from unittest.mock import MagicMock, patch

from workloads.workload import Workload
from workloads.workloads import Workloads


class TestWorkloads(unittest.TestCase):
    """Tests for the Workloads class"""

    def setUp(self) -> None:
        """Set up test fixtures"""
        self.base_run_directory = "/tmp/test_run/"
        self.benchmark_configuration: dict[str, Any] = {
            "time": "300",
            "ramp": "30",
            "mode": "randwrite",
            "iodepth": ["4", "8"],
            "numjobs": ["1", "2"],
            "workloads": {
                "workload1": {
                    "mode": "randread",
                    "iodepth": ["16"],
                },
                "workload2": {
                    "mode": "randwrite",
                    "numjobs": ["4"],
                },
            },
        }

    def _create_workloads(self, configuration: Optional[dict[str, Any]] = None) -> Workloads:
        """Helper to create a Workloads instance"""
        if configuration is None:
            configuration = self.benchmark_configuration
        return Workloads(configuration, self.base_run_directory)

    def test_workloads_initialization(self) -> None:
        """Test that Workloads initializes correctly"""
        workloads: Workloads = self._create_workloads()

        self.assertIsNotNone(workloads)
        self.assertTrue(workloads.exist())
        self.assertEqual(len(workloads._workloads), 2)

    def test_workloads_initialization_no_workloads(self) -> None:
        """Test initialization when no workloads are defined"""
        config: dict[str, Any] = {
            "time": "300",
            "mode": "randwrite",
        }
        workloads: Workloads = self._create_workloads(config)

        self.assertIsNotNone(workloads)
        self.assertFalse(workloads.exist())
        self.assertEqual(len(workloads._workloads), 0)

    def test_exist_with_workloads(self) -> None:
        """Test exist() returns True when workloads are defined"""
        workloads: Workloads = self._create_workloads()

        self.assertTrue(workloads.exist())

    def test_exist_without_workloads(self) -> None:
        """Test exist() returns False when no workloads are defined"""
        config: dict[str, Any] = {"time": "300"}
        workloads: Workloads = self._create_workloads(config)

        self.assertFalse(workloads.exist())

    def test_get_names(self) -> None:
        """Test getting workload names"""
        workloads: Workloads = self._create_workloads()

        names = workloads.get_names()

        self.assertIn("workload1", names)
        self.assertIn("workload2", names)

    def test_set_benchmark_type(self) -> None:
        """Test setting the benchmark type"""
        workloads: Workloads = self._create_workloads()
        benchmark_type = "fio"

        workloads.set_benchmark_type(benchmark_type)

        self.assertEqual(workloads._benchmark_type, benchmark_type)

    def test_set_executable(self) -> None:
        """Test setting the executable path"""
        workloads: Workloads = self._create_workloads()
        executable_path = "/usr/bin/fio"

        workloads.set_executable(executable_path)

        self.assertEqual(workloads._executable, executable_path)

    def test_get_base_run_directory(self) -> None:
        """Test getting the base run directory"""
        workloads: Workloads = self._create_workloads()

        base_dir: str = workloads.get_base_run_directory()

        self.assertEqual(base_dir, self.base_run_directory)

    def test_get_global_options_from_configuration(self) -> None:
        """Test extracting global options from configuration"""
        workloads: Workloads = self._create_workloads()

        # Global options should include everything except 'workloads' and 'prefill'
        self.assertIn("time", workloads._global_options)
        self.assertIn("ramp", workloads._global_options)
        self.assertIn("mode", workloads._global_options)
        self.assertNotIn("workloads", workloads._global_options)

    def test_get_global_options_excludes_prefill(self) -> None:
        """Test that prefill is excluded from global options"""
        config: dict[str, Any] = {
            "time": "300",
            "prefill": {"blocksize": "4M"},
            "workloads": {
                "test": {"mode": "randwrite"},
            },
        }
        workloads: Workloads = self._create_workloads(config)

        self.assertNotIn("prefill", workloads._global_options)

    @patch("workloads.workloads.pdsh_checked")
    @patch("workloads.workloads.make_remote_dir")
    @patch("workloads.workloads.MonitoringFactory")
    @patch("workloads.workloads.getnodes")
    @patch("workloads.workloads.sleep")
    def test_run_with_workloads(
        self,
        mock_sleep: MagicMock,
        mock_getnodes: MagicMock,
        mock_monitoring: MagicMock,
        mock_make_remote_dir: MagicMock,
        mock_pdsh: MagicMock,
    ) -> None:
        """Test running workloads"""
        mock_getnodes.return_value = "client1,client2"
        mock_process: MagicMock = MagicMock()
        mock_pdsh.return_value = mock_process

        workloads: Workloads = self._create_workloads()
        workloads.set_benchmark_type("rbdfio")
        workloads.set_executable("/usr/bin/fio")

        workloads.run()

        # Verify monitoring was started and stopped
        self.assertTrue(mock_monitoring.start.called)
        self.assertTrue(mock_monitoring.stop.called)

    @patch("workloads.workloads.pdsh_checked")
    @patch("workloads.workloads.make_remote_dir")
    @patch("workloads.workloads.MonitoringFactory")
    @patch("workloads.workloads.getnodes")
    def test_run_with_script(
        self,
        mock_getnodes: MagicMock,
        mock_monitoring: MagicMock,
        mock_make_remote_dir: MagicMock,
        mock_pdsh: MagicMock,
    ) -> None:
        """Test running workloads with pre_workload_script"""
        mock_getnodes.return_value = "client1"
        mock_process: MagicMock = MagicMock()
        mock_pdsh.return_value = mock_process

        config: dict[str, Any] = {
            "time": "300",
            "workloads": {
                "test_workload": {
                    "mode": "randwrite",
                    "pre_workload_script": "/path/to/script.sh",
                },
            },
        }

        workloads: Workloads = self._create_workloads(config)
        workloads.set_benchmark_type("rbdfio")
        workloads.set_executable("/usr/bin/fio")

        workloads.run()

        # Verify script was executed
        script_calls = [call_args for call_args in mock_pdsh.call_args_list if "/path/to/script.sh" in str(call_args)]
        self.assertGreater(len(script_calls), 0)

    def test_run_without_benchmark_type(self) -> None:
        """Test that run() handles missing benchmark type gracefully"""
        workloads: Workloads = self._create_workloads()
        workloads.set_executable("/usr/bin/fio")

        # Should not raise an exception, just log an error
        workloads.run()

    def test_run_without_executable(self) -> None:
        """Test that run() handles missing executable gracefully"""
        workloads: Workloads = self._create_workloads()
        workloads.set_benchmark_type("rbdfio")

        # Should not raise an exception, just log an error
        workloads.run()

    def test_run_without_workloads(self) -> None:
        """Test that run() handles no workloads gracefully"""
        config: dict[str, Any] = {"time": "300"}
        workloads: Workloads = self._create_workloads(config)
        workloads.set_benchmark_type("rbdfio")
        workloads.set_executable("/usr/bin/fio")

        # Should not raise an exception, just log an error
        workloads.run()

    @patch("workloads.workloads.pdsh_checked")
    @patch("workloads.workloads.make_remote_dir")
    @patch("workloads.workloads.MonitoringFactory")
    @patch("workloads.workloads.getnodes")
    @patch("workloads.workloads.sleep")
    def test_run_with_ramp_time(
        self,
        mock_sleep: MagicMock,
        mock_getnodes: MagicMock,
        mock_monitoring: MagicMock,
        mock_make_remote_dir: MagicMock,
        mock_pdsh: MagicMock,
    ) -> None:
        """Test running workloads with ramp time"""
        mock_getnodes.return_value = "client1"
        mock_process: MagicMock = MagicMock()
        mock_pdsh.return_value = mock_process

        config: dict[str, Any] = {
            "time": "300",
            "ramp": "30",
            "workloads": {
                "test": {"mode": "randwrite"},
            },
        }

        workloads: Workloads = self._create_workloads(config)
        workloads.set_benchmark_type("rbdfio")
        workloads.set_executable("/usr/bin/fio")

        workloads.run()

        # Verify sleep was called with ramp time
        mock_sleep.assert_called_with(30)

    def test_create_configurations(self) -> None:
        """Test that workload configurations are created correctly"""
        workloads: Workloads = self._create_workloads()

        # Should have created 2 workload objects
        self.assertEqual(len(workloads._workloads), 2)

        # Check workload names
        workload_names: list[str] = [w.get_name() for w in workloads._workloads]
        self.assertIn("workload1", workload_names)
        self.assertIn("workload2", workload_names)

    def test_workload_inherits_global_options(self) -> None:
        """Test that workloads inherit global options"""
        workloads: Workloads = self._create_workloads()

        # Each workload should have access to global options
        for workload in workloads._workloads:
            # Global options should be available
            self.assertIn("time", workload._all_options)
            self.assertEqual(workload._all_options["time"], "300")

    def test_workload_local_options_override_global(self) -> None:
        """Test that local workload options override global options"""
        workloads: Workloads = self._create_workloads()

        # Find workload1 which has mode: randread (overriding global randwrite)
        workload1: Workload = next(w for w in workloads._workloads if w.get_name() == "workload1")

        # Local mode should override global mode
        self.assertEqual(workload1._all_options["mode"], "randread")

    def test_list_conversion_in_global_options(self) -> None:
        """Test that list values in configuration are preserved"""
        workloads: Workloads = self._create_workloads()

        # iodepth is a list in the configuration
        self.assertIsInstance(workloads._global_options["iodepth"], list)
        self.assertEqual(workloads._global_options["iodepth"], ["4", "8"])

    def test_string_conversion_in_global_options(self) -> None:
        """Test that non-list scalar values in global config are converted to strings"""
        config: dict[str, Any] = {
            "time": 300,  # int
            "ramp": 30,  # int
            "workloads": {
                "test": {"mode": "randwrite"},
            },
        }
        workloads: Workloads = self._create_workloads(config)

        # Should be converted to strings
        self.assertIsInstance(workloads._global_options["time"], str)
        self.assertEqual(workloads._global_options["time"], "300")

    def test_int_elements_in_global_list_options_are_stringified(self) -> None:
        """Test that integer elements inside a list in global config are converted to strings.

        YAML can produce list[int] for values like 'total_iodepth: [16, 32]'.
        all_configs() unpacks list elements directly into the options dict, so
        each element must be a str before it reaches FioCommand.
        """
        config: dict[str, Any] = {
            "total_iodepth": [16, 32],  # list of ints from YAML
            "workloads": {
                "test": {"mode": "randwrite"},
            },
        }
        workloads: Workloads = self._create_workloads(config)

        iodepth_list = workloads._global_options["total_iodepth"]
        self.assertIsInstance(iodepth_list, list)
        for element in iodepth_list:
            self.assertIsInstance(element, str, f"Expected str, got {type(element)} for value {element!r}")

    def test_scalar_non_str_in_workload_options_are_stringified(self) -> None:
        """Test that scalar non-str values in workload-specific options are converted to strings.

        Values such as 'time: 600' or 'numjobs: 1' arrive as int from YAML
        and must be str before reaching FioCommand.
        """
        config: dict[str, Any] = {
            "workloads": {
                "test": {
                    "mode": "randwrite",
                    "time": 600,  # int
                    "numjobs": 1,  # int
                    "monitor": False,  # bool
                },
            },
        }
        workloads: Workloads = self._create_workloads(config)

        workload = workloads._workloads[0]
        for key in ("time", "numjobs", "monitor"):
            value = workload._all_options[key]
            self.assertIsInstance(value, str, f"Expected str for '{key}', got {type(value)} ({value!r})")

        self.assertEqual(workload._all_options["time"], "600")
        self.assertEqual(workload._all_options["numjobs"], "1")
        self.assertEqual(workload._all_options["monitor"], "false")

    def test_int_elements_in_workload_list_options_are_stringified(self) -> None:
        """Test that integer elements inside a list in workload-specific options are converted to strings.

        A workload option like 'total_iodepth: [16, 32]' from YAML produces
        list[int]; all_configs() unpacks those integers straight into the
        options dict that FioCommand receives, so they must be strings first.
        """
        config: dict[str, Any] = {
            "workloads": {
                "test": {
                    "mode": "randwrite",
                    "total_iodepth": [16, 32],  # list of ints from YAML
                },
            },
        }
        workloads: Workloads = self._create_workloads(config)

        workload = workloads._workloads[0]
        iodepth_list = workload._all_options["total_iodepth"]
        self.assertIsInstance(iodepth_list, list)
        for element in iodepth_list:
            self.assertIsInstance(element, str, f"Expected str, got {type(element)} for value {element!r}")


class TestNullOptionsAreDropped(unittest.TestCase):
    """A yaml key written with no value (``total_iodepth:``) parses as None.

    These go through Workloads rather than constructing a Workload directly,
    because the stringifying is what a None has to survive and it only happens
    here.
    """

    @staticmethod
    def _elbencho_commands(config: dict[str, Any]) -> list[tuple[str, list[str]]]:
        workloads = Workloads(config, "/tmp/run/")
        workloads.set_benchmark_type("elbencho")
        workloads.set_executable("/usr/local/bin/elbencho")
        return list(workloads.command_groups())

    def test_null_workload_option_is_absent_not_the_string_none(self) -> None:
        workload = Workloads(
            {"workloads": {"test": {"mode": "randwrite", "total_iodepth": None}}},
            "/tmp/run/",
        )._workloads[0]

        self.assertNotIn(
            "total_iodepth",
            workload._all_options,
            "a valueless yaml key must be dropped, not stringified to 'None'",
        )

    def test_null_global_option_is_absent_not_the_string_none(self) -> None:
        workloads = Workloads(
            {"total_iodepth": None, "workloads": {"test": {"mode": "randwrite"}}},
            "/tmp/run/",
        )

        self.assertNotIn("total_iodepth", workloads._global_options)

    def test_null_total_iodepth_falls_back_to_plain_iodepth(self) -> None:
        # The whole point of dropping the key: a null total_iodepth must leave
        # the plain iodepth path intact rather than reaching int("None").
        groups = self._elbencho_commands(
            {
                "workloads": {
                    "test": {
                        "mode": "write",
                        "s3_bucket": "bkt",
                        "threads": 4,
                        "iodepth": 8,
                        "total_iodepth": None,
                    }
                }
            }
        )

        self.assertEqual(1, len(groups), "expected a single run cell")
        output_directory, commands = groups[0]
        self.assertNotIn("total_iodepth", output_directory, "a null total_iodepth must not add a path segment")
        self.assertIn("iodepth-000008", output_directory)
        self.assertEqual(1, len(commands), "a null total_iodepth must not fan out into buckets")
        self.assertIn("--iodepth 8", commands[0])

    def test_null_time_alongside_duration_is_not_mutually_exclusive(self) -> None:
        # Same root cause: a stringified None reads as a value that is set, so
        # a null time next to a duration used to trip the exclusivity check.
        workloads = Workloads(
            {"time": None, "workloads": {"test": {"mode": "write", "duration": 30}}},
            "/tmp/run/",
        )

        self.assertEqual(30, workloads.estimate_duration())


class TestNullOptionsAreDroppedForFio(unittest.TestCase):
    """The null-drop is shared with the fio path, so pin the fio CLI it produces.

    Dropping the key is what lets each option fall back to its own default; a
    stringified ``"None"`` reached the command line verbatim instead.
    """

    @staticmethod
    def _rbdfio_command(workload_options: dict[str, Any]) -> str:
        workloads = Workloads({"workloads": {"t": workload_options}}, "/tmp/run/")
        workloads.set_benchmark_type("rbdfio")
        workloads.set_executable("/usr/bin/fio")
        groups = list(workloads.command_groups())
        return groups[0][1][0]

    def test_null_valued_keys_fall_back_to_their_defaults(self) -> None:
        command = self._rbdfio_command(
            {
                "mode": "randwrite",
                "op_size": 4096,
                "output-format": None,
                "random_distribution": None,
                "log_avg_msec": None,
                "time": None,
                "ramp": None,
                "rate_iops": None,
                "procs_per_volume": None,
            }
        )

        self.assertIn("--output-format=json,normal", command, "a null key must not displace the fio default")
        for dropped in ("--random_distribution", "--log_avg_msec", "--runtime", "--ramp_time", "--rate_iops"):
            self.assertNotIn(dropped, command, f"{dropped} must be omitted, not passed as 'None'")
        self.assertIn("--numjobs=1", command, "a null procs_per_volume must fall back to one process")

    def test_norandommap_true_emits_the_flag(self) -> None:
        self.assertIn("--norandommap", self._rbdfio_command({"mode": "randwrite", "norandommap": True}))

    def test_norandommap_false_omits_the_flag(self) -> None:
        self.assertNotIn("--norandommap", self._rbdfio_command({"mode": "randwrite", "norandommap": False}))

    def test_null_norandommap_omits_the_flag(self) -> None:
        self.assertNotIn("--norandommap", self._rbdfio_command({"mode": "randwrite", "norandommap": None}))


if __name__ == "__main__":
    unittest.main()

# Made with Bob
