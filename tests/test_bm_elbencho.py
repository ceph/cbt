"""Unit tests for the Elbencho benchmark class.

Validates construction, config handling, factory integration,
CLI command building, run loop fan-out, and pdsh-free lifecycle.
"""

import os
import shutil
import tempfile
import unittest
from typing import Any, Optional
from unittest.mock import patch

import benchmarkfactory
import settings
from benchmark.elbencho import Elbencho
from cluster.ceph import Ceph
from remote.async_ssh import AsyncSSHExecutor

INVARIANT_YAML = "tools/invariant.yaml"

_MINIMAL_CONFIG: dict[str, Any] = {
    "iteration": 0,
    "benchmark": "elbencho",
}

_FULL_CONFIG: dict[str, Any] = {
    "iteration": 0,
    "benchmark": "elbencho",
    "cmd_path": "/opt/elbencho/bin/elbencho",
    "auth": {"config": "access_key=AKID;secret_key=<redacted>;url=http://rgw:7480;retry=9"},
    "workloads": {
        "write_small": {
            "s3_bucket": "cbt-benchmark",
            "mkdirs": True,
            "threads": [1, 4, 16],
            "iodepth": [1, 4, 16],
            "blocksize": ["4k", "128k"],
            "size": "4g",
            "num_objects": 1000,
            "mode": "write",
            "duration": 60,
        },
        "read_small": {
            "s3_bucket": "cbt-benchmark",
            "threads": [1, 4],
            "iodepth": [1, 4],
            "blocksize": ["4k"],
            "size": "4g",
            "num_objects": 1000,
            "mode": "read",
            "duration": 60,
        },
    },
}


class TestElbenchoDefaults(unittest.TestCase):

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def _make(self, config: Optional[dict[str, Any]] = None) -> Elbencho:
        cfg = dict(_MINIMAL_CONFIG, **(config or {}))
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    def test_returns_elbencho_instance(self) -> None:
        self.assertIsInstance(self._make(), Elbencho)

    def test_default_cmd_path(self) -> None:
        self.assertEqual("/usr/local/bin/elbencho", self._make().cmd_path)

    def test_default_auth_is_empty_dict(self) -> None:
        self.assertEqual({}, self._make().auth)

    def test_no_workloads_registered_by_default(self) -> None:
        self.assertFalse(self._make()._workloads.exist())

    def test_base_run_dir_set(self) -> None:
        b = self._make()
        self.assertIsNotNone(b.base_run_dir)
        self.assertIsInstance(b.base_run_dir, str)


class TestElbenchoExplicitConfig(unittest.TestCase):

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def _make(self) -> Elbencho:
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", dict(_FULL_CONFIG))  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    def test_custom_cmd_path(self) -> None:
        self.assertEqual("/opt/elbencho/bin/elbencho", self._make().cmd_path)

    def test_custom_auth(self) -> None:
        b = self._make()
        self.assertIn("config", b.auth)
        self.assertIn("access_key=AKID", b.auth["config"])

    def test_workloads_registered(self) -> None:
        self.assertTrue(self._make()._workloads.exist())

    def test_workload_names_preserved(self) -> None:
        names = self._make()._workloads.get_names()
        self.assertIn("write_small", names)
        self.assertIn("read_small", names)


class TestElbenchoValidation(unittest.TestCase):

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def _make(self, workloads: dict[str, Any]) -> Elbencho:
        cfg = dict(_MINIMAL_CONFIG, workloads=workloads)
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    def test_missing_mode_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"no_mode": {"s3_bucket": "test-bucket"}})
        self.assertIn("missing required key 'mode'", str(ctx.exception))

    def test_missing_s3_bucket_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"bad": {"mode": "write"}})
        self.assertIn("missing required key 's3_bucket'", str(ctx.exception))

    def test_non_integer_threads_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"bad": {"mode": "write", "s3_bucket": "b", "threads": ["bad_value"]}})
        self.assertIn("threads value 'bad_value' is not an integer", str(ctx.exception))

    def test_non_integer_iodepth_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"bad": {"mode": "write", "s3_bucket": "b", "iodepth": "not_a_number"}})
        self.assertIn("iodepth value 'not_a_number' is not an integer", str(ctx.exception))

    def test_string_integer_threads_accepted(self) -> None:
        # YAML may deserialise quoted integers as strings — "4" should be valid,
        # so construction must succeed without raising.
        b = self._make({"w": {"mode": "write", "s3_bucket": "b", "threads": ["4", 16]}})
        self.assertTrue(b._workloads.exist())

    def test_mixed_valid_invalid_threads_raises_on_bad_item(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "threads": [1, 4, "oops"]}})
        self.assertIn("threads value 'oops' is not an integer", str(ctx.exception))

    def test_non_dict_workloads_raises(self) -> None:
        cfg = dict(_MINIMAL_CONFIG, workloads=["not", "a", "dict"])
        with self.assertRaises(ValueError) as ctx:
            benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        self.assertIn("workloads must be a dict, got list", str(ctx.exception))

    def test_non_dict_workload_params_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": "write"})
        self.assertIn("workload 'w' must be a dict", str(ctx.exception))


class TestElbenchoExists(unittest.TestCase):

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def _make(self) -> Elbencho:
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", dict(_MINIMAL_CONFIG))  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    def test_exists_false_when_archive_dir_absent(self) -> None:
        b = self._make()
        b.archive_dir = "/tmp/__cbt_elbencho_no_such_dir_xyzzy__"
        self.assertFalse(b.exists())

    def test_exists_true_when_archive_dir_present(self) -> None:
        b = self._make()
        with tempfile.TemporaryDirectory() as tmpdir:
            b.archive_dir = tmpdir
            self.assertTrue(b.exists())


class TestBenchmarkFactoryIntegration(unittest.TestCase):

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def test_get_object_returns_elbencho(self) -> None:
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", dict(_MINIMAL_CONFIG))  # type: ignore[no-untyped-call, attr-defined]
        self.assertIsInstance(b, Elbencho)

    def test_unknown_benchmark_returns_none(self) -> None:
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "no_such_benchmark", dict(_MINIMAL_CONFIG))  # type: ignore[no-untyped-call, attr-defined]
        self.assertIsNone(b)

    def test_get_all_yields_single_instance_despite_list_valued_workload_params(self) -> None:
        settings.benchmarks = {
            "elbencho": {
                "cmd_path": "/usr/local/bin/elbencho",
                "auth": {},
                "workloads": {
                    "w": {
                        "s3_bucket": "b",
                        "threads": [1, 4, 16],
                        "iodepth": [1, 4, 16],
                        "blocksize": ["4k", "128k"],
                        "mode": "write",
                    }
                },
            }
        }
        objects = list(benchmarkfactory.get_all(self.archive_dir, self.cluster, 0))  # type: ignore[no-untyped-call, attr-defined]
        elbencho_objects = [o for o in objects if isinstance(o, Elbencho)]
        self.assertEqual(1, len(elbencho_objects))


# ---------------------------------------------------------------------------
# Run-loop tests
# ---------------------------------------------------------------------------


class TestRunLoop(unittest.TestCase):

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def setUp(self) -> None:
        # _run_workloads() wraps each command group in monitoring; stub it so
        # the run-loop tests don't touch real monitors.
        for target in (
            "monitoring.monitoring_factory.MonitoringFactory.start",
            "monitoring.monitoring_factory.MonitoringFactory.stop",
        ):
            patcher = patch(target)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _make(self, workloads: dict[str, Any]) -> Elbencho:
        cfg = dict(
            _MINIMAL_CONFIG,
            cmd_path="/usr/local/bin/elbencho",
            auth={},
            workloads=workloads,
        )
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_call_count_matches_run_matrix(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """2 blocksizes x 2 threads x 2 iodepths = 8 run cells."""
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": ["4k", "128k"],
                    "threads": [1, 4],
                    "iodepth": [1, 4],
                }
            }
        )
        b._run_workloads()
        self.assertEqual(8, mock_exec.call_count)

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_run_dir_path_structure(self, mock_exec: Any, mock_mkdir: Any) -> None:
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": ["4k"],
                    "threads": [16],
                    "iodepth": [4],
                }
            }
        )
        b._run_workloads()
        mkdir_calls = [c.args[1] for c in mock_mkdir.call_args_list]
        self.assertTrue(
            any("elbencho/write_4096/threads-016/iodepth-004" in d for d in mkdir_calls),
            f"Expected path segment not found in: {mkdir_calls}",
        )

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_stat_workload_skipped(self, mock_exec: Any, mock_mkdir: Any) -> None:
        mock_exec.return_value = []
        b = self._make({"w": {"s3_bucket": "bkt", "mode": "stat", "threads": [1], "iodepth": [1]}})
        b._run_workloads()
        mock_exec.assert_not_called()

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_scalar_threads_and_iodepth(self, mock_exec: Any, mock_mkdir: Any) -> None:
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": "4k",
                    "threads": 4,
                    "iodepth": 2,
                }
            }
        )
        b._run_workloads()
        self.assertEqual(1, mock_exec.call_count)

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_cell_emits_matching_command_and_byte_run_dir(self, mock_exec: Any, mock_mkdir: Any) -> None:
        # The run loop must feed elbencho the human blocksize (128k) while
        # naming the run directory with the byte count (131072). Mixing the two
        # up is a real regression risk, so pin both from a single cell.
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": ["128k"],
                    "threads": [8],
                    "iodepth": [16],
                    "size": "4g",
                }
            }
        )
        b._run_workloads()

        self.assertEqual(1, mock_exec.call_count)
        (cmd,) = mock_exec.call_args.args[1]
        self.assertIn("--block 128k", cmd)
        self.assertNotIn("--block 131072", cmd)  # byte count must not reach --block
        self.assertIn("--threads 8", cmd)
        self.assertIn("--iodepth 16", cmd)
        self.assertIn("--size 4g", cmd)
        self.assertTrue(cmd.endswith("s3://bkt/$(hostname -f)"))

        run_dirs = [c.args[1] for c in mock_mkdir.call_args_list]
        self.assertTrue(
            any("elbencho/write_131072/threads-008/iodepth-016" in d for d in run_dirs),
            f"byte-based run dir not found in: {run_dirs}",
        )


class TestElbenchoBooleanOptions(unittest.TestCase):
    """Boolean workload options as a test plan supplies them: real booleans, stringified by Workloads."""

    _FLAGS = ("--deldirs", "--s3nompcheck", "--mkdirs")

    cluster: Ceph

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call]

    def setUp(self) -> None:
        # run() writes benchmark_config.yaml into archive_dir, so give each test its own directory.
        self.archive_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.archive_dir)

        # run() wraps each command group in monitoring; stub it so the tests don't touch real monitors.
        for target in (
            "monitoring.monitoring_factory.MonitoringFactory.start",
            "monitoring.monitoring_factory.MonitoringFactory.stop",
        ):
            patcher = patch(target)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _run(self, **boolean_options: bool) -> str:
        """Run a one-cell write workload through Elbencho.run() and return the single command that was sent."""
        config = dict(
            _MINIMAL_CONFIG,
            cmd_path="/usr/local/bin/elbencho",
            auth={},
            workloads={
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": ["4k"],
                    "threads": [1],
                    "iodepth": [1],
                    **boolean_options,
                }
            },
        )
        benchmark = benchmarkfactory.get_object(  # type: ignore[no-untyped-call]
            self.archive_dir, self.cluster, "elbencho", config
        )
        assert isinstance(benchmark, Elbencho)

        with (
            patch.object(AsyncSSHExecutor, "run_command", return_value=[]) as run_command,
            patch.object(AsyncSSHExecutor, "make_remote_dir"),
            patch.object(AsyncSSHExecutor, "sync_files"),
            patch.object(Elbencho, "dropcaches"),
            patch.object(Ceph, "dump_config"),
            patch.object(Ceph, "set_osd_param"),
        ):
            benchmark.run()

        self.assertEqual(1, run_command.call_count)
        return str(run_command.call_args.args[1])

    def test_options_set_to_true_emit_their_flags(self) -> None:
        """A test plan with `deldirs: true` (and the others) reaches the command line as flags."""
        cmd = self._run(deldirs=True, s3nompcheck=True, mkdirs=True)

        for flag in self._FLAGS:
            self.assertIn(flag, cmd, f"{flag} must be emitted for an option set to true")

    def test_options_set_to_false_emit_no_flags(self) -> None:
        """Workloads stringifies False to "false", which must not switch the flags on."""
        cmd = self._run(deldirs=False, s3nompcheck=False, mkdirs=False)

        for flag in self._FLAGS:
            self.assertNotIn(flag, cmd, f"{flag} must not be emitted for an option set to false")


class TestElbenchoNoPdsh(unittest.TestCase):

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def _make(self) -> Elbencho:
        cfg = dict(
            _MINIMAL_CONFIG,
            cmd_path="/usr/local/bin/elbencho",
            auth={},
            workloads={},
        )
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "clean_remote_dir")
    def test_cleandir_uses_async_helpers(self, mock_clean: Any, mock_mkdir: Any) -> None:
        b = self._make()
        b.cleandir()
        clients = mock_clean.call_args.args[0]
        self.assertEqual(mock_clean.call_args.args[1], b.run_dir)
        self.assertEqual(mock_mkdir.call_args.args[0], clients)
        self.assertEqual(mock_mkdir.call_args.args[1], b.run_dir)

    @patch.object(AsyncSSHExecutor, "run_command")
    def test_dropcaches_uses_remote_executor(self, mock_exec: Any) -> None:
        mock_exec.return_value = []
        b = self._make()
        b.dropcaches()
        self.assertEqual(2, mock_exec.call_count)
        commands = [c.args[1] for c in mock_exec.call_args_list]
        self.assertIn("sync", commands)
        self.assertTrue(any("drop_caches" in cmd for cmd in commands))

    @patch.object(AsyncSSHExecutor, "sync_files")
    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_command")
    def test_run_does_not_call_pdsh(self, mock_exec: Any, mock_mkdir: Any, mock_sync: Any) -> None:
        import common as _common

        mock_exec.return_value = []
        b = self._make()
        with (
            patch.object(b, "dropcaches"),
            patch.object(b.cluster, "dump_config"),
            patch.object(b.cluster, "set_osd_param"),
            patch("monitoring.monitoring_factory.MonitoringFactory.start"),
            patch("monitoring.monitoring_factory.MonitoringFactory.stop"),
            patch.object(b, "_run_workloads"),
            patch.object(_common, "pdsh", side_effect=AssertionError("pdsh called")),
        ):
            b.run()


# ---------------------------------------------------------------------------
# estimate_duration() tests
# ---------------------------------------------------------------------------


class TestElbenchoEstimateDuration(unittest.TestCase):

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def _make(self, workloads: dict[str, Any]) -> Elbencho:
        cfg = dict(_MINIMAL_CONFIG, workloads=workloads)
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    def test_no_workloads_returns_zero(self) -> None:
        """estimate_duration() returns 0 when no workloads are configured."""
        b = self._make({})
        self.assertEqual(0, b.estimate_duration())

    def test_single_workload_scalar_params(self) -> None:
        """1 param set * duration=30s → 30s."""
        b = self._make({"w": {"s3_bucket": "b", "mode": "write", "threads": 1, "iodepth": 1, "duration": 30}})
        self.assertEqual(30, b.estimate_duration())

    def test_single_workload_list_params(self) -> None:
        """2 threads x 2 iodepths = 4 param sets * duration=30s → 120s."""
        b = self._make({"w": {"s3_bucket": "b", "mode": "write", "threads": [1, 4], "iodepth": [1, 4], "duration": 30}})
        self.assertEqual(120, b.estimate_duration())

    def test_multiple_workloads_summed(self) -> None:
        """Durations from multiple workloads are summed.

        write_small: threads=[1,4,16] x iodepth=[1,4,16] x blocksize=['4k','128k'] = 18 sets * 60s = 1080s
        read_small:  threads=[1,4]    x iodepth=[1,4]    x blocksize=['4k']        =  4 sets * 60s =  240s
        total: 1320s
        """
        b = self._make(_FULL_CONFIG["workloads"])
        self.assertEqual(1320, b.estimate_duration())

    def test_workload_without_duration_contributes_zero(self) -> None:
        """A workload with no duration set contributes 0 to the total."""
        b = self._make({"w": {"s3_bucket": "b", "mode": "write", "threads": [1, 4], "iodepth": [1, 4]}})
        self.assertEqual(0, b.estimate_duration())

    def test_time_and_duration_together_raises(self) -> None:
        """Setting both 'time' and 'duration' on the same workload raises ValueError."""
        with self.assertRaises(ValueError) as ctx:
            b = self._make({"w": {"s3_bucket": "b", "mode": "write", "time": 60, "duration": 30}})
            b.estimate_duration()
        self.assertIn("mutually exclusive", str(ctx.exception))


# ---------------------------------------------------------------------------
# total_iodepth / num_buckets (multi-bucket) tests
# ---------------------------------------------------------------------------


class TestTotalIodepthValidation(unittest.TestCase):
    """Construction-time validation for total_iodepth and num_buckets."""

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def _make(self, workloads: dict[str, Any]) -> Elbencho:
        cfg = dict(_MINIMAL_CONFIG, workloads=workloads)
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    def test_non_integer_total_iodepth_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": "bad"}})
        self.assertIn("total_iodepth value 'bad' is not an integer", str(ctx.exception))

    def test_non_integer_num_buckets_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "num_buckets": "bad"}})
        self.assertIn("num_buckets value 'bad' is not an integer", str(ctx.exception))

    def test_iodepth_and_total_iodepth_mutually_exclusive(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "iodepth": 4, "total_iodepth": 16}})
        self.assertIn("mutually exclusive", str(ctx.exception))

    def test_valid_total_iodepth_and_num_buckets_accepted(self) -> None:
        b = self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": [4, 8, 16], "num_buckets": 4}})
        self.assertTrue(b._workloads.exist())

    def test_zero_num_buckets_raises(self) -> None:
        # num_buckets=0 with total_iodepth would otherwise divide by zero in the
        # split; reject it at construction with a clear, key-named message.
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8, "num_buckets": 0}})
        self.assertIn("num_buckets", str(ctx.exception))
        self.assertIn("must be >= 1", str(ctx.exception))

    def test_zero_total_iodepth_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 0}})
        self.assertIn("total_iodepth", str(ctx.exception))
        self.assertIn("must be >= 1", str(ctx.exception))

    def test_negative_total_iodepth_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": -4}})
        self.assertIn("must be >= 1", str(ctx.exception))

    def test_boolean_total_iodepth_raises(self) -> None:
        # Validation sees the same stringified value the pipeline will, so a
        # yaml true cannot slip past here and fail later inside require_int.
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": True}})
        self.assertIn("total_iodepth value 'true' is not an integer", str(ctx.exception))

    def test_float_total_iodepth_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8.0}})
        self.assertIn("total_iodepth value '8.0' is not an integer", str(ctx.exception))

    def test_boolean_num_buckets_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8, "num_buckets": True}})
        self.assertIn("num_buckets value 'true' is not an integer", str(ctx.exception))

    def test_null_total_iodepth_not_mutually_exclusive_with_iodepth(self) -> None:
        # A null total_iodepth (``total_iodepth:`` in YAML) counts as absent, as
        # the fio path treats a null time/duration, so it must not trip the
        # mutual-exclusion check against a real iodepth value.
        b = self._make({"w": {"mode": "write", "s3_bucket": "b", "iodepth": 4, "total_iodepth": None}})
        self.assertTrue(b._workloads.exist())


class TestGlobalOptionValidation(unittest.TestCase):
    """Validation must cover globally set options too.

    Workload.add_global_options() fills in every top-level key the workload
    does not set, so a global reaches exactly the same arithmetic as a
    per-workload value and has to clear the same bar.
    """

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def _make(self, **config: Any) -> Elbencho:
        cfg = dict(_MINIMAL_CONFIG, **config)
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    def test_global_zero_num_buckets_raises(self) -> None:
        # Would otherwise surface as a bare ZeroDivisionError from the split.
        with self.assertRaises(ValueError) as ctx:
            self._make(num_buckets=0, workloads={"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8}})
        self.assertIn("num_buckets", str(ctx.exception))
        self.assertIn("must be >= 1", str(ctx.exception))

    def test_global_zero_total_iodepth_raises(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            self._make(total_iodepth=0, workloads={"w": {"mode": "write", "s3_bucket": "b"}})
        self.assertIn("total_iodepth", str(ctx.exception))

    def test_global_iodepth_with_workload_total_iodepth_raises(self) -> None:
        # Otherwise the global iodepth sweep multiplies the run cells, and
        # every one of them writes to the same directory and result file.
        with self.assertRaises(ValueError) as ctx:
            self._make(iodepth=[1, 2, 3], workloads={"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 4}})
        self.assertIn("mutually exclusive", str(ctx.exception))

    def test_workload_value_overrides_a_bad_global(self) -> None:
        # The workload's own value wins at merge time, so a global that the
        # workload replaces must not be held against it.
        b = self._make(
            num_buckets=0, workloads={"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8, "num_buckets": 2}}
        )
        self.assertTrue(b._workloads.exist())

    def test_globally_supplied_required_key_is_accepted(self) -> None:
        # s3_bucket set once at the top level applies to every workload.
        b = self._make(s3_bucket="shared", workloads={"w": {"mode": "write"}})
        self.assertTrue(b._workloads.exist())

    def test_null_global_does_not_trip_mutual_exclusion(self) -> None:
        b = self._make(iodepth=None, workloads={"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8}})
        self.assertTrue(b._workloads.exist())


class TestTotalIodepthRunLoop(unittest.TestCase):
    """Run-loop fan-out when total_iodepth / num_buckets are set."""

    archive_dir = "/tmp"

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call, attr-defined]

    def setUp(self) -> None:
        for target in (
            "monitoring.monitoring_factory.MonitoringFactory.start",
            "monitoring.monitoring_factory.MonitoringFactory.stop",
        ):
            patcher = patch(target)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _make(self, workloads: dict[str, Any]) -> Elbencho:
        cfg = dict(
            _MINIMAL_CONFIG,
            cmd_path="/usr/local/bin/elbencho",
            auth={},
            workloads=workloads,
        )
        b = benchmarkfactory.get_object(self.archive_dir, self.cluster, "elbencho", cfg)  # type: ignore[no-untyped-call, attr-defined]
        assert isinstance(b, Elbencho)
        return b

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_total_iodepth_splits_across_distinct_buckets(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """total_iodepth=8 over num_buckets=2 -> 2 commands, iodepth 4 each, distinct buckets."""
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": "4k",
                    "threads": 4,
                    "total_iodepth": [8],
                    "num_buckets": 2,
                }
            }
        )
        b._run_workloads()
        self.assertEqual(1, mock_exec.call_count, "one concurrent batch per cell")
        commands = [cmd for c in mock_exec.call_args_list for cmd in c.args[1]]
        self.assertEqual(2, len(commands), "one command per active bucket")
        for cmd in commands:
            self.assertIn("--iodepth 4", cmd, f"8 total / 2 buckets -> 4 each: {cmd}")
        buckets = sorted(cmd.split("s3://")[-1] for cmd in commands)
        self.assertEqual(
            ["bkt-0/$(hostname -f)", "bkt-1/$(hostname -f)"],
            buckets,
            "buckets must be distinctly suffixed",
        )

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_multi_bucket_result_files_are_distinct(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """Each concurrent per-bucket process must write its own result file;
        a shared result.csv would let the parallel processes clobber each other."""
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": "4k",
                    "threads": 4,
                    "total_iodepth": [8],
                    "num_buckets": 2,
                }
            }
        )
        b._run_workloads()
        commands = [cmd for c in mock_exec.call_args_list for cmd in c.args[1]]
        resfiles = [cmd.split("--resfile ")[1].split(" ", 1)[0] for cmd in commands]
        self.assertEqual(2, len(set(resfiles)), f"per-bucket resfiles must be distinct: {resfiles}")

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_total_iodepth_directory_segment_present(self, mock_exec: Any, mock_mkdir: Any) -> None:
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": "4k",
                    "threads": 4,
                    "total_iodepth": [8],
                    "num_buckets": 2,
                }
            }
        )
        b._run_workloads()
        run_dirs = [c.args[1] for c in mock_mkdir.call_args_list]
        self.assertTrue(
            any("total_iodepth-8/iodepth-004" in d for d in run_dirs),
            f"total_iodepth segment missing from: {run_dirs}",
        )

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_total_iodepth_below_num_buckets_caps_active_buckets(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """total_iodepth=2 < num_buckets=5 -> only 2 buckets run, iodepth 1 each."""
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": "4k",
                    "threads": 2,
                    "total_iodepth": [2],
                    "num_buckets": 5,
                }
            }
        )
        b._run_workloads()
        commands = [cmd for c in mock_exec.call_args_list for cmd in c.args[1]]
        self.assertEqual(2, len(commands), "active buckets capped to total_iodepth")
        for cmd in commands:
            self.assertIn("--iodepth 1", cmd)

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_total_iodepth_list_sweeps_one_cell_per_value(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """total_iodepth=[4, 8] x 2 buckets = 4 commands."""
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": "4k",
                    "threads": 2,
                    "total_iodepth": [4, 8],
                    "num_buckets": 2,
                }
            }
        )
        b._run_workloads()
        self.assertEqual(2, mock_exec.call_count, "one concurrent batch per total_iodepth value")
        commands = [cmd for c in mock_exec.call_args_list for cmd in c.args[1]]
        self.assertEqual(4, len(commands), "2 total_iodepth values x 2 buckets")

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_num_buckets_without_total_iodepth_runs_single_bucket(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """num_buckets is ignored without total_iodepth: one command, base bucket."""
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": "4k",
                    "threads": 2,
                    "iodepth": 4,
                    "num_buckets": 4,
                }
            }
        )
        b._run_workloads()
        self.assertEqual(1, mock_exec.call_count, "num_buckets alone must not fan out")
        (cmd,) = mock_exec.call_args.args[1]
        self.assertTrue(cmd.endswith("s3://bkt/$(hostname -f)"))

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_uneven_total_iodepth_creates_every_resfile_directory(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """total_iodepth=10 over 3 buckets -> iodepths 4/3/3, so the commands of
        one cell write to different iodepth-* directories. Every directory a
        --resfile points into must be created, not just the first command's."""
        mock_exec.return_value = []
        b = self._make(
            {
                "w": {
                    "s3_bucket": "bkt",
                    "mode": "write",
                    "blocksize": "4k",
                    "threads": 4,
                    "total_iodepth": [10],
                    "num_buckets": 3,
                }
            }
        )
        b._run_workloads()
        commands = [cmd for c in mock_exec.call_args_list for cmd in c.args[1]]
        resfile_dirs = {os.path.dirname(cmd.split("--resfile ")[1].split(" ", 1)[0]) for cmd in commands}
        self.assertEqual(2, len(resfile_dirs), f"expected iodepth-004 and iodepth-003: {resfile_dirs}")
        created = {c.args[1] for c in mock_mkdir.call_args_list}
        self.assertTrue(resfile_dirs <= created, f"resfile dirs {resfile_dirs} not all created: {created}")

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_monitoring_stopped_when_run_commands_fails(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """A failing bucket process makes run_commands raise; monitoring must
        still be stopped."""
        mock_exec.side_effect = RuntimeError("ssh failed")
        b = self._make({"w": {"s3_bucket": "bkt", "mode": "write", "blocksize": "4k", "threads": 4, "iodepth": 2}})
        with (
            patch("monitoring.monitoring_factory.MonitoringFactory.stop") as mock_stop,
            self.assertRaises(RuntimeError),
        ):
            b._run_workloads()
        mock_stop.assert_called_once()


if __name__ == "__main__":
    unittest.main()
