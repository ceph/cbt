"""Unit tests for the Elbencho total_iodepth and num_buckets (multi-bucket) options.

Validates construction-time checking of total_iodepth and num_buckets, both per workload and globally, and the
run loop fan-out when they are set. The rest of the Elbencho benchmark tests are in test_bm_elbencho.py.
"""

import os
import unittest
from typing import Any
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


class TestTotalIodepthValidation(unittest.TestCase):
    """Construction-time validation for total_iodepth and num_buckets."""

    # These tests build an Elbencho and check only whether construction accepts the config. Elbencho has no
    # public way to ask whether it holds a valid set of workloads, so the accepted cases look at _workloads.
    # pylint: disable=protected-access

    archive_dir = "/tmp"
    cluster: Ceph

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call]

    def _make(self, workloads: dict[str, Any]) -> Elbencho:
        cfg = dict(_MINIMAL_CONFIG, workloads=workloads)
        b = benchmarkfactory.get_object(  # type: ignore[no-untyped-call]
            self.archive_dir, self.cluster, "elbencho", cfg
        )
        assert isinstance(b, Elbencho)
        return b

    def test_non_integer_total_iodepth_raises(self) -> None:
        """A total_iodepth that is not an integer is rejected."""
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": "bad"}})
        self.assertIn("total_iodepth value 'bad' is not an integer", str(ctx.exception))

    def test_non_integer_num_buckets_raises(self) -> None:
        """A num_buckets that is not an integer is rejected."""
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "num_buckets": "bad"}})
        self.assertIn("num_buckets value 'bad' is not an integer", str(ctx.exception))

    def test_iodepth_and_total_iodepth_mutually_exclusive(self) -> None:
        """Setting both iodepth and total_iodepth on one workload is rejected."""
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "iodepth": 4, "total_iodepth": 16}})
        self.assertIn("mutually exclusive", str(ctx.exception))

    def test_valid_total_iodepth_and_num_buckets_accepted(self) -> None:
        """A list of total_iodepth values together with num_buckets is accepted."""
        b = self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": [4, 8, 16], "num_buckets": 4}})
        self.assertTrue(b._workloads.exist())

    def test_zero_num_buckets_raises(self) -> None:
        """
        A num_buckets of 0 is rejected at construction with a message naming the key.

        With total_iodepth it would otherwise divide by zero in the split.
        """
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8, "num_buckets": 0}})
        self.assertIn("num_buckets", str(ctx.exception))
        self.assertIn("must be >= 1", str(ctx.exception))

    def test_zero_total_iodepth_raises(self) -> None:
        """A total_iodepth of 0 is rejected."""
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 0}})
        self.assertIn("total_iodepth", str(ctx.exception))
        self.assertIn("must be >= 1", str(ctx.exception))

    def test_negative_total_iodepth_raises(self) -> None:
        """A negative total_iodepth is rejected."""
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": -4}})
        self.assertIn("must be >= 1", str(ctx.exception))

    def test_boolean_total_iodepth_raises(self) -> None:
        """
        A YAML true for total_iodepth is rejected here rather than later inside require_int.

        Validation sees the same stringified value the pipeline will.
        """
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": True}})
        self.assertIn("total_iodepth value 'true' is not an integer", str(ctx.exception))

    def test_float_total_iodepth_raises(self) -> None:
        """A float total_iodepth is rejected, even a whole one such as 8.0."""
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8.0}})
        self.assertIn("total_iodepth value '8.0' is not an integer", str(ctx.exception))

    def test_boolean_num_buckets_raises(self) -> None:
        """A YAML true for num_buckets is rejected."""
        with self.assertRaises(ValueError) as ctx:
            self._make({"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8, "num_buckets": True}})
        self.assertIn("num_buckets value 'true' is not an integer", str(ctx.exception))

    def test_null_total_iodepth_not_mutually_exclusive_with_iodepth(self) -> None:
        """
        A null total_iodepth counts as absent, so it does not clash with a real iodepth.

        ``total_iodepth:`` with no value in YAML is null, and the fio path treats a null time or duration the same way.
        """
        b = self._make({"w": {"mode": "write", "s3_bucket": "b", "iodepth": 4, "total_iodepth": None}})
        self.assertTrue(b._workloads.exist())


class TestGlobalOptionValidation(unittest.TestCase):
    """Validation must cover globally set options too.

    Workload.add_global_options() fills in every top-level key the workload
    does not set, so a global reaches exactly the same arithmetic as a
    per-workload value and has to clear the same bar.
    """

    # As in TestTotalIodepthValidation: Elbencho has no public way to ask whether it holds a valid set of
    # workloads, so the accepted cases look at _workloads.
    # pylint: disable=protected-access

    archive_dir = "/tmp"
    cluster: Ceph

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call]

    def _make(self, **config: Any) -> Elbencho:
        cfg = dict(_MINIMAL_CONFIG, **config)
        b = benchmarkfactory.get_object(  # type: ignore[no-untyped-call]
            self.archive_dir, self.cluster, "elbencho", cfg
        )
        assert isinstance(b, Elbencho)
        return b

    def test_global_zero_num_buckets_raises(self) -> None:
        """A global num_buckets of 0 is rejected, rather than surfacing as a ZeroDivisionError from the split."""
        with self.assertRaises(ValueError) as ctx:
            self._make(num_buckets=0, workloads={"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8}})
        self.assertIn("num_buckets", str(ctx.exception))
        self.assertIn("must be >= 1", str(ctx.exception))

    def test_global_zero_total_iodepth_raises(self) -> None:
        """A global total_iodepth of 0 is rejected."""
        with self.assertRaises(ValueError) as ctx:
            self._make(total_iodepth=0, workloads={"w": {"mode": "write", "s3_bucket": "b"}})
        self.assertIn("total_iodepth", str(ctx.exception))

    def test_global_iodepth_with_workload_total_iodepth_raises(self) -> None:
        """
        A global iodepth clashes with a workload's own total_iodepth.

        Otherwise the global iodepth sweep multiplies the run cells, and every one of them writes to the same
        directory and result file.
        """
        with self.assertRaises(ValueError) as ctx:
            self._make(iodepth=[1, 2, 3], workloads={"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 4}})
        self.assertIn("mutually exclusive", str(ctx.exception))

    def test_workload_value_overrides_a_bad_global(self) -> None:
        """
        A bad global is not held against a workload that sets its own value.

        The workload's own value wins at merge time.
        """
        b = self._make(
            num_buckets=0, workloads={"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8, "num_buckets": 2}}
        )
        self.assertTrue(b._workloads.exist())

    def test_globally_supplied_required_key_is_accepted(self) -> None:
        """An s3_bucket set once at the top level applies to every workload."""
        b = self._make(s3_bucket="shared", workloads={"w": {"mode": "write"}})
        self.assertTrue(b._workloads.exist())

    def test_null_global_does_not_trip_mutual_exclusion(self) -> None:
        """A null global iodepth counts as absent, so it does not clash with a workload's total_iodepth."""
        b = self._make(iodepth=None, workloads={"w": {"mode": "write", "s3_bucket": "b", "total_iodepth": 8}})
        self.assertTrue(b._workloads.exist())


class TestTotalIodepthRunLoop(unittest.TestCase):
    """Run-loop fan-out when total_iodepth / num_buckets are set."""

    # These tests drive _run_workloads() directly. It is the unit under test, and calling it avoids run()'s
    # unrelated lifecycle (cluster config, dropping caches, syncing files), which TestRunLoop covers.
    # pylint: disable=protected-access

    archive_dir = "/tmp"
    cluster: Ceph

    @classmethod
    def setUpClass(cls) -> None:
        settings.mock_initialize(config_file=INVARIANT_YAML)  # type: ignore[no-untyped-call]
        cls.cluster = Ceph.mockinit(settings.cluster)  # type: ignore[no-untyped-call]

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
        b = benchmarkfactory.get_object(  # type: ignore[no-untyped-call]
            self.archive_dir, self.cluster, "elbencho", cfg
        )
        assert isinstance(b, Elbencho)
        return b

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_total_iodepth_splits_across_distinct_buckets(self, mock_exec: Any, _mock_mkdir: Any) -> None:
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
    def test_multi_bucket_result_files_are_distinct(self, mock_exec: Any, _mock_mkdir: Any) -> None:
        """Each concurrent per-bucket process must write its own result file;
        a shared file would interleave the parallel processes' results."""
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
        jsonfiles = [cmd.split("--jsonfile ")[1].split(" ", 1)[0] for cmd in commands]
        self.assertEqual(2, len(set(jsonfiles)), f"per-bucket jsonfiles must be distinct: {jsonfiles}")

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_total_iodepth_directory_segment_present(self, mock_exec: Any, mock_mkdir: Any) -> None:
        """The run directory of a total_iodepth cell has a total_iodepth segment before the per-process iodepth."""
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
            any("total_iodepth-8/iodepth-000004" in d for d in run_dirs),
            f"total_iodepth segment missing from: {run_dirs}",
        )

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_total_iodepth_below_num_buckets_caps_active_buckets(self, mock_exec: Any, _mock_mkdir: Any) -> None:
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
    def test_total_iodepth_list_sweeps_one_cell_per_value(self, mock_exec: Any, _mock_mkdir: Any) -> None:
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
    def test_num_buckets_without_total_iodepth_runs_single_bucket(self, mock_exec: Any, _mock_mkdir: Any) -> None:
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
        self.assertEqual(2, len(resfile_dirs), f"expected iodepth-000004 and iodepth-000003: {resfile_dirs}")
        created = {c.args[1] for c in mock_mkdir.call_args_list}
        self.assertTrue(resfile_dirs <= created, f"resfile dirs {resfile_dirs} not all created: {created}")

    @patch.object(AsyncSSHExecutor, "make_remote_dir")
    @patch.object(AsyncSSHExecutor, "run_commands")
    def test_monitoring_stopped_when_run_commands_fails(self, mock_exec: Any, _mock_mkdir: Any) -> None:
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
