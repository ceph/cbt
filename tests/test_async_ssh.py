"""Unit tests for the async parallel SSH module (remote/async_ssh.py).

These tests verify that the SSH/scp argv is constructed as expected and that
error conditions (non-zero exit, launch failure, mixed multi-node results) are
handled correctly. The actual ``asyncio.create_subprocess_exec`` call is
mocked — we do not exercise real asyncio/ssh here.
"""

import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from remote.async_ssh import AsyncSSHExecutor, _arrange_scp_copies_in_rpdcp_layout, _build_scp_args

_SSH_BASE = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no"]


def _make_proc(returncode: int = 0, stdout: bytes = b"out", stderr: bytes = b"err") -> MagicMock:
    """Build a fake asyncio subprocess with an awaitable communicate()."""
    proc = MagicMock()
    proc.communicate = AsyncMock(return_value=(stdout, stderr))
    proc.returncode = returncode
    return proc


class TestSshArgvConstruction(unittest.TestCase):
    """Test the ssh and scp argv."""

    def test_scp_args(self) -> None:
        """scp copies recursively and never prompts."""
        self.assertEqual(
            ["scp", "-r", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no"],
            _build_scp_args(),
        )

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_run_command_passes_expected_argv(self, mock_exec: AsyncMock) -> None:
        """Without a user, ssh is given only the host and the command."""
        mock_exec.return_value = _make_proc(returncode=0)
        AsyncSSHExecutor().run_command("h1", "ls -l")
        self.assertEqual(list(mock_exec.call_args.args), [*_SSH_BASE, "h1", "ls -l"])

    @patch.dict("settings.cluster", {"user": "bob"}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_run_command_includes_user_in_argv(self, mock_exec: AsyncMock) -> None:
        """A cluster user is passed to ssh with -l."""
        mock_exec.return_value = _make_proc(returncode=0)
        AsyncSSHExecutor().run_command("h1", "whoami")
        self.assertEqual(list(mock_exec.call_args.args), [*_SSH_BASE, "-l", "bob", "h1", "whoami"])


class TestRunCommandResults(unittest.TestCase):
    """Test the results run_command returns."""

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_success_returns_result_tuple(self, mock_exec: AsyncMock) -> None:
        """A successful command returns (host, stdout, stderr, exit status)."""
        mock_exec.return_value = _make_proc(returncode=0, stdout=b"hi", stderr=b"")
        results = AsyncSSHExecutor().run_command("h1", "ls")
        self.assertEqual([("h1", "hi", "", 0)], results)

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_fans_out_to_all_nodes(self, mock_exec: AsyncMock) -> None:
        """The command runs once on every node."""
        mock_exec.return_value = _make_proc(returncode=0)
        results = AsyncSSHExecutor().run_command("h1,h2,h3", "ls")
        self.assertEqual(3, mock_exec.call_count)
        self.assertEqual(3, len(results))


class TestRunCommandErrorHandling(unittest.TestCase):
    """Test how failing or unlaunchable commands are reported."""

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_nonzero_exit_raises_when_continue_false(self, mock_exec: AsyncMock) -> None:
        """A non-zero exit raises, naming the host and status."""
        mock_exec.return_value = _make_proc(returncode=1, stdout=b"", stderr=b"boom")
        with self.assertRaises(RuntimeError) as ctx:
            AsyncSSHExecutor().run_command("h1", "false", continue_if_error=False)
        self.assertIn("h1", str(ctx.exception))
        self.assertIn("exited 1", str(ctx.exception))

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_run_command_with_error_checking_raises(self, mock_exec: AsyncMock) -> None:
        """run_command_with_error_checking never tolerates a failure."""
        mock_exec.return_value = _make_proc(returncode=2, stderr=b"nope")
        with self.assertRaises(RuntimeError):
            AsyncSSHExecutor().run_command_with_error_checking("h1", "false")

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_nonzero_exit_continues_when_true(self, mock_exec: AsyncMock) -> None:
        """With continue_if_error a non-zero exit is logged and returned."""
        mock_exec.return_value = _make_proc(returncode=1, stderr=b"warn")
        with self.assertLogs("cbt", level="WARNING"):
            results = AsyncSSHExecutor().run_command("h1", "false", continue_if_error=True)
        self.assertEqual([("h1", "out", "warn", 1)], results)

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_launch_failure_is_captured_and_raised(self, mock_exec: AsyncMock) -> None:
        """A failure to launch always raises, even with continue_if_error."""
        mock_exec.side_effect = OSError("cannot spawn ssh")
        with self.assertLogs("cbt", level="WARNING"), self.assertRaises(RuntimeError):
            AsyncSSHExecutor().run_command("h1", "ls", continue_if_error=True)

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_multinode_one_failure_names_failing_host(self, mock_exec: AsyncMock) -> None:
        """Only the failing host is named; gather keeps task order, so h2 fails."""
        mock_exec.side_effect = [
            _make_proc(returncode=0),
            _make_proc(returncode=1, stderr=b"bad"),
        ]
        with self.assertRaises(RuntimeError) as ctx:
            AsyncSSHExecutor().run_command("h1,h2", "cmd", continue_if_error=False)
        self.assertIn("h2", str(ctx.exception))
        self.assertNotIn("[h1]", str(ctx.exception))

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_error_detail_prefers_stderr_over_stdout(self, mock_exec: AsyncMock) -> None:
        """The error names stderr rather than stdout when both are set."""
        mock_exec.return_value = _make_proc(returncode=1, stdout=b"stdout detail", stderr=b"stderr detail")
        with self.assertRaises(RuntimeError) as ctx:
            AsyncSSHExecutor().run_command("h1", "cmd", continue_if_error=False)
        self.assertIn("stderr detail", str(ctx.exception))
        self.assertNotIn("stdout detail", str(ctx.exception))

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_error_detail_uses_stderr_when_no_stdout(self, mock_exec: AsyncMock) -> None:
        """The error names stderr when there is no stdout."""
        mock_exec.return_value = _make_proc(returncode=1, stdout=b"", stderr=b"stderr detail")
        with self.assertRaises(RuntimeError) as ctx:
            AsyncSSHExecutor().run_command("h1", "cmd", continue_if_error=False)
        self.assertIn("stderr detail", str(ctx.exception))

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_error_detail_falls_back_to_stdout_when_stderr_empty(self, mock_exec: AsyncMock) -> None:
        """The error names stdout when stderr is empty."""
        mock_exec.return_value = _make_proc(returncode=1, stdout=b"stdout detail", stderr=b"")
        with self.assertRaises(RuntimeError) as ctx:
            AsyncSSHExecutor().run_command("h1", "cmd", continue_if_error=False)
        self.assertIn("stdout detail", str(ctx.exception))

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_zero_exit_with_stderr_is_not_a_failure(self, mock_exec: AsyncMock) -> None:
        """Only the exit status decides failure, so warnings on stderr with exit 0 succeed."""
        mock_exec.return_value = _make_proc(returncode=0, stdout=b"", stderr=b"just a warning")
        results = AsyncSSHExecutor().run_command("h1", "cmd", continue_if_error=False)
        self.assertEqual([("h1", "", "just a warning", 0)], results)


class TestRunCommands(unittest.TestCase):
    """Test launching several commands at once."""

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_runs_every_command_on_every_node(self, mock_exec: AsyncMock) -> None:
        """Every command is launched on every node."""
        mock_exec.return_value = _make_proc(returncode=0)
        results = AsyncSSHExecutor().run_commands("h1,h2", ["cmd-a", "cmd-b"])
        self.assertEqual(4, mock_exec.call_count)
        self.assertEqual(4, len(results))
        launched = sorted(tuple(c.args[-2:]) for c in mock_exec.call_args_list)
        self.assertEqual(
            [("h1", "cmd-a"), ("h1", "cmd-b"), ("h2", "cmd-a"), ("h2", "cmd-b")],
            launched,
        )

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_one_failing_command_raises_after_all_complete(self, mock_exec: AsyncMock) -> None:
        """A failure raises only once every command has finished."""
        mock_exec.side_effect = [
            _make_proc(returncode=0),
            _make_proc(returncode=1, stderr=b"bad"),
            _make_proc(returncode=0),
        ]
        with self.assertRaises(RuntimeError) as ctx:
            AsyncSSHExecutor().run_commands("h1", ["a", "b", "c"], continue_if_error=False)
        self.assertEqual(3, mock_exec.call_count, "all commands must be launched and awaited")
        self.assertIn("exited 1", str(ctx.exception))

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_failure_tolerated_when_continue_if_error(self, mock_exec: AsyncMock) -> None:
        """With continue_if_error a failure is returned, not raised."""
        mock_exec.return_value = _make_proc(returncode=1, stderr=b"warn")
        with self.assertLogs("cbt", level="WARNING"):
            results = AsyncSSHExecutor().run_commands("h1", ["a", "b"], continue_if_error=True)
        self.assertEqual(2, len(results))


class TestSyncFiles(unittest.TestCase):
    """sync_files shares run_commands' result handling, but must still say scp."""

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_failing_copy_raises_naming_scp_and_host(self, mock_exec: AsyncMock) -> None:
        """A failed copy raises, naming scp, the host and the error."""
        mock_exec.return_value = _make_proc(returncode=1, stdout=b"", stderr=b"no such file")
        with tempfile.TemporaryDirectory() as local_dir, self.assertRaises(RuntimeError) as ctx:
            AsyncSSHExecutor().sync_files("h1", "/remote/run", local_dir)
        self.assertIn("scp", str(ctx.exception))
        self.assertIn("h1", str(ctx.exception))
        self.assertIn("no such file", str(ctx.exception))

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_successful_copy_does_not_raise(self, mock_exec: AsyncMock) -> None:
        """A successful copy pulls from every node."""
        mock_exec.return_value = _make_proc(returncode=0)
        with tempfile.TemporaryDirectory() as local_dir:
            AsyncSSHExecutor().sync_files("h1,h2", "/remote/run", local_dir)
        self.assertEqual(2, mock_exec.call_count)


async def _fake_scp_copy(*argv: str, **_kwargs: object) -> MagicMock:
    """Copy as scp -r does: <source>:<remote dir> lands at <destination>/<remote dir basename>."""
    source, destination = argv[-2], argv[-1]
    host, remote_directory = source.split(":", 1)
    result_file = Path(destination, os.path.basename(remote_directory), "write_small/elbencho/json_output.0")
    result_file.parent.mkdir(parents=True)
    result_file.write_text(host, encoding="utf-8")
    return _make_proc(returncode=0)


class TestSyncFilesInWorkloadsLayout(unittest.TestCase):
    """The real scp pull must end up in rpdcp's <local_dir>/<child>.<host> layout."""

    @patch.dict("settings.cluster", {}, clear=True)
    @patch("remote.async_ssh.asyncio.create_subprocess_exec", new_callable=AsyncMock)
    def test_each_host_copy_is_moved_to_a_host_suffixed_directory(self, mock_exec: AsyncMock) -> None:
        """Fails if the scp layout changes without the rearrangement following it."""
        mock_exec.side_effect = _fake_scp_copy
        with tempfile.TemporaryDirectory() as local_dir:
            AsyncSSHExecutor().sync_files_in_workloads_layout("bob@client1,client2", "/tmp/cbt/osd_ra-0", local_dir)

            archive = Path(local_dir)
            self.assertEqual("client1", (archive / "write_small.client1/elbencho/json_output.0").read_text())
            self.assertEqual("client2", (archive / "write_small.client2/elbencho/json_output.0").read_text())
            self.assertEqual(
                ["write_small.client1", "write_small.client2"],
                sorted(entry.name for entry in archive.iterdir()),
                "the per-host scp directories must be removed",
            )


class TestArrangeScpCopiesInRpdcpLayout(unittest.TestCase):
    """scp leaves <archive>/<host>/<run dir>/<child>; post-processing expects rpdcp's <archive>/<child>.<host>."""

    def setUp(self) -> None:
        self.archive = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.archive)

    def _write_host_copy(self, host: str, relative_file: str) -> None:
        path = self.archive / host / "osd_ra-00000000" / relative_file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(host)

    def test_each_run_dir_child_moves_to_a_host_suffixed_directory(self) -> None:
        """Every child of the run directory moves, not just the workload directories."""
        self._write_host_copy("client1", "write_small/elbencho/blocksize-4096/json_output.0")
        self._write_host_copy("client1", "ceph_settings.json")
        self._write_host_copy("client2", "write_small/elbencho/blocksize-4096/json_output.0")

        _arrange_scp_copies_in_rpdcp_layout(str(self.archive), ["client1", "client2"])

        self.assertEqual(
            "client1", (self.archive / "write_small.client1/elbencho/blocksize-4096/json_output.0").read_text()
        )
        self.assertEqual(
            "client2", (self.archive / "write_small.client2/elbencho/blocksize-4096/json_output.0").read_text()
        )
        self.assertTrue((self.archive / "ceph_settings.json.client1").is_file(), "non-workload files move too")
        self.assertFalse((self.archive / "client1").exists(), "the emptied host directory must be removed")
        self.assertFalse((self.archive / "client2").exists(), "the emptied host directory must be removed")

    def test_unrelated_archive_entries_are_left_alone(self) -> None:
        """Files already in the archive are not touched."""
        (self.archive / "benchmark_config.yaml").write_text("config")
        self._write_host_copy("client1", "write_small/elbencho/json_output.0")

        _arrange_scp_copies_in_rpdcp_layout(str(self.archive), ["client1"])

        self.assertEqual("config", (self.archive / "benchmark_config.yaml").read_text())

    def test_missing_host_copy_raises_naming_the_host(self) -> None:
        """A host whose copy is missing is named in the error."""
        with self.assertRaisesRegex(FileNotFoundError, "client1"):
            _arrange_scp_copies_in_rpdcp_layout(str(self.archive), ["client1"])

    def test_host_copy_with_more_than_one_run_dir_raises(self) -> None:
        """A host copy must hold exactly one run directory."""
        self._write_host_copy("client1", "write_small/json_output.0")
        (self.archive / "client1" / "unexpected").mkdir()

        with self.assertRaisesRegex(ValueError, "client1"):
            _arrange_scp_copies_in_rpdcp_layout(str(self.archive), ["client1"])

    def test_existing_destination_raises_rather_than_merging(self) -> None:
        """An existing destination is never merged into."""
        self._write_host_copy("client1", "write_small/json_output.0")
        (self.archive / "write_small.client1").mkdir()

        with self.assertRaisesRegex(FileExistsError, "write_small.client1"):
            _arrange_scp_copies_in_rpdcp_layout(str(self.archive), ["client1"])


if __name__ == "__main__":
    unittest.main()
