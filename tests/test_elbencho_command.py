"""Unit tests for ElbenchoCommand (command/elbencho_command.py).

These tests pin the exact elbencho command line produced for a run cell, the
exact S3 auth-flag translation, and blocksize parsing — including the negative
cases (optional flags omitted when unset) and error/edge conditions.
"""

import unittest
from typing import Optional, Union

from command.elbencho_command import ElbenchoCommand

_AUTH: dict[str, str] = {"config": "access_key=AK;secret_key=SK;url=http://rgw:7480"}


def _to_str(value: Union[str, int, bool]) -> str:
    """Stringify one option the way Workloads._normalise_options() does."""
    return str(value).lower() if isinstance(value, bool) else str(value)


def _cmd(
    workload: dict[str, Union[str, int, bool]],
    run_dir: str = "/tmp/run",
    auth: Optional[dict[str, str]] = None,
    cmd_path: str = "/usr/local/bin/elbencho",
    set_executable: bool = True,
) -> str:
    """
    Build the elbencho command line for one run cell.

    blocksize, threads and iodepth default to 4k, 1 and 1; put them in the workload to change them.
    Auth reaches the command as flat string options (as it does through the Workloads pipeline),
    not a separate constructor argument. It defaults to _AUTH.

    Everything is stringified because that is what the command sees in production: Workloads._normalise_options()
    converts every value, so a test that hands it a real bool or int exercises a path the running code never takes.
    """
    credentials = _AUTH if auth is None else auth
    options = {
        "blocksize": "4k",
        "threads": "1",
        "iodepth": "1",
        **{key: _to_str(value) for key, value in workload.items()},
        "s3_auth_config": credentials.get("config", ""),
        "s3_session_token": credentials.get("s3_session_token", ""),
    }
    command = ElbenchoCommand(options, run_dir)
    if set_executable:
        command.set_executable(cmd_path)
    return command.get()


class TestParseBlocksizeToBytes(unittest.TestCase):
    """Test the conversion of a human readable blocksize into bytes."""

    def test_valid_conversions(self) -> None:
        """Sizes with and without a suffix convert to the right number of bytes."""
        cases = {
            "4k": 4096,
            "128k": 131072,
            "1m": 1048576,
            "1g": 1073741824,
            "512": 512,  # no suffix -> raw bytes
            "4K": 4096,  # case-insensitive
            "2M": 2097152,
            "1.5k": 1536,  # fractional multiplier
            " 4k ": 4096,  # surrounding whitespace tolerated
        }
        for text, expected in cases.items():
            with self.subTest(blocksize=text):
                self.assertEqual(expected, ElbenchoCommand.parse_blocksize_to_bytes(text))

    def test_invalid_forms_raise(self) -> None:
        """Text that is not a number with an optional k/m/g suffix is rejected."""
        for text in ["", "abc", "4kb", "1.2.3k", "k", "-4k", "4 k", "4tb"]:
            with self.subTest(blocksize=text), self.assertRaises(ValueError):
                ElbenchoCommand.parse_blocksize_to_bytes(text)


class TestBuildAuthFlags(unittest.TestCase):
    """Test the translation of the auth settings into elbencho S3 flags."""

    def test_full_config_exact_order(self) -> None:
        """Unknown keys are dropped and the flags come out as endpoints, key, secret in that order."""
        flags = ElbenchoCommand.build_auth_flags({"config": "access_key=AK;secret_key=SK;url=http://rgw:7480;retry=9"})
        self.assertEqual(
            ["--s3endpoints", "http://rgw:7480", "--s3key", "AK", "--s3secret", "SK"],
            flags,
        )

    def test_config_without_url_omits_endpoints(self) -> None:
        """No url in the config means no --s3endpoints flag."""
        self.assertEqual(
            ["--s3key", "AK", "--s3secret", "SK"],
            ElbenchoCommand.build_auth_flags({"config": "access_key=AK;secret_key=SK"}),
        )

    def test_config_url_only(self) -> None:
        """A config with only a url produces only --s3endpoints."""
        self.assertEqual(
            ["--s3endpoints", "http://rgw:7480"],
            ElbenchoCommand.build_auth_flags({"config": "url=http://rgw:7480"}),
        )

    def test_malformed_entries_are_skipped(self) -> None:
        """An entry with no '=' ("garbage") is ignored rather than crashing."""
        self.assertEqual(
            ["--s3key", "AK", "--s3secret", "SK"],
            ElbenchoCommand.build_auth_flags({"config": "access_key=AK;garbage;secret_key=SK"}),
        )

    def test_session_token_appended_after_config(self) -> None:
        """The session token flag comes after the flags from the config."""
        self.assertEqual(
            ["--s3endpoints", "http://rgw:7480", "--s3key", "AK", "--s3secret", "SK", "--s3authtoken", "tok"],
            ElbenchoCommand.build_auth_flags(
                {"config": "access_key=AK;secret_key=SK;url=http://rgw:7480", "s3_session_token": "tok"}
            ),
        )

    def test_token_only(self) -> None:
        """A session token without a config produces only --s3authtoken."""
        self.assertEqual(["--s3authtoken", "tok"], ElbenchoCommand.build_auth_flags({"s3_session_token": "tok"}))

    def test_empty_auth_and_empty_config_emit_nothing(self) -> None:
        """No credentials means no flags."""
        self.assertEqual([], ElbenchoCommand.build_auth_flags({}))
        self.assertEqual([], ElbenchoCommand.build_auth_flags({"config": ""}))


class TestGenerateFullCommand(unittest.TestCase):
    """Test the complete command line generated for a run cell."""

    def test_minimal_write_command_exact(self) -> None:
        """A minimal write workload produces exactly this command line."""
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write"})
        self.assertEqual(
            "/usr/local/bin/elbencho --write --threads 1 --block 4k --iodepth 1 "
            "--s3endpoints http://rgw:7480 --s3key AK --s3secret SK "
            "--s3region default --lat --lathisto "
            "--resfile /tmp/run/elbencho/mode-write/blocksize-4096/numjobs-001/iodepth-000001/result.0.txt "
            "--jsonfile /tmp/run/elbencho/mode-write/blocksize-4096/numjobs-001/iodepth-000001/json_output.0 "
            "s3://bkt/$(hostname -f)",
            cmd,
        )

    def test_all_options_command_exact(self) -> None:
        """
        Every optional field set, plus a session token, at a custom exe/run dir pins flag ordering end-to-end.

        Booleans are stringified to "true" by _cmd, as the Workloads layer does.
        """
        workload: dict[str, Union[str, int, bool]] = {
            "s3_bucket": "bkt",
            "mode": "write",
            "blocksize": "128k",
            "threads": 8,
            "iodepth": 16,
            "size": "4g",
            "num_objects": 100,
            "num_dirs": 4,
            "duration": 30,
            "deldirs": True,
            "s3nompcheck": True,
            "hosts": "c1,c2",
            "s3_region": "us-east-1",
            "mkdirs": True,
        }
        cmd = _cmd(
            workload,
            run_dir="/tmp/myrun",
            cmd_path="/opt/elbencho",
            auth={"config": "access_key=AK;secret_key=SK;url=http://rgw:7480", "s3_session_token": "tok"},
        )
        self.assertEqual(
            "/opt/elbencho --write --threads 8 --block 128k --iodepth 16 "
            "--size 4g --files 100 --dirs 4 --timelimit 30 --deldirs --s3nompcheck "
            "--hosts c1,c2 --s3endpoints http://rgw:7480 --s3key AK --s3secret SK "
            "--s3authtoken tok --s3region us-east-1 --lat --lathisto "
            "--resfile /tmp/myrun/elbencho/mode-write/blocksize-131072/numjobs-008/iodepth-000016/result.0.txt "
            "--jsonfile /tmp/myrun/elbencho/mode-write/blocksize-131072/numjobs-008/iodepth-000016/json_output.0 "
            "--mkdirs s3://bkt/$(hostname -f)",
            cmd,
        )

    def test_optional_flags_absent_when_unset(self) -> None:
        """A minimal workload must not leak flags for options the user did not set, e.g. "--files None"."""
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write"})
        for flag in [
            "--size",
            "--files",
            "--dirs",
            "--timelimit",
            "--deldirs",
            "--s3nompcheck",
            "--hosts",
            "--mkdirs",
            "--s3authtoken",
        ]:
            with self.subTest(flag=flag):
                self.assertNotIn(flag, cmd)

    def test_false_boolean_flags_are_not_emitted(self) -> None:
        """
        Boolean options set to false emit no flag.

        Booleans reach the command as the strings "true"/"false", and "false" is a truthy string: these flags must
        be compared, not tested for truthiness, or `deldirs: false` would delete the user's data.
        """
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "deldirs": False, "s3nompcheck": False, "mkdirs": False})
        for flag in ["--deldirs", "--s3nompcheck", "--mkdirs"]:
            with self.subTest(flag=flag):
                self.assertNotIn(flag, cmd)

    def test_true_boolean_flags_are_emitted(self) -> None:
        """Boolean options set to true emit their flag."""
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "deldirs": True, "s3nompcheck": True, "mkdirs": True})
        for flag in ["--deldirs", "--s3nompcheck", "--mkdirs"]:
            with self.subTest(flag=flag):
                self.assertIn(flag, cmd)

    def test_num_objects_zero_still_emits_files_flag(self) -> None:
        """
        0 is a meaningful value for num_objects.

        The builder keys off "is not None", so num_objects=0 must produce "--files 0", not be dropped as falsy.
        """
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "num_objects": 0})
        self.assertIn("--files 0", cmd)

    def test_block_uses_raw_blocksize_not_bytes(self) -> None:
        """The command passes elbencho the human blocksize (128k), never the byte count used for directory naming."""
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "blocksize": "128k"})
        self.assertIn("--block 128k", cmd)
        self.assertNotIn("--block 131072", cmd)

    def test_write_mode_is_exclusive(self) -> None:
        """Write mode emits --write and not --read."""
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write"})
        self.assertIn("--write", cmd)
        self.assertNotIn("--read", cmd)

    def test_read_mode_is_exclusive(self) -> None:
        """Read mode emits --read and not --write."""
        cmd = _cmd({"s3_bucket": "bkt", "mode": "read"})
        self.assertIn("--read", cmd)
        self.assertNotIn("--write", cmd)

    def test_readwrite_emits_both_flags_in_order(self) -> None:
        """Readwrite mode emits --write then --read."""
        cmd = _cmd({"s3_bucket": "bkt", "mode": "readwrite"})
        self.assertIn("--write --read", cmd)

    def test_unknown_mode_raises_naming_the_mode(self) -> None:
        """An unknown mode raises a ValueError that names the mode."""
        with self.assertRaises(ValueError) as ctx:
            _cmd({"s3_bucket": "bkt", "mode": "bogus"})
        self.assertIn("bogus", str(ctx.exception))

    def test_unsupported_modes_return_empty_string(self) -> None:
        """
        stat and list are recognised by elbencho but not yet supported by the formatter.

        The builder yields "" and the run loop skips them.
        """
        for mode in ["stat", "list"]:
            with self.subTest(mode=mode):
                self.assertEqual("", _cmd({"s3_bucket": "bkt", "mode": mode}))

    def test_no_executable_returns_empty_string(self) -> None:
        """Without set_executable() there is nothing to run, so get() returns "" and not a command starting "None"."""
        self.assertEqual("", _cmd({"s3_bucket": "bkt", "mode": "write"}, set_executable=False))


class TestTargetCount(unittest.TestCase):
    """How many parallel processes the Workload should build for one run cell.

    This is the only place the num_buckets rule lives; the command line itself
    keys off the resulting target_count, never off num_buckets.
    """

    def test_num_buckets_divides_a_total_iodepth(self) -> None:
        """num_buckets with a total_iodepth gives that many processes."""
        self.assertEqual(4, ElbenchoCommand.target_count({"total_iodepth": "16", "num_buckets": "4"}))

    def test_num_buckets_alone_runs_a_single_process(self) -> None:
        """num_buckets exists to divide an aggregate depth; with a plain iodepth there is nothing to divide."""
        self.assertEqual(1, ElbenchoCommand.target_count({"iodepth": "4", "num_buckets": "4"}))

    def test_total_iodepth_alone_runs_a_single_process(self) -> None:
        """A total_iodepth without num_buckets is not split."""
        self.assertEqual(1, ElbenchoCommand.target_count({"total_iodepth": "16"}))

    def test_non_integer_num_buckets_raises_naming_key(self) -> None:
        """A num_buckets that is not an integer raises an error that names the key."""
        with self.assertRaises(ValueError) as ctx:
            ElbenchoCommand.target_count({"total_iodepth": "8", "num_buckets": "many"})
        self.assertIn("num_buckets", str(ctx.exception))


class TestTotalIodepthAndMultiBucket(unittest.TestCase):
    """total_iodepth directory segment and per-bucket naming in the command line.

    target_count is what the Workload actually fanned the cell out to, which is
    not always num_buckets — a total_iodepth too small to split runs fewer
    processes. The command must key off the former.
    """

    def test_total_iodepth_inserts_directory_segment(self) -> None:
        """
        The total_iodepth segment sits between numjobs- and iodepth- in the result path.

        That lets the post-processor recover the aggregate depth from the path.
        """
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "total_iodepth": 16, "threads": 8, "iodepth": 4})
        self.assertIn(
            "--jsonfile /tmp/run/elbencho/mode-write/blocksize-4096/numjobs-008/total_iodepth-16/iodepth-000004/"
            "json_output.0",
            cmd,
        )

    def test_no_total_iodepth_segment_when_unset(self) -> None:
        """Without a total_iodepth the result path has no total_iodepth segment."""
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "iodepth": 4})
        self.assertNotIn("total_iodepth-", cmd)

    def test_multi_bucket_suffixes_target_index(self) -> None:
        """One of several concurrent processes: each targets its own bucket."""
        cmd = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 16,
                "target_count": 4,
                "target_number": 2,
                "iodepth": 4,
            }
        )
        self.assertTrue(cmd.endswith("s3://cbt-2/$(hostname -f)"), f"expected bucket suffix -2 in: {cmd}")

    def test_single_bucket_uses_base_name_even_with_total_iodepth(self) -> None:
        """A single process keeps the unsuffixed bucket name, even with a total_iodepth."""
        cmd = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 16,
                "target_count": 1,
                "target_number": 0,
                "iodepth": 16,
            }
        )
        self.assertTrue(cmd.endswith("s3://cbt/$(hostname -f)"), f"expected unsuffixed bucket in: {cmd}")

    def test_reduced_fan_out_uses_base_name_despite_num_buckets(self) -> None:
        """
        The command follows target_count, not the num_buckets the user asked for.

        total_iodepth=1 cannot be split over 4 buckets, so the Workload runs one process and reports
        target_count=1. A lone process writing to cbt-0 would leave the results somewhere the single-bucket path
        does not look.
        """
        cmd = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 1,
                "num_buckets": 4,
                "target_count": 1,
                "target_number": 0,
                "iodepth": 1,
            }
        )
        self.assertTrue(cmd.endswith("s3://cbt/$(hostname -f)"), f"expected unsuffixed bucket in: {cmd}")
        self.assertIn("/json_output.0 ", cmd)

    def test_num_buckets_without_total_iodepth_is_ignored(self) -> None:
        """
        num_buckets is only meaningful alongside total_iodepth.

        On its own it must not rename the bucket (contract in docs/workloads/elbencho-s3.md).
        """
        cmd = _cmd({"s3_bucket": "cbt", "mode": "write", "num_buckets": 4, "target_number": 3, "iodepth": 4})
        self.assertTrue(cmd.endswith("s3://cbt/$(hostname -f)"), f"expected unsuffixed bucket in: {cmd}")
        self.assertNotIn("total_iodepth-", cmd)

    def test_mkdirs_precedes_suffixed_bucket(self) -> None:
        """The --mkdirs flag comes directly before the suffixed bucket path."""
        cmd = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 8,
                "target_count": 2,
                "target_number": 1,
                "mkdirs": True,
                "iodepth": 4,
            }
        )
        self.assertIn("--mkdirs s3://cbt-1/$(hostname -f)", cmd)

    def test_multi_bucket_result_files_are_target_specific(self) -> None:
        """
        Concurrent per-bucket processes in one run cell write distinct result files.

        A shared file would interleave all the buckets' results.
        """
        cmd0 = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 16,
                "target_count": 4,
                "target_number": 0,
                "iodepth": 4,
            }
        )
        cmd1 = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 16,
                "target_count": 4,
                "target_number": 1,
                "iodepth": 4,
            }
        )
        self.assertIn("/total_iodepth-16/iodepth-000004/result.0.txt", cmd0)
        self.assertIn("/total_iodepth-16/iodepth-000004/json_output.0 ", cmd0)
        self.assertIn("/total_iodepth-16/iodepth-000004/result.1.txt", cmd1)
        self.assertIn("/total_iodepth-16/iodepth-000004/json_output.1 ", cmd1)

    def test_single_bucket_result_files_use_target_zero(self) -> None:
        """Always suffixed, so the post-processor's json_output.<digits> match finds single-bucket runs too."""
        cmd = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 16,
                "target_count": 1,
                "target_number": 0,
                "iodepth": 16,
            }
        )
        self.assertIn("/iodepth-000016/result.0.txt", cmd)
        self.assertIn("/iodepth-000016/json_output.0 ", cmd)

    def test_blocksize_in_path_is_bytes(self) -> None:
        """A workload may sweep several blocksizes, so each gets its own directory."""
        cmd = _cmd({"s3_bucket": "cbt", "mode": "write", "blocksize": "5m"})
        self.assertIn(
            "/elbencho/mode-write/blocksize-5242880/", cmd, f"expected a byte-valued blocksize segment in: {cmd}"
        )


class TestWorkloadOutputDirectory(unittest.TestCase):
    """Test where a workload's results are written."""

    def test_results_are_grouped_under_the_workload_name(self) -> None:
        """Matches the fio workloads layout <run_dir><workload>/<benchmark>/... that post-processing expects."""
        self.assertEqual("/tmp/run/write_small", ElbenchoCommand.workload_output_directory("/tmp/run/", "write_small"))


if __name__ == "__main__":
    unittest.main()
